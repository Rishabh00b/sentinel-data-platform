# Sentinel

Sentinel is a local-first data engineering platform for synthetic INR payments. It addresses a practical problem in change-data-capture pipelines: an API can acknowledge a payment seconds before analysts can see it, and a failed downstream write can cause the same event to arrive again. Sentinel follows each payment from its ledger commit to analytical visibility and checks that recovery preserves the count and value of payments.

Use it to study CDC, operate a streaming lakehouse, investigate rule-scored payments, and reproduce failure and load experiments on a laptop or a hosted runner.

## Architecture

![Synthetic INR payments move from FastAPI and PostgreSQL through Debezium, Kafka and Spark to Iceberg and ClickHouse. FastAPI serves Streamlit; separate paths support historical PaySim evaluation and optional monitoring.](docs/images/sentinel-architecture.png)

PostgreSQL owns the payment and its rule assessment. Spark consumes changes from Kafka, preserves source evidence in Iceberg, and publishes canonical payments to ClickHouse. Streamlit queries the API for ledger details and analytical views. Its historical model page reads a separate set of offline evaluation reports.

## Key features

| Capability | Behavior |
|---|---|
| CDC and replay | A committed ledger insert reaches Kafka through PostgreSQL logical replication. Persistent Spark checkpoints track progress. |
| Idempotent ingestion | An equivalent retry returns the stored assessment. Reusing a UUID for a different payload produces a conflict. |
| Lakehouse and recovery | Source offsets identify Bronze records. Payment UUIDs identify Silver records. Gold totals can be rebuilt for affected windows. |
| Fraud investigation | Deterministic rules produce a score and reasons. Analysts can open a payment from its account and inspect its review history. |
| Analytical serving | ClickHouse serves payment totals and customer, account, merchant and device rankings. The ledger serves individual records. |
| Observability | API counts, Spark batch timings and sampled Kafka lag expose the gap between ingestion and analytical visibility. |

## Technology stack

| Technology | Role and selection rationale |
|---|---|
| Python, FastAPI, PostgreSQL | Validate typed payment requests and commit the assessment and related entities within a database transaction. |
| Debezium, Apache Kafka | Capture ledger changes from the WAL and retain a partitioned stream that downstream jobs can replay independently. |
| PySpark Structured Streaming, Java 17 | Execute checkpointed microbatches and use Spark SQL for canonicalization and event-time aggregates. |
| Apache Iceberg, Parquet | Maintain durable, partitioned tables with schema evolution, snapshots and time travel. |
| ClickHouse, Streamlit | Serve analytical queries separately from ledger writes and expose them through an interactive investigation workspace. |
| Docker Compose, GitHub Actions | Reproduce service topology locally and exercise integration and recovery scenarios on hosted runners. |
| Prometheus, Grafana | Scrape actual operational samples and inspect trends when the monitoring overlay is enabled. |

## Data engineering pipeline

1. **Ingest.** The generator produces repeatable payments from a seed and start time. FastAPI validates each payload, applies fraud rules and stores integer paise in PostgreSQL.
2. **Capture.** Debezium reads PostgreSQL's WAL through a logical replication slot and publishes changes for `public.transactions` to `sentinel.public.transactions`. The local broker uses three partitions. Each source record has a topic, partition and offset.
3. **Validate and retain.** Spark decodes CDC envelopes in microbatches. Bronze retains raw envelopes, including invalid ones. Invalid records also go to `sentinel.invalid` with the source coordinates and rejection reason.
4. **Canonicalize and aggregate.** Silver merges valid payments by UUID. Gold recomputes the affected five-minute UTC windows by payment method from Silver, so late arrivals and replay can be accounted for without incrementing the same total twice.
5. **Serve.** Spark sends canonical rows to ClickHouse. The dashboard reads aggregates through FastAPI and retrieves the original ledger record for investigation. A ledger commit and a visible analytical row have distinct timestamps.

## Performance benchmarks

**Windows 11 / WSL2, filesystem-backed Iceberg.** Owner-executed on a Lenovo IdeaPad Slim 3 with an i5-12450H, approximately 16 GB RAM and 7.61 GiB allocated to Docker.

| Duration | Offered/s | HTTP payments/s | Visible payments/s | HTTP p95 | Visibility p95 | Reconciled |
|---|---:|---:|---:|---:|---:|---:|
| 30 s | 20 | 20.03 | 15.97 | 15.07 ms | 14.42 s | 600 / 600 |
| 180 s | 100 | 99.93 | 96.04 | 271.16 ms | 14.86 s | 18,000 / 18,000 |

The sustained trial reconciled **5,718,021,949 paise**. The dashboard's 18,620 committed payments include the initial 20-payment demonstration and both trials. Local resource measurements were taken after the runs. [Environment](reports/windows-environment.json) · [Smoke report](reports/windows-smoke.json) · [Sustained report](reports/windows-profile.json)

**Hosted Linux runners, S3-compatible Iceberg.** Each trial offered 120 payments/s for 180 seconds at concurrency 32. All three reconciled 21,600 UUIDs and their exact amounts.

| Version | HTTP payments/s | Visible payments/s | HTTP p95 | Visibility p95 |
|---|---:|---:|---:|---:|
| Baseline | 120.00 | 112.70 | 215.62 ms | 19.91 s |
| Rejected candidate | 83.88 | 80.34 | 1,038.32 ms | 23.35 s |
| Tuned candidate | 119.93 | 114.87 | 322.66 ms | 17.72 s |

The tuned trial improved analytical visibility while increasing HTTP tail latency. Visible throughput includes the time needed for ClickHouse to catch up. Runner hardware, storage and offered rates differ from the Windows trials. Neither experiment establishes maximum capacity. [Timing definitions and trade-offs](docs/performance.md) · [Hosted comparison](reports/optimization-ci.json)

## Historical fraud analysis

The offline study covers **6,362,620 synthetic PaySim transactions**, including 8,213 labeled frauds. Training uses steps through 400 with sampled negatives. Steps 401–500 select the decision threshold; later steps form a 300,813-row holdout. Logistic Regression, Random Forest and XGBoost use the same chronological splits.

| Holdout average precision | All features | Without source-balance equality |
|---|---:|---:|
| Logistic Regression | 0.9997 | 0.5786 |
| Random Forest | 1.0000* | 0.8761 |
| XGBoost | 0.9997 | 0.9520 |

\*Rounded from 0.99999915. Removing the feature that identifies a transfer emptying the source account exposes a simulator shortcut. These scores describe the PaySim holdout. The live INR generator has a different schema and distribution, and its payments are assessed by rules. [Dataset profile](reports/history.json) · [Metrics, thresholds and confusion counts](reports/model_comparison.json)

## Local setup guide

The commands below run the measured filesystem profile in Ubuntu 24.04 on WSL2. Enable Docker Desktop integration for the distribution and use an account with repository access. Keep the checkout and Spark state on the Linux filesystem.

**1. Install and check prerequisites.** In Ubuntu Bash:

```bash
sudo apt update
sudo apt install -y git curl python3.12 python3.12-venv openjdk-17-jre-headless
docker info
docker compose version
java -version

git clone https://github.com/Rishabh00b/sentinel-data-platform.git
cd sentinel-data-platform
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dashboard.txt pyspark==3.5.6
```

**2. Start the ledger, CDC and serving services.** Generate credentials once for a new deployment. Reuse the matching credentials when restarting existing database volumes.

```bash
umask 077
if [ ! -e .env ]; then
  python - <<'PY'
from pathlib import Path
from secrets import token_hex
names = ("SENTINEL_PASSWORD", "CLICKHOUSE_PASSWORD", "LAKE_CATALOG_PASSWORD",
         "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "GRAFANA_PASSWORD")
with Path(".env").open("x") as f:
    for name in names:
        print(f"{name}={token_hex(16)}", file=f)
PY
fi
set -a
source .env
set +a
export COMPOSE_FILE=compose.yaml:compose.stream.yaml:compose.analytics.yaml
mkdir -p state/telemetry
docker compose up -d --build
curl --retry 150 --retry-all-errors --retry-delay 2 -fsS http://localhost:8083/connectors
curl --retry 30 --retry-all-errors --retry-delay 2 -fsS http://localhost:8000/health
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --if-not-exists --topic sentinel.public.transactions --partitions 3 --replication-factor 1
python scripts/register_cdc.py
curl -fsS http://localhost:8083/connectors/sentinel-postgres/status
```

Check that both connector and task report `RUNNING`.

**3. Start Spark in the same shell.** The launcher resolves Kafka and Iceberg packages on first use. Leave it running.

```bash
export KAFKA_BOOTSTRAP=localhost:19092 CLICKHOUSE_URL=http://localhost:8123
export ICEBERG_WAREHOUSE="file://$PWD/state/windows-fs-warehouse"
export SPARK_CHECKPOINT="file://$PWD/state/windows-demo-checkpoint"
bash scripts/stream-local.sh
```

**4. Open a second Bash terminal at the repository root.** Submit a deterministic batch and open Streamlit. Allow a microbatch to complete before checking the analytical overview.

```bash
source .venv/bin/activate
python -m sentinel.simulate --count 20 --rate 10 --seed 42 --with-entities \
  --start 2026-01-01T00:00:00+00:00
streamlit run sentinel/dashboard.py --server.headless=true
```

Open [the dashboard](http://localhost:8501) or [the interactive API reference](http://localhost:8000/docs). To stop, press Ctrl+C in both terminals and run `docker compose down` in the first shell to retain the volumes. [Windows hardware checks, optional profiles and troubleshooting](docs/windows.md)

## Optional deployment profiles

| Profile | How to enable it | What it provides |
|---|---|---|
| S3-compatible lake | Add `compose.lake.yaml` to `COMPOSE_FILE` before starting Compose. Use an `s3://sentinel/…` warehouse and a dedicated checkpoint. | Local SeaweedFS object storage, Iceberg S3FileIO and a PostgreSQL JDBC catalog. |
| Monitoring | Add `compose.monitor.yaml` before starting Compose. Set `SENTINEL_SPARK_METRICS="$PWD/state/telemetry/spark.prom"` in the Spark shell. | API and Spark samples in Prometheus on port 9090 and a provisioned Grafana dashboard on port 3000. |

The Windows benchmark used the filesystem profile. Hosted integration runs exercised object storage and monitoring. [Profile commands](docs/windows.md) · [Spark jobs and checkpoints](docs/spark.md)

## Testing and reliability

The application suite exercises request validation, rule scoring, retry conflicts and recovery. Run it from the activated environment:

```bash
python -m unittest discover -s tests -v
```

A separate hosted S3 exercise reconciled **11,000 payments and 3,380,190,575 paise** across three workloads. The recovery experiment interrupted ClickHouse delivery, restarted Spark from its checkpoint and replayed Kafka. Logical counts and sums held; recovery took **35 seconds**, including Spark startup. Browser tests also exercise all six dashboard pages with generated payments. [Recovery evidence](reports/release-validation-ci.json) · [Validation procedure](docs/release-validation.md) · [Dashboard evidence](docs/screenshots.md)

## Repository structure

```text
sentinel/       API, ledger access, rules, generator and dashboard
streaming/      Spark CDC processing, Iceberg tables and ClickHouse delivery
migrations/     Versioned operational database changes
infra/          ClickHouse schema and monitoring configuration
scripts/        Connector registration, launchers and benchmark harnesses
tests/          Application, integration, recovery and browser checks
reports/        Historical evaluation and measured benchmark results
docs/           Runbooks, decisions, data contracts and release evidence
.github/        CI and validation workflows
compose*.yaml   Base services and deployment overlays
```

## Engineering decisions and trade-offs

- **Separate commit boundaries.** PostgreSQL, Iceberg and ClickHouse commit independently. Stable keys, canonical reads and reconciliation protect logical totals across replay. Dead-letter consumers can use the source coordinates to identify repeated deliveries.
- **Correct late windows.** Recomputing touched Gold windows from Silver avoids double-counting. Gold took a median 2.75 seconds in the tuned hosted profile and remained the largest timed Spark phase.
- **Fit a laptop.** A single Kafka broker and a two-thread local Spark driver keep the system reproducible. The setup demonstrates process recovery within one deployment; it offers no multi-node availability guarantee.
- **Keep units explicit.** The pipeline stores monetary values in paise. The dashboard converts to rupees for display. Commit counts, HTTP throughput and analytical visibility each measure a different stage.

## Documentation

| For | Start here |
|---|---|
| Deployment and operations | [Windows / WSL2 runbook](docs/windows.md) · [Spark guide](docs/spark.md) |
| Integration and data contracts | [API guide](docs/api.md) · [Data dictionary](docs/data-dictionary.md) |
| System design | [Technical architecture diagram](docs/architecture.md) · [Decision records](docs/decisions.md) |
| Verification and limitations | [Performance reports](docs/performance.md) · [Traceability matrix](docs/traceability.md) · [Project state](PROJECT_STATE.md) |
| Walkthrough | [Interview roadmap](docs/interview-roadmap.md) · [Release notes](docs/releases/v1.0.0.md) |

## License and acknowledgments

Sentinel is licensed under the [Apache License 2.0](LICENSE). The historical evaluation uses the PaySim mobile-money simulator dataset. The repository distributes aggregate reports and model metrics; the raw dataset is supplied separately. Live demonstrations use Sentinel's independent synthetic INR generator.
