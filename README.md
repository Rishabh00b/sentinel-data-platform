# Sentinel
Sentinel is a payment intelligence platform for synthetic INR transactions. It persists payments in PostgreSQL, streams change events to an Iceberg lakehouse, and serves payment, customer, account, merchant and device analytics from ClickHouse. The Streamlit workspace also includes investigation, operations and historical model views.

**Verified release baseline.** Hosted S3 load trials reconciled **11,000 payments and 3,380,190,575 paise** across three workloads. The same run forced a ClickHouse connection failure, recovered from the checkpoint, replayed Kafka and preserved exact logical totals. Recovery took **35 seconds**, including Spark startup. [Hosted S3 validation](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47257103958) · [Exact results](reports/release-validation-ci.json)

**Three-minute hosted result.** The tuned candidate reconciled **21,600 payments**, held **119.93 HTTP payments/s**, and lowered visibility p95 from **19.91 s to 17.72 s**. HTTP p95 increased from **216 ms to 323 ms**. [Full comparison and limits](docs/performance.md)

## Windows 11 / WSL2 acceptance

The repository owner ran the filesystem-backed Iceberg stack on a Lenovo IdeaPad Slim 3 and reported **15 passing application tests** on `f410bda`. FastAPI, PostgreSQL, Kafka, Debezium CDC, Spark, Iceberg, ClickHouse, and Streamlit were running. The initial dashboard showed 20 synthetic payments totaling ₹17,636.23. After the 600-payment smoke and 18,000-payment sustained trials, the supplied dashboard screenshot showed **18,620 payments and ₹58,651,261.99**, matching the sum of the three reported totals.

| Trial | Offered payments/s | HTTP payments/s | Visible payments/s | HTTP p95 | Visibility p95 | Reconciled |
|---|---:|---:|---:|---:|---:|---:|
| Windows smoke, 30 s | 20 | 20.03 | 15.97 | 15.07 ms | 14.42 s | 600 / 600 |
| Windows sustained, 180 s | 100 | 99.93 | 96.04 | 271.16 ms | 14.86 s | 18,000 / 18,000 |

The sustained run reconciled **5,718,021,949 paise**. See [environment and resource snapshot](reports/windows-environment.json), [smoke results](reports/windows-smoke.json), and [sustained results](reports/windows-profile.json). These JSON files transcribe owner-supplied terminal values. Hosted S3 and monitoring validation are separate, and the Windows resource figures are post-run samples.

## Architecture

```mermaid
flowchart TD
    Generator["Synthetic INR generator"] --> API["FastAPI"]
    API --> PostgreSQL
    PostgreSQL --> Debezium
    Debezium --> Kafka
    Kafka --> Spark["Spark Structured Streaming"]
    Spark --> Iceberg["Iceberg Bronze, Silver and Gold"]
    Spark --> ClickHouse
    Spark --> DLQ["Kafka dead-letter topic"]
    ClickHouse --> Dashboard["Streamlit through the API"]
```

| Capability | Evidence |
|---|---|
| S3 recovery after interrupted serving | [Checkpoint, replay and exact aggregate checks](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47257103958) |
| Local S3-backed Iceberg | [Restart, schema, time travel and compaction run](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47251209149) |
| Six dashboard pages | [Live browser screenshots](docs/screenshots.md) |
| 100-payment pipeline smoke benchmark | [Recorded measurements](reports/stream-benchmark-ci.json) |
| Historical feature comparison | [Chronological model comparison](reports/model_comparison.json) |

![Sentinel payment overview](docs/screenshots/01-overview.png)

## Run locally
Use Python 3.12 from the repository root.
```sh
python -m pip install -r requirements.txt
python -m uvicorn sentinel.api:app
```
In another terminal:
```sh
python -m sentinel.simulate --count 100 --seed 42 --rate 10 --start 2026-01-01T00:00:00+00:00
python -m unittest discover -s tests -v
```
Open http://127.0.0.1:8000/docs to submit a payment or query an account. Reuse the same seed and start instant to replay a batch. Use --count 0 for continuous ingestion. The SQLite database defaults to sentinel.db. Bind the development service to loopback while authentication is pending.

## Historical experiment
```sh
python -m pip install -r requirements-history.txt
python scripts/history.py /path/to/archive.zip
```
The reader scans 100,000 rows per chunk. Training uses all early frauds and a seeded 2% sample of early negatives through step 400. Steps 401–500 select the maximum-F1 threshold. Later steps form the untouched test set. Inputs use amount, starting balances, payment type, and whether the transfer empties the source account. Synthetic fraud patterns can make balance equality particularly predictive. The historical classifier has no demonstrated validity on the independently generated INR stream.

## PostgreSQL
In PowerShell, set $env:SENTINEL_PASSWORD to a local random URL-safe value and run docker compose up --build. Compose starts PostgreSQL with logical replication support, applies the Alembic migration and starts FastAPI. The API binds to loopback. The database stays on the Compose network. Run scripts/hardware.ps1 on the target Windows host to capture available memory, disk, processors and Docker allocation before increasing limits.

## Engineering decisions
See docs/architecture.md for the target pipeline, persistence boundaries and verification status. PROJECT_STATE.md tracks outstanding work.

## Run the CDC increment
With the local database password set, run the following commands from WSL. Wait for the Connect REST service to respond before registration.
```sh
docker compose -f compose.yaml -f compose.stream.yaml up --build -d
curl --retry 30 --retry-all-errors --retry-delay 2 -f http://localhost:8083/connectors
python scripts/register_cdc.py
python -m sentinel.simulate --count 10
docker compose -f compose.yaml -f compose.stream.yaml exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic sentinel.public.transactions --from-beginning --max-messages 1 --timeout-ms 30000
```
The connector uses an initial snapshot followed by pgoutput changes. Connector configuration contains the development database credential within the local broker's configuration topic. Restrict the Compose network and loopback API to your development machine. Single-node Kafka is for development.

## Payment overview
Start the API and simulator, install `requirements-dashboard.txt`, then run `streamlit run sentinel/dashboard.py`. The overview shows payment count, INR volume and rule alerts by method. The analytics profile serves these totals from ClickHouse. The light profile reads the operational database.

## Monitor ingestion
Set GRAFANA_PASSWORD, then create the state/telemetry directory before running docker compose -f compose.yaml -f compose.monitor.yaml up -d. Open Grafana on localhost:3000 and use Explore with the provisioned Prometheus source. Query sentinel_stored_payments to inspect the database count or up{job="sentinel-api"} for scrape health. Prometheus retains two days of samples subject to a 256 MB size limit.

To exercise input faults, set --duplicate-probability, --invalid-probability or --delay-probability between 0 and 1. Invalid synthetic inputs should receive HTTP 422. Use --burst-size 20 to send groups of 20 with pauses determined by the requested average rate. Add --jsonl to emit an unpaced batch on stdout.

For authenticated transaction and analytics routes, configure distinct random SENTINEL_READ_KEY and SENTINEL_WRITE_KEY values before starting the service. Clients send X-API-Key. Readers can query history and overview; writers can submit events. A partial or identical key pair makes the protected routes unavailable. With both keys unset, the loopback development profile accepts local requests. Health and metrics remain available for infrastructure scrapes.

## Review a flagged payment
Use the interactive API docs to POST a decision and note to /transactions/{event_id}/reviews with a client-generated review UUID. A retry returns the original record. A new decision requires a new UUID. GET on the same route returns the newest entries first. The payment assessment and review history remain separate.

## Optional historical training container
Set SENTINEL_DATASET to the absolute archive.zip path. Run docker compose -f compose.history.yaml --profile ml run --rm history. It mounts the dataset read-only and writes reports in the repository. Run this profile separately from the streaming services to limit memory contention.

## Process continuously on WSL2
Install Java 17 and `pyspark==3.5.6` where the Spark driver runs. Start the CDC services and registry as above. Start ClickHouse with `docker compose -f compose.yaml -f compose.analytics.yaml up -d clickhouse` after setting its password. Use persistent paths for the Spark checkpoint and warehouse.
```sh
export KAFKA_BOOTSTRAP=localhost:19092
export SPARK_CHECKPOINT="file://$PWD/state/capture-checkpoint"
export ICEBERG_WAREHOUSE="file://$PWD/state/warehouse"
export CLICKHOUSE_URL=http://localhost:8123
bash scripts/stream-local.sh
```
Stop the driver with Ctrl+C and restart with the same paths to resume. Use a unique checkpoint per source deployment. Set SPARK_AVAILABLE_NOW=1 for a bounded replay or catch-up. Keep the driver offline while replaying into the same development sinks.

## Local S3 lake profile
Set distinct local AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and LAKE_CATALOG_PASSWORD values. Start `docker compose -f compose.lake.yaml up -d` to start SeaweedFS and provision the local `sentinel` bucket at `http://localhost:9000`. Export `ICEBERG_WAREHOUSE=s3://sentinel/warehouse` before starting Spark. The runner selects PostgreSQL JDBC catalog metadata and Iceberg S3FileIO. Use fresh checkpoint and warehouse paths when switching catalog profiles. The lake test in CI includes a restart experiment.

With the analytics overlay enabled, the overview reads the ClickHouse payment view and entity rankings query canonical serving rows. Customer and account keys derive from the source account; merchant and device use optional fields on the canonical CDC event. Older canonical rows may lack optional enrichment. Use a new isolated rebuild when historical merchant or device enrichment is required. The light profile reads the operational store. An unavailable ClickHouse endpoint returns HTTP 503 until serving recovers.

The monitoring overlay provisions a Grafana Streaming dashboard. Set `SENTINEL_SPARK_METRICS=$PWD/state/telemetry/spark.prom` in the Spark shell to publish real microbatch progress to Prometheus through the API container. The live panel for Kafka offset lag samples progress at batch boundaries. Use a separate checkpoint with the watermarked event-time query in [the Spark guide](docs/spark.md).

Run `python -m scripts.compare_models /path/to/archive.zip` for Logistic Regression and Random Forest with and without the balance equality feature. The script supports optional XGBoost when installed. The checked-in report records actual held-out scores.

## Measure the running pipeline

Use the [Windows/WSL2 setup and demonstration](docs/windows.md) for a reproducible local deployment. With the pipeline running:

```bash
python -m scripts.benchmark_stream --duration 180 --rate 120 --concurrency 32 --output state/stream-run.json
```

The harness reconciles every serving UUID and exact amount and records HTTP and ClickHouse visibility percentiles. Report offered load, achieved HTTP throughput and visibility throughput separately. PostgreSQL timing separates connection acquisition, SQL and commit. Set `SENTINEL_SPARK_METRICS` to persist batch timings and sample Kafka lag, and use Docker samples for CPU and memory. The measurements apply to the environment in which they ran.

## Project guides
- [Windows 11 and WSL2 deployment](docs/windows.md)
- [Data dictionary](docs/data-dictionary.md)
- [Requirements traceability](docs/traceability.md)
- [v1.0.0 candidate and resume bullets](docs/release-v1.md)
- [Performance investigation and sampling methodology](docs/performance.md)
- [Interview walkthrough and practice](docs/interview.md)
- [100 project interview questions](docs/interview-questions.md)
- [GitHub Actions and dashboard screenshot artifacts](https://github.com/Rishabh00b/sentinel-data-platform/actions)
- [Architecture decisions and trade-offs](docs/decisions.md)
- [API reference and sample payment](docs/api.md)
- [Targeted release validation and benchmark methodology](docs/release-validation.md)

To graph actual container CPU and memory, run `python -m scripts.docker_metrics` from a shell using the same COMPOSE_FILE setting. It samples only containers in that Compose project. The monitoring overlay mounts the resulting metrics file read-only. The optional sampler requires access to Docker from the shell.

For the CPU XGBoost comparison in WSL2, install `requirements-xgboost-linux.txt` and rerun the model comparison with `--xgboost`. The checked-in comparison uses identical time intervals for all three classifiers. With balance equality removed, average precision was 0.5786 for Logistic Regression, 0.8761 for Random Forest and 0.9520 for XGBoost.
