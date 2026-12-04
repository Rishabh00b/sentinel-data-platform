# Run Sentinel on Windows 11 and WSL2

1. Start Docker Desktop and enable integration for the WSL2 distribution. In Windows PowerShell run `powershell -NoProfile -ExecutionPolicy Bypass -File scripts/hardware.ps1` from the repository on the target drive. Check CPU, RAM, free disk, and Docker allocation in its output. Use Ubuntu's filesystem for state and checkpoints where possible.
2. In WSL install Git, Python 3.12 with venv support, and Java 17 from your distribution. Run `docker info`, `docker compose version` and `java -version` before starting jobs. Clone the private repository using your existing GitHub credentials and create a project venv.
3. Run `python -m pip install -r requirements-dashboard.txt pyspark==3.5.6`. Export distinct local passwords for `SENTINEL_PASSWORD`, `CLICKHOUSE_PASSWORD` and optionally `GRAFANA_PASSWORD`. Use URL-safe characters for the database password. Keep shell exports or a Git-ignored .env file.
4. Use `export COMPOSE_FILE=compose.yaml:compose.stream.yaml:compose.analytics.yaml`. Start with `docker compose up -d --build`, wait for the health endpoints and register with `python scripts/register_cdc.py`. From the same WSL environment run the Spark command in README. Run the dashboard with `streamlit run sentinel/dashboard.py`. Windows generally opens the WSL loopback ports through localhost.
5. Use the benchmark command in README after Spark has started and ClickHouse contains a payment. Begin with 100 offered requests per second. Compare actual ingestion rate and visibility latency before increasing load. Run the ML and S3 storage profiles separately if available memory is limited.
6. Run `mkdir -p state/telemetry`, then add `:compose.monitor.yaml` to COMPOSE_FILE and provide GRAFANA_PASSWORD to start monitoring. Use `docker stats --no-stream` before enabling optional profiles. Prometheus opens at localhost:9090 and Grafana at localhost:3000.
7. Check `docker compose ps` and `docker compose logs --tail=100 kafka connect db api clickhouse` if services fail. PostgreSQL API health uses localhost:8000/health. Spark Kafka bootstrap uses localhost:19092 on the host and kafka:9092 inside the Compose network. Connect REST uses localhost:8083. A full new connector build can take several minutes.
8. Stop Spark and Streamlit with Ctrl+C. Run `docker compose down` to stop the services and retain named volumes. The `-v` flag removes local databases and broker data. Use it only for a disposable environment. Never reuse a Kafka offset checkpoint after deleting the corresponding broker volume.

## Copyable installation and demonstration

These commands assume an Ubuntu 24.04 WSL2 distribution with Docker Desktop's WSL integration enabled. Clone from your GitHub account with access to the private repository. Keep local passwords and raw datasets out of Git.

In Ubuntu WSL:

```bash
sudo apt update
sudo apt install -y git curl python3.12 python3.12-venv openjdk-17-jre-headless
git clone https://github.com/Rishabh00b/sentinel-data-platform.git ~/sentinel-data-platform
cd ~/sentinel-data-platform
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dashboard.txt pyspark==3.5.6
docker compose version
docker info --format 'Docker CPUs={{.NCPU}} MemoryBytes={{.MemTotal}}'
df -h .
```

From Windows PowerShell, after cloning in WSL:

```powershell
wsl.exe -l -v
$script = (wsl.exe -d Ubuntu-24.04 -- bash -lc 'wslpath -w "$HOME/sentinel-data-platform/scripts/hardware.ps1"').Trim()
Push-Location $env:USERPROFILE
powershell.exe -NoProfile -ExecutionPolicy Bypass -File $script | Tee-Object -FilePath .\sentinel-hardware.json
Pop-Location
```

Back in the first WSL shell, generate the local credentials once. The command never overwrites an existing file.

```bash
cd ~/sentinel-data-platform
umask 077
python - <<'PY'
from pathlib import Path
from secrets import token_hex

names = ("SENTINEL_PASSWORD","CLICKHOUSE_PASSWORD","LAKE_CATALOG_PASSWORD",
         "AWS_ACCESS_KEY_ID","AWS_SECRET_ACCESS_KEY","GRAFANA_PASSWORD")
path = Path(".env")
if not path.exists():
    path.write_text("".join(f"{key}={token_hex(16)}\n" for key in names))
PY
set -a; source .env; set +a
mkdir -p state/telemetry
export COMPOSE_FILE=compose.yaml:compose.stream.yaml:compose.analytics.yaml:compose.lake.yaml:compose.monitor.yaml
docker compose up --build -d
curl --retry 150 --retry-all-errors --retry-delay 2 -fsS http://localhost:8083/connectors
curl --retry 30 --retry-all-errors --retry-delay 2 -fsS http://localhost:8000/health
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --if-not-exists --topic sentinel.public.transactions --partitions 3 --replication-factor 1
python scripts/register_cdc.py
export KAFKA_BOOTSTRAP=localhost:19092
export ICEBERG_WAREHOUSE=s3://sentinel/windows-demo
export SPARK_CHECKPOINT="file://$PWD/state/windows-demo-checkpoint"
export CLICKHOUSE_URL=http://localhost:8123
export SENTINEL_SPARK_METRICS="$PWD/state/telemetry/spark.prom"
bash scripts/stream-local.sh
```

In a second WSL terminal, start the dashboard and send transactions. Keep the first shell running.

```bash
cd ~/sentinel-data-platform
source .venv/bin/activate
set -a; source .env; set +a
mkdir -p state
streamlit run sentinel/dashboard.py --server.headless=true > state/dashboard.log 2>&1 &
python -m sentinel.simulate --count 20 --rate 10 --with-entities --start 2026-01-01T00:00:00+00:00
curl -fsS http://localhost:8000/analytics/overview
curl -fsS 'http://localhost:8000/analytics/entities?group=merchant'
```

Open [Streamlit](http://localhost:8501) and [Grafana](http://localhost:3000). The demo seed can be repeated safely. To exercise a larger run without mixing results with the hosted comparison:

```bash
python -m scripts.benchmark_stream --duration 180 --rate 100 --concurrency 32 --output state/windows-profile.json
curl -fsS http://localhost:8000/metrics > state/windows-metrics.prom
docker stats --no-stream
```

If the full profile does not fit available Docker memory, omit the lake and monitoring overlays, set `ICEBERG_WAREHOUSE="file://$PWD/state/windows-fs-warehouse"` and use a separate checkpoint. Stop Spark with Ctrl+C, then run `docker compose down` from a shell with the same COMPOSE_FILE to retain volumes and local evidence.

## Profile used for Windows acceptance

The measured run used the base, stream and analytics overlays, with filesystem-backed Iceberg. In WSL, from an activated virtual environment at the repository root, load your local credentials and choose the measured profile:

```bash
set -a; source .env; set +a
export COMPOSE_FILE=compose.yaml:compose.stream.yaml:compose.analytics.yaml
mkdir -p state
export ICEBERG_WAREHOUSE="file://$PWD/state/windows-fs-warehouse"
export SPARK_CHECKPOINT="file://$PWD/state/windows-demo-checkpoint"
export KAFKA_BOOTSTRAP=localhost:19092
export CLICKHOUSE_URL=http://localhost:8123
```

Continue with Compose, connector registration and Spark as above. Use a fresh checkpoint for a new warehouse or broker. The optional S3 and monitoring overlays have hosted evidence. The [Windows report](../reports/windows-environment.json) covers the filesystem profile.

## Troubleshooting from the Windows run

- **WSL or Docker Desktop becomes unresponsive.** Stop the workload and save terminal output if possible. From Windows PowerShell, use `wsl --status` and `wsl -l -v`. If a reset is needed, close work in other WSL distributions first, then run `wsl --shutdown` and reopen Docker Desktop and Ubuntu. This stops all WSL distributions. Keep volumes and checkpoints intact. After Docker responds, check `docker compose ps`, the API health route and Debezium connector/task status before resuming Spark.
- **Memory pressure or unexpected exits.** Check `free -h`, `df -h .` and `docker stats --no-stream` in WSL. Keep Windows virtual memory configured to be managed by Windows, ensure the Windows drive has free space, and avoid combining optional overlays when memory is tight. Docker-reported allocation, WSL memory and Windows physical RAM describe different limits. A single post-run reading does not measure peak usage.
- **Intermittent registry pulls.** Confirm Docker Desktop is running and retry the failed image pull or run `docker compose pull --ignore-buildable` before `docker compose up -d --build`. Check `docker compose logs --tail=100 kafka connect db clickhouse` after services start. If network access is managed, use the supported registry proxy or retry on a permitted connection. These steps do not require changing DNS.
