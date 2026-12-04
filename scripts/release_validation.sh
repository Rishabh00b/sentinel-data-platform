#!/usr/bin/env bash
# Run against a freshly started, disposable release-validation Compose stack.
set -euo pipefail
out=state/release-results
mkdir -p "$out"
curl --retry 150 --retry-all-errors --retry-delay 2 -fsS http://localhost:8083/connectors
curl --retry 30 --retry-all-errors --retry-delay 2 -fsS http://localhost:8000/health
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
    --create --if-not-exists --topic sentinel.public.transactions --partitions 3 --replication-factor 1
python scripts/register_cdc.py
python -m sentinel.simulate --count 1 --start 2026-01-01T00:00:00+00:00
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
    --topic sentinel.public.transactions --from-beginning --timeout-ms 60000 --max-messages 1 > /tmp/capture.json
SPARK_AVAILABLE_NOW=1 bash tests/stream_recovery.sh | tee "$out/s3-recovery.log"

bash scripts/stream-local.sh > "$out/spark.log" 2>&1 &
stream=$!
trap 'kill "$stream" 2>/dev/null || true' EXIT
# Wait for an actual completed ingestion and serving cycle before the load ramps.
python -m scripts.benchmark_stream --count 25 --rate 25 --output "$out/warmup.json"
for rate in 100 500 1000; do
    count=$((rate * 10))
    if ((count > 5000)); then count=5000; fi
    python -m scripts.benchmark_stream --count "$count" --rate "$rate" --concurrency 32 \
        --output "$out/warm-$rate.json"
done
docker stats --no-stream --format '{{json .}}' > "$out/container-samples.jsonl"
