#!/usr/bin/env bash
# Exercise a fresh S3 Compose stack on the current checkout.
set -euo pipefail
out=$(realpath -m "${PROFILE_OUTPUT:-state/profile}")
mkdir -p "$out"
curl --retry 150 --retry-all-errors --retry-delay 2 -fsS http://localhost:8083/connectors
curl --retry 30 --retry-all-errors --retry-delay 2 -fsS http://localhost:8000/health
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
    --create --if-not-exists --topic sentinel.public.transactions --partitions 3 --replication-factor 1
python scripts/register_cdc.py
seed=$(python -m sentinel.simulate --count 1 --start 2026-01-01T00:00:00+00:00 --with-entities --jsonl)
curl -fsS -H 'Content-Type: application/json' --data-binary "$seed" http://localhost:8000/transactions >/dev/null
printf '%s\n' "$seed" > "$out/fixture.json"

if [[ "${PROFILE_RECOVERY:-0}" == 1 ]]; then
    docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
        --topic sentinel.public.transactions --from-beginning --timeout-ms 60000 --max-messages 1 > /tmp/capture.json
    SPARK_AVAILABLE_NOW=1 bash tests/stream_recovery.sh | tee "$out/recovery.log"
fi
export SENTINEL_SPARK_METRICS="$out/spark.prom"
bash scripts/stream-local.sh > /tmp/profile-spark.log 2>&1 &
stream=$!
(
    while kill -0 "$stream" 2>/dev/null; do
        date -u +%FT%TZ
        docker stats --no-stream --format '{{json .}}'
        for f in "$out/spark.prom" "$out/spark.batch.prom"; do
            if [[ -f "$f" ]]; then cat "$f"; fi
        done
        sleep 10
    done
) > "$out/resource-samples.log" &
sampler=$!
trap 'kill "$stream" "$sampler" 2>/dev/null || true; tail -n 35 /tmp/profile-spark.log' EXIT

python -m scripts.benchmark_stream --count 25 --rate 25 --output "$out/warmup.json"
if [[ "${PROFILE_WARMUP_ONLY:-0}" == 1 ]]; then exit 0; fi
python -m scripts.benchmark_stream --duration "${PROFILE_DURATION:-180}" --rate "${PROFILE_RATE:-120}" \
    --concurrency 32 --output "$out/sustained.json"
