#!/usr/bin/env bash
set -euo pipefail
kafka() {
  docker compose exec -T kafka "/opt/kafka/bin/kafka-$1.sh" "${@:2}"
}
clickhouse() {
  curl -fsS -u "sentinel:$CLICKHOUSE_PASSWORD" --data-binary "$1" "$CLICKHOUSE_URL"
}
expected=$(docker compose exec -T db psql -U sentinel -Atc "SELECT (payload::jsonb->>'amount_paise')::bigint FROM transactions")
# Pin the duplicate and malformed fixtures to a partition unused by the
# original Debezium event so that Kafka partition coverage is deterministic.
partition=$(kafka console-consumer --bootstrap-server kafka:9092 --topic sentinel.public.transactions \
  --from-beginning --max-messages 1 --timeout-ms 30000 --property print.partition=true \
  --property print.value=false | tr -d '\r' | cut -d: -f2 | xargs)
[[ "$partition" =~ ^[0-2]$ ]]
FIXTURE_PARTITION=$(((partition + 1) % 3)) bash scripts/stream-local.sh tests/publish_fixture.py

if CLICKHOUSE_URL=http://127.0.0.1:1 bash scripts/stream-local.sh > /tmp/forced-sink-failure.log 2>&1; then
  echo "Expected the ClickHouse connection failure" >&2
  exit 1
fi
grep -m1 'Connection refused' /tmp/forced-sink-failure.log
bash scripts/stream-local.sh tests/stream_assertions.py "$expected"
recovery_start=$SECONDS
bash scripts/stream-local.sh
echo "recovery_wallclock_seconds=$((SECONDS - recovery_start))"
test "$(clickhouse 'SELECT sum(payments), sum(paise) FROM sentinel.payment_overview')" = "$(printf '1\t%s' "$expected")"
# Replay from earliest offsets using a new checkpoint and the same two sinks.
SPARK_CHECKPOINT="${SPARK_CHECKPOINT}-replay" bash scripts/stream-local.sh
bash scripts/stream-local.sh tests/stream_assertions.py "$expected"
test "$(clickhouse 'SELECT sum(payments), sum(paise) FROM sentinel.payment_overview')" = "$(printf '1\t%s' "$expected")"
curl -fsS http://localhost:8000/analytics/overview |
  jq -e 'map(.payments) | add == 1' >/dev/null
curl -fsS http://localhost:8000/analytics/overview |
  jq -e --argjson expected "$expected" 'map(.paise) | add == $expected' >/dev/null
kafka console-consumer --bootstrap-server kafka:9092 --topic sentinel.invalid --from-beginning \
  --max-messages 1 --timeout-ms 30000 | jq -e '.invalid_reason == "unsupported_envelope"'
