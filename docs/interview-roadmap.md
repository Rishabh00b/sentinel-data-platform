# Sentinel interview preparation roadmap

Start with your [source walkthrough](interview.md) and [100 practice questions](interview-questions.md). Do each exercise using synthetic data.

| Session | Trace or demonstrate | Be ready to defend |
|---|---|---|
| 1. Architecture | Draw FastAPI → PostgreSQL WAL → Debezium → Kafka → Spark → Iceberg and ClickHouse. Trace one synthetic UUID from ingestion to the dashboard. | Why PostgreSQL is authoritative, why analytics can lag, and why the HTTP response does not imply ClickHouse delivery. |
| 2. Backend | Read `sentinel/api.py`, `sentinel/dimensions.py`, and migrations. Submit identical and conflicting requests. | UUID idempotency, transaction atomicity, concurrency, conflict semantics, connection pooling and exact integer paise. |
| 3. CDC and lakehouse | Read `streaming/process.py` and `streaming/lake_tables.py`. Sketch physical observations, canonical payments and Gold totals. | Kafka partition ordering, offset/checkpoint ownership, watermarks vs late financial corrections, Iceberg snapshots, and why replay avoids double counting. |
| 4. Serving and failures | Inspect `streaming/serving.py` and `tests/stream_recovery.sh`. Explain the forced ClickHouse failure and how recovery proves equality. | Why ClickHouse views use canonical rows, what persists when a batch fails, and what evidence comes from hosted S3 versus Windows filesystem Iceberg. |
| 5. Performance | Read `scripts/benchmark_stream.py`, [hosted comparison](performance.md), and Windows reports. Explain offered rate, HTTP rate, visible rate, p95, drain and paise reconciliation. | Why local 99.93 HTTP/s and 96.04 visible/s are measured operating points, why the cross-environment comparison is not causal, and why the faster hosted serving tail coexisted with a slower HTTP tail. |
| 6. ML and ownership | Explain temporal PaySim splits, imbalance metrics and the balance-equality ablation. Walk a reviewer through the private release evidence. | Offline synthetic model claims versus online rule scoring, what you personally ran, how you checked correctness, and what would still need validation before production operation. |

Practice a 90-second project overview and a five-minute incident walkthrough. In the demo, show the API health endpoint, Debezium RUNNING state, a synthetic payment in the dashboard, the stored report, and the code for retries. Explain why unknowns such as peak memory and maximum throughput remain unmeasured.
