# Implementation status
Verified locally with Python 3.12.16: historical ZIP scan, logistic regression fit, validation threshold selection, temporal evaluation, SQLite API tests. Four tests cover concurrent duplicate submission, payload conflict, rejected amount and scoring at the rule boundary.

The first API increment implements transaction submission, lookup, account history, application health and rule evidence. PostgreSQL adapter, migration, Docker Compose and CI are included. Docker is unavailable on the development executor. PostgreSQL dependency installation here timed out. CI is the next verification environment. Hardware values from the brief are self-reported and direct Windows measurements are pending.

Remaining backend work: normalized customer, device and merchant tables, investigations and audit history, authentication and roles. Remaining infrastructure: CDC deployment, Kafka topics, Spark processing, Iceberg and ClickHouse sinks, dashboard, metrics, recovery and load measurements. Later work includes additional models, interview material and verified release claims. See docs/architecture.md.

CDC increment: added a bounded single-broker KRaft Compose overlay and a repeatable Debezium registration command. Requires a live Docker smoke test. Spark and downstream sinks remain pending. Verified the lightweight simulator through a live HTTP server: two identical batches of ten left ten persisted rows. Fixed loopback traffic handling in environments with HTTP proxies.

GitHub Actions run 47166475543 passed the PostgreSQL build, Alembic upgrade, live simulator and persisted row-count check. CDC verification runs as a separate integration job.

Added streaming/process.py and docs/spark.md for a bounded Spark-to-Iceberg capture job. Syntax checked; Spark/Iceberg runtime, canonical Silver deduplication, DLQ publication and ClickHouse serving remain unverified or pending.
Added a Streamlit payment overview and an API aggregation test. Five local tests pass. Dashboard visual verification is pending.

GitHub Actions job 144470215855 successfully loaded the Kafka Spark source and ran two Iceberg merges on a hosted runner. ClickHouse analytical sink and deduplicated aggregate view implemented; cross-sink recovery still needs a live test.

Added a Prometheus-compatible database gauge and optional Prometheus/Grafana overlay. Six API tests pass locally. The first CDC job timed out while waiting for Kafka Connect REST startup. Diagnostic logging added in CI.
