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

Seven local tests pass, including recovery after forcibly stopping the API and restarting against its existing database. A 500-request serial loopback benchmark on the execution host produced 596 requests/s and p95 3.29 ms. It measures only the SQLite HTTP path. See reports/benchmark.json and run python -m scripts.benchmark to repeat.

Kafka failed to format the mounted data volume due to AccessDeniedException. Added a one-shot volume ownership initializer. Historical sensitivity check: removing exact equality between amount and opening source balance reduced held-out average precision from 0.999655 to 0.578592. Reproduce with python -m scripts.evaluate_features /path/to/archive.zip.

Simulator supports configurable duplicates, invalid amounts, event-time delays, burst size and unpaced JSONL. Eight local tests pass. Limited Connect discovery to the PostgreSQL connector and expanded its CI startup window after observing repeated scans of unused connector plugins.

CDC recovery fix verified: run 47168092530 passed all jobs including event-ID matching in Kafka. Runtime evidence is consolidated in docs/validation.md. SQL session views added for canonical transactions and daily volume with conflict exclusion.

Read/write API key authorization is implemented for payment and analytics routes. Nine tests pass locally. The Streamlit dashboard now has six views including account lookup, investigation by UUID and the measured historical model comparison. Visual acceptance remains pending.

The first cross-sink CI run found a temporary view session mismatch. The merge now uses batch.sparkSession, which owns incoming_capture. Removed a connector search-path override after the running worker could not find PostgresConnector. The original discovery configuration had passed the CDC job.

Added append-only payment review history with a foreign key, migration 002, duplicate protection and read/write role checks. Ten local tests pass. The optional ML Compose profile limits the historical run to two CPUs and 2 GiB RAM. The native Python training run was verified.
