# Sentinel implementation status

## Verified
- GitHub Actions [run 47169012209](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47169012209) passed the database, Spark runtime and capture jobs. Capture compared a submitted payment ID to its Debezium envelope, processed it with Spark into Iceberg and checked the ClickHouse aggregate. The warehouse used local filesystem storage on the runner.
- [Dashboard and backend check](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47169268858/job/144477812461) passed on the investigation-history commit. It validates the PostgreSQL migration, live ingestion, overview total and historical model page.
- Ten local tests passed. Coverage includes concurrent replay, changed-payload conflicts, invalid amounts, role enforcement, review history, overview totals, generator faults, metrics and restart recovery.
- Scanned all 6,362,620 historical rows. Training, threshold selection and held-out evaluation completed. Average precision fell from 0.999655 to 0.578592 when the exact balance equality feature was removed. See reports/history.json, reports/ablation.json and reports/model.json.
- A serial 500-payment HTTP test against SQLite on the executor measured 596 requests/s with p95 latency of 3.29 ms. These are isolated API measurements. See reports/benchmark.json.

## Implemented with narrower verification
- The six Streamlit views include an overview, account history, payment investigation, business analytics, API health and historical model results. Two pages have CI runtime checks.
- Dead-letter publication uses the source topic-partition-offset key. Silver and Gold SQL are session views. A full forced streaming failure/replay test, malformed-event capture, and conflict handling across sinks still need integration coverage.
- Prometheus and Grafana Compose services and data source provisioning are present. The HTTP gauge is tested. Visual acceptance and Windows load testing remain open.
- The API development profile uses SQLite. The production-style profile uses PostgreSQL and Alembic. Optional read/write credentials protect the transaction and analytics routes. The default local profile binds to loopback.
- Memory caps and an optional ML container target the user-supplied 16 GB configuration. Actual available Windows RAM, current project-drive free space, WSL2 and Docker allocation require output from scripts/hardware.ps1 on that machine.

## Open work
See GitHub issues 1–4 for hardware verification, cross-sink recovery, normalized customer/merchant/device data, S3-compatible object storage and release validation. Current lakehouse runs use filesystem storage. The dashboard overview reads committed operational data. A ClickHouse-backed dashboard, richer rules, alert workflows and distributed load benchmarks remain future work.

## Reproduce
Follow README.md for service startup. Run python -m unittest discover -s tests -v, python -m scripts.benchmark, python scripts/history.py /path/to/archive.zip and python -m scripts.evaluate_features /path/to/archive.zip. View .github/workflows/ci.yml for exact hosted Docker and Spark commands.

## Resolved integration errors
Kafka initially lacked write access to the data volume. A one-shot initializer fixes ownership. A narrowed plugin-discovery path hid the PostgreSQL connector and was removed. The first Spark streaming merge referenced a session-scoped view through the driver session; it now executes in the microbatch session.

## Streaming reliability increment
The capture job now exercises three Kafka partitions, an explicit cross-partition replay, malformed input, and restart after forcing the ClickHouse endpoint offline. It compares exact integer paise and logical counts to PostgreSQL and verifies unique offsets in Iceberg. Local application tests pass. Check the capture job for runtime evidence.

## Lakehouse increment
Added a separate local MinIO/PostgreSQL JDBC Iceberg profile, plus persistent canonical payment and five-minute aggregate tables. ClickHouse receives stored canonical records, including on replay. Older arrivals update the affected financial buckets. Targeted CI validates exact totals in all three tables, S3 Parquet files, schema evolution, snapshot reads, compaction and retention across a service restart. Confirm results in GitHub Actions.

ClickHouse now supplies the API overview whenever the analytics overlay is used. Twelve local application tests passed. Added Spark progress metrics and Grafana provisioning, plus a separate watermarked transport window query. Runtime checks remain pending for the telemetry overlay and window query. The full archive comparison measured Random Forest average precision at 0.876094 without balance equality and logistic regression at 0.578592. XGBoost remains optional and has not been measured here.

The filesystem profile passed the complete recovery scenario in [CI run 47250268537](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47250268537). The original MinIO image could not be pulled from either registry on hosted CI. The object store overlay now uses SeaweedFS 4.52 with the same S3FileIO and JDBC catalog integration. Added normalized synthetic entities, PostgreSQL migration 003, fourteen local tests, and a repeatable live-pipeline benchmark. Check hosted runs before citing new storage or throughput figures.

Dashboard now supports method filters, optional refresh, live entity counts, operational metrics and an offline comparison chart. Hosted browser checks produce screenshot artifacts. Added a Windows/WSL2 guide, data dictionary and 100 project interview questions with answers.

The SeaweedFS-backed lake job passed in [CI run 47251209149](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47251209149). It persisted Parquet and Iceberg metadata across a service restart, verified schema evolution and time travel, and compacted two small files without changing the total. Added a snapshot-expiration assertion and dedicated Spark late-arrival fixture for the next run. The same history scan job inspected 153 reachable Git blobs with zero pattern findings.

The benchmark in run 47251209149 reconciled all 100 submitted IDs and 9,321,946 paise. Offered API load was 100/s, achieved HTTP submission was 83.22/s, and cold-start visibility was 3.39/s with p95 29.37 s. The job then failed because it read the telemetry file before Spark flushed progress. CI now waits for both telemetry files. See reports/stream-benchmark-ci.json. Verified Streamlit screenshots were uploaded by run 47251764184.

CPU XGBoost 3.0.2 completed on the same PaySim holdout and is now in reports/model_comparison.json alongside Logistic Regression and Random Forest. Without balance equality, XGBoost reached average precision 0.951953, recall 0.77753 and 117 false positives at its validation-selected threshold. The historical performance remains isolated from live scoring.

The wait exposed a separate Spark 3.5 listener error. Progress JSON reports trigger duration under durationMs.triggerExecution. The exporter now uses that field and has a fixture for duration and two-partition lag. Kafka-to-sink reconciliation was successful before the metrics-export failure.

The first observability job showed that Docker had created the host bind directory as root. CI and setup instructions now create the directory from the host shell before Compose startup. The read-only API bind prevents service writes to host metrics files.
