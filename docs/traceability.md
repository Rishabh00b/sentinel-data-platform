# Requirements traceability
| Priority | Implementation | Evidence or remaining work |
|---|---|---|
| 1 Streaming reliability | Three partitions, bounded batch processing, checkpoints, DLQ, strict validation, canonical replay and watermarked health windows | Capture CI forces failure, restarts and checks exact totals. Spark CI drives out-of-order and too-late fixtures. |
| 2 Lakehouse | Filesystem and S3 JDBC profiles, Bronze/Silver/Gold Parquet, snapshots, schema changes and compaction | The lake CI job checks storage across service restarts. The capture job runs on the filesystem profile. |
| 3 Analytical modeling | Normalized dimensions, enrichment links, migration 003 and ClickHouse-backed overview | PostgreSQL and dashboard CI plus cross-sink totals. Entity rankings use ClickHouse in the analytics profile and operational relationships in the light profile. |
| 4 Observability | Spark batch, Kafka offsets, DLQ, freshness, broker-to-sink latency, API health, Docker CPU and memory samples | Use the monitoring overlay and host sampler. The dashboard also shows selected API and Spark signals. |
| 5 Frontend | Six Streamlit views, entity rankings, method filter, comparison charts and optional refresh | The tuned portfolio CI captures all six pages against live or historical fixture data. |
| 6 Fraud intelligence | Explainable static rules, PaySim temporal baseline and feature removal, Random Forest comparison | Measured reports include precision, recall, F1, average precision and false positives. XGBoost optional. |
| 7 Performance | Live HTTP and ClickHouse benchmark, recovery timing, separate SQLite benchmark | Three-minute 120/s offered runs reconcile 21,600 payments per trial. Higher sustained operating rates remain unmeasured. |
| 8 Tests and CI | Local application tests, Spark runtime, data quality/recovery, object storage, browser and hygiene jobs | See CI for exact job results. A standalone large-load job remains optional. |
| 9 Deployment | Local Compose profiles, WSL2 guide, hardware measurement script | Owner ran the Windows/WSL2 filesystem profile and supplied hardware, 15 test results and two exact benchmark reconciliations. |
| 10 Portfolio | Private repository, README, requirements, data dictionary, decisions, real screenshots and history scan | CI artifact and history-scan logs. Windows filesystem acceptance complete. Public visibility still requires owner approval. |
| 11 Interview | 100 answers, source walkthrough, speaking scripts and debugging exercises | See docs/interview.md and docs/interview-questions.md. |

## Final optimization and portfolio acceptance

| Requested milestone | Implementation and evidence location |
|---|---|
| Identify ingestion and serving bottlenecks | PostgreSQL acquisition, SQL, and commit timings; Spark Bronze/Silver/Gold and ClickHouse phase samples. See the optimization profile in PROJECT_STATE.md. |
| Preserve durability during optimization | Idempotent insert plus transactional dimensions, Iceberg replay tests and per-batch cache. The S3 recovery assertion checks exact logical amounts. |
| Compare sustained throughput, tail latency, resources, lag and totals | Three-minute hosted paired profile at equal offered rate. Trial counts, sample scope, and conclusions are recorded in the performance report. |
| Complete four analytical dimensions | Customer, account, merchant, and device rankings serve canonical ClickHouse payment rows in the analytics profile. Hosted fixture validates amounts and idempotence. |
| Polish six pages with real screenshots | Portfolio workflow renders the five operational pages and the historical model page against fixture-backed responses. |
| Refresh architecture, evidence, and limitations | README and PROJECT_STATE preserve the 11,000-payment baseline, S3 recovery and implementation history. |
| Track issues and local execution | GitHub issues record validation status. The [Windows guide](windows.md) contains copyable installation, telemetry and demonstration commands. |
| Source, dependency, and history review | The portfolio workflow scans reachable Git blobs and audits resolved Python requirements. JVM libraries and service images are outside that Python audit. |
| Prepare stable release and resume | [Release candidate](release-v1.md) records accepted evidence and three verified resume bullets. Publication requires owner approval. |

## Windows release evidence

| Criterion | Status |
|---|---|
| Local deployment, CDC and six-service data path | Accepted from owner terminal results and dashboard demonstration. Debezium connector and task RUNNING. |
| Local correctness and load | 15 application tests passed. 600/600 smoke and 18,000/18,000 sustained payments reconciled with exact amounts. |
| S3 replay and monitoring | Verified on hosted Linux. The Windows acceptance did not exercise either optional profile. |
| Local connector restart, lag and peak memory | Open or unmeasured. The resource figures describe a post-run snapshot. |
| Portfolio release and visibility | Private release authorized after acceptance. Public visibility remains separately gated. |
