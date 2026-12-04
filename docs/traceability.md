# Requirements traceability
| Priority | Implementation | Evidence or remaining work |
|---|---|---|
| 1 Streaming reliability | Three partitions, bounded batch processing, checkpoints, DLQ, strict validation, canonical replay and watermarked health windows | Capture CI forces failure, restarts and checks exact totals. Spark CI drives out-of-order and too-late fixtures. |
| 2 Lakehouse | Filesystem and S3 JDBC profiles, Bronze/Silver/Gold Parquet, snapshots, schema changes and compaction | The lake CI job checks storage across service restarts. The capture job runs on the filesystem profile. |
| 3 Analytical modeling | Normalized dimensions, enrichment links, migration 003 and ClickHouse-backed overview | PostgreSQL and dashboard CI plus cross-sink totals. Entity rankings read the operational relationships. |
| 4 Observability | Spark batch, Kafka offsets, DLQ, freshness, broker-to-sink latency, API health, Docker CPU and memory samples | Use the monitoring overlay and host sampler. The dashboard also shows selected API and Spark signals. |
| 5 Frontend | Six Streamlit views, entity rankings, method filter, comparison charts and optional refresh | Hosted browser job captures the overview and historical evaluation. |
| 6 Fraud intelligence | Explainable static rules, PaySim temporal baseline and feature removal, Random Forest comparison | Measured reports include precision, recall, F1, average precision and false positives. XGBoost optional. |
| 7 Performance | Live HTTP and ClickHouse benchmark, recovery timing, separate SQLite benchmark | Recorded hosted smoke sample. Sustained runs at 500/s and 1,000/s require measurement. |
| 8 Tests and CI | Local application tests, Spark runtime, data quality/recovery, object storage, browser and hygiene jobs | See CI for exact job results. A standalone large-load job remains optional. |
| 9 Deployment | Local Compose profiles, WSL2 guide, hardware measurement script | Windows target measurements remain pending. |
| 10 Portfolio | Private repository, README, requirements, data dictionary, decisions, real screenshots and history scan | CI artifact and history-scan logs. Release validation on target hardware remains open. |
| 11 Interview | 100 answers, source walkthrough, speaking scripts and debugging exercises | See docs/interview.md and docs/interview-questions.md. |
