# Sentinel implementation status

## Verified
- Fourteen local tests pass. They cover validation, request conflicts, concurrent replay, permissions, reviews, entity links, serving errors, overview/metrics and abrupt API restart.
- [Streaming recovery CI](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47250268537) verified three Kafka partitions, a cross-partition duplicate, a malformed event, ClickHouse interruption, checkpoint restart and a full replay. The canonical payment count and exact paise total reconciled in Iceberg and ClickHouse.
- [Spark and lakehouse CI](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47252097545) passed a watermarked late-arrival fixture and S3-backed restart, Parquet persistence, schema evolution, time travel, compaction and snapshot expiration. The capture job in that run subsequently exposed a telemetry JSON error.
- [Browser screenshots](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47251764184/artifacts/15803510587) show the live overview and historical model dashboard rendered by Streamlit with real inputs.
- The full historical PaySim scan covered 6,362,620 rows. Logistic Regression, Random Forest and CPU XGBoost used the same temporal holdout. Removing balance equality produced average precision of 0.578592, 0.876094 and 0.951953 respectively. See reports/model_comparison.json.
- A hosted cold-start run reconciled all 100 payments and 9,321,946 paise with an offered load of 100 requests/s. Actual API throughput was 83.22/s. Effective full-path visibility averaged 3.39/s with p95 29.37 s. A separate restart run recovered the interrupted batch in 27 seconds, including the new Spark process startup. The SQLite benchmark is separate.
- The reachable-blob scanner reported zero findings on hosted CI. Its patterns cover common secret formats and restricted dataset filenames or headers. Release review still needs human inspection.

## Operational details
- PostgreSQL is the payment authority. ClickHouse serves the overview in the analytics profile. Entity rankings use operational relationships.
- Full replay uses separate checkpoints and stable sink keys. Logical aggregate idempotence is verified. Dead-letter records may repeat with the same source-position key.
- The financial Gold table accepts late corrections. The separate health stream uses a 15-minute watermark and counts broker observations.
- Local object storage uses SeaweedFS with Iceberg S3FileIO and PostgreSQL JDBC catalog metadata. Filesystem-backed capture and S3 storage behavior have separate CI jobs.
- The dashboard exposes six views. Grafana gets live Prometheus metrics through the monitoring overlay. CPU and memory come from the optional host-side Docker sampler.
- The Spark exporter uses the Spark 3.5 durationMs.triggerExecution field. The host creates the read-only API metrics mount before Docker starts.

## Release work still open
- Verify Windows CPU, free RAM, disk and Docker memory allocation on the target machine using scripts/hardware.ps1. Resource limits follow the supplied configuration pending measurements.
- Run a warm sustained throughput ramp and find the effective rate before citing 500 or 1,000 transactions/s. The recorded cold-start test does not establish sustained capacity.
- Run full cross-sink failure and replay with the S3-backed catalog. The S3 probe and filesystem capture have separate evidence.
- Test upgrading a populated PostgreSQL database, expand analytical entity dimensions, and complete the local release demonstration. Track these items in GitHub issues 1–4.
- Keep the repository private during validation. Publication requires owner approval.

See README.md, docs/traceability.md, docs/windows.md and docs/interview-questions.md for setup, traceability and 100 interview exercises.
