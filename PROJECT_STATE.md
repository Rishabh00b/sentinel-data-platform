# Sentinel implementation status

## Verified
- [CI run 47254072248](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47254072248) passed all six jobs on implementation commit `214fec3`: capture, Spark, lakehouse, application verification, observability and repository hygiene.
- Fourteen local tests pass. They cover validation, request conflicts, concurrent replay, permissions, reviews, entity links, serving errors, overview/metrics and abrupt API restart.
- [Streaming recovery CI](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47250268537) verified three Kafka partitions, a cross-partition duplicate, a malformed event, ClickHouse interruption, checkpoint restart and a full replay. The canonical payment count and exact paise total reconciled in Iceberg and ClickHouse.
- [Spark and lakehouse CI](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47252097545) passed a watermarked late-arrival fixture and S3-backed restart, Parquet persistence, schema evolution, time travel, compaction and snapshot expiration. The capture job in that run subsequently exposed a telemetry JSON error.
- [Browser screenshots](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47254072248/artifacts/15801938220) show the live overview and historical model dashboard rendered by Streamlit with real inputs.
- The full historical PaySim scan covered 6,362,620 rows. Logistic Regression, Random Forest and CPU XGBoost used the same temporal holdout. Removing balance equality produced average precision of 0.578592, 0.876094 and 0.951953 respectively. See reports/model_comparison.json.
- [Hosted capture and benchmark](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47254072248/job/144776812195) reconciled all 100 unique payments and 15,952,677 paise. At 100 offered requests/s, measured HTTP throughput was 100.33/s, cold-start visibility averaged 4.34/s and p95 visibility was 22.96 s. Spark measured 7.03 committed observations/s for its batch. Restart took 21 s, including driver startup. These are finite hosted samples. See reports/stream-benchmark-ci.json.
- [Prometheus and Grafana CI](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47254072248/job/144776812640) passed payment and resource scraping and dashboard provisioning.
- The [reachable-blob scanner](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47254072248/job/144776812843) scanned 209 blobs with zero findings. It covers common secret formats and restricted dataset filenames or headers. Release review still needs human inspection.

## Operational details
- PostgreSQL is the payment authority. ClickHouse serves the overview in the analytics profile. Entity rankings use operational relationships.
- Full replay uses separate checkpoints and stable sink keys. Logical aggregate idempotence is verified. Dead-letter records may repeat with the same source-position key.
- The financial Gold table accepts late corrections. The separate health stream uses a 15-minute watermark and counts broker observations.
- Local object storage uses SeaweedFS with Iceberg S3FileIO and PostgreSQL JDBC catalog metadata. Filesystem-backed capture runs in application CI. The targeted release workflow verifies the complete S3 replay.
- The dashboard exposes six views. Grafana gets live Prometheus metrics through the monitoring overlay. CPU and memory come from the optional host-side Docker sampler.
- The Spark exporter uses durationMs.triggerExecution. Spark scan counts include callback rereads. The throughput panel uses committed observations divided by microbatch processing time. The host creates the read-only API metrics mount before Docker starts.

## Targeted release validation
- [Populated migration job](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47257319588) upgraded revision 002 to 003. It preserved 1,368 paise and a linked review, and backfilled three payment relationships across accounts A10, A11, and A14.
- [S3 recovery and warm-load run](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47257103958) passed the forced ClickHouse failure, checkpoint restart, and full replay against the S3-compatible Iceberg catalog. Restart took 35 s, including Spark startup.
- The three warm trials at 100, 500, and 1,000 offered requests/s achieved 98.34, 86.99, and 100.18 HTTP submissions/s and 37.88, 72.25, and 78.21 visible payments/s. All 11,000 payments and 3,380,190,575 paise reconciled. The separate 25-payment warm-up also reconciled. See reports/release-validation-ci.json and the [raw measurement artifact](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47257103958/artifacts/15804197577).
- [Targeted workflow guide](docs/release-validation.md) describes how to reproduce the jobs in disposable Compose environments.

## Release work still open
- Verify Windows CPU, free RAM, disk and Docker memory allocation on the target machine using scripts/hardware.ps1. Resource limits follow the supplied configuration pending measurements.
- The 180-second hosted trials validate operation around 120 offered payments/s. Higher sustained rates and a matched-hardware tail-latency investigation remain open.
- Complete the local release demonstration and characterize the higher API tail. Track target Windows and performance work in GitHub issues 1, 2 and 4.
- Keep the repository private during validation. Publication requires owner approval.

See README.md, docs/traceability.md, docs/windows.md and docs/interview-questions.md for setup, traceability and 100 interview exercises.

## Final optimization candidate

- [Baseline and first candidate](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47259328636) and [tuned hosted profile](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47260519173) offered 120 submissions/s for 180 seconds each. Every trial reconciled 21,600 IDs and their paise amounts. The tuned run measured 119.93 HTTP payments/s, 114.87 analytically visible payments/s and 17.72 s visibility p95, versus the baseline's 120.00, 112.70 and 19.91 s. HTTP p95 rose from 215.62 to 322.66 ms. Runner variability and the higher API tail remain release notes. The earlier 3-second trigger candidate regressed and was superseded.
- The optimized ingress returns a newly inserted payment directly and writes related PostgreSQL records in one statement in the same transaction. Timings separate acquisition, SQL and commit. Spark reuses bounded decoded and canonical data, limits Gold source reads to affected event time ranges and keeps durable Iceberg checkpoints and replay keys intact.
- [Tuned portfolio CI](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47260519073) passed the 15 application tests, forced S3-backed serving outage/recovery and replay, four ClickHouse entity assertions, and six live Streamlit captures. The forced restart took 29 seconds including driver startup. Legacy payments derive customers from account; legacy merchant and device fields may be absent.
- The same hosted revision audited resolved Python requirements after upgrading Streamlit and Pillow, with no known vulnerabilities reported. The reachable-history check scanned 256 blobs with zero pattern findings. The scan covers common token and key formats and restricted dataset extensions or headers. The Python audit does not cover Maven packages or container images.
- [Performance details](docs/performance.md), [six captured pages](docs/screenshots.md), [copyable Windows commands](docs/windows.md), and [v1.0.0 candidate notes and resume bullets](docs/release-v1.md) are included. A release tag remains pending the Windows target run and release review.
