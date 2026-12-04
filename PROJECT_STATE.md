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
- Optional Windows connector restart from saved offsets and replication lag remain unverified. Track in issue 1.
- Higher sustained rates and matched-hardware investigation of the API tail remain open in issue 2.
- Optional Windows monitoring and Grafana validation remain open in issue 4. The Windows filesystem acceptance is complete.
- The repository remains private. Public visibility requires separate owner approval.

See README.md, docs/traceability.md, docs/windows.md and docs/interview-questions.md for setup, traceability and 100 interview exercises.

## Final optimization candidate

- [Baseline and first candidate](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47259328636) and [tuned hosted profile](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47260519173) offered 120 submissions/s for 180 seconds each. Every trial reconciled 21,600 IDs and their paise amounts. The tuned run measured 119.93 HTTP payments/s, 114.87 analytically visible payments/s and 17.72 s visibility p95, versus the baseline's 120.00, 112.70 and 19.91 s. HTTP p95 rose from 215.62 to 322.66 ms. Runner variability and the higher API tail remain release notes. The earlier 3-second trigger candidate regressed and was superseded.
- The optimized ingress returns a newly inserted payment directly and writes related PostgreSQL records in one statement in the same transaction. Timings separate acquisition, SQL and commit. Spark reuses bounded decoded and canonical data, limits Gold source reads to affected event time ranges and keeps durable Iceberg checkpoints and replay keys intact.
- [Tuned portfolio CI](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47260519073) passed the 15 application tests, forced S3-backed serving outage/recovery and replay, four ClickHouse entity assertions, and six live Streamlit captures. The forced restart took 29 seconds including driver startup. Legacy payments derive customers from account; legacy merchant and device fields may be absent.
- The same hosted revision audited resolved Python requirements after upgrading Streamlit and Pillow, with no known vulnerabilities reported. The reachable-history check scanned 256 blobs with zero pattern findings. The scan covers common token and key formats and restricted dataset extensions or headers. The Python audit does not cover Maven packages or container images.
- [Performance details](docs/performance.md), [six captured pages](docs/screenshots.md), [copyable Windows commands](docs/windows.md), and [v1.0.0 candidate notes and resume bullets](docs/release-v1.md) are included. The Windows target run is recorded below.

## Windows acceptance for v1.0.0

- The owner tested application commit `f410bda` on Windows 11 and Ubuntu WSL2 with filesystem-backed Iceberg, with 15 application tests passing. The hosted run remains the evidence for S3 replay and observability.
- The local sustained run reconciled 18,000 synthetic payments and 5,718,021,949 paise at 99.93 HTTP payments/s and 96.04 visible payments/s. The smoke reconciled 600 payments. The supplied screenshot corroborates the combined count of 18,620 and total of ₹58,651,261.99.
- [Local environment](reports/windows-environment.json), [smoke JSON](reports/windows-smoke.json), and [sustained JSON](reports/windows-profile.json) transcribe owner-supplied terminal results. The independently run release workspace suite also passed 15 application tests.
- [v1.0.0 acceptance and notes](docs/release-v1.md). Documentation and report changes after `f410bda` do not alter the tested application.

## Private release verification

- [Sentinel v1.0.0](https://github.com/Rishabh00b/sentinel-data-platform/releases/tag/v1.0.0) is published in this private repository at `698bcbe`. The tag preserves the application tested on `f410bda`.
- The [release scan](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47334398626) found zero covered secret or restricted-data matches across 284 reachable blobs. One distinct author address is outside GitHub's noreply format. Review it for public exposure before approving any visibility change. No history has been rewritten.
- The Windows report on `main` labels 4.0 GiB as available WSL memory and 3.6 GiB as used. The original tagged documentation mislabels the first value as total. This is a documentation correction to a post-run snapshot, with no change to the benchmark or tested code.

Dashboard acceptance on the post-v1.0.0 main branch used 240 simulator payments in the SQLite development profile. All six browser views, account-to-payment navigation, integer ledger count, optional telemetry guidance, and grouped historical chart encoding passed. See docs/screenshots.md. The owner-executed Windows ledger count remains 18,620.
