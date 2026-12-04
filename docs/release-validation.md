# Targeted release validation

Start **Sentinel release validation** from GitHub Actions to run the S3 recovery/load and populated migration checks independently of the application CI workflow. The validation jobs use fresh, disposable Compose stacks on separate hosted runners. The repository's normal CI continues to run on standard branches.

## S3 recovery and load

The workflow starts PostgreSQL, Debezium, Kafka, ClickHouse, and the S3-compatible SeaweedFS and JDBC catalog services. It uses the existing streaming recovery assertions with `ICEBERG_WAREHOUSE=s3://sentinel/release-validation`. The check covers a cross-partition duplicate, a malformed event, a forced serving connection failure, checkpoint resume, and replay from the earliest offsets. Iceberg and ClickHouse must preserve the expected logical payment and exact paise amount.

After checkpoint recovery, a small warm-up must be visible in ClickHouse. The next three trials offer 100, 500, and 1,000 submissions per second with 32 concurrent requests. The trial count is capped at 5,000. The JSON files record actual HTTP throughput, effective visibility throughput, latency quantiles, reconciled IDs, and exact amounts. Offered rate describes the workload schedule. These windows are short, with at most ten seconds of scheduled submissions per trial. They do not establish sustained capacity. The artifact also contains a post-run container sample.

## Populated database upgrade

The migration job applies revision 002 on a fresh database, inserts synthetic transactions and a linked review, and upgrades to head. It checks the exact monetary total, the legacy review, and expected backfilled entity relationships.

## Verified measurements

See [the hosted S3 release results](../reports/release-validation-ci.json) and [the archived raw measurements](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47257103958/artifacts/15804197577). HTTP and per-payment visibility timers begin at the actual submission, after a concurrency slot becomes available. Overall visibility throughput includes the time needed to submit and drain the workload.
