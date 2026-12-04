# Sentinel v1.0.0 release candidate

## Release contents

- Synthetic INR payment ingestion with CDC, Kafka and Spark.
- Replay-safe Iceberg Bronze, Silver and Gold and ClickHouse serving.
- Compact local, filesystem Compose, and S3-compatible Compose profiles.
- Streamlit analyst workspace, Prometheus metrics, Grafana and historical PaySim evaluation.
- Hosted CI, targeted recovery and performance inputs, and a Windows demonstration procedure.

## Acceptance

Use the status and exact run links in [PROJECT_STATE.md](../PROJECT_STATE.md). Publish a private v1.0.0 tag and release only after the candidate passes its affected correctness tests, dependency review and the target Windows/WSL2 demonstration. Confirm that the performance report records exact reconciliation and does not conflate offered load, HTTP throughput and analytical visibility. Keep public visibility gated on owner approval.

## Resume bullets

- Built Sentinel, a payment intelligence platform using FastAPI, PostgreSQL CDC, Kafka, Spark, Iceberg and ClickHouse, with an S3-compatible lakehouse and Prometheus/Grafana telemetry.
- Reconciled all 21,600 synthetic payments in a three-minute hosted S3 workload and reduced observed p95 analytical visibility from 19.91 s to 17.72 s while preserving checkpoint and Kafka replay guarantees.
- Profiled 6.36 million PaySim transactions and compared Logistic Regression, Random Forest and XGBoost on a temporal holdout, measuring the impact of a dominant synthetic feature.
