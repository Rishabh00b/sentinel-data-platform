# Requirements traceability
| Priority | Implementation | Evidence or remaining validation |
|---|---|---|
| 1 Streaming reliability | Kafka, CDC, Spark, checkpoints, dead letters, forced failure and replay | Capture CI verifies both sinks and exact totals. Stateful windows and checkpoint migration remain open. |
| 2 Lakehouse | Iceberg raw table, Silver/Gold session views | Filesystem verified in CI. Object storage and maintenance remain open. |
| 3 Analytical modeling | ClickHouse payments and FINAL aggregate view | ClickHouse dashboard serving and entity dimensions remain open. |
| 4 Observability | API gauge and Prometheus/Grafana overlays | Streaming metrics and dashboards remain open. |
| 5 Frontend | Six Streamlit views | Overview and historical pages pass CI. Visual polish pending. |
| 6 Fraud intelligence | Versioned rule and historical logistic baseline | Temporal metrics and ablation in reports. Alternative models pending. |
| 7 Performance | Isolated HTTP benchmark | End-to-end measurements pending. |
| 8 Tests and CI | Application, Spark and capture jobs | See GitHub Actions for execution evidence. |
| 9 Deployment | Compose overlays and Windows hardware check | Host measurements and complete WSL2 run pending. |
| 10 Portfolio | README, architecture, validation, changelog | Screenshots and history-wide release scan pending. |
| 11 Interview | Initial walkthrough and verified résumé bullets | Expanded project guide pending. |

The lakehouse increment adds durable Silver and Gold tables and a local S3/JDBC profile. The lake job verifies behavior across service restarts. The capture job checks logical payment and money totals in all sinks. Watermarked operational windows remain separate work from the exact financial aggregates.
