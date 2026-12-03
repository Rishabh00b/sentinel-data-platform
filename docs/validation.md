# Validation ledger
| Check | Evidence | Scope |
|---|---|---|
| Nine automated local tests | python -m unittest discover -s tests -v | Unit, API, concurrency, abrupt process restart, simulator faults |
| PostgreSQL + Kafka CDC | https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47168092530 | Container startup, migration, Debezium registration, submitted ID compared to Kafka envelope |
| Spark runtime | https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47167140579/job/144470215855 | Kafka source loading, Iceberg table creation, duplicate merge |
| Historical baseline | reports/history.json | Full ZIP scan and held-out predictions |
| Feature sensitivity | reports/ablation.json | Same split after removing exact opening-balance equality |
| Local HTTP benchmark | reports/benchmark.json | Serial client on this executor with SQLite |

To reproduce the local tests, close any application using a fixed port configured by the caller. The restart test allocates a temporary port and database. The hosted integration uses an ephemeral Compose project.

For the Windows host, run scripts/hardware.ps1 in PowerShell from the project drive. Compare Docker-allocated memory and currently free system memory before enabling analytics or monitoring overlays. Perf counters and local disk characteristics can differ from the hosted Linux runner.
