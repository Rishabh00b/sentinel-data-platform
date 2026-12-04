# Sentinel v1.0.0 acceptance

## Evidence

- [Hosted correctness, S3 replay, portfolio and scoped dependency audit](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47260519073) passed. The Python audit and history scan are scoped to the listed dependencies and covered patterns.
- [Owner-executed Windows filesystem acceptance](../reports/windows-environment.json) covers 15 passing tests, running CDC/streaming/serving services, and the Streamlit demonstration on implementation commit `f410bda`. The documentation changes after that commit leave the application unchanged.
- [Local smoke](../reports/windows-smoke.json), [local sustained run](../reports/windows-profile.json), and [hosted comparison](performance.md) preserve exact counts, paise totals, observed rates, and constraints.

The release is suitable as a private portfolio baseline. Optional Windows S3 and monitoring, local connector restart from saved offsets, peak memory, production workload behavior, and maximum throughput are outside the accepted scope. Public visibility requires explicit owner approval.

## Resume bullets

- **Data engineering:** Built a PostgreSQL CDC → Kafka → Spark → Iceberg → ClickHouse pipeline and reconciled **18,000/18,000 synthetic payments** in a 180-second Windows/WSL2 filesystem run.
- **Backend engineering:** Implemented transactional ingestion and UUID-safe retries in FastAPI and PostgreSQL. Measured **99.93 HTTP payments/s**, and verified hosted S3-backed recovery after a forced serving failure.
- **Software engineering:** Verified **15 application tests** and **six Streamlit views** with CI evidence, plus a tuned hosted comparison that reconciled **21,600 synthetic payments** and lowered observed p95 serving visibility from **19.91 s to 17.72 s**.

[Interview roadmap](interview-roadmap.md) · [Publicity and reproducibility notes](windows.md)
