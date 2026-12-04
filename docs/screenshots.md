# Sentinel dashboard screenshots

These six browser captures use the FastAPI development profile with SQLite, populated by the Sentinel simulator with customer, merchant and device associations. Engineering health demonstrates the optional Spark telemetry empty state. The Windows acceptance run recorded 18,620 committed payments across the demonstration and both benchmarks. [Earlier ClickHouse and Spark captures](https://github.com/Rishabh00b/sentinel-data-platform/actions/runs/47260097197/artifacts/15805969034).

| Page | What the screenshot shows |
|---|---|
| [Payment overview](screenshots/01-overview.png) | Payment counts, INR totals, rule alerts and payment method filters |
| [Account activity](screenshots/02-account.png) | Transactions from a seeded account, with event time and rule score |
| [Investigate payment](screenshots/03-investigation.png) | A real fixture payment, amount and review history |
| [Business analytics](screenshots/04-business.png) | Merchant ranking and selectors for all four analytical entities |
| [Engineering health](screenshots/05-health.png) | Live ledger count and setup guidance for optional Spark samples |
| [Historical model](screenshots/06-model.png) | Held-out model metrics and feature ablation comparison |

![Sentinel payment overview](screenshots/01-overview.png)
