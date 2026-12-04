"""Read aggregated payments from the configured ClickHouse serving store."""
import os

import httpx

def payment_overview():
    with httpx.Client(timeout=5, trust_env=False) as client:
        response = client.post(
            os.environ["SENTINEL_ANALYTICS_URL"],
            auth=("sentinel", os.environ["CLICKHOUSE_PASSWORD"]),
            content="SELECT method,payments,paise,alerts FROM sentinel.payment_overview ORDER BY method FORMAT JSON",
        )
        response.raise_for_status()
    return [
        {"method": row["method"], "payments": int(row["payments"]),
         "paise": int(row["paise"]), "alerts": int(row["alerts"])}
        for row in response.json()["data"]
    ]
