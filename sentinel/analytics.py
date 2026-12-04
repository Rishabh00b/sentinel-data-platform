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

DIMENSIONS = {
    "customer": "a.customer_id",
    "account": "p.account_id",
    "merchant": "p.merchant_id",
    "device": "p.device_id",
}

def entity_overview(group, limit):
    dimension = {"customer":"coalesce(customer_id, concat('C',toString(intDiv(toUInt64(substring(account,2)),2))))","account":"account",
                 "merchant":"merchant_id","device":"device_id"}[group]
    with httpx.Client(timeout=5,trust_env=False) as client:
        response = client.post(
            os.environ["SENTINEL_ANALYTICS_URL"],
            auth=("sentinel",os.environ["CLICKHOUSE_PASSWORD"]),
            params={"param_result_limit":int(limit)},
            content=f"""SELECT {dimension} AS entity, count() AS payments,
                                sum(amount_paise) AS paise, countIf(score >= 70) AS alerts
                        FROM sentinel.payments FINAL WHERE {dimension} IS NOT NULL
                        GROUP BY entity ORDER BY payments DESC, entity
                        LIMIT {{result_limit:UInt32}} FORMAT JSON""")
        response.raise_for_status()
    return [{"entity": row["entity"], **{key:int(row[key]) for key in ("payments","paise","alerts")}}
            for row in response.json()["data"]]
