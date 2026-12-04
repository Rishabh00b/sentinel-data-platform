CREATE TABLE IF NOT EXISTS sentinel.payments (
    id UUID, account String, method LowCardinality(String), amount_paise UInt64,
    event_time DateTime64(3, 'UTC'), score UInt8,
    customer_id Nullable(String), merchant_id Nullable(String), device_id Nullable(String)
) ENGINE = ReplacingMergeTree ORDER BY id;

CREATE VIEW IF NOT EXISTS sentinel.payment_overview AS
SELECT method, count() AS payments, sum(amount_paise) AS paise, countIf(score >= 70) AS alerts
FROM sentinel.payments FINAL GROUP BY method;
