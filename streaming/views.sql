CREATE OR REPLACE TEMP VIEW silver_payments AS
WITH observations AS (
  SELECT *, row_number() OVER (
    PARTITION BY id ORDER BY broker_time, topic, partition, offset
  ) AS position
  FROM lake.sentinel.capture WHERE invalid_reason IS NULL
),
variants AS (
  SELECT id, count(DISTINCT struct(account,method,amount_paise,event_time)) AS payload_variants
  FROM observations GROUP BY id
)
SELECT o.id, o.account, o.method, o.amount_paise, o.event_time, o.score, v.payload_variants
FROM observations o JOIN variants v ON o.id=v.id WHERE o.position=1;

CREATE OR REPLACE TEMP VIEW gold_payment_volume AS
SELECT to_date(event_time) AS event_day, method, count(*) AS payments,
       sum(amount_paise) AS volume_paise, count_if(score >= 70) AS alerts
FROM silver_payments WHERE payload_variants=1 GROUP BY to_date(event_time), method;
