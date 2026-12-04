"""Inspect real Iceberg data after a stream failure, restart or replay."""
import json
import sys
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("SentinelReconciliation").getOrCreate()
rows = spark.sql("""
    SELECT count(*) AS raw_count,
           count(DISTINCT struct(topic,partition,offset)) AS unique_offsets,
           count(DISTINCT partition) AS partitions,
           count_if(invalid_reason IS NOT NULL) AS invalid_count,
           count(DISTINCT CASE WHEN invalid_reason IS NULL THEN id END) AS payments,
           sum(CASE WHEN invalid_reason IS NULL THEN amount_paise END) AS paise
    FROM lake.sentinel.capture
""").first().asDict()
# Group accepted records by payment ID for logical reconciliation. All physical
# observations of each accepted immutable payment must agree on its amount.
logical = spark.sql("""
    SELECT count(*) AS payments, sum(min_amount) AS paise,
           count_if(min_amount <> max_amount) AS conflicts
    FROM (
      SELECT id, min(amount_paise) AS min_amount, max(amount_paise) AS max_amount
      FROM lake.sentinel.capture WHERE invalid_reason IS NULL GROUP BY id
    )
""").first().asDict()
print(json.dumps({"raw": rows, "logical": logical}))
assert rows["raw_count"] == rows["unique_offsets"] == 3, rows
assert rows["partitions"] >= 2 and rows["invalid_count"] == 1, rows
assert logical == {"payments": 1, "paise": int(sys.argv[1]), "conflicts": 0}, logical
expected = int(sys.argv[1])
assert spark.sql("SELECT count(*), sum(amount_paise) FROM lake.sentinel.silver_payments").first() == (1, expected)
assert spark.sql("SELECT sum(payments), sum(paise) FROM lake.sentinel.gold_payment_windows").first() == (1, expected)
spark.stop()
