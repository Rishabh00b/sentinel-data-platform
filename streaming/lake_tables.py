"""Maintain durable canonical payments and exact UTC five-minute totals."""
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def initialize(spark):
    spark.sql("""CREATE TABLE IF NOT EXISTS lake.sentinel.silver_payments (
        id STRING, account STRING, method STRING, amount_paise BIGINT,
        event_time TIMESTAMP, score INT, window_start TIMESTAMP)
        USING iceberg PARTITIONED BY (days(event_time))
        TBLPROPERTIES ('write.format.default'='parquet')""")
    existing = spark.table("lake.sentinel.silver_payments").columns
    missing = [name for name in ("customer_id","merchant_id","device_id") if name not in existing]
    if missing:
        columns = ", ".join(f"{name} STRING" for name in missing)
        spark.sql(f"ALTER TABLE lake.sentinel.silver_payments ADD COLUMNS ({columns})")
    spark.sql("""CREATE TABLE IF NOT EXISTS lake.sentinel.gold_payment_windows (
        window_start TIMESTAMP, method STRING, payments BIGINT,
        paise DECIMAL(38,0), alerts BIGINT)
        USING iceberg PARTITIONED BY (days(window_start))
        TBLPROPERTIES ('write.format.default'='parquet')""")

def publish(batch, phases):
    from time import perf_counter

    started = perf_counter()
    spark = batch.sparkSession
    by_id = Window.partitionBy("id").orderBy("broker_time","topic","partition","offset")
    incoming = (batch.where("invalid_reason IS NULL")
                .withColumn("position", F.row_number().over(by_id)).where("position = 1")
                .selectExpr("id","account","method","amount_paise","event_time","score",
                            "window(event_time, '5 minutes').start AS window_start",
                            "get_json_object(get_json_object(raw, '$.after.payload'), '$.merchant') AS merchant",
                            "get_json_object(get_json_object(raw, '$.after.payload'), '$.device') AS device"))
    incoming = incoming.selectExpr("*",
        "concat('C', CAST(CAST(substring(account,2) AS BIGINT) DIV 2 AS STRING)) AS customer_id",
        "CASE WHEN merchant RLIKE '^M[0-9]{1,12}$' THEN merchant END AS merchant_id",
        """CASE WHEN device RLIKE '^A[0-9]{1,12}-D[0-9]{1,3}$'
                 AND split(device,'-')[0] = account THEN device END AS device_id""").drop("merchant","device")
    incoming.createOrReplaceTempView("incoming_payments")
    spark.sql("""MERGE INTO lake.sentinel.silver_payments t USING incoming_payments s
                 ON t.id = s.id WHEN NOT MATCHED THEN INSERT *""")
    phases["iceberg_silver"] = perf_counter()-started
    started = perf_counter()
    # Resolve the immutable Silver version once. Reuse it for the affected
    # buckets and ClickHouse; it can always be rebuilt after a failed attempt.
    canonical = spark.sql("""SELECT p.*
                         FROM lake.sentinel.silver_payments p JOIN incoming_payments i ON p.id=i.id""").persist()
    try:
        bounds = canonical.agg(F.min(F.unix_micros("window_start")).alias("oldest"),
                               F.max(F.unix_micros("window_start")).alias("latest")).first()
        if bounds.oldest is not None:
            canonical.select("window_start","method").distinct().createOrReplaceTempView("touched_windows")
            # Supply literal bounds to the reader so old Silver partitions
            # outside this batch's affected windows can be pruned.
            (spark.table("lake.sentinel.silver_payments")
             .where((F.col("event_time") >= F.timestamp_micros(F.lit(bounds.oldest))) &
                    (F.col("event_time") < F.timestamp_micros(F.lit(bounds.latest+300_000_000))))
             .createOrReplaceTempView("silver_window_span"))
            spark.sql("""MERGE INTO lake.sentinel.gold_payment_windows t
                USING (
                    SELECT p.window_start, p.method, count(*) AS payments,
                           sum(CAST(p.amount_paise AS DECIMAL(38,0))) AS paise,
                           count_if(p.score >= 70) AS alerts
                    FROM silver_window_span p JOIN touched_windows k
                         ON p.window_start=k.window_start AND p.method=k.method
                    GROUP BY p.window_start,p.method
                ) s ON t.window_start=s.window_start AND t.method=s.method
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *""")
        phases["iceberg_gold"] = perf_counter()-started
        return canonical
    except BaseException:
        canonical.unpersist()
        raise
