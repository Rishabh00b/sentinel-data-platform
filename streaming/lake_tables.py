"""Maintain durable canonical payments and exact UTC five-minute totals."""
from pyspark.sql import functions as F
from pyspark.sql.window import Window

def initialize(spark):
    spark.sql("""CREATE TABLE IF NOT EXISTS lake.sentinel.silver_payments (
        id STRING, account STRING, method STRING, amount_paise BIGINT,
        event_time TIMESTAMP, score INT, window_start TIMESTAMP)
        USING iceberg PARTITIONED BY (days(event_time))
        TBLPROPERTIES ('write.format.default'='parquet')""")
    spark.sql("""CREATE TABLE IF NOT EXISTS lake.sentinel.gold_payment_windows (
        window_start TIMESTAMP, method STRING, payments BIGINT,
        paise DECIMAL(38,0), alerts BIGINT)
        USING iceberg PARTITIONED BY (days(window_start))
        TBLPROPERTIES ('write.format.default'='parquet')""")

def publish(batch):
    spark = batch.sparkSession
    by_id = Window.partitionBy("id").orderBy("broker_time","topic","partition","offset")
    incoming = (batch.where("invalid_reason IS NULL")
                .withColumn("position", F.row_number().over(by_id)).where("position = 1")
                .selectExpr("id","account","method","amount_paise","event_time","score",
                            "window(event_time, '5 minutes').start AS window_start"))
    incoming.createOrReplaceTempView("incoming_payments")
    spark.sql("""MERGE INTO lake.sentinel.silver_payments t USING incoming_payments s
                 ON t.id = s.id WHEN NOT MATCHED THEN INSERT *""")
    # Use stored canonical keys even when the replayed payload differs.
    spark.sql("""MERGE INTO lake.sentinel.gold_payment_windows t
        USING (
            WITH touched AS (
                SELECT DISTINCT p.window_start, p.method
                FROM lake.sentinel.silver_payments p JOIN incoming_payments i ON p.id=i.id
            )
            SELECT p.window_start, p.method, count(*) AS payments,
                   sum(CAST(p.amount_paise AS DECIMAL(38,0))) AS paise,
                   count_if(p.score >= 70) AS alerts
            FROM lake.sentinel.silver_payments p JOIN touched k
                 ON p.window_start=k.window_start AND p.method=k.method
            GROUP BY p.window_start,p.method
        ) s ON t.window_start=s.window_start AND t.method=s.method
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")
    return spark.sql("""SELECT p.id,p.account,p.method,p.amount_paise,
                                CAST(p.event_time AS STRING) AS event_time,p.score
                         FROM lake.sentinel.silver_payments p JOIN incoming_payments i ON p.id=i.id""")
