"""Watermarked event-time monitoring, isolated from financial aggregates."""
import os
from pyspark.sql import SparkSession, functions as F

from process import read_capture

def run():
    spark = SparkSession.builder.appName("SentinelEventTimeHealth").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone","UTC")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.sentinel")
    spark.sql("""CREATE TABLE IF NOT EXISTS lake.sentinel.event_health (
        window_start TIMESTAMP, window_end TIMESTAMP, method STRING,
        valid_envelopes BIGINT)
        USING iceberg PARTITIONED BY (days(window_start))""")
    # Protect the watermark from an input timestamp far ahead of its broker time.
    timely = read_capture(spark).where(
        "invalid_reason IS NULL AND event_time <= broker_time + INTERVAL 5 MINUTES")
    counts = (timely.withWatermark("event_time","15 minutes")
              .groupBy(F.window("event_time","5 minutes"),"method")
              .count().selectExpr("window.start AS window_start","window.end AS window_end",
                                  "method","count AS valid_envelopes"))

    def save(batch, batch_id):
        batch.createOrReplaceTempView("finalized_health_windows")
        batch.sparkSession.sql("""MERGE INTO lake.sentinel.event_health t
            USING finalized_health_windows s ON t.window_start=s.window_start AND t.method=s.method
            WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")

    writer = (counts.writeStream.outputMode("append").foreachBatch(save)
              .option("checkpointLocation",os.environ["SPARK_CHECKPOINT"]))
    if os.getenv("SPARK_AVAILABLE_NOW") == "1":
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="10 seconds")
    writer.start().awaitTermination()

if __name__ == "__main__":
    run()
