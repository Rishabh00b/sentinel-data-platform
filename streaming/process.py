"""Spark 3.5 CDC consumer. Raw, invalid, and deduplicated records share one Iceberg log."""
import os
import time
from pyspark.sql import SparkSession, functions as F
from lake_tables import initialize, publish

def read_capture(spark):
    kafka = (spark.readStream.format("kafka")
             .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
             .option("subscribe","sentinel.public.transactions")
             .option("startingOffsets","earliest").option("maxOffsetsPerTrigger",5000).load())
    envelope = "op STRING, after STRUCT<id:STRING,payload:STRING,assessment:STRING>"
    schema = "id STRING, account STRING, method STRING, amount_paise BIGINT, occurred_at TIMESTAMP"
    parsed = (kafka.selectExpr("topic","partition","offset","timestamp AS broker_time","CAST(value AS STRING) AS raw")
              .withColumn("cdc", F.from_json("raw",envelope))
              .withColumn("event",F.from_json("cdc.after.payload",schema))
              .selectExpr("topic","partition","offset","broker_time","raw","cdc.op AS op","cdc.after.id AS row_id",
                          "event.id","event.account","event.method","event.amount_paise","event.occurred_at AS event_time",
                          "CAST(get_json_object(cdc.after.assessment,'$.score') AS INT) AS score"))
    checked = parsed.withColumn("invalid_reason",F.expr("""CASE
        WHEN op IS NULL OR op NOT IN ('c','r') THEN 'unsupported_envelope'
        WHEN row_id IS NULL OR id IS NULL OR row_id <> id THEN 'identity_mismatch'
        WHEN NOT id RLIKE '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
             OR account IS NULL OR NOT account RLIKE '^A[0-9]{1,12}$'
             OR method IS NULL OR method NOT IN ('UPI','CARD','WALLET','TRANSFER')
             OR amount_paise IS NULL OR NOT amount_paise BETWEEN 1 AND 1000000000000
             OR event_time IS NULL OR score IS NULL OR NOT score BETWEEN 0 AND 100 THEN 'invalid_payment' END""")).drop("row_id","op")
    return checked

def run():
    spark = SparkSession.builder.appName("SentinelCapture").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone","UTC")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.sentinel")
    spark.sql("""CREATE TABLE IF NOT EXISTS lake.sentinel.capture (
        topic STRING, partition INT, offset BIGINT, broker_time TIMESTAMP,
        raw STRING, id STRING, account STRING, method STRING, amount_paise BIGINT,
        event_time TIMESTAMP, score INT, invalid_reason STRING)
        USING iceberg PARTITIONED BY (days(broker_time))""")
    initialize(spark)
    metrics_path = os.getenv("SENTINEL_SPARK_METRICS")
    if metrics_path:
        from telemetry import Progress
        spark.streams.addListener(Progress(metrics_path))
    checked = read_capture(spark)

    serving_ready = False

    def persist(batch, batch_id):
        nonlocal serving_ready
        started = time.monotonic()
        phases = {}
        # The callback consumes this microbatch repeatedly. Keep the decoded
        # rows bounded by maxOffsetsPerTrigger and spill when memory is tight.
        batch.persist()
        try:
            batch.createOrReplaceTempView("incoming_capture")
            batch.sparkSession.sql("""MERGE INTO lake.sentinel.capture t USING incoming_capture s
                ON t.topic=s.topic AND t.partition=s.partition AND t.offset=s.offset
                WHEN NOT MATCHED THEN INSERT *""")
            phases["iceberg_bronze"] = time.monotonic()-started
            invalid = batch.where("invalid_reason IS NOT NULL").selectExpr(
                "concat_ws(':',topic,CAST(partition AS STRING),CAST(offset AS STRING)) AS key",
                "to_json(struct(topic,partition,offset,invalid_reason,raw)) AS value")
            if not invalid.isEmpty():
                (invalid.write.format("kafka").option("kafka.bootstrap.servers",os.environ["KAFKA_BOOTSTRAP"])
                 .option("topic","sentinel.invalid").save())
            canonical = publish(batch, phases)
            try:
                endpoint = os.getenv("CLICKHOUSE_URL")
                if endpoint:
                    from serving import ensure_columns, send
                    password = os.environ["CLICKHOUSE_PASSWORD"]
                    send_started = time.monotonic()
                    if not serving_ready:
                        ensure_columns(endpoint,password)
                        serving_ready = True
                    rows = canonical.selectExpr(
                        "id","account","method","amount_paise","CAST(event_time AS STRING) AS event_time",
                        "score","customer_id","merchant_id","device_id")
                    send(rows.toLocalIterator(),endpoint,password)
                    phases["clickhouse_with_fetch"] = time.monotonic()-send_started
            finally:
                canonical.unpersist()
            if metrics_path:
                from telemetry import committed_batch
                committed_batch(metrics_path,batch,started,phases,batch_id)
        finally:
            batch.unpersist()

    writer = (checked.writeStream.foreachBatch(persist)
             .option("checkpointLocation",os.environ["SPARK_CHECKPOINT"]))
    if os.getenv("SPARK_AVAILABLE_NOW") == "1":
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=os.getenv("SPARK_TRIGGER_INTERVAL","10 seconds"))
    writer.start().awaitTermination()

if __name__ == "__main__":
    run()
