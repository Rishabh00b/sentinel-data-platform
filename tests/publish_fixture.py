"""Publish a replay and a malformed event to a known Kafka partition."""
import os
from pathlib import Path
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("SentinelReplayFixture").getOrCreate()
partition = int(os.environ["FIXTURE_PARTITION"])
capture = Path("/tmp/capture.json").read_text().strip()
rows = [(partition, capture), (partition, '{"invalid":true}')]
(spark.createDataFrame(rows, "partition INT, value STRING").write.format("kafka")
 .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
 .option("topic", "sentinel.public.transactions").save())
spark.stop()
