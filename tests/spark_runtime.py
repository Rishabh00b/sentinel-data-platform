"""Exercise connector loading and an actual Iceberg merge on CI."""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("sentinel-runtime-check").getOrCreate()
spark.readStream.format("kafka").option("subscribe","runtime-check").option(
    "kafka.bootstrap.servers","localhost:9092").load().printSchema()
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.sentinel")
spark.sql("CREATE TABLE lake.sentinel.probe (id BIGINT) USING iceberg")
merge = """MERGE INTO lake.sentinel.probe t USING (SELECT 1L AS id) s
           ON t.id=s.id WHEN NOT MATCHED THEN INSERT *"""
spark.sql(merge)
spark.sql(merge)
assert spark.table("lake.sentinel.probe").count() == 1
spark.stop()
