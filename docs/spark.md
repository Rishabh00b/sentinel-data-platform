# Spark capture
On a Spark 3.5.6 / Scala 2.12 installation with Java 17, ensure KAFKA_BOOTSTRAP resolves to the broker from the Spark process. The default Compose network advertises kafka:9092 internally. Mount the checkpoint and warehouse on persistent storage. For a single-machine run:
```sh
export KAFKA_BOOTSTRAP=kafka:9092 SPARK_CHECKPOINT=file:///data/checkpoints/capture
spark-submit --master 'local[2]' --driver-memory 1g \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2 \
  --conf spark.sql.shuffle.partitions=4 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.type=hadoop \
  --conf spark.sql.catalog.lake.warehouse=file:///data/warehouse streaming/process.py
```
The table retains raw broker messages and validation outcomes. Merge keys preserve one row per Kafka offset across batch retries. Republishing the same business event at a new offset creates another raw row. Filter invalid_reason IS NULL for valid inserts and snapshots. A canonical Silver table must handle duplicates across offsets before downstream aggregates. Restart with the same checkpoint and warehouse. Changing topics or recreating the broker requires a fresh offset namespace.
