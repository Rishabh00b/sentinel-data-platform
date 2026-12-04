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

For the optional analytical sink, set CLICKHOUSE_PASSWORD and start docker compose -f compose.yaml -f compose.analytics.yaml up -d clickhouse. Set CLICKHOUSE_URL to the HTTP address reachable from the Spark driver. Add --py-files streaming/serving.py to spark-submit. Each batch writes Iceberg and then posts valid rows to ClickHouse before Spark advances its checkpoint. Replaying a partially delivered batch may add physical duplicates. The payment_overview view uses FINAL over ReplacingMergeTree keyed by immutable payment ID. Query the view to obtain deduplicated totals. Local single-broker and single-node storage deployments have no node-level redundancy.

For a Spark driver running on the same host as Docker, set KAFKA_BOOTSTRAP=localhost:19092 and CLICKHOUSE_URL=http://localhost:8123. Set SPARK_AVAILABLE_NOW=1 for a bounded catch-up run. The capture CI job checks the PostgreSQL event ID in Kafka and processes the resulting envelope to both sinks.

## Canonical views
Run streaming/views.sql after the capture table exists. Silver selects the earliest valid observation for each immutable payment ID and exposes conflict counts for investigation. Gold aggregates these canonical payments by UTC day and method. The local Hadoop catalog supports Spark session views; execute the SQL in the analytical session that will query them.

Malformed records are preserved in Iceberg and sent to sentinel.invalid. The dead-letter key includes source topic, partition and offset. A crash after the Kafka write can redeliver the same key. Dead-letter consumers should deduplicate that key before opening an investigation.

### Event-time health windows
Run `SPARK_CHECKPOINT=file:///data/checkpoints/event-health bash scripts/stream-local.sh streaming/event_health.py` as a separate query. The 15-minute watermark controls when five-minute transport windows finalize. These windows count accepted envelopes and can include duplicate observations. The financial Gold table uses canonical payments and revises old buckets when late data arrives. A timestamp more than five minutes ahead of broker time cannot advance the health watermark. Always use distinct checkpoints for the two queries.

## Catalog maintenance
Inspect capture.snapshots, capture.files and capture.partitions before choosing retention or maintenance settings. On a disposable catalog, call lake.system.rewrite_data_files to combine small data files. Read snapshot-specific data before expiring snapshots. In a long-running deployment pick a retention window that exceeds the supported recovery and replay period, then schedule maintenance during a quiet period. The lake CI job calls the procedures on an isolated probe.
