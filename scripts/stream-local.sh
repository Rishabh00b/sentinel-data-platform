#!/usr/bin/env bash
set -euo pipefail
: "${SPARK_CHECKPOINT:?Set a persistent checkpoint URI}"
: "${ICEBERG_WAREHOUSE:?Set a persistent warehouse URI}"
if [ "$#" -eq 0 ]; then set -- streaming/process.py; fi
exec spark-submit --master 'local[2]' --driver-memory 1g --py-files streaming/serving.py \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2 \
  --conf spark.sql.shuffle.partitions=2 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lake.type=hadoop \
  --conf "spark.sql.catalog.lake.warehouse=$ICEBERG_WAREHOUSE" "$@"
