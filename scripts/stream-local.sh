#!/usr/bin/env bash
set -euo pipefail
: "${SPARK_CHECKPOINT:?Set a persistent checkpoint URI}"
: "${ICEBERG_WAREHOUSE:?Set a persistent warehouse URI}"
if [ "$#" -eq 0 ]; then set -- streaming/process.py; fi
packages=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2
catalog=(--conf spark.sql.catalog.lake.type=hadoop)
if [[ "$ICEBERG_WAREHOUSE" == s3://* ]]; then
  : "${LAKE_CATALOG_PASSWORD:?Set the catalog password}"
  : "${AWS_ACCESS_KEY_ID:?Set the object store user}"
  : "${AWS_SECRET_ACCESS_KEY:?Set the object store password}"
  export AWS_REGION="${AWS_REGION:-us-east-1}"
  packages+=,org.apache.iceberg:iceberg-aws-bundle:1.9.2,org.postgresql:postgresql:42.7.7
  catalog=(
    --conf spark.sql.catalog.lake.type=jdbc
    --conf "spark.sql.catalog.lake.uri=${LAKE_CATALOG_JDBC:-jdbc:postgresql://localhost:15432/lake}"
    --conf spark.sql.catalog.lake.jdbc.user=lake
    --conf "spark.sql.catalog.lake.jdbc.password=$LAKE_CATALOG_PASSWORD"
    --conf spark.sql.catalog.lake.io-impl=org.apache.iceberg.aws.s3.S3FileIO
    --conf "spark.sql.catalog.lake.s3.endpoint=${S3_ENDPOINT:-http://localhost:9000}"
    --conf spark.sql.catalog.lake.s3.path-style-access=true
  )
fi
modules=streaming/serving.py,streaming/lake_tables.py,streaming/telemetry.py
case "$1" in
  streaming/event_health.py) modules+=,streaming/process.py ;;
  tests/event_time_runtime.py) modules+=,streaming/process.py,streaming/event_health.py ;;
esac
exec spark-submit --master 'local[2]' --driver-memory 1g --py-files "$modules" \
  --packages "$packages" \
  --conf spark.sql.shuffle.partitions=2 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
  "${catalog[@]}" \
  --conf "spark.sql.catalog.lake.warehouse=$ICEBERG_WAREHOUSE" "$@"
