"""Write and inspect Iceberg data and metadata on the configured local object store."""
import sys
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("SentinelLakeRuntime").getOrCreate()
table = "lake.sentinel.storage_probe"
if sys.argv[1] == "seed":
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.sentinel")
    spark.sql(f"""CREATE TABLE {table} (id BIGINT, day DATE, paise BIGINT)
              USING iceberg PARTITIONED BY (day)
              TBLPROPERTIES ('write.format.default'='parquet')""")
    for value in [101, 102]:
        spark.sql(f"INSERT INTO {table} VALUES ({value}, DATE '2026-01-01', {value})")
    spark.sql(f"ALTER TABLE {table} ADD COLUMNS (currency STRING)")
    spark.sql(f"INSERT INTO {table} (id, day, paise, currency) VALUES (103, DATE '2026-01-02', 103, 'INR')")
else:
    snapshots = spark.sql(f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at").collect()
    assert len(snapshots) == 3
    first = snapshots[0].snapshot_id
    assert spark.sql(f"SELECT sum(paise) FROM {table} VERSION AS OF {first}").first()[0] == 101
    assert spark.sql(f"SELECT sum(paise) FROM {table} WHERE day = DATE '2026-01-02'").first()[0] == 103
    assert spark.sql(f"SELECT count(*) FROM {table} WHERE currency IS NULL").first()[0] == 2
    before = spark.sql(f"SELECT file_path, file_format FROM {table}.files").collect()
    assert len(before) == 3 and all(row.file_path.startswith("s3://") and row.file_format == "PARQUET" for row in before)
    spark.sql(f"""CALL lake.system.rewrite_data_files(table => 'sentinel.storage_probe',
        options => map('min-input-files','2','rewrite-all','true'))""").collect()
    assert spark.sql(f"SELECT count(*) FROM {table}.files").first()[0] == 2
    assert spark.sql(f"SELECT sum(paise) FROM {table}").first()[0] == 306
    partitions = {row.partition.day for row in spark.sql(f"SELECT partition FROM {table}.partitions").collect()}
    assert len(partitions) == 2, partitions
    spark.sql("""CALL lake.system.expire_snapshots(
        table => 'sentinel.storage_probe', older_than => TIMESTAMP '2099-01-01 00:00:00',
        retain_last => 2)""").collect()
    assert spark.sql(f"SELECT count(*) FROM {table}.snapshots").first()[0] == 2
    assert spark.sql(f"SELECT sum(paise) FROM {table}").first()[0] == 306
spark.stop()
