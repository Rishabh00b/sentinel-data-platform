"""Drive ordered and late event-time fixtures through Spark state and checkpoints."""
import json
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path.cwd()/"streaming"))
from event_health import watermarked_counts
from telemetry import Progress

spark = SparkSession.builder.appName("SentinelWatermarkTest").getOrCreate()
spark.conf.set("spark.sql.session.timeZone","UTC")
spark.conf.set("spark.sql.shuffle.partitions","2")

with tempfile.TemporaryDirectory() as directory:
    root = Path(directory)
    sample_path = root/"spark.prom"
    listener = Progress(sample_path)
    listener.onQueryProgress(SimpleNamespace(progress=SimpleNamespace(json=json.dumps({
        "numInputRows":3,"inputRowsPerSecond":2.0,"processedRowsPerSecond":1.5,
        "durationMs":{"triggerExecution":2000},
        "sources":[{"endOffset":{"payments":{"0":3,"1":7}},
                    "latestOffset":{"payments":{"0":5,"1":8}}}]
    }))))
    telemetry = sample_path.read_text()
    assert "sentinel_spark_batch_duration_seconds 2.0" in telemetry
    assert "sentinel_kafka_offsets_behind_at_batch_end 3" in telemetry
    inbox = root/"input"
    inbox.mkdir()
    schema = "event_time TIMESTAMP, broker_time TIMESTAMP, method STRING, invalid_reason STRING"
    observed = watermarked_counts(spark.readStream.schema(schema).json(str(inbox)))
    committed = []

    def save(batch, batch_id):
        committed.extend(batch.collect())

    def ingest(index, times):
        records = [dict(event_time=f"2026-01-01T{stamp}:00Z",
                        broker_time="2026-01-01T01:00:00Z",method="UPI") for stamp in times]
        (inbox/f"{index}.json").write_text("\n".join(map(json.dumps,records)))
        query = (observed.writeStream.outputMode("append").foreachBatch(save)
                 .option("checkpointLocation",str(root/"checkpoint")).trigger(availableNow=True).start())
        query.awaitTermination()

    ingest(1,["00:04","00:01"])
    ingest(2,["00:25"])
    ingest(3,["00:02","00:45"])
    first_window = [r for r in committed if r.window_start.minute == 0]
    assert len(first_window) == 1 and first_window[0].valid_envelopes == 2, committed

spark.stop()
