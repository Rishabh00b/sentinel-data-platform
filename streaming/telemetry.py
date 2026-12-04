"""Publish real Spark progress metrics to a shared Prometheus text file."""
import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql.streaming import StreamingQueryListener

def offsets(value):
    if isinstance(value,str):
        value = json.loads(value)
    return {(topic, partition): int(offset)
            for topic, partitions in (value or {}).items() for partition, offset in partitions.items()}

class Progress(StreamingQueryListener):
    def __init__(self, destination):
        self.destination = Path(destination)
        self.destination.parent.mkdir(parents=True,exist_ok=True)

    def onQueryStarted(self, event):
        pass

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass

    def onQueryProgress(self, event):
        progress = json.loads(event.progress.json)
        values = {
            "spark_batch_input_rows": progress["numInputRows"],
            "spark_input_rows_per_second": progress["inputRowsPerSecond"],
            "spark_processed_rows_per_second": progress["processedRowsPerSecond"],
            "spark_batch_duration_seconds": progress["batchDuration"] / 1000,
            "spark_last_progress_timestamp_seconds": datetime.now(timezone.utc).timestamp(),
        }
        lag = []
        for source in progress.get("sources", []):
            ending = offsets(source.get("endOffset"))
            latest = offsets(source.get("latestOffset"))
            lag.extend(max(0, latest[key]-end) for key,end in ending.items() if key in latest)
        if lag:
            values["kafka_offsets_behind_at_batch_end"] = sum(lag)
        content = "".join(f"sentinel_{name} {value}\n" for name,value in values.items())
        temporary = self.destination.with_suffix(".tmp")
        temporary.write_text(content,encoding="ascii")
        temporary.replace(self.destination)
