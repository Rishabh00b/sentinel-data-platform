"""Publish real Spark progress metrics to a shared Prometheus text file."""
import json
import time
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
            "spark_source_rows_scanned": progress["numInputRows"],
            "spark_last_progress_timestamp_seconds": datetime.now(timezone.utc).timestamp(),
        }
        duration = progress.get("durationMs", {}).get("triggerExecution")
        if duration is not None:
            values["spark_batch_duration_seconds"] = duration / 1000
        lag = []
        for source in progress.get("sources", []):
            ending = offsets(source.get("endOffset"))
            latest = offsets(source.get("latestOffset"))
            lag.extend(max(0, latest[key]-end) for key,end in ending.items() if key in latest)
        if lag:
            values["kafka_offsets_behind_at_batch_end"] = sum(lag)
        write_samples(self.destination,values)

def write_samples(destination, values):
    content = "".join(f"sentinel_{name} {value}\n" for name,value in values.items())
    temporary = destination.with_suffix(".tmp")
    temporary.write_text(content,encoding="ascii")
    temporary.replace(destination)

def committed_batch(destination, batch, started, phases=None, batch_id=None):
    row = batch.selectExpr(
        "count_if(invalid_reason IS NOT NULL) AS invalid",
        "count_if(invalid_reason IS NULL) AS valid",
        "max(CASE WHEN invalid_reason IS NULL THEN unix_timestamp(broker_time) END) AS latest",
        "percentile_approx(CASE WHEN invalid_reason IS NULL THEN unix_timestamp(broker_time) END, 0.05) AS oldest"
    ).first()
    values = {"batch_valid_observations":row.valid,"batch_dead_letter_observations":row.invalid}
    values["spark_processed_observations_per_second"] = (row.valid + row.invalid) / max(0.001, time.monotonic() - started)
    now = datetime.now(timezone.utc).timestamp()
    if row.latest is not None:
        values["last_processed_broker_timestamp_seconds"] = row.latest
        values["batch_broker_to_sink_p95_seconds"] = max(0, now-row.oldest)
    values.update({f"spark_phase_{name}_seconds": value for name,value in (phases or {}).items()})
    write_samples(Path(destination).with_suffix(".batch.prom"),values)
    if batch_id is not None:
        with Path(destination).with_suffix(".batches.jsonl").open("a",encoding="ascii") as output:
            output.write(json.dumps({"batch":batch_id, **values})+"\n")
