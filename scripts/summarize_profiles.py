"""Summarize the raw hosted benchmark artifacts without extracting their files."""
from collections import defaultdict
import argparse
import json
import re
import statistics
from zipfile import ZipFile

MULTIPLE = {"B":1,"KiB":1024,"MiB":1024**2,"GiB":1024**3,
            "kB":1000,"MB":1000**2,"GB":1000**3}

def stats(values):
    return {"samples":len(values),"median":round(statistics.median(values),3),
            "max":round(max(values),3)}

def summarize(path):
    memory, cpu, metrics, phases = [defaultdict(list) for _ in range(4)]
    with ZipFile(path) as z:
        data = json.loads(z.read("sustained.json"))
        for row in z.read("resource-samples.log").decode().splitlines():
            if row.startswith("{"):
                item = json.loads(row)
                service = item["Name"].removeprefix("sentinel-data-platform-").removesuffix("-1")
                magnitude, suffix = re.match(r"([0-9.]+)(\w+)",item["MemUsage"]).groups()
                memory[service].append(float(magnitude)*MULTIPLE[suffix]/1024**2)
                cpu[service].append(float(item["CPUPerc"].rstrip("%")))
            elif row.startswith("sentinel_"):
                key,value = row.split()
                if key in {"sentinel_kafka_offsets_behind_at_batch_end","sentinel_spark_batch_duration_seconds",
                           "sentinel_spark_processed_observations_per_second","sentinel_batch_broker_to_sink_p95_seconds"}:
                    metrics[key.removeprefix("sentinel_")].append(float(value))
        if "spark.batches.jsonl" in z.namelist():
            for entry in z.read("spark.batches.jsonl").decode().splitlines():
                item = json.loads(entry)
                if item["batch"] > 0:
                    for key, value in item.items():
                        if key.startswith("spark_phase_"):
                            phases[key.removeprefix("spark_phase_")].append(value)
    return {"benchmark":data,"container_memory_mib":{k:stats(v) for k,v in memory.items()},
            "container_cpu_percent":{k:stats(v) for k,v in cpu.items()},
            "sampled_spark_and_kafka":{k:stats(v) for k,v in metrics.items()},
            "phase_seconds_excluding_first_batch":{k:stats(v) for k,v in phases.items()}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact",nargs="+",help="One or more downloaded profile ZIP files")
    args = parser.parse_args()
    print(json.dumps({path:summarize(path) for path in args.artifact},indent=2))
