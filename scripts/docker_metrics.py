"""Export CPU and resident container usage from the current Compose project."""
import argparse
import json
from pathlib import Path
import re
import subprocess
import time

UNITS = {"B":1,"KiB":1024,"MiB":1024**2,"GiB":1024**3,
         "kB":1000,"MB":1000**2,"GB":1000**3}

def bytes_used(value):
    amount, unit = re.fullmatch(r"([0-9.]+)([A-Za-z]+)",value.strip()).groups()
    return round(float(amount)*UNITS[unit])

def samples():
    ids = subprocess.check_output(["docker","compose","ps","-q"],text=True).split()
    if not ids:
        return ""
    rows = subprocess.check_output(["docker","stats","--no-stream","--format","{{json .}}",*ids],text=True)
    lines = []
    for line in rows.splitlines():
        row = json.loads(line)
        name = json.dumps(row["Name"])
        usage, limit = map(bytes_used,row["MemUsage"].split(" / "))
        lines.extend([f'sentinel_container_cpu_percent{{container={name}}} {float(row["CPUPerc"].rstrip("%"))}',
                      f'sentinel_container_memory_bytes{{container={name}}} {usage}',
                      f'sentinel_container_memory_limit_bytes{{container={name}}} {limit}'])
    return "\n".join(lines)+"\n"

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output",type=Path,default=Path("state/telemetry/resources.prom"))
    parser.add_argument("--interval",type=float,default=15)
    parser.add_argument("--once",action="store_true")
    args = parser.parse_args()
    if args.interval <= 0:
        parser.error("Interval must be positive")
    args.output.parent.mkdir(parents=True,exist_ok=True)
    while True:
        temporary = args.output.with_suffix(".tmp")
        temporary.write_text(samples(),encoding="ascii")
        temporary.replace(args.output)
        if args.once:
            break
        time.sleep(args.interval)

if __name__ == "__main__":
    main()
