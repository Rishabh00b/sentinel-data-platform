"""Benchmark the local HTTP ingestion path on an isolated temporary database."""
import os
import socket
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from statistics import median, quantiles
import json

import httpx
from sentinel.simulate import events

def main(count=500):
    with tempfile.TemporaryDirectory() as directory, socket.socket() as port_probe:
        port_probe.bind(("127.0.0.1",0))
        port = port_probe.getsockname()[1]
        port_probe.close()
        env = dict(os.environ, SENTINEL_DB=directory+"/bench.db")
        env.pop("DATABASE_URL", None)
        server = subprocess.Popen([sys.executable,"-m","uvicorn","sentinel.api:app","--port",str(port)],
                                  env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            with httpx.Client(base_url=f"http://127.0.0.1:{port}",trust_env=False) as client:
                for _ in range(100):
                    try:
                        client.get("/health").raise_for_status()
                        break
                    except httpx.ConnectError:
                        time.sleep(.1)
                sequence = events(42, datetime(2026,1,1,tzinfo=timezone.utc))
                latencies = []
                started = time.perf_counter()
                for _ in range(count):
                    tick = time.perf_counter()
                    client.post("/transactions",json=next(sequence)).raise_for_status()
                    latencies.append(1000*(time.perf_counter()-tick))
                elapsed = time.perf_counter()-started
                observed = sum(row["payments"] for row in client.get("/analytics/overview").json())
                assert observed == count
                print(json.dumps(dict(profile="executor loopback SQLite, serial HTTP client",
                    requests=count, duration_s=elapsed, requests_per_s=count/elapsed,
                    p50_ms=median(latencies), p95_ms=quantiles(latencies,n=100)[94]),indent=2))
        finally:
            server.terminate()
            server.wait(timeout=10)

if __name__ == "__main__":
    main()
