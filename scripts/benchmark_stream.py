"""Measure HTTP ingestion and ClickHouse visibility of unique synthetic payments."""
import argparse
import asyncio
from datetime import datetime, timezone
from itertools import islice
import json
import os
from pathlib import Path
import time
import uuid

import httpx

from sentinel.simulate import events

def percentiles(values):
    ordered = sorted(values)
    return {f"p{percent}": round(ordered[(len(ordered)-1)*percent//100],3)
            for percent in (50,95,99)}

async def benchmark(args):
    workload = list(islice(events(42,datetime.now(timezone.utc)),args.count))
    pending = {uuid.UUID(event["id"]):event["amount_paise"] for event in workload}
    sent, visible, writes, queries = {}, {}, [], []
    gate = asyncio.Semaphore(args.concurrency)
    async with (httpx.AsyncClient(trust_env=False, timeout=20,
                headers={"X-API-Key":os.getenv("SENTINEL_WRITE_KEY","")}) as api,
                httpx.AsyncClient(trust_env=False, timeout=20,
                auth=("sentinel",os.environ["CLICKHOUSE_PASSWORD"])) as analytics):
        start = time.monotonic()

        async def submit(index,event):
            await asyncio.sleep(max(0,start + index/args.rate - time.monotonic()))
            async with gate:
                submitted = time.monotonic()
                sent[uuid.UUID(event["id"])] = submitted
                (await api.post(args.api+"/transactions",json=event)).raise_for_status()
                writes.append((time.monotonic()-submitted)*1000)

        async def poll():
            deadline = start + args.count/args.rate + args.timeout
            total = 0
            while pending and time.monotonic() < deadline:
                listing = ",".join(f"'{event}'" for event in pending)
                query = ("SELECT id,amount_paise FROM sentinel.payments FINAL "
                         f"WHERE id IN ({listing}) FORMAT JSONEachRow")
                tick = time.monotonic()
                reply = await analytics.post(args.clickhouse,content=query)
                reply.raise_for_status()
                seen_at = time.monotonic()
                queries.append((seen_at-tick)*1000)
                for line in reply.text.splitlines():
                    row = json.loads(line)
                    ident, amount = uuid.UUID(row["id"]), int(row["amount_paise"])
                    assert pending.pop(ident) == amount, row
                    total += amount
                    visible[ident] = seen_at
                if pending:
                    await asyncio.sleep(.25)
            if pending:
                raise TimeoutError(f"{len(pending)} payments missing from ClickHouse")
            return total

        async def ingest():
            await asyncio.gather(*(submit(i,event) for i,event in enumerate(workload)))
            return time.monotonic()

        ingest_end, total = await asyncio.gather(ingest(),poll())
        finished = max(visible.values())
        expected = sum(x["amount_paise"] for x in workload)
        assert total == expected
        return dict(payments=args.count,target_requests_per_second=args.rate,
                    api_requests_per_second=args.count/(ingest_end-start),
                    pipeline_visible_per_second=args.count/(finished-start),
                    api_latency_ms=percentiles(writes),
                    visibility_latency_ms=percentiles([(v-sent[k])*1000 for k,v in visible.items()]),
                    clickhouse_query_ms=percentiles(queries),reconciliation_paise=total,
                    reconciled_unique_ids=len(visible), visibility_poll_seconds=.25)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--count",type=int,default=100)
    parser.add_argument("--rate",type=float,default=100)
    parser.add_argument("--concurrency",type=int,default=16)
    parser.add_argument("--timeout",type=float,default=180)
    parser.add_argument("--api",default="http://localhost:8000")
    parser.add_argument("--clickhouse",default="http://localhost:8123")
    parser.add_argument("--output",type=Path)
    args = parser.parse_args()
    if not (0 < args.count <= 5000 and args.rate > 0 and args.concurrency > 0 and args.timeout > 0):
        parser.error("Use 1–5000 transactions and positive rate, concurrency and timeout")
    report = json.dumps(asyncio.run(benchmark(args)),indent=2)+"\n"
    if args.output:
        args.output.write_text(report)
    print(report,end="")

if __name__ == "__main__":
    main()
