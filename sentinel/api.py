"""Loopback development service with durable, atomic event ingestion."""
import json
import os
import sqlite3
from time import perf_counter
from pathlib import Path
from contextlib import closing
from datetime import timezone, datetime
from typing import Literal
from uuid import UUID

import httpx

from fastapi import Depends, FastAPI, HTTPException, Query, Response
from pydantic import AwareDatetime, BaseModel, Field, model_validator

from sentinel.access import authorize
from sentinel.analytics import DIMENSIONS, payment_overview, entity_overview
from sentinel.dimensions import DDL, register

app = FastAPI(title="Sentinel", version="0.1.0")

class Transaction(BaseModel, extra="forbid"):
    id: UUID
    account: str = Field(pattern=r"^A[0-9]{1,12}$")
    method: Literal["UPI", "CARD", "WALLET", "TRANSFER"]
    amount_paise: int = Field(gt=0, le=10**12, strict=True)
    occurred_at: AwareDatetime
    merchant: str | None = Field(default=None, pattern=r"^M[0-9]{1,12}$")
    device: str | None = Field(default=None, pattern=r"^A[0-9]{1,12}-D[0-9]{1,3}$")

    @model_validator(mode="after")
    def device_belongs_to_account(self):
        if self.device and self.device.split("-",1)[0] != self.account:
            raise ValueError("Device must belong to the payment account")
        return self

def connect():
    if os.getenv("DATABASE_URL"):
        from sentinel.postgres import Connection
        return Connection()
    db = sqlite3.connect(os.getenv("SENTINEL_DB", "sentinel.db"), timeout=10)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    db.execute("""CREATE TABLE IF NOT EXISTS transactions
               (id TEXT PRIMARY KEY, account TEXT NOT NULL, payload TEXT NOT NULL,
                assessment TEXT NOT NULL)""")
    db.execute("CREATE INDEX IF NOT EXISTS by_account ON transactions(account, id)")
    db.execute("""CREATE TABLE IF NOT EXISTS reviews
                (id TEXT PRIMARY KEY, transaction_id TEXT NOT NULL REFERENCES transactions(id),
                 decision TEXT NOT NULL, note TEXT NOT NULL, recorded_at TEXT NOT NULL)""")
    db.execute("CREATE INDEX IF NOT EXISTS review_timeline ON reviews(transaction_id,recorded_at,id)")
    for statement in DDL:
        db.execute(statement)
    return db

def assess(event):
    reasons = []
    if event.amount_paise >= 10000000:
        reasons.append({"rule":"large_amount", "reason":"Amount is at least INR 100,000"})
    score = 70 if reasons else 0
    if event.method == "TRANSFER" and event.amount_paise >= 5000000:
        reasons.append({"rule":"large_transfer", "reason":"Bank transfer of at least INR 50,000"})
        score = min(100,score + 30)
    return dict(version="2", score=score, reasons=reasons,
                assessed_at=datetime.now(timezone.utc).isoformat())

def decode(row):
    return dict(transaction=json.loads(row["payload"]), assessment=json.loads(row["assessment"]))

@app.post("/transactions", dependencies=[Depends(authorize)])
def submit(event: Transaction, response: Response):
    event.occurred_at = event.occurred_at.astimezone(timezone.utc)
    payload = event.model_dump_json(exclude_none=True)
    key = str(event.id)
    started = perf_counter()
    with closing(connect()) as db:
        connected = perf_counter()
        with db:
            row = db.execute("""INSERT INTO transactions VALUES (?,?,?,?)
                       ON CONFLICT(id) DO NOTHING RETURNING payload, assessment""",
                       (key, event.account, payload, json.dumps(assess(event)))).fetchone()
            if row is None:
                # READ COMMITTED obtains a fresh snapshot after a concurrent insert wins.
                row = db.execute("SELECT payload, assessment FROM transactions WHERE id=?", (key,)).fetchone()
                if row["payload"] != payload:
                    raise HTTPException(409, "Transaction ID already has a different payload")
                # SQLite workspaces predating the entity tables can refresh
                # their local relationships when an old payment is resubmitted.
                if not getattr(db,"supports_dimension_cte",False):
                    register(db,event)
            else:
                register(db,event)
            prepared = perf_counter()
        committed = perf_counter()
    response.headers["Server-Timing"] = ", ".join(
        f"{name};dur={seconds * 1000:.3f}" for name,seconds in (
            ("db_acquire", connected-started), ("db_sql", prepared-connected), ("db_commit",committed-prepared)))
    return decode(row)

@app.get("/transactions/{event_id}", dependencies=[Depends(authorize)])
def get(event_id: UUID):
    with closing(connect()) as db:
        row = db.execute("SELECT * FROM transactions WHERE id=?", (str(event_id),)).fetchone()
    if row is None:
        raise HTTPException(404, "Unknown transaction")
    return decode(row)

@app.get("/transactions", dependencies=[Depends(authorize)])
def history(account: str, limit: int = Query(50, ge=1, le=200), after: str = ""):
    with closing(connect()) as db:
        return [decode(row) for row in db.execute(
            "SELECT * FROM transactions WHERE account=? AND id>? ORDER BY id LIMIT ?", (account, after, limit))]

@app.get("/health")
def health():
    with closing(connect()) as db:
        db.execute("SELECT 1").fetchone()
    return {"status":"ok"}

@app.get("/analytics/overview", dependencies=[Depends(authorize)])
def overview():
    """Read the serving aggregate, or the operational store in the light profile."""
    if os.getenv("SENTINEL_ANALYTICS_URL"):
        try:
            return payment_overview()
        except (httpx.HTTPError, ValueError, KeyError) as exc:
            raise HTTPException(503, "Analytical store unavailable") from exc
    if os.getenv("DATABASE_URL"):
        amount = "CAST(payload::jsonb->>'amount_paise' AS BIGINT)"
        score = "CAST(assessment::jsonb->>'score' AS INTEGER)"
        method = "payload::jsonb->>'method'"
    else:
        amount = "json_extract(payload, '$.amount_paise')"
        score = "json_extract(assessment, '$.score')"
        method = "json_extract(payload, '$.method')"
    with closing(connect()) as db:
        rows = db.execute(f"""SELECT {method} AS method, COUNT(*) AS payments,
                          SUM({amount}) AS paise, SUM(CASE WHEN {score} >= 70 THEN 1 ELSE 0 END) AS alerts
                          FROM transactions GROUP BY 1 ORDER BY 1""")
        return [dict(row) for row in rows]

@app.get("/metrics", include_in_schema=False)
def metrics():
    from fastapi.responses import PlainTextResponse
    with closing(connect()) as db:
        total = db.execute("SELECT COUNT(*) AS total FROM transactions").fetchone()["total"]
    spark_path = os.getenv("SENTINEL_SPARK_METRICS")
    spark_metrics = ""
    if spark_path:
        for path in (Path(spark_path), Path(spark_path).with_suffix(".batch.prom"),
                     Path(spark_path).with_name("resources.prom")):
            try:
                spark_metrics += path.read_text(encoding="ascii")
            except FileNotFoundError:
                pass
    return PlainTextResponse(
        "# HELP sentinel_stored_payments Number of committed payments.\n"
        "# TYPE sentinel_stored_payments gauge\n"
        + f"sentinel_stored_payments {total}\n" + spark_metrics,
        media_type="text/plain; version=0.0.4")


class Review(BaseModel, extra="forbid"):
    id: UUID
    decision: Literal["investigating","dismissed","confirmed"]
    note: str = Field(min_length=1, max_length=2000)

@app.post("/transactions/{event_id}/reviews", dependencies=[Depends(authorize)])
def review(event_id: UUID, entry: Review):
    with closing(connect()) as db, db:
        if db.execute("SELECT id FROM transactions WHERE id=?", (str(event_id),)).fetchone() is None:
            raise HTTPException(404,"Unknown transaction")
        db.execute("""INSERT INTO reviews (id,transaction_id,decision,note,recorded_at)
                   VALUES (?,?,?,?,?) ON CONFLICT(id) DO NOTHING""",
                   (str(entry.id),str(event_id),entry.decision,entry.note,datetime.now(timezone.utc).isoformat()))
        row = db.execute("SELECT * FROM reviews WHERE id=?", (str(entry.id),)).fetchone()
        if (row["transaction_id"],row["decision"],row["note"]) != (str(event_id),entry.decision,entry.note):
            raise HTTPException(409,"Review ID already has a different payload")
        return dict(row)

@app.get("/transactions/{event_id}/reviews", dependencies=[Depends(authorize)])
def review_history(event_id: UUID, limit: int = Query(50, ge=1, le=200)):
    with closing(connect()) as db:
        if db.execute("SELECT id FROM transactions WHERE id=?", (str(event_id),)).fetchone() is None:
            raise HTTPException(404,"Unknown transaction")
        return [dict(row) for row in db.execute(
            "SELECT * FROM reviews WHERE transaction_id=? ORDER BY recorded_at DESC,id DESC LIMIT ?",
            (str(event_id),limit))]


@app.get("/analytics/entities", dependencies=[Depends(authorize)])
def entity_counts(group: Literal["customer","account","merchant","device"] = "merchant",
                  limit: int = Query(20,ge=1,le=100)):
    if os.getenv("SENTINEL_ANALYTICS_URL"):
        try:
            return entity_overview(group,limit)
        except (httpx.HTTPError, ValueError, KeyError) as exc:
            raise HTTPException(503, "Analytical store unavailable") from exc
    dimension = DIMENSIONS[group]
    with closing(connect()) as db:
        return [dict(row) for row in db.execute(
            f"""SELECT {dimension} AS entity, count(*) AS payments
                FROM payment_entities p JOIN accounts a ON a.id=p.account_id
                WHERE {dimension} IS NOT NULL GROUP BY 1
                ORDER BY payments DESC,entity LIMIT ?""",(limit,))]
