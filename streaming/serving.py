"""Deliver bounded validated microbatches to the local ClickHouse HTTP interface."""
import base64
import json
from urllib.parse import urlencode
from urllib.request import Request, build_opener, ProxyHandler

def ensure_columns(endpoint, password):
    for name in ("customer_id","merchant_id","device_id"):
        sql = f"ALTER TABLE sentinel.payments ADD COLUMN IF NOT EXISTS {name} Nullable(String)"
        request = Request(endpoint.rstrip("/")+"/",data=sql.encode(),
                          headers={"Authorization":authorization(password)})
        with build_opener(ProxyHandler({})).open(request,timeout=30) as response:
            response.read()

def authorization(password):
    return "Basic "+base64.b64encode(("sentinel:"+password).encode()).decode()

def send(rows, endpoint, password):
    parameters = urlencode({"query":"INSERT INTO sentinel.payments FORMAT JSONEachRow",
                            "date_time_input_format":"best_effort"})
    headers = {"Authorization":authorization(password),
               "Content-Type":"application/x-ndjson"}
    body = bytearray()
    opener = build_opener(ProxyHandler({}))

    def flush():
        if body:
            request = Request(endpoint.rstrip("/")+"/?"+parameters, data=bytes(body), headers=headers)
            with opener.open(request,timeout=30) as response:
                response.read()
            body.clear()

    for row in rows:
        body.extend(json.dumps(row.asDict()).encode()+b"\n")
        if len(body) >= 512000:
            flush()
    flush()
