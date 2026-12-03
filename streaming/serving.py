"""Deliver bounded validated microbatches to the local ClickHouse HTTP interface."""
import base64
import json
from urllib.parse import urlencode
from urllib.request import Request, build_opener, ProxyHandler

def send(rows, endpoint, password):
    parameters = urlencode({"query":"INSERT INTO sentinel.payments FORMAT JSONEachRow",
                            "date_time_input_format":"best_effort"})
    headers = {"Authorization":"Basic "+base64.b64encode(("sentinel:"+password).encode()).decode(),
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
