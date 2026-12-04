"""Verify PostgreSQL retry and ClickHouse entity aggregates on live services."""
import concurrent.futures
import json
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

event = json.loads(Path("state/telemetry/fixture.json").read_text())

def api(path, data=None):
    request = Request("http://127.0.0.1:8000"+path,
                      data=json.dumps(data).encode() if data is not None else None,
                      headers={"Content-Type":"application/json"})
    with urlopen(request, timeout=20) as response:
        return json.load(response)

with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
    replies = list(pool.map(lambda _: api("/transactions",event),range(16)))
assert all(reply == replies[0] for reply in replies)
assert replies[0]["transaction"]["id"] == event["id"]
expected = {"account":event["account"],"customer":"C"+str(int(event["account"][1:])//2),
            "merchant":event["merchant"],"device":event["device"]}
for group, entity in expected.items():
    rows = api("/analytics/entities?"+urlencode({"group":group,"limit":100}))
    row = next(item for item in rows if item["entity"]==entity)
    assert isinstance(row["paise"],int) and row["paise"] >= event["amount_paise"], row
    if group in ("merchant","device"):
        assert row["paise"] == event["amount_paise"] and row["payments"] == 1, row
    print(group,entity,row)
