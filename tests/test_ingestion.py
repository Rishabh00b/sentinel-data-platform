import os
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from unittest.mock import patch
from fastapi.testclient import TestClient
from sentinel.api import app
from sentinel.simulate import events

class Ingestion(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        env = patch.dict(os.environ, SENTINEL_DB=directory.name+"/test.db")
        env.start()
        self.addCleanup(env.stop)
        self.client = TestClient(app)
        self.event = next(events(1, datetime(2026,1,1,tzinfo=timezone.utc)))

    def post(self):
        return self.client.post("/transactions",json=self.event)

    def test_concurrent_retries(self):
        with ThreadPoolExecutor(4) as pool:
            results = list(pool.map(lambda _: self.post().json(), range(12)))
        self.assertIn("assessment",results[0])
        self.assertTrue(all(item == results[0] for item in results))
        self.assertEqual([results[0]],self.client.get("/transactions",params={"account":self.event["account"]}).json())

    def test_conflict(self):
        self.assertEqual(self.post().status_code,200)
        self.event["amount_paise"] += 1
        self.assertEqual(self.post().status_code,409)

    def test_invalid_amount(self):
        self.event["amount_paise"] = -1
        self.assertEqual(self.post().status_code,422)

    def test_scoring_boundary(self):
        self.event["amount_paise"] = 10000000
        self.event["method"] = "UPI"
        self.assertEqual(self.post().json()["assessment"]["score"],70)
        self.assertEqual(self.client.get("/transactions/"+self.event["id"]).status_code,200)

    def test_overview_counts_committed_money_once(self):
        self.event.update(amount_paise=12500000, method="UPI")
        self.post()
        self.post()
        rows = self.client.get("/analytics/overview").json()
        self.assertEqual(rows,[dict(method="UPI", payments=1, paise=12500000, alerts=1)])

    def test_metrics_reflect_ingestion(self):
        self.post()
        self.assertIn("sentinel_stored_payments 1\n", self.client.get("/metrics").text)

    def test_access_roles(self):
        with patch.dict(os.environ,SENTINEL_READ_KEY="reader",SENTINEL_WRITE_KEY="writer"):
            self.assertEqual(self.post().status_code,401)
            self.assertEqual(self.client.post("/transactions",json=self.event,
                headers={"X-API-Key":"reader"}).status_code,403)
            self.assertEqual(self.client.post("/transactions",json=self.event,
                headers={"X-API-Key":"writer"}).status_code,200)
            self.assertEqual(self.client.get("/analytics/overview",
                headers={"X-API-Key":"reader"}).status_code,200)

    def test_append_only_review(self):
        self.post()
        route = "/transactions/"+self.event["id"]+"/reviews"
        entry = {"id":self.event["id"],"decision":"investigating","note":"Check source activity"}
        result = self.client.post(route,json=entry)
        self.assertEqual(result.status_code,200)
        self.assertEqual(self.client.post(route,json=entry).json(),result.json())
        entry["decision"]="dismissed"
        self.assertEqual(self.client.post(route,json=entry).status_code,409)
        self.assertEqual(self.client.get(route).json(),[result.json()])

    def test_clickhouse_serving_profile(self):
        import httpx
        with patch.dict(os.environ,SENTINEL_ANALYTICS_URL="http://clickhouse:8123",
                        CLICKHOUSE_PASSWORD="test-value"):
            def read(request):
                self.assertEqual(request.url.host,"clickhouse")
                self.assertIn(b"sentinel.payment_overview",request.content)
                return httpx.Response(200,json={"data":[
                    {"method":"UPI","payments":"1","paise":"1234","alerts":"0"}
                ]})
            actual_client = httpx.Client
            with patch("sentinel.analytics.httpx.Client",
                       side_effect=lambda **_: actual_client(transport=httpx.MockTransport(read))):
                self.assertEqual(self.client.get("/analytics/overview").json(),
                    [{"method":"UPI","payments":1,"paise":1234,"alerts":0}])

    def test_analytics_store_failure_is_visible(self):
        import httpx
        with patch.dict(os.environ,SENTINEL_ANALYTICS_URL="http://clickhouse:8123"):
            with patch("sentinel.api.payment_overview",side_effect=httpx.ConnectError("offline")):
                self.assertEqual(self.client.get("/analytics/overview").status_code,503)

    def test_entity_enrichment_is_idempotent(self):
        self.event.update(merchant="M12",device=self.event["account"]+"-D0")
        self.assertEqual(self.post().status_code,200)
        self.assertEqual(self.post().status_code,200)
        self.assertEqual(self.client.get("/analytics/entities").json(),
                         [{"entity":"M12","payments":1}])
        customer = f"C{int(self.event['account'][1:])//2}"
        self.assertEqual(self.client.get("/analytics/entities?group=customer").json(),
                         [{"entity":customer,"payments":1}])

    def test_device_must_match_payment_account(self):
        self.event["device"]="A999999-D0"
        self.assertEqual(self.post().status_code,422)

    def test_retry_repairs_legacy_sqlite_relationship_and_reports_timings(self):
        import sqlite3
        from contextlib import closing
        first = self.post()
        self.assertEqual(first.status_code,200)
        with closing(sqlite3.connect(os.environ["SENTINEL_DB"])) as db, db:
            db.execute("DELETE FROM payment_entities WHERE transaction_id=?",(self.event["id"],))
        repeated = self.post()
        self.assertEqual(repeated.json(),first.json())
        for metric in ("db_acquire","db_sql","db_commit"):
            self.assertIn(metric+";dur=",repeated.headers["Server-Timing"])
        self.assertEqual(self.client.get("/analytics/entities?group=account").json(),
                         [{"entity":self.event["account"],"payments":1}])
