"""Capture each page after it renders actual hosted fixture data."""
from urllib.request import urlopen
import re
import json
from datetime import datetime
from urllib.parse import urlencode
from pathlib import Path
from playwright.sync_api import expect, sync_playwright

output = Path("dashboard-screenshots")
output.mkdir(exist_ok=True)
metrics = urlopen("http://127.0.0.1:8000/metrics").read().decode()
count = int(re.search(r"^sentinel_stored_payments (\d+)$", metrics, re.M)[1])
with sync_playwright() as driver:
    browser = driver.chromium.launch(channel="chrome",headless=True)
    page = browser.new_page(viewport={"width":1440,"height":1000},device_scale_factor=1)
    page.goto("http://127.0.0.1:8501",wait_until="domcontentloaded")
    def view(title):
        page.get_by_text(title,exact=True).first.click()
        expect(page.get_by_role("heading",name=title,exact=True)).to_be_visible(timeout=30000)
    def save(name,locator):
        expect(locator).to_be_visible(timeout=30000)
        page.screenshot(path=output/(name+".png"),full_page=True)
    expect(page.get_by_role("heading",name="Payment overview")).to_be_visible(timeout=30000)
    save("01-overview",page.get_by_test_id("stVegaLiteChart").first)
    view("Account activity")
    save("02-account",page.get_by_test_id("stDataFrame").first)
    def api(path):
        with urlopen("http://127.0.0.1:8000" + path) as response:
            return json.load(response)
    account = api("/analytics/entities?group=account&limit=100")[0]["entity"]
    records = api("/transactions?" + urlencode({"account": account, "limit": 100}))
    uuid = max(records, key=lambda row: datetime.fromisoformat(row["transaction"]["occurred_at"]))["transaction"]["id"]
    page.get_by_role("button", name="Investigate selected payment").click()
    expect(page.get_by_role("heading",name="Investigate payment",exact=True)).to_be_visible()
    page.get_by_text("Payment and scoring evidence",exact=True).click()
    expect(page.get_by_text(uuid,exact=False).last).to_be_visible()
    save("03-investigation",page.get_by_text("Review history",exact=True))
    page.get_by_role("button",name="View account activity").click()
    expect(page.get_by_role("heading",name="Account activity",exact=True)).to_be_visible()
    expect(page.get_by_role("button",name="Investigate selected payment")).to_be_visible()
    field = page.get_by_role("combobox").first
    field.fill("no-such-synthetic-account")
    field.press("Enter")
    expect(page.get_by_text("No ledger payments found",exact=False)).to_be_visible()
    view("Business analytics")
    save("04-business",page.get_by_test_id("stVegaLiteChart").first)
    view("Engineering health")
    expect(page.get_by_test_id("stMetricValue").nth(1)).to_have_text(f"{count:,}")
    if "sentinel_spark_batch_duration_seconds" not in metrics:
        expect(page.get_by_text("To see Spark samples",exact=False)).to_be_visible()
    save("05-health",page.get_by_text("Spark rows per second",exact=True))
    view("Historical model")
    expect(page.get_by_test_id("stMetricValue").first).to_have_text("2,641")
    save("06-model",page.get_by_test_id("stVegaLiteChart").first)
    browser.close()
