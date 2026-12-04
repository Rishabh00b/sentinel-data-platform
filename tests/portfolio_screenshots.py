"""Capture each page after it renders actual hosted fixture data."""
import json
from pathlib import Path
from playwright.sync_api import expect, sync_playwright

output = Path("dashboard-screenshots")
output.mkdir(exist_ok=True)
fixture = json.loads(Path("state/telemetry/fixture.json").read_text())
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
    field = page.get_by_role("textbox",name="Synthetic account ID")
    field.fill(fixture["account"])
    field.press("Enter")
    save("02-account",page.get_by_test_id("stDataFrame").first)
    view("Investigate payment")
    field = page.get_by_role("textbox",name="Payment UUID")
    field.fill(fixture["id"])
    field.press("Enter")
    save("03-investigation",page.get_by_text("Review history",exact=True))
    view("Business analytics")
    save("04-business",page.get_by_test_id("stVegaLiteChart").first)
    view("Engineering health")
    save("05-health",page.get_by_text("Spark rows per second",exact=True))
    view("Historical model")
    expect(page.get_by_test_id("stMetricValue").first).to_have_text("2,641")
    save("06-model",page.get_by_test_id("stVegaLiteChart").first)
    browser.close()
