"""Capture rendered pages after verifying live data in the browser."""
from pathlib import Path
from playwright.sync_api import expect, sync_playwright

output = Path("dashboard-screenshots")
output.mkdir(exist_ok=True)
with sync_playwright() as driver:
    browser = driver.chromium.launch(channel="chrome",headless=True)
    page = browser.new_page(viewport={"width":1440,"height":1000},device_scale_factor=1)
    page.goto("http://127.0.0.1:8501",wait_until="domcontentloaded")
    expect(page.get_by_role("heading",name="Payment overview")).to_be_visible(timeout=30000)
    expect(page.get_by_test_id("stMetricValue").first).to_have_text("4")
    expect(page.get_by_test_id("stVegaLiteChart").first).to_be_visible(timeout=15000)
    page.screenshot(path=output/"payment-overview.png",full_page=True)
    page.get_by_text("Historical model",exact=True).click()
    expect(page.get_by_test_id("stMetricValue").first).to_have_text("2,641")
    expect(page.get_by_test_id("stVegaLiteChart").first).to_be_visible(timeout=15000)
    page.screenshot(path=output/"historical-model.png",full_page=True)
    browser.close()
