import json
import pathlib
import urllib.request
from datetime import datetime

from playwright.sync_api import sync_playwright

BASE = "http://127.0.0.1:18080"
OUT = pathlib.Path(".tmp/ui_pages")
OUT.mkdir(parents=True, exist_ok=True)


def login():
    body = json.dumps({"account": "admin", "password": "Dfc#Admin2026"}).encode()
    req = urllib.request.Request(
        BASE + "/api/v1/auth/login", data=body,
        headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode())["data"]["token"]


token = login()
with sync_playwright() as p:
    browser = p.chromium.launch(channel="chrome", headless=True)
    page = browser.new_page(viewport={"width": 1600, "height": 1000})
    page.goto(BASE + "/", wait_until="domcontentloaded")
    page.evaluate("t => localStorage.setItem('dfc_token', t)", token)

    page.goto(BASE + "/workspaces", wait_until="networkidle")
    page.wait_for_timeout(2000)
    page.screenshot(path=str(OUT / "x_workspaces.png"))

    page.goto(BASE + "/permissions", wait_until="networkidle")
    page.wait_for_timeout(2000)
    page.screenshot(path=str(OUT / "x_perms.png"))

    page.goto(BASE + "/service-logs", wait_until="networkidle")
    page.wait_for_timeout(2500)
    page.locator(".component-cell").first.click()
    page.wait_for_timeout(3500)
    rows = page.locator(".log-scroll .el-table__body tr")
    times = [t.inner_text().strip() for t in rows.locator("td:first-child").all()[:5]]
    print("NOW", datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
    print("LOG_TIMES", times)
    page.screenshot(path=str(OUT / "x_logs.png"))
    browser.close()
