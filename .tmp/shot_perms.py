import json
import pathlib
import urllib.request

from playwright.sync_api import sync_playwright

BASE = "http://127.0.0.1:18080"
OUT = pathlib.Path(".tmp/ui_pages")
OUT.mkdir(parents=True, exist_ok=True)


def login():
    body = json.dumps({"account": "admin", "password": "Dfc#Admin2026"}).encode()
    req = urllib.request.Request(
        BASE + "/api/v1/auth/login",
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=20) as resp:
        payload = json.loads(resp.read().decode())
    return payload["data"]["token"]


token = login()

with sync_playwright() as p:
    browser = p.chromium.launch(channel="chrome", headless=True)
    page = browser.new_page(viewport={"width": 1600, "height": 1000})
    page.goto(BASE + "/", wait_until="domcontentloaded")
    page.evaluate("t => localStorage.setItem('dfc_token', t)", token)
    page.goto(BASE + "/permissions", wait_until="networkidle")
    page.wait_for_timeout(2500)
    rows = page.locator(".el-table__body tr")
    print("ROWS", rows.count())
    for i in range(min(rows.count(), 3)):
        role = rows.nth(i).locator("td").nth(2).bounding_box()
        status = rows.nth(i).locator("td").nth(3).bounding_box()
        print("row", i, "role", role and round(role["y"], 1), "status", status and round(status["y"], 1))
    page.screenshot(path=str(OUT / "perms_users.png"), full_page=False)
    browser.close()
