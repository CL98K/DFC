import json
import pathlib
import urllib.request

from playwright.sync_api import sync_playwright

BASE = "http://127.0.0.1:18080"
OUT = pathlib.Path(".tmp/ui_pages")


def login():
    body = json.dumps({"account": "admin", "password": "Dfc#Admin2026"}).encode()
    req = urllib.request.Request(
        BASE + "/api/v1/auth/login", data=body,
        headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode())["data"]["token"]


with sync_playwright() as p:
    browser = p.chromium.launch(channel="chrome", headless=True)
    page = browser.new_page(viewport={"width": 1600, "height": 1000})
    page.goto(BASE + "/", wait_until="domcontentloaded")
    page.evaluate("t => localStorage.setItem('dfc_token', t)", login())

    page.goto(BASE + "/service-logs", wait_until="networkidle")
    page.wait_for_timeout(2500)
    page.screenshot(path=str(OUT / "s_status_pills.png"))

    page.goto(BASE + "/workspaces", wait_until="networkidle")
    page.wait_for_timeout(2000)
    page.screenshot(path=str(OUT / "s_workspaces.png"))

    page.goto(BASE + "/permissions", wait_until="networkidle")
    page.wait_for_timeout(2000)
    page.screenshot(path=str(OUT / "s_perms.png"))
    browser.close()
