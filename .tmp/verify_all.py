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

    page.goto(BASE + "/permissions", wait_until="networkidle")
    page.wait_for_timeout(2000)
    row = page.locator(".users-table .el-table__body tr").first
    role = row.locator("td").nth(2).bounding_box()
    status = row.locator("td").nth(3).bounding_box()
    print("PERM role_y", role and round(role["y"], 1), "status_y", status and round(status["y"], 1))
    page.screenshot(path=str(OUT / "v_perms.png"))

    page.goto(BASE + "/workspaces", wait_until="networkidle")
    page.wait_for_timeout(2000)
    print("WS_DESC", page.locator(".page-desc").inner_text().strip()[:80])
    page.screenshot(path=str(OUT / "v_workspaces.png"))

    page.goto(BASE + "/models", wait_until="networkidle")
    page.wait_for_timeout(2000)
    page.get_by_role("button", name="新建模型").first.click()
    page.wait_for_timeout(1200)
    labels = [x.inner_text().strip() for x in page.locator(".el-dialog:visible .el-form-item__label").all()]
    print("MODEL_LABELS", labels)
    page.screenshot(path=str(OUT / "v_model.png"))
    page.keyboard.press("Escape")

    page.goto(BASE + "/service-logs", wait_until="networkidle")
    page.wait_for_timeout(2500)
    page.locator(".component-card").first.click()
    page.wait_for_timeout(3000)
    times = [t.inner_text().strip() for t in page.locator(".log-scroll .el-table__body tr td:first-child").all()[:8]]
    print("LOG_TIMES", times)
    page.screenshot(path=str(OUT / "v_logs.png"))
    browser.close()
