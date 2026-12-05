import json, urllib.request
from playwright.sync_api import sync_playwright
req = urllib.request.Request("http://127.0.0.1:18080/api/v1/auth/login",
    data=json.dumps({"account":"admin","password":"Dfc#Admin2026"}).encode(),
    headers={"Content-Type":"application/json"})
token=json.load(urllib.request.urlopen(req))["data"]["token"]
with sync_playwright() as p:
    b=p.chromium.launch(channel="chrome", headless=True)
    pg=b.new_page(viewport={"width":1500,"height":1000})
    errs=[]
    pg.on("console", lambda m: errs.append(m.text) if m.type=="error" else None)
    pg.add_init_script(f"localStorage.setItem('dfc_token', {json.dumps(token)})")
    pg.goto("http://127.0.0.1:18080/service-logs", wait_until="networkidle")
    pg.wait_for_timeout(1500)
    pg.screenshot(path=".tmp/ui_pages/status_with_deps.png", full_page=True)
    print("DEPS_CARD:", pg.locator(".deps-card").count())
    print("TEXT:", pg.locator(".deps-card").inner_text()[:200] if pg.locator(".deps-card").count() else "")
    print("ERRORS:", errs[:3])
    b.close()
