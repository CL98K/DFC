import json, urllib.request
from playwright.sync_api import sync_playwright
req = urllib.request.Request("http://127.0.0.1:18080/api/v1/auth/login",
    data=json.dumps({"account":"admin","password":"Dfc#Admin2026"}).encode(),
    headers={"Content-Type":"application/json","Idempotency-Key":"00000000-0000-4000-8000-0000000000aa"})
token=json.load(urllib.request.urlopen(req))["data"]["token"]
with sync_playwright() as p:
    b=p.chromium.launch(channel="chrome", headless=True)
    pg=b.new_page(viewport={"width":1500,"height":950})
    errs=[]
    pg.on("console", lambda m: errs.append(m.text) if m.type=="error" else None)
    pg.add_init_script(f"localStorage.setItem('dfc_token', {json.dumps(token)})")
    pg.goto("http://127.0.0.1:18080/workspaces", wait_until="networkidle")
    pg.wait_for_timeout(1000)
    pg.get_by_role("button", name="成员").first.click()
    pg.wait_for_timeout(1200)
    pg.screenshot(path=".tmp/ui_pages/members_align.png", full_page=True)
    heads=pg.locator(".el-table__header th").all_inner_texts()
    print("HEADS:", heads)
    print("ERRORS:", errs[:3])
    b.close()
