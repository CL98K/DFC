import json, urllib.request
from playwright.sync_api import sync_playwright
req = urllib.request.Request("http://127.0.0.1:18080/api/v1/auth/login",
    data=json.dumps({"account":"admin","password":"Dfc#Admin2026"}).encode(),
    headers={"Content-Type":"application/json","Idempotency-Key":"00000000-0000-4000-8000-0000000000bb"})
token=json.load(urllib.request.urlopen(req))["data"]["token"]
with sync_playwright() as p:
    b=p.chromium.launch(channel="chrome", headless=True)
    pg=b.new_page(viewport={"width":1500,"height":950})
    pg.add_init_script(f"localStorage.setItem('dfc_token', {json.dumps(token)})")
    for route in ["datasources","models","operators","lineage","resources"]:
        pg.goto(f"http://127.0.0.1:18080/{route}", wait_until="networkidle")
        pg.wait_for_timeout(800)
        texts=pg.locator(".page-actions button").all_inner_texts()
        print(route, texts)
        if route=="datasources":
            pg.screenshot(path=".tmp/ui_pages/ds_actions.png")
    b.close()
