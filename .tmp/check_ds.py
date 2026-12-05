import json, urllib.request
from playwright.sync_api import sync_playwright

def login():
    req = urllib.request.Request("http://127.0.0.1:18080/api/v1/auth/login",
        data=json.dumps({"account":"admin","password":"Dfc#Admin2026"}).encode(),
        headers={"Content-Type":"application/json"})
    return json.load(urllib.request.urlopen(req))["data"]["token"]

token=login()
with sync_playwright() as p:
    b=p.chromium.launch(channel="chrome", headless=True)
    pg=b.new_page(viewport={"width":1500,"height":950})
    errs=[]
    pg.on("console", lambda m: errs.append(m.text) if m.type=="error" else None)
    pg.add_init_script(f"localStorage.setItem('dfc_token', {json.dumps(token)})")
    pg.goto("http://127.0.0.1:18080/datasources", wait_until="networkidle")
    pg.wait_for_timeout(1200)
    pg.get_by_role("button", name="新建数据源").first.click()
    pg.wait_for_timeout(800)
    pg.screenshot(path=".tmp/ui_pages/ds_form_mysql.png")
    # 切到 PostgreSQL 看排版
    pg.locator(".el-dialog .el-select").last.click()
    pg.wait_for_timeout(300)
    pg.get_by_text("PostgreSQL", exact=True).last.click()
    pg.wait_for_timeout(500)
    pg.screenshot(path=".tmp/ui_pages/ds_form_pg.png")
    # 切到 MongoDB
    pg.locator(".el-dialog .el-select").last.click()
    pg.wait_for_timeout(300)
    pg.get_by_text("MongoDB", exact=True).last.click()
    pg.wait_for_timeout(500)
    pg.screenshot(path=".tmp/ui_pages/ds_form_mongo.png")
    labels=pg.locator(".el-dialog .el-form-item__label").all_inner_texts()
    print("LABELS:", labels)
    print("ERRORS:", errs[:3])
    b.close()
