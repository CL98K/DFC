import json,urllib.request,time
from playwright.sync_api import sync_playwright
B="http://127.0.0.1:18080"
req=urllib.request.Request(B+"/api/v1/auth/login",data=json.dumps({"account":"admin","password":"Dfc#Admin2026"}).encode(),headers={"Content-Type":"application/json"})
tok=json.load(urllib.request.urlopen(req))["data"]["token"]
with sync_playwright() as p:
    b=p.chromium.launch(channel="chrome",headless=True)
    pg=b.new_page(viewport={"width":1500,"height":950})
    pg.goto(B+"/",wait_until="networkidle"); pg.evaluate("t=>localStorage.setItem('dfc_token',t)",tok)
    pg.goto(B+"/permissions",wait_until="networkidle"); time.sleep(1)
    pg.get_by_role("tab",name="角色").click(); time.sleep(1.5)
    print("MATRIX_ROWS", pg.locator(".matrix-table .el-table__row").count())
    body=pg.inner_text("body")
    print("HAS_服务日志", "服务日志" in body, "HAS_系统状态", "系统状态" in body, "SWITCHES", pg.locator(".matrix-table .el-switch").count())
    print("SERVICE_LOG_ID", "service_log" in body)
    pg.screenshot(path=r"C:\tmp\perm_matrix.png", full_page=True)
    pg.goto(B+"/audit",wait_until="networkidle"); time.sleep(1.5)
    print("AUDIT_FIRST_ROW", pg.inner_text(".el-table__body tr:first-child").replace("\n","|")[:150])
    pg.screenshot(path=r"C:\tmp\audit3.png", full_page=True)
    b.close()
