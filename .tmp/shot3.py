import json, urllib.request, subprocess, time
B="http://127.0.0.1:18080"
def post(p,body,tok=None):
    req=urllib.request.Request(B+p,data=json.dumps(body).encode(),headers={"Content-Type":"application/json",**({"Authorization":"Bearer "+tok} if tok else {})})
    return json.load(urllib.request.urlopen(req,timeout=10))
tok=post("/api/v1/auth/login",{"account":"admin","password":"Dfc#Admin2026"})["data"]["token"]
rows=json.load(urllib.request.urlopen(urllib.request.Request(B+"/api/v1/audits?size=5",headers={"Authorization":"Bearer "+tok})))["data"]["items"]
print("AUDIT_TIME", [r.get("created_at") for r in rows][:3])
from playwright.sync_api import sync_playwright
with sync_playwright() as p:
    b=p.chromium.launch(channel="chrome",headless=True)
    pg=b.new_page(viewport={"width":1500,"height":950})
    bad=[]
    pg.on("response", lambda r: bad.append((r.status,r.url)) if r.status>=400 and "/api/" in r.url else None)
    pg.goto(B+"/", wait_until="networkidle")
    pg.evaluate("t => localStorage.setItem('dfc_token', t)", tok)
    pg.goto(B+"/audit", wait_until="networkidle"); time.sleep(1.5)
    print("AUDIT_HEAD", pg.inner_text("thead")[:80].replace("\n","|"))
    print("AUDIT_ROW", pg.inner_text("tbody tr:first-child")[:120].replace("\n","|"))
    pg.screenshot(path=r"C:\tmp\audit2.png", full_page=True)
    pg.goto(B+"/alerts", wait_until="networkidle"); time.sleep(1.5)
    pg.screenshot(path=r"C:\tmp\alerts2.png", full_page=True)
    print("ALERT_TXT", pg.inner_text("body")[:200].replace("\n","|"))
    pg.goto(B+"/permissions", wait_until="networkidle"); time.sleep(1.5)
    rowsn=pg.locator(".el-table__body tr").count() if pg.locator(".el-table__body").count() else -1
    print("PERM_MODULE_ROWS", rowsn, "HAS_LOG", "服务日志" in pg.inner_text("body"))
    pg.screenshot(path=r"C:\tmp\perm2.png", full_page=True)
    pg.goto(B+"/models/mdl_d9b246038108", wait_until="networkidle"); time.sleep(2)
    print("PILLS", [t.strip() for t in pg.locator(".pill").all_inner_texts()][:8])
    print("BAD", bad[:5])
    b.close()
