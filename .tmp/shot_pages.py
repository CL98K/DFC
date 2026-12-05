# -*- coding: utf-8 -*-
import requests
from playwright.sync_api import sync_playwright
BASE="http://127.0.0.1:18080"
tok=requests.post(f"{BASE}/api/v1/auth/login",json={"account":"admin","password":"Dfc#Admin2026"}).json()["data"]["token"]
bad=[]
def shot(pg,name):
    pg.screenshot(path=f"C:/tmp/{name}.png"); print("SHOT",name)
with sync_playwright() as p:
    br=p.chromium.launch(channel="chrome",headless=True,args=["--no-sandbox"])
    pg=br.new_page(viewport={"width":1500,"height":950})
    pg.on("response",lambda r: bad.append((r.status,r.url)) if r.status>=400 else None)
    pg.goto(f"{BASE}/login"); pg.evaluate("t => localStorage.setItem('dfc_token', t)",tok)
    # 算子
    pg.goto(f"{BASE}/operators"); pg.wait_for_load_state("networkidle"); pg.wait_for_timeout(1000)
    shot(pg,"ops_list")
    pg.get_by_role("button", name="新建算子").first.click(); pg.wait_for_timeout(800)
    shot(pg,"ops_dialog")
    pg.keyboard.press("Escape"); pg.wait_for_timeout(300)
    # 模型详情
    pg.goto(f"{BASE}/models"); pg.wait_for_load_state("networkidle"); pg.wait_for_timeout(1500)
    shot(pg,"models_list")
    first=pg.locator(".el-table__body tr").first
    cell=first.locator("a, .model-name, td").first
    try:
        pg.locator(".el-table__body tr").first.locator("td").first.click(); pg.wait_for_timeout(2500)
        shot(pg,"model_detail")
    except Exception as e: print("model open fail",e)
    # 数据源
    pg.goto(f"{BASE}/datasources"); pg.wait_for_load_state("networkidle"); pg.wait_for_timeout(1200)
    shot(pg,"ds_list")
    br.close()
print("BAD:",bad)
