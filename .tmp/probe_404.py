# -*- coding: utf-8 -*-
import requests
from playwright.sync_api import sync_playwright
BASE="http://127.0.0.1:18080"
tok=requests.post(f"{BASE}/api/v1/auth/login",json={"account":"admin","password":"Dfc#Admin2026"}).json()["data"]["token"]
bad=[]
with sync_playwright() as p:
    br=p.chromium.launch(channel="chrome",headless=True,args=["--no-sandbox"])
    pg=br.new_page(viewport={"width":1500,"height":950})
    pg.on("response",lambda r: bad.append((r.status,r.url)) if r.status>=400 else None)
    pg.goto(f"{BASE}/login")
    pg.evaluate("t => localStorage.setItem('dfc_token', t)",tok)
    pg.goto(f"{BASE}/resources"); pg.wait_for_load_state("networkidle"); pg.wait_for_timeout(1500)
    pg.locator(".el-table__body tr").first.click(); pg.wait_for_timeout(2500)
    pg.screenshot(path="C:/tmp/res_detail3.png")
    br.close()
print("BAD:",bad)
