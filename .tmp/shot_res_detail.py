# -*- coding: utf-8 -*-
import requests
from playwright.sync_api import sync_playwright
BASE="http://127.0.0.1:18080"
tok=requests.post(f"{BASE}/api/v1/auth/login",json={"account":"admin","password":"Dfc#Admin2026"}).json()["data"]["token"]
with sync_playwright() as p:
    br=p.chromium.launch(channel="chrome",headless=True,args=["--no-sandbox"])
    pg=br.new_page(viewport={"width":1500,"height":950})
    pg.goto(f"{BASE}/login"); pg.evaluate("t => localStorage.setItem('dfc_token', t)",tok)
    pg.goto(f"{BASE}/resources"); pg.wait_for_load_state("networkidle"); pg.wait_for_timeout(1200)
    pg.locator(".el-table__body tr").first.get_by_text("查看", exact=True).click()
    pg.wait_for_timeout(2000)
    pg.screenshot(path="C:/tmp/res_detail4.png")
    dlg=pg.locator(".el-dialog").filter(has_text="资源详情")
    print("DLG:", dlg.count())
    if dlg.count(): print(dlg.inner_text()[:600])
    br.close()
