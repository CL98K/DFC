# -*- coding: utf-8 -*-
import requests
from playwright.sync_api import sync_playwright
BASE="http://127.0.0.1:18080"
tok=requests.post(f"{BASE}/api/v1/auth/login",json={"account":"admin","password":"Dfc#Admin2026"}).json()["data"]["token"]
with sync_playwright() as p:
    br=p.chromium.launch(channel="chrome",headless=True,args=["--no-sandbox"])
    pg=br.new_page(viewport={"width":1500,"height":950})
    pg.goto(f"{BASE}/login"); pg.evaluate("t => localStorage.setItem('dfc_token', t)",tok)
    pg.goto(f"{BASE}/resources"); pg.wait_for_load_state("networkidle"); pg.wait_for_timeout(1000)
    pg.locator(".el-table__body tr").first.get_by_text("查看", exact=True).click()
    pg.wait_for_timeout(1200)
    pg.get_by_role("button", name="发布", exact=True).first.click()
    pg.wait_for_timeout(800)
    box=pg.locator(".el-message-box")
    if box.count():
        txt=box.first.inner_text()
        box.first.get_by_role("button", name="确定").click()
        print("CONFIRM:", txt.replace("\n"," ")[:120])
    pg.wait_for_timeout(2000)
    print("MSG:", pg.locator(".el-message").all_inner_texts()[:3])
    pg.screenshot(path="C:/tmp/res_published.png")
    br.close()
