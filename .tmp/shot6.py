# -*- coding: utf-8 -*-
import requests
from playwright.sync_api import sync_playwright
BASE="http://127.0.0.1:18080"
tok=requests.post(f"{BASE}/api/v1/auth/login",json={"account":"admin","password":"Dfc#Admin2026"}).json()["data"]["token"]
with sync_playwright() as p:
    br=p.chromium.launch(channel="chrome",headless=True,args=["--no-sandbox"])
    pg=br.new_page(viewport={"width":1500,"height":950})
    pg.goto(f"{BASE}/login"); pg.evaluate("t => localStorage.setItem('dfc_token', t)",tok)
    pg.goto(f"{BASE}/models/mdl_d9b246038108"); pg.wait_for_load_state("networkidle"); pg.wait_for_timeout(2500)
    print("HAS_INPUT:", "放输入节点" in pg.content())
    print("BTNS:", [t.strip() for t in pg.locator("button").all_inner_texts() if t.strip()][:15])
    print("NODES:", pg.locator(".vue-flow__node").count())
    pg.get_by_text("放开始节点", exact=True).click(); pg.wait_for_timeout(1200)
    print("NODES2:", pg.locator(".vue-flow__node").count())
    print("HAS_INPUT2:", "放输入节点" in pg.content())
    pg.screenshot(path="C:/tmp/model_canvas1.png")
    br.close()
