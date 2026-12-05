# -*- coding: utf-8 -*-
import requests
from playwright.sync_api import sync_playwright
BASE="http://127.0.0.1:18080"
tok=requests.post(f"{BASE}/api/v1/auth/login",json={"account":"admin","password":"Dfc#Admin2026"}).json()["data"]["token"]
with sync_playwright() as p:
    br=p.chromium.launch(channel="chrome",headless=True,args=["--no-sandbox"])
    pg=br.new_page(viewport={"width":1500,"height":950})
    pg.goto(f"{BASE}/login"); pg.evaluate("t => localStorage.setItem('dfc_token', t)",tok)
    pg.goto(f"{BASE}/models/mdl_d9b246038108"); pg.wait_for_load_state("networkidle"); pg.wait_for_timeout(2000)
    for b in pg.get_by_role("button").all():
        t=b.inner_text().strip()
        if t: print("BTN:", t[:20], "disabled=", b.is_disabled())
    pg.get_by_role("button", name="放开始节点").click(); pg.wait_for_timeout(1000)
    pg.screenshot(path="C:/tmp/model_canvas1.png")
    print("NODES:", pg.locator(".vue-flow__node").count())
    b=pg.get_by_role("button", name="放输入节点").first
    print("INPUT_BTN_COUNT:", pg.get_by_role("button", name="放输入节点").count(), "disabled=", b.is_disabled())
    if not b.is_disabled(): b.click(); pg.wait_for_timeout(1200)
    pg.screenshot(path="C:/tmp/model_canvas2.png")
    print("NODES2:", pg.locator(".vue-flow__node").count())
    br.close()
