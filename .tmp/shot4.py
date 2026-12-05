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
    pg.goto(f"{BASE}/login"); pg.evaluate("t => localStorage.setItem('dfc_token', t)",tok)
    # 数据源详情 → 表结构 → 预览
    pg.goto(f"{BASE}/datasources"); pg.wait_for_load_state("networkidle"); pg.wait_for_timeout(1200)
    pg.get_by_role("button", name="详情").first.click(); pg.wait_for_timeout(1500)
    pg.screenshot(path="C:/tmp/ds_detail.png")
    try:
        pg.get_by_role("tab", name="表结构").first.click(); pg.wait_for_timeout(1500)
        pg.screenshot(path="C:/tmp/ds_tables.png")
        b=pg.get_by_role("button", name="预览")
        print("PREVIEW2:", b.count())
        if b.count(): b.first.click(); pg.wait_for_timeout(2000); pg.screenshot(path="C:/tmp/ds_preview2.png")
    except Exception as e: print("tab fail", e)
    pg.keyboard.press("Escape"); pg.wait_for_timeout(500)
    # 模型画布放节点
    pg.goto(f"{BASE}/models/mdl_d9b246038108"); pg.wait_for_load_state("networkidle"); pg.wait_for_timeout(1800)
    pg.get_by_role("button", name="放开始节点").click(); pg.wait_for_timeout(1200)
    pg.get_by_role("button", name="放输入节点").click(); pg.wait_for_timeout(1500)
    pg.screenshot(path="C:/tmp/model_canvas.png")
    br.close()
print("BAD:",bad)
