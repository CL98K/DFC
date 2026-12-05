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
    # 算子弹窗复检
    pg.goto(f"{BASE}/operators"); pg.wait_for_load_state("networkidle"); pg.wait_for_timeout(800)
    pg.get_by_role("button", name="新建算子").first.click(); pg.wait_for_timeout(1200)
    print("SPACE_TEXT:", pg.locator(".el-dialog .el-select__selected-item").first.inner_text())
    pg.screenshot(path="C:/tmp/ops_dialog2.png")
    pg.keyboard.press("Escape"); pg.wait_for_timeout(300)
    # 模型详情
    pg.goto(f"{BASE}/models"); pg.wait_for_load_state("networkidle"); pg.wait_for_timeout(1200)
    pg.locator(".el-table__body tr").first.locator("td").first.click(); pg.wait_for_timeout(2800)
    print("URL:", pg.url)
    pg.screenshot(path="C:/tmp/model_detail2.png")
    # 数据源预览
    pg.goto(f"{BASE}/datasources"); pg.wait_for_load_state("networkidle"); pg.wait_for_timeout(1200)
    btns=pg.get_by_role("button", name="预览")
    print("PREVIEW_BTNS:", btns.count())
    if btns.count(): btns.first.click(); pg.wait_for_timeout(1500); pg.screenshot(path="C:/tmp/ds_preview.png")
    br.close()
print("BAD:",bad)
