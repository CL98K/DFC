# -*- coding: utf-8 -*-
import requests
from playwright.sync_api import sync_playwright

BASE = "http://127.0.0.1:18080"
tok = requests.post(f"{BASE}/api/v1/auth/login", json={"account": "admin", "password": "Dfc#Admin2026"}).json()["data"]["token"]
with sync_playwright() as p:
    br = p.chromium.launch(channel="chrome", headless=True)
    page = br.new_page(viewport={"width": 1500, "height": 950})
    page.goto(f"{BASE}/login")
    page.evaluate("t => localStorage.setItem('dfc_token', t)", tok)
    page.goto(f"{BASE}/resources")
    page.wait_for_load_state("networkidle")
    page.wait_for_timeout(800)
    page.get_by_role("button", name="新建字典").first.click()
    page.wait_for_timeout(1200)
    print("POPPERS:", page.locator(".el-popper").count())
    for i in range(page.locator(".el-popper").count()):
        el = page.locator(".el-popper").nth(i)
        print(i, el.is_visible(), el.bounding_box(), (el.get_attribute("style") or "")[:160], (el.inner_text() or "")[:20])
    cat = page.locator(".el-form-item", has_text="业务分类").locator(".el-select")
    print("CAT_BOX:", cat.bounding_box())
    print("CAT_HTML:", cat.inner_html()[:600])
    br.close()
