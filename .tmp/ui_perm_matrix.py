# -*- coding: utf-8 -*-
"""权限矩阵：系统状态(service_log) 行是否可对 normal/自定义角色勾选。"""
import json, os, urllib.request
from playwright.sync_api import sync_playwright

BASE = "http://127.0.0.1:18080"
OUT = r"C:\Users\black\Desktop\WorkerSpace\DFC\.tmp\ui_pages"
req = urllib.request.Request(BASE + "/api/v1/auth/login",
    data=json.dumps({"account": "admin", "password": "Dfc#Admin2026"}).encode(),
    headers={"Content-Type": "application/json"})
TOKEN = json.load(urllib.request.urlopen(req))["data"]["token"]

with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    ctx = b.new_context(viewport={"width": 1600, "height": 1400})
    ctx.add_init_script("localStorage.setItem('dfc_token','%s');localStorage.setItem('dfc_role','super');" % TOKEN)
    pg = ctx.new_page()
    errs = []
    pg.on("console", lambda m: errs.append(m.type + ": " + m.text) if m.type in ("error", "warning") else None)
    pg.goto(BASE + "/permissions", wait_until="networkidle")
    pg.wait_for_timeout(1200)
    pg.get_by_role("tab", name="模块权限").click()
    pg.wait_for_timeout(1200)
    # 搜索框过滤，只剩 service_log 行
    pg.locator("input[placeholder*='按模块名筛选']").first.fill("系统状态")
    pg.wait_for_timeout(600)
    rows = pg.locator(".matrix-table tbody tr")
    print("filtered rows", rows.count())
    row = rows.first
    headers = pg.locator(".matrix-table thead th").all_inner_texts()
    print("headers", [h.replace("\n", " ") for h in headers])
    sw = row.locator(".el-switch")
    print("switch count", sw.count(), "row text", row.inner_text().replace("\n", " | "))
    for i in range(sw.count()):
        cls = sw.nth(i).get_attribute("class") or ""
        print("switch", i, "disabled", "is-disabled" in cls, "checked", "is-checked" in cls)
    pg.screenshot(path=os.path.join(OUT, "status_permissions_matrix.png"), full_page=True)
    print("shot", os.path.join(OUT, "status_permissions_matrix.png"))
    print("CONSOLE", json.dumps(errs[:8], ensure_ascii=False))
    b.close()
