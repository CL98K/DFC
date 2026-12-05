# -*- coding: utf-8 -*-
"""第二轮验收截图：菜单分组顺序 / Overview 去组件状态 / 系统状态页点选日志区。"""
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
    ctx = b.new_context(viewport={"width": 1600, "height": 1000})
    ctx.add_init_script("localStorage.setItem('dfc_token','%s');localStorage.setItem('dfc_role','super');" % TOKEN)
    pg = ctx.new_page()
    errs = []
    pg.on("console", lambda m: errs.append(m.type + ": " + m.text) if m.type in ("error", "warning") else None)

    # ① 菜单分组
    pg.goto(BASE + "/overview", wait_until="networkidle")
    pg.wait_for_timeout(1200)
    groups = pg.evaluate("""() => {
      const out = []; let cur = null;
      for (const el of document.querySelector('.nav').children) {
        if (el.classList.contains('nav-group')) { cur = {name: el.textContent.trim(), items: []}; out.push(cur); }
        else if (cur) { const t = el.textContent.trim(); if (t) cur.items.push(t); }
      }
      return out;
    }""")
    print("GROUPS", json.dumps(groups, ensure_ascii=False))
    sys_group = next((g for g in groups if g["name"] == "系统"), None)
    print("SYS_ORDER", sys_group["items"] if sys_group else None)
    pg.screenshot(path=os.path.join(OUT, "r2_sidebar_groups.png"), full_page=False)

    # ② Overview 无组件状态
    body = pg.locator("body").inner_text()
    print("OVERVIEW_HAS_COMPONENT_BLOCK", "组件状态" in body, "| controls", ("控制服务" in body))
    pg.screenshot(path=os.path.join(OUT, "r2_overview_no_components.png"), full_page=True)

    # ③ 系统状态页
    pg.goto(BASE + "/service-logs", wait_until="networkidle")
    pg.wait_for_timeout(1500)
    cells = pg.locator(".component-cell")
    print("SERVICE_CELLS", cells.count(), [cells.nth(i).inner_text().split("\n")[0] for i in range(cells.count())])
    page_text = pg.locator(".page").inner_text()
    for word in ("worker", "report", "NATS", "节点编号", "按节点"):
        print("PAGE_HAS", word, word in page_text)
    pg.screenshot(path=os.path.join(OUT, "r2_service_logs_top.png"), full_page=False)
    cells.first.click()
    pg.wait_for_timeout(1800)
    print("LOG_CARD", pg.locator(".logs-card").count())
    if pg.locator(".logs-card").count():
        print("LOG_CARD_TEXT", pg.locator(".logs-card").inner_text()[:220].replace("\n", " | "))
        pg.locator(".logs-card").screenshot(path=os.path.join(OUT, "r2_service_logs_selected.png"))
    pg.screenshot(path=os.path.join(OUT, "r2_service_logs_selected_full.png"), full_page=True)
    print("CONSOLE", json.dumps(errs[:8], ensure_ascii=False))
    b.close()
