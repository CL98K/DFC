# -*- coding: utf-8 -*-
"""真实服务(18080)交互巡检：系统状态页、节点 404、权限矩阵 service_log。"""
import json, os, urllib.request
from playwright.sync_api import sync_playwright

BASE = "http://127.0.0.1:18080"
OUT = r"C:\Users\black\Desktop\WorkerSpace\DFC\.tmp\ui_pages"
os.makedirs(OUT, exist_ok=True)

req = urllib.request.Request(
    BASE + "/api/v1/auth/login",
    data=json.dumps({"account": "admin", "password": "Dfc#Admin2026"}).encode(),
    headers={"Content-Type": "application/json"})
login = json.load(urllib.request.urlopen(req))
TOKEN = login["data"]["token"]

report = []

def record(name, pg, extra=""):
    body = pg.inner_text("body")
    shot = os.path.join(OUT, name + ".png")
    pg.screenshot(path=shot, full_page=True)
    report.append({"name": name, "chars": len(body), "shot": shot, "extra": extra})
    print(name, "chars", len(body), extra)

with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    ctx = b.new_context(viewport={"width": 1600, "height": 1100})
    ctx.add_init_script(
        "localStorage.setItem('dfc_token','%s');localStorage.setItem('dfc_role','super');" % TOKEN)
    pg = ctx.new_page()
    errs, bad = [], []
    pg.on("console", lambda m: errs.append(m.type + ": " + m.text) if m.type in ("error", "warning") else None)
    pg.on("pageerror", lambda e: errs.append("pageerror: " + str(e)))
    pg.on("response", lambda r: bad.append(str(r.status) + " " + r.url) if r.status >= 400 else None)

    # 1) 系统状态页：五个控制服务 + 菜单名
    pg.goto(BASE + "/service-logs", wait_until="networkidle")
    pg.wait_for_timeout(1500)
    body = pg.inner_text("body")
    names = ["dfc-api", "dfc-scheduler", "dfc-resource", "dfc-node", "dfc-monitor"]
    print("services rows", {n: (n in body) for n in names})
    print("menu 系统状态", body.count("系统状态"))
    record("status_services", pg, "all_unknown=%s" % (body.count("尚未采集到可信证据") >= 5))

    # 2) 首行「查看日志」：instance 为空 → 实例不一致提示
    pg.locator("button:has-text('查看日志')").first.click()
    pg.wait_for_timeout(1000)
    body = pg.inner_text("body")
    print("instance_missing hint", "实例不一致" in body or "无日志来源" in body)
    record("status_viewer_no_instance", pg, "no_source_or_mismatch")

    # 3) 节点查询 1：真实 404 → 友好提示
    pg.locator("input").first.fill("1")
    pg.locator("button:has-text('查询')").first.click()
    pg.wait_for_timeout(1200)
    body = pg.inner_text("body")
    print("node 404 hint", "节点不存在" in body)
    record("status_node_404", pg, "404_friendly=%s" % ("节点不存在" in body))

    # 4) 权限矩阵：系统状态行可勾选（super 可写，检查开关未 disabled）
    pg.goto(BASE + "/permissions", wait_until="networkidle")
    pg.wait_for_timeout(1500)
    row = pg.locator("tr", has_text="系统状态").first
    row_count = pg.locator("tr", has_text="系统状态").count()
    info = ""
    if row_count:
        html = row.inner_html()
        info = "row_found rows=%d has_switch=%s" % (row_count, ("el-switch" in html))
        sw = row.locator(".el-switch").first
        if sw.count():
            cls = sw.get_attribute("class") or ""
            info += " switch_disabled=%s" % ("is-disabled" in cls)
    print("permissions service_log", info)
    record("status_permissions_row", pg, info)
    print("CONSOLE", json.dumps(errs[:10], ensure_ascii=False))
    print("BAD", json.dumps(bad[:10], ensure_ascii=False))
    b.close()

with open(os.path.join(OUT, "status_check.json"), "w", encoding="utf-8") as f:
    json.dump(report, f, ensure_ascii=False, indent=1)
