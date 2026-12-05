# -*- coding: utf-8 -*-
"""R4 三页巡检：/service-logs /workspaces /permissions，0 console error。"""
import json, os, urllib.request
from playwright.sync_api import sync_playwright

BASE = "http://127.0.0.1:18080"
OUT = os.path.join(".tmp", "ui_pages")
os.makedirs(OUT, exist_ok=True)

req = urllib.request.Request(BASE + "/api/v1/auth/login",
    data=json.dumps({"account": "admin", "password": "Dfc#Admin2026"}).encode(),
    headers={"Content-Type": "application/json"})
TOKEN = json.load(urllib.request.urlopen(req))["data"]["token"]

ROUTES = [("r4_service_logs", "/service-logs"), ("r4_workspaces", "/workspaces"), ("r4_permissions", "/permissions")]
report = []

with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    for name, path in ROUTES:
        pg = b.new_page(viewport={"width": 1600, "height": 1000})
        logs = []
        bad = []
        pg.on("console", lambda m: logs.append(m.type + ": " + m.text) if m.type in ("error", "warning") else None)
        pg.on("pageerror", lambda e: logs.append("pageerror: " + str(e)))
        pg.on("response", lambda r: bad.append("%d %s" % (r.status, r.url)) if r.status >= 400 else None)
        pg.add_init_script(
            "localStorage.setItem('dfc_token', %s); localStorage.setItem('dfc_role', 'super');" % json.dumps(TOKEN))
        pg.goto(BASE + path, wait_until="domcontentloaded")
        pg.wait_for_timeout(2500)
        text = pg.inner_text("body")
        shot = os.path.join(OUT, name + ".png")
        pg.screenshot(path=shot, full_page=True)
        report.append({"route": path, "chars": len(text), "blank": len(text.strip()) < 30,
                       "errs": logs, "bad": bad, "shot": shot})
        pg.close()

    # 系统状态页文案抽查
    pg = b.new_page(viewport={"width": 1600, "height": 1000})
    pg.add_init_script(
        "localStorage.setItem('dfc_token', %s); localStorage.setItem('dfc_role', 'super');" % json.dumps(TOKEN))
    pg.goto(BASE + "/service-logs", wait_until="domcontentloaded")
    pg.wait_for_timeout(2500)
    body = pg.inner_text("body")
    checks = {
        "has_instance_word": "实例" in body,
        "has_evidence_word": "证据" in body,
        "has_run_ready": "运行中 · 就绪" in body,
        "has_not_started": "未启动 / 没有心跳" in body,
        "has_unknown": "未知" in body,
        "has_deps_block": "依赖服务" in body,
        "has_deps_pg": "数据库 PostgreSQL" in body,
    }
    print("CHECKS", json.dumps(checks, ensure_ascii=False))
    pg.close()
    b.close()

for r in report:
    print("%s chars=%d blank=%s errs=%d bad=%d shot=%s" % (r["route"], r["chars"], r["blank"], len(r["errs"]), len(r["bad"]), r["shot"]))
    for e in r["errs"]:
        print("  CONSOLE", e)
    for x in r["bad"]:
        print("  BAD", x)
json.dump(report, open(os.path.join(".tmp", "r4_audit.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
