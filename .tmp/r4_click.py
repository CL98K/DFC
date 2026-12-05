# -*- coding: utf-8 -*-
"""点选控制服务后日志卡文案抽查（mock 服务状态，真实 sources 为空）。"""
import json, os, urllib.request
from playwright.sync_api import sync_playwright

BASE = "http://127.0.0.1:18080"
OUT = os.path.join(".tmp", "ui_pages")
req = urllib.request.Request(BASE + "/api/v1/auth/login",
    data=json.dumps({"account": "admin", "password": "Dfc#Admin2026"}).encode(),
    headers={"Content-Type": "application/json"})
TOKEN = json.load(urllib.request.urlopen(req))["data"]["token"]

SERVICES = {"items": [
    {"component": c, "instance_id": c + "-0", "liveness": "alive", "readiness": "ready",
     "quality": "valid", "quality_reason": None, "reason_code": None,
     "age_sec": 3, "last_seen_at": "2026-12-02 22:30:00", "stale": False,
     "evidence_source": "reporter", "evidence_revision": 7}
    for c in ["dfc-api", "dfc-scheduler", "dfc-resource", "dfc-node", "dfc-monitor"]],
    "snapshot_revision": 7}

with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    pg = b.new_page(viewport={"width": 1600, "height": 1000})
    logs = []
    pg.on("console", lambda m: logs.append(m.type + ": " + m.text) if m.type in ("error", "warning") else None)
    pg.add_init_script(
        "localStorage.setItem('dfc_token', %s); localStorage.setItem('dfc_role', 'super');" % json.dumps(TOKEN))

    def handle(route):
        url = route.request.url
        if "/system-status/services" in url:
            route.fulfill(status=200, content_type="application/json",
                          body=json.dumps({"code": 0, "data": SERVICES, "message": "ok"}))
        elif "/system-status/dependencies" in url:
            route.fulfill(status=200, content_type="application/json",
                          body=json.dumps({"code": 0, "data": {"items": [], "snapshot_revision": 7}, "message": "ok"}))
        else:
            route.continue_()

    pg.route("**/api/v1/system-status/**", handle)
    pg.goto(BASE + "/service-logs", wait_until="domcontentloaded")
    pg.wait_for_timeout(1800)
    pg.locator(".component-cell").first.click()
    pg.wait_for_timeout(1500)
    body = pg.inner_text("body")
    shot = os.path.join(OUT, "r4_service_logs_card.png")
    pg.screenshot(path=shot, full_page=True)
    print("HAS_CARD", "最近日志" in body, "| ALL_LEVEL", "全部级别" in body,
          "| NO_SOURCE", "无日志来源" in body, "| PROCESS_TERM", "进程标识 API 服务" in body,
          "| ERRORS", logs, "| SHOT", shot)
    b.close()
