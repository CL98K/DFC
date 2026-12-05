# -*- coding: utf-8 -*-
"""探测：same-origin no-cors fetch 命中 404 是否产生 console error / 能否读到状态。"""
import json, urllib.request
from playwright.sync_api import sync_playwright

BASE = "http://127.0.0.1:18080"
req = urllib.request.Request(BASE + "/api/v1/auth/login",
    data=json.dumps({"account": "admin", "password": "Dfc#Admin2026"}).encode(),
    headers={"Content-Type": "application/json"})
TOKEN = json.load(urllib.request.urlopen(req))["data"]["token"]

with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    pg = b.new_page()
    logs = []
    pg.on("console", lambda m: logs.append(m.type + ": " + m.text))
    pg.on("response", lambda r: logs.append("resp %d %s" % (r.status, r.url)) if r.status >= 400 else None)
    pg.goto(BASE + "/overview", wait_until="networkidle")
    logs.clear()
    out = pg.evaluate("""async () => {
      try {
        const r = await fetch('/api/v1/system-status/dependencies', {mode: 'no-cors', cache: 'no-store'})
        return {type: r.type, status: r.status, ok: r.ok}
      } catch (e) { return {error: String(e)} }
    }""")
    pg.wait_for_timeout(800)
    print("NOCORS", json.dumps(out, ensure_ascii=False), "LOGS", json.dumps(logs, ensure_ascii=False))
    b.close()
