# -*- coding: utf-8 -*-
"""探测：fetch/XHR 命中 404 是否产生 console error（用于决定 dependencies 的静默实现）。"""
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
    pg.on("requestfailed", lambda r: logs.append("requestfailed: " + r.url))
    pg.on("response", lambda r: logs.append("resp %d %s" % (r.status, r.url)) if r.status >= 400 else None)
    pg.goto(BASE + "/overview", wait_until="networkidle")
    out = pg.evaluate("""async (tok) => {
      const r = await fetch('/api/v1/system-status/dependencies', {headers: {Authorization: 'Bearer ' + tok}})
      return r.status
    }""", TOKEN)
    pg.wait_for_timeout(800)
    print("FETCH_STATUS", out)
    print("LOGS_FETCH", json.dumps(logs, ensure_ascii=False))
    logs.clear()
    out2 = pg.evaluate("""async (tok) => new Promise((res) => {
      const x = new XMLHttpRequest()
      x.open('GET', '/api/v1/system-status/dependencies')
      x.setRequestHeader('Authorization', 'Bearer ' + tok)
      x.onloadend = () => res(x.status)
      x.send()
    })""", TOKEN)
    pg.wait_for_timeout(800)
    print("XHR_STATUS", out2)
    print("LOGS_XHR", json.dumps(logs, ensure_ascii=False))
    b.close()
