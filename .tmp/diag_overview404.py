# -*- coding: utf-8 -*-
import json, urllib.request
from playwright.sync_api import sync_playwright

BASE = "http://localhost:5173"
req = urllib.request.Request(BASE + "/api/v1/auth/login",
    data=json.dumps({"account":"admin","password":"Dfc#Admin2026"}).encode(),
    headers={"Content-Type":"application/json"}, method="POST")
token = json.loads(urllib.request.urlopen(req, timeout=10).read().decode("utf-8"))["data"]["token"]

with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    pg = b.new_context(viewport={"width":1600,"height":1000}).new_page()
    pg.add_init_script(f"localStorage.setItem('dfc_token', {json.dumps(token)});localStorage.setItem('dfc_role','super');")
    reqs = []
    pg.on("requestfailed", lambda r: reqs.append(("FAILED", r.url, r.failure)))
    pg.on("response", lambda r: reqs.append((r.status, r.url, "")))
    pg.on("console", lambda m: reqs.append(("console:"+m.type, m.text, m.location)))
    pg.goto(BASE + "/overview", wait_until="networkidle")
    pg.wait_for_timeout(1500)
    for row in reqs:
        if row[0] in ("FAILED",) or (isinstance(row[0], int) and row[0] >= 400) or str(row[0]).startswith("console"):
            print(row)
    b.close()
