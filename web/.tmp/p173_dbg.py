import os
from playwright.sync_api import sync_playwright

BASE = "http://localhost:5199"
with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    ctx = b.new_context(viewport={"width": 1600, "height": 1000})
    pg = ctx.new_page()
    logs = []
    pg.on("pageerror", lambda e: logs.append("[pageerror] %s" % e))
    pg.on("console", lambda m: logs.append("[%s] %s" % (m.type, m.text)))
    pg.on("requestfailed", lambda r: logs.append("[reqfail] %s %s" % (r.url, r.failure)))
    pg.goto(BASE + "/login", wait_until="load")
    pg.evaluate("() => { try { localStorage.removeItem('dfc.model.canvas.left'); localStorage.removeItem('dfc.model.canvas.right'); } catch (e) {} }")
    pg.reload(wait_until="load")
    pg.fill('input[placeholder="账号"]', "admin")
    pg.fill('input[placeholder="口令"]', "Lead#UI15x")
    pg.click("button.submit")
    pg.wait_for_url(lambda u: "/login" not in u, timeout=20000)
    pg.goto(BASE + "/models/mdl_835ea2914012", wait_until="networkidle")
    pg.wait_for_timeout(3000)
    print("URL:", pg.url)
    print("nodes:", pg.locator(".canvas .node").count(), "| .node:", pg.locator(".node").count(),
          "| .canvas:", pg.locator(".canvas").count(), "| .gc-shell:", pg.locator(".gc-shell").count())
    body = pg.inner_text("body")
    print("BODY(tail 1200):", body[-1200:].replace("\n", " | "))
    for l in logs[-15:]:
        print(l[:300])
    b.close()
