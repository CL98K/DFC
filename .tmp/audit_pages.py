import json, os, urllib.request
from playwright.sync_api import sync_playwright

BASE = "http://127.0.0.1:18080"
OUT = r"C:\Users\black\Desktop\WorkerSpace\DFC\.tmp\ui_pages"
os.makedirs(OUT, exist_ok=True)

req = urllib.request.Request(
    BASE + "/api/v1/auth/login",
    data=json.dumps({"account": "admin", "password": "Dfc#Admin2026"}).encode(),
    headers={"Content-Type": "application/json"},
)
login = json.load(urllib.request.urlopen(req))
TOKEN = login["data"]["token"]
print("token ok", TOKEN[:12])

ROUTES = ["/overview", "/datasources", "/models", "/operators", "/lineage", "/resources",
          "/flows", "/executions", "/nodes", "/bus", "/workspaces", "/permissions",
          "/audits", "/alerts", "/service-logs", "/schedule", "/settings", "/password"]

report = []
with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    ctx = b.new_context(viewport={"width": 1600, "height": 1000})
    ctx.add_init_script(
        "localStorage.setItem('dfc_token','%s');localStorage.setItem('dfc_role','super');" % TOKEN)
    pg = ctx.new_page()
    errs, bad = [], []
    pg.on("console", lambda m: errs.append(m.type + ": " + m.text) if m.type in ("error", "warning") else None)
    pg.on("pageerror", lambda e: errs.append("pageerror: " + str(e)))
    pg.on("response", lambda r: bad.append(str(r.status) + " " + r.url) if r.status >= 400 else None)
    for route in ROUTES:
        errs.clear(); bad.clear()
        pg.goto(BASE + "/" + route.lstrip("/"), wait_until="networkidle")
        pg.wait_for_timeout(1200)
        body = pg.inner_text("body")
        blank = len(body.strip()) < 30
        name = route.strip("/").replace("/", "_")
        pg.screenshot(path=os.path.join(OUT, name + ".png"), full_page=True)
        report.append({"route": route, "chars": len(body), "blank": blank,
                       "errs": errs[:6], "bad": bad[:6]})
        print(route, "chars", len(body), "blank", blank, "errs", len(errs), "bad", len(bad))
    b.close()

with open(os.path.join(OUT, "report.json"), "w", encoding="utf-8") as f:
    json.dump(report, f, ensure_ascii=False, indent=1)
fails = [r for r in report if r["blank"] or r["errs"] or r["bad"]]
print("FAIL_PAGES", json.dumps(fails, ensure_ascii=False))
