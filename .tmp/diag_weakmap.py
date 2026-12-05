import json, urllib.request
from playwright.sync_api import sync_playwright

BASE = "http://127.0.0.1:18080"
req = urllib.request.Request(
    BASE + "/api/v1/auth/login",
    data=json.dumps({"account": "admin", "password": "Dfc#Admin2026"}).encode(),
    headers={"Content-Type": "application/json"},
)
TOKEN = json.load(urllib.request.urlopen(req))["data"]["token"]

PATCH = """
(() => {
  const orig = WeakMap.prototype.set;
  WeakMap.prototype.set = function (k, v) {
    if (k === null || (typeof k !== 'object' && typeof k !== 'function')) {
      console.log('WEAKMAP_BAD_KEY ' + String(k) + ' | ' + new Error().stack);
    }
    return orig.call(this, k, v);
  };
})();
"""

with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    ctx = b.new_context(viewport={"width": 1600, "height": 1000})
    ctx.add_init_script(
        "localStorage.setItem('dfc_token','%s');localStorage.setItem('dfc_role','super');" % TOKEN)
    ctx.add_init_script(PATCH)
    pg = ctx.new_page()
    logs = []
    pg.on("console", lambda m: logs.append(m.type + ": " + m.text))
    pg.goto(BASE + "/permissions", wait_until="networkidle")
    pg.wait_for_timeout(2000)
    for line in logs:
        if "WEAKMAP_BAD_KEY" in line or "weak map" in line.lower():
            print(line[:1200])
    print("total logs", len(logs))
    b.close()
