import requests, time
from playwright.sync_api import sync_playwright

BASE = "http://127.0.0.1:18080"
tok = requests.post(f"{BASE}/api/v1/auth/login", json={"account": "admin", "password": "Dfc#Admin2026"}, timeout=10).json()["data"]["token"]
h = {"Authorization": f"Bearer {tok}"}
rows = requests.get(f"{BASE}/api/v1/models", headers=h, timeout=10).json()["data"]
items = rows if isinstance(rows, list) else rows.get("items") or rows.get("rows")
mid = items[0]["id"]
print("model", mid)

with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True, args=["--force-device-scale-factor=1.25"])
    pg = b.new_page(viewport={"width": 1500, "height": 950})
    pg.goto(f"{BASE}/login")
    pg.evaluate("t => localStorage.setItem('dfc_token', t)", tok)
    pg.goto(f"{BASE}/models/{mid}")
    pg.wait_for_timeout(2500)
    print("secs", pg.locator(".pbranch.d0").count())
    print(pg.locator(".pbranch.d0 .pb-label").all_inner_texts()[:6])
    # 展开内置算子的第一个分类
    heads = pg.locator(".pbranch.d1 .pb-head, .pbranch.d2 .pb-head")
    print("heads", heads.count())
    if heads.count():
        open("/tmp/pal_heads.txt","w",encoding="utf-8").write("\n".join(heads.all_inner_texts()[:10]))
        heads.nth(1).click()
        pg.wait_for_timeout(400)
    pg.screenshot(path="/tmp/palette.png", full_page=False)
    print("shot ok")
    b.close()
