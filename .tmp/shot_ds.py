import json, urllib.request, asyncio
from playwright.async_api import async_playwright
BASE="http://127.0.0.1:18080"
def login():
    req=urllib.request.Request(BASE+"/api/v1/auth/login", data=json.dumps({"account":"admin","password":"Dfc#Admin2026"}).encode(), headers={"Content-Type":"application/json"})
    return json.load(urllib.request.urlopen(req))["data"]["token"]
async def main():
    tok=login()
    async with async_playwright() as p:
        b=await p.chromium.launch(channel="chrome", headless=True)
        pg=await b.new_page(viewport={"width":1500,"height":950})
        errs=[]; pg.on("console", lambda m: errs.append(m.text) if m.type=="error" else None)
        await pg.goto(BASE+"/login")
        await pg.evaluate("t=>localStorage.setItem('dfc_token',t)", tok)
        await pg.goto(BASE+"/datasources"); await pg.wait_for_timeout(2500)
        btn = pg.locator("button:has-text('新建数据源')").first
        await btn.click(); await pg.wait_for_timeout(1200)
        txt = await pg.inner_text(".el-dialog")
        print("HAS_LOOPBACK_HINT", "127.0.0.1" in txt)
        print("LABEL_CRED", [l for l in txt.split("\n") if "口令" in l or "凭据" in l])
        await pg.screenshot(path=".tmp/ui_pages/ds_dialog.png")
        print("ERR", errs[:3])
        await b.close()
asyncio.run(main())
