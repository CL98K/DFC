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
        await pg.goto(BASE+"/service-logs"); await pg.wait_for_timeout(3000)
        txt=await pg.inner_text("body")
        for k in ["dfc-api","dfc-scheduler","dfc-resource","dfc-node","dfc-monitor","运行中","未启动","未知"]:
            print(k, txt.count(k))
        await pg.screenshot(path=".tmp/ui_pages/status_now.png", full_page=True)
        print("ERR", errs[:3])
        await b.close()
asyncio.run(main())
