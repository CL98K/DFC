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
        errs=[]
        pg.on("console", lambda m: errs.append(m.text) if m.type=="error" else None)
        await pg.goto(BASE+"/login")
        await pg.evaluate("t=>localStorage.setItem('dfc_token',t)", tok)
        await pg.goto(BASE+"/workspaces"); await pg.wait_for_timeout(2500)
        heads=await pg.eval_on_selector_all(".el-table__header th", "els=>els.map(e=>e.innerText.trim())")
        print("HEADERS", heads)
        print("HAS_UPDATED_COL", any("最近修改" in h for h in heads))
        # 打开第一个空间的业务分类抽屉
        btns=pg.locator("button:has-text('业务分类')")
        n=await btns.count(); print("CAT_BTN", n)
        if n:
            await btns.first.click(); await pg.wait_for_timeout(1500)
            drawer=pg.locator(".el-drawer")
            print("SWITCH_IN_DRAWER", await drawer.locator(".el-switch").count())
            nb=drawer.locator("button:has-text('新建分类')")
            print("CREATE_DISABLED", await nb.first.is_disabled() if await nb.count() else "none")
            print("SHARE_BTN", await drawer.locator("button:has-text('设为共享')").count(), "CANCEL", await drawer.locator("button:has-text('取消共享')").count())
            await pg.screenshot(path=".tmp/ui_pages/w_after.png")
        await pg.goto(BASE+"/workspaces"); await pg.wait_for_timeout(2000)
        await pg.screenshot(path=".tmp/ui_pages/w_list.png")
        print("CONSOLE_ERRORS", errs[:5])
        await b.close()
asyncio.run(main())
