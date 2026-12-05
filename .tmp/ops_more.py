import asyncio, json
from playwright.async_api import async_playwright

BASE="http://127.0.0.1:18080"

async def main():
    async with async_playwright() as p:
        b=await p.chromium.launch(channel="chrome", headless=True)
        pg=await b.new_page(viewport={"width":1440,"height":900})
        r=await pg.request.post(BASE+"/api/v1/auth/login", data={"username":"admin","password":"Dfc#Admin2026"})
        tok=(await r.json())["token"]
        await pg.goto(BASE+"/login")
        await pg.evaluate("t=>localStorage.setItem('dfc_token',t)", tok)
        await pg.goto(BASE+"/operators")
        await pg.wait_for_timeout(2500)
        rows=await pg.locator(".el-table__body-wrapper tbody tr").count()
        print("rows",rows)
        for i in range(min(rows,14)):
            row=pg.locator(".el-table__body-wrapper tbody tr").nth(i)
            txt=(await row.inner_text()).replace("\n"," / ")
            print(i,txt[:120])
        # click 更多 on first user row? click all rows' 更多 and see menu items
        for i in range(min(rows,14)):
            btn=pg.locator(".el-table__body-wrapper tbody tr").nth(i).locator("text=更多")
            if await btn.count()==0: 
                print(i,"no more button"); continue
            await btn.first.click()
            await pg.wait_for_timeout(300)
            items=await pg.locator(".el-dropdown-menu:visible .el-dropdown-menu__item").all_inner_texts()
            print(i,"menu",items)
            await pg.keyboard.press("Escape")
            await pg.wait_for_timeout(150)
        await pg.screenshot(path="/tmp/ops_more.png", full_page=False)
        await b.close()

asyncio.run(main())
