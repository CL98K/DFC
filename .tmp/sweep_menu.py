import asyncio
from playwright.async_api import async_playwright

BASE = "http://127.0.0.1:18080"

async def main():
    async with async_playwright() as p:
        b = await p.chromium.launch(channel="chrome", headless=True)
        pg = await (await b.new_context(viewport={"width": 1440, "height": 900})).new_page()
        bad, errs = [], []
        pg.on("response", lambda r: bad.append((r.status, r.url)) if r.status >= 400 else None)
        pg.on("console", lambda m: errs.append(f"[{m.type}] {m.text}") if m.type == "error" else None)
        pg.on("pageerror", lambda e: errs.append(f"[pageerror] {e}"))
        await pg.goto(BASE + "/login"); await pg.wait_for_timeout(1000)
        await pg.locator("input").nth(0).fill("admin")
        await pg.locator("input[type=password]").fill("Dfc#Admin2026")
        await pg.locator("button", has_text="登录").first.click()
        await pg.wait_for_timeout(2500)
        print("url", pg.url)
        items = await pg.locator(".el-menu-item, .menu-item, aside a").all_inner_texts()
        print("menu:", [t.strip().replace("\n", " ") for t in items if t.strip()])
        links = await pg.locator("aside a, .el-menu-item").count()
        print("menu count", links)
        # click each menu entry, watch url change
        for i in range(links):
            el = pg.locator("aside a, .el-menu-item").nth(i)
            try:
                txt = (await el.inner_text()).strip().replace("\n", " ")
            except Exception:
                continue
            before = pg.url
            try:
                await el.click(timeout=1500)
            except Exception as ex:
                print(f"CLICK-ERR {txt}: {str(ex)[:60]}")
                continue
            await pg.wait_for_timeout(1200)
            print(f"menu[{i}] {txt:8s} -> {pg.url.replace(BASE,'')} changed={pg.url != before}")
        await pg.wait_for_timeout(800)
        print("BAD RESPONSES:", bad[:20])
        print("ERRORS:", errs[:20])
        await b.close()

asyncio.run(main())
