import asyncio, json
from playwright.async_api import async_playwright

BASE = "http://127.0.0.1:18080"
PAGES = [
    ("概览", "/"), ("业务空间", "/workspaces"), ("数据源", "/datasources"),
    ("模型", "/models"), ("算子", "/operators"), ("资源", "/resources"),
    ("流程", "/flows"), ("节点", "/nodes"), ("执行", "/executions"),
    ("审计", "/audits"), ("告警", "/alerts"), ("权限", "/permissions"),
    ("系统状态", "/system-status"), ("服务日志", "/service-logs"),
    ("设置", "/settings"), ("血缘", "/lineage"), ("调度", "/schedule"),
    ("Bus", "/bus"),
]

async def main():
    async with async_playwright() as p:
        b = await p.chromium.launch(channel="chrome", headless=True)
        ctx = await b.new_context(viewport={"width": 1440, "height": 900})
        pg = await ctx.new_page()
        errs = {}
        pg.on("console", lambda m: errs.setdefault(cur[0], []).append(f"[{m.type}] {m.text}") if m.type in ("error", "warning") else None)
        pg.on("pageerror", lambda e: errs.setdefault(cur[0], []).append(f"[pageerror] {e}"))
        cur = ["login"]
        await pg.goto(BASE + "/login")
        await pg.wait_for_timeout(1200)
        html = await pg.content()
        if "登录" in html:
            texts = await pg.locator("input").count()
            print("login inputs", texts)
            await pg.locator("input").nth(0).fill("admin")
            await pg.locator("input[type=password]").fill("Dfc#Admin2026")
            await pg.locator("button", has_text="登录").first.click()
            await pg.wait_for_timeout(2000)
        print("after login url", pg.url)
        for name, path in PAGES:
            cur[0] = name
            try:
                await pg.goto(BASE + path, wait_until="domcontentloaded")
                await pg.wait_for_timeout(1800)
                blocked = await pg.locator("text=没有权限").count()
                blank = len((await pg.inner_text("body")).strip()) < 10
                # click candidate action buttons
                clicks = []
                for label in ("新建", "刷新", "详情", "更多"):
                    loc = pg.locator(f"button:has-text('{label}'), .el-button:has-text('{label}')")
                    n = min(await loc.count(), 2)
                    for i in range(n):
                        try:
                            await loc.nth(i).click(timeout=800)
                            await pg.wait_for_timeout(500)
                            clicks.append(label)
                            await pg.keyboard.press("Escape")
                            await pg.wait_for_timeout(200)
                        except Exception as ex:
                            clicks.append(f"{label}:ERR {str(ex)[:80]}")
                print(f"{name:6s} {path:14s} url={pg.url.split('#')[-1]:20s} blocked={blocked} blank={blank} clicks={clicks}")
            except Exception as ex:
                print(name, "FAIL", str(ex)[:120])
        await b.close()
        print(json.dumps(errs, ensure_ascii=False, indent=1)[:6000])

asyncio.run(main())
