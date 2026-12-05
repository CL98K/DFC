import json, pathlib
from playwright.sync_api import sync_playwright
B="http://127.0.0.1:18080"; OUT=pathlib.Path(".tmp/ui_pages"); OUT.mkdir(parents=True, exist_ok=True)
with sync_playwright() as p:
    b=p.chromium.launch(channel="chrome", headless=True)
    pg=b.new_page(viewport={"width":1600,"height":1000})
    pg.goto(B+"/", wait_until="networkidle")
    pg.wait_for_timeout(800)
    pg.goto(B+"/models", wait_until="networkidle"); pg.wait_for_timeout(2500)
    pg.get_by_role("button", name="新建模型").first.click()
    pg.wait_for_timeout(1500)
    labels=[x.inner_text().strip() for x in pg.locator(".el-dialog:visible .el-form-item__label").all()]
    print("LABELS", labels)
    pg.screenshot(path=str(OUT/"model_create.png"), full_page=False)
    pg.keyboard.press("Escape")
    pg.goto(B+"/service-logs", wait_until="networkidle"); pg.wait_for_timeout(2500)
    pg.locator(".component-card").first.click(); pg.wait_for_timeout(3000)
    times=[t.inner_text().strip() for t in pg.locator(".log-scroll .el-table__body tr td:first-child").all()[:6]]
    print("LOG_TIMES", times)
    pg.screenshot(path=str(OUT/"logs_now.png"), full_page=False)
    b.close()
