import io, os, json
from playwright.sync_api import sync_playwright

BASE = "http://127.0.0.1:8899"
TOKEN = "tk_lead_probe_20261128"
OUT = os.path.dirname(os.path.abspath(__file__))
rep = []

def say(s):
    rep.append(s)
    print(s)

with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    ctx = b.new_context(viewport={"width": 1600, "height": 1000})
    ctx.add_init_script("localStorage.setItem('dfc_token','%s');localStorage.setItem('dfc_role','super');" % TOKEN)
    pg = ctx.new_page()
    logs = []
    pg.on("console", lambda m: logs.append("[%s] %s" % (m.type, m.text)))
    pg.on("pageerror", lambda e: logs.append("[pageerror] %s" % e))
    pg.goto(BASE + "/nodes", wait_until="networkidle")
    pg.wait_for_timeout(800)
    # open the row dropdown of the first row
    pg.locator(".el-table__row").first.locator("button", has_text="更多").first.click()
    pg.wait_for_timeout(400)
    item = pg.locator(".el-dropdown-menu__item", has_text="接入指引").first
    say("dropdown item count: %d" % pg.locator(".el-dropdown-menu__item", has_text="接入指引").count())
    item.click()
    pg.wait_for_timeout(1200)
    dlg = pg.locator(".el-dialog").last
    txt = dlg.inner_text() if dlg.count() else pg.inner_text("body")
    say("== onboard dialog ==")
    say(txt.replace("\n", " | ")[:2400])
    pg.screenshot(path=os.path.join(OUT, "p7_onboard.png"), full_page=True)
    b.close()

checks = {
    "has_install_dir_hint": "/home/xcl" in txt or "安装目录" in txt,
    "has_bundle_section": ("源码包" in txt) or ("部署包" in txt),
    "has_platform": "平台" in txt,
    "has_console_check": ("控制台" in txt) or ("API" in txt),
}
say("checks: " + json.dumps(checks, ensure_ascii=False))
errs = [x for x in logs if "pageerror" in x or "[error]" in x]
say("console errors: %d" % len(errs))
for e in errs[:10]:
    say(e)
io.open(os.path.join(OUT, "p7b_report.txt"), "w", encoding="utf-8").write("\n".join(rep))
