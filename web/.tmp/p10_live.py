import io, os, json
from playwright.sync_api import sync_playwright

BASE = "http://127.0.0.1:8899"
TOKEN = "tk_lead_probe_20261128"
OUT = os.path.dirname(os.path.abspath(__file__))
rep = []
def say(s):
    rep.append(str(s)); print(s)

with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    ctx = b.new_context(viewport={"width": 1600, "height": 1000})
    ctx.add_init_script("localStorage.setItem('dfc_token','%s');localStorage.setItem('dfc_role','super');" % TOKEN)
    pg = ctx.new_page()
    logs = []
    pg.on("console", lambda m: logs.append("[%s] %s" % (m.type, m.text)))
    pg.on("pageerror", lambda e: logs.append("[pageerror] %s" % e))

    # ---------- settings ----------
    pg.goto(BASE + "/settings", wait_until="networkidle"); pg.wait_for_timeout(900)
    body = pg.inner_text("body")
    say("== settings ==")
    say("has_anyu_tiaozheng=%s" % ("按域调整" in body))
    say("has_banben=%s" % ("版本" in body))
    say("has_etag=%s" % ("ETag" in body))
    say("meta_tail=%s" % (" | ".join([l for l in body.split("\n") if "最后修改" in l])[:200]))
    cards = pg.locator(".el-card__header").all_inner_texts()
    say("card_titles=%s" % json.dumps([c.strip() for c in cards], ensure_ascii=False))
    pg.screenshot(path=os.path.join(OUT, "p10_settings.png"), full_page=True)

    # ---------- workspaces ----------
    pg.goto(BASE + "/workspaces", wait_until="networkidle"); pg.wait_for_timeout(1200)
    body = pg.inner_text("body")
    say("== workspaces ==")
    desc = pg.locator(".page-desc").all_inner_texts()
    say("desc=%s" % json.dumps([d.strip() for d in desc], ensure_ascii=False))
    heads = pg.locator(".el-table__header th").all_inner_texts()
    say("headers=%s" % json.dumps([h.strip() for h in heads], ensure_ascii=False))
    widths = pg.eval_on_selector_all(".el-table__header col", "els=>els.map(e=>e.getAttribute('width'))") if pg.locator(".el-table__header col").count() else []
    say("col_widths=%s" % json.dumps(widths))
    tb = pg.locator(".el-table__body-wrapper").first
    say("table_w=%s" % (tb.bounding_box() or {}).get("width"))
    # direction select options
    sel = pg.locator(".filter-direction").first
    if sel.count():
        sel.click(); pg.wait_for_timeout(400)
        opts = pg.locator(".el-select-dropdown__item:visible").all_inner_texts()
        say("direction_options=%s" % json.dumps([o.strip() for o in opts], ensure_ascii=False))
    pg.keyboard.press("Escape"); pg.wait_for_timeout(200)
    pg.screenshot(path=os.path.join(OUT, "p10_workspaces.png"), full_page=True)

    # ---------- operators ----------
    pg.goto(BASE + "/operators", wait_until="networkidle"); pg.wait_for_timeout(1000)
    body = pg.inner_text("body")
    say("== operators ==")
    say("has_global_catalog_text=%s" % ("不按业务空间隔离" in body))
    say("has_space_hint=%s" % ("选中某个业务空间" in body or "自建算子" in body))
    sel = pg.locator(".op-workspace, .filter-workspace").first
    sels = pg.locator("input[placeholder*='业务空间']")
    say("workspace_select_count=%d" % sels.count())
    pg.screenshot(path=os.path.join(OUT, "p10_operators.png"), full_page=True)

    errs = [x for x in logs if "pageerror" in x or x.startswith("[error]")]
    errs = [e for e in errs if "favicon" not in e]
    say("console_errors=%d" % len(errs))
    for e in errs[:8]: say(e)
    b.close()

io.open(os.path.join(OUT, "p10_live_report.txt"), "w", encoding="utf-8").write("\n".join(rep))
