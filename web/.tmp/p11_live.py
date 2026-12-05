import io, os, json
from playwright.sync_api import sync_playwright
BASE="http://127.0.0.1:8899"; TOKEN="tk_lead_probe_20261128"; OUT=os.path.dirname(os.path.abspath(__file__))
rep=[]
def say(s): rep.append(str(s)); print(s)
with sync_playwright() as p:
    b=p.chromium.launch(channel="chrome", headless=True)
    ctx=b.new_context(viewport={"width":1600,"height":1000})
    ctx.add_init_script("localStorage.setItem('dfc_token','%s');localStorage.setItem('dfc_role','super');" % TOKEN)
    pg=ctx.new_page(); logs=[]
    pg.on("console", lambda m: logs.append("[%s] %s"%(m.type,m.text)))
    pg.on("pageerror", lambda e: logs.append("[pageerror] %s"%e))
    # operators detail
    pg.goto(BASE+"/operators", wait_until="networkidle"); pg.wait_for_timeout(1200)
    say("== operators ==")
    say("selects_in_toolbar=%d" % pg.locator(".el-select").count())
    for i in range(pg.locator(".el-select").count()):
        el=pg.locator(".el-select").nth(i)
        say("  select[%d] text=%r" % (i, el.inner_text().strip()[:40]))
    say("hint_lines=%s" % json.dumps([l.strip() for l in pg.inner_text("body").split("\n") if "自建算子" in l or "业务空间" in l][:6], ensure_ascii=False))
    pg.screenshot(path=os.path.join(OUT,"p11_operators.png"), full_page=True)
    # model detail
    pg.goto(BASE+"/models", wait_until="networkidle"); pg.wait_for_timeout(1200)
    rows=pg.locator(".el-table__row")
    say("== models list rows=%d" % rows.count())
    if rows.count():
        rows.first.click(); pg.wait_for_timeout(1500)
    else:
        pg.goto(BASE+"/models", wait_until="networkidle")
    say("url=%s" % pg.url)
    body=pg.inner_text("body")
    say("== model detail ==")
    say("has_wuxian=%s has_moxing_huabu=%s" % ("无限画布" in body, "模型画布" in body))
    for kw in ["缩小","放大","适配","自动排版","主干需","画布结构检查","一键排版"]:
        say("  kw %s = %s" % (kw, kw in body))
    say("canvas_present=%d" % pg.locator("canvas").count())
    say("right_panel_visible=%s" % pg.locator(".wb-panel:visible").count())
    pg.screenshot(path=os.path.join(OUT,"p11_modeldetail.png"), full_page=True)
    errs=[x for x in logs if ("pageerror" in x or x.startswith("[error]")) and "favicon" not in x]
    say("console_errors=%d"%len(errs))
    for e in errs[:8]: say(e)
    b.close()
io.open(os.path.join(OUT,"p11_live_report.txt"),"w",encoding="utf-8").write("\n".join(rep))
