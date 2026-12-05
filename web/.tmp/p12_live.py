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
    pg.goto(BASE+"/models/mdl_0cd44582f642", wait_until="networkidle"); pg.wait_for_timeout(2000)
    say("url=%s" % pg.url)
    body=pg.inner_text("body")
    say("has_wuxian=%s has_moxing=%s has_wuxian_hua=%s" % ("无限画布" in body, "模型画布" in body, "无线画布" in body))
    for kw in ["缩小","放大","适配","自动排版","主干需","画布结构检查","一键排版","开始 → 输入"]:
        say("  kw %s = %s" % (kw, kw in body))
    say("canvas=%d svg=%d" % (pg.locator("canvas").count(), pg.locator("svg").count()))
    say("palette_visible=%d panel_visible=%d" % (pg.locator(".palette-wrap:visible").count(), pg.locator(".wb-panel:visible").count()))
    say("bbox_palette=%s" % (pg.locator(".palette-wrap").first.bounding_box() if pg.locator(".palette-wrap").count() else None))
    say("bbox_panel=%s" % (pg.locator(".wb-panel").first.bounding_box() if pg.locator(".wb-panel").count() else None))
    say("toggles=%d" % pg.locator(".wb-toggle").count())
    say("fullscreen_btn=%d" % pg.locator("button:has-text('全屏')").count())
    pg.screenshot(path=os.path.join(OUT,"p12_modeldetail.png"), full_page=True)
    errs=[x for x in logs if ("pageerror" in x or x.startswith("[error]")) and "favicon" not in x]
    say("console_errors=%d"%len(errs))
    for e in errs[:8]: say(e)
    b.close()
io.open(os.path.join(OUT,"p12_live_report.txt"),"w",encoding="utf-8").write("\n".join(rep))
