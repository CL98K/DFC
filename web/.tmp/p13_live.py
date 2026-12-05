import io,os,json
from playwright.sync_api import sync_playwright
BASE="http://127.0.0.1:8899"; TOKEN="tk_lead_probe_20261128"; OUT=os.path.dirname(os.path.abspath(__file__))
rep=[]
def say(s): rep.append(str(s)); print(s)
with sync_playwright() as p:
    b=p.chromium.launch(channel="chrome",headless=True)
    ctx=b.new_context(viewport={"width":1600,"height":1000})
    ctx.add_init_script("localStorage.setItem('dfc_token','%s');localStorage.setItem('dfc_role','super');"%TOKEN)
    pg=ctx.new_page(); logs=[]
    pg.on("console",lambda m: logs.append("[%s] %s"%(m.type,m.text)))
    pg.on("pageerror",lambda e: logs.append("[pageerror] %s"%e))
    reqs=[]
    pg.on("request", lambda r: reqs.append(r.url) if "/alerts" in r.url else None)
    pg.goto(BASE+"/alerts",wait_until="networkidle"); pg.wait_for_timeout(1500)
    say("== alerts ==")
    say("rows=%d" % pg.locator(".el-table__row").count())
    say("empty_text=%s" % json.dumps([t for t in pg.inner_text("body").split("\n") if "暂无" in t][:3],ensure_ascii=False))
    say("reqs=%s" % json.dumps(reqs[-4:],ensure_ascii=False))
    # nodes page: cpu/mem + install dir
    pg.goto(BASE+"/nodes",wait_until="networkidle"); pg.wait_for_timeout(1500)
    say("== nodes ==")
    say("rows=%d" % pg.locator(".el-table__row").count())
    body=pg.inner_text("body")
    for kw in ["安装目录","SSH 端口","硬件采样","心跳超时","接入指引"]:
        say("  kw %s = %s" % (kw, kw in body))
    heads=pg.locator(".el-table__header th").all_inner_texts()
    say("headers=%s" % json.dumps([h.strip() for h in heads],ensure_ascii=False))
    pg.screenshot(path=os.path.join(OUT,"p13_nodes.png"),full_page=True)
    errs=[x for x in logs if ("pageerror" in x or x.startswith("[error]")) and "favicon" not in x]
    say("console_errors=%d"%len(errs))
    for e in errs[:6]: say(e)
    b.close()
io.open(os.path.join(OUT,"p13_live_report.txt"),"w",encoding="utf-8").write("\n".join(rep))
