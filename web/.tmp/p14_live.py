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
    pg.goto(BASE+"/nodes",wait_until="networkidle"); pg.wait_for_timeout(1500)
    row=pg.locator(".el-table__row").first
    btn=row.locator("button",has_text="详情")
    say("detail_btn=%d" % btn.count())
    if not btn.count():
        btns=row.locator("button").all_inner_texts(); say("row_buttons=%s"%json.dumps(btns,ensure_ascii=False))
        # try 更多 dropdown
        more=row.locator("button",has_text="更多")
        if more.count():
            more.first.click(); pg.wait_for_timeout(400)
            pg.locator(".el-dropdown-menu__item").first.click(); pg.wait_for_timeout(1200)
    else:
        btn.first.click(); pg.wait_for_timeout(1500)
    dlg=pg.locator(".el-drawer:visible").last if pg.locator(".el-drawer:visible").count() else pg.locator(".el-dialog:visible").last
    txt=dlg.inner_text() if dlg.count() else pg.inner_text("body")
    say("== node detail ==")
    say(txt.replace("\n"," | ")[:1800])
    for kw in ["安装目录","SSH 端口","凭据","硬件采样","心跳","接入指引","/home/xcl"]:
        say("  kw %s = %s"%(kw, kw in txt))
    pg.screenshot(path=os.path.join(OUT,"p14_nodedetail.png"),full_page=True)
    errs=[x for x in logs if ("pageerror" in x or x.startswith("[error]")) and "favicon" not in x]
    say("console_errors=%d"%len(errs))
    for e in errs[:6]: say(e)
    b.close()
io.open(os.path.join(OUT,"p14_live_report.txt"),"w",encoding="utf-8").write("\n".join(rep))
