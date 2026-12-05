"""Lead 终验第二段：模型详情（无限画布）与节点详情（安装目录/硬件采样/心跳）。"""
import json
import os
from playwright.sync_api import sync_playwright

BASE = "http://127.0.0.1:8902"
OUT = os.path.dirname(os.path.abspath(__file__))
rep = []


def say(s):
    rep.append(str(s))
    print(s, flush=True)


with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    ctx = b.new_context(viewport={"width": 1600, "height": 1000})
    pg = ctx.new_page()
    logs = []
    pg.on("console", lambda m: logs.append("[%s] %s" % (m.type, m.text)))
    pg.on("pageerror", lambda e: logs.append("[pageerror] %s" % e))

    pg.goto(BASE + "/login", wait_until="load")
    pg.fill('input[placeholder="账号"]', "admin")
    pg.fill('input[placeholder="口令"]', "Lead#UI15x")
    pg.click("button.submit")
    pg.wait_for_url(lambda u: "/login" not in u, timeout=20000)
    token = pg.evaluate("() => localStorage.getItem('dfc_token')")
    say("login ok, token=%s…" % (token or "")[:10])

    def api(path):
        r = ctx.request.get(BASE + "/api/v1" + path, headers={"Authorization": "Bearer " + token})
        return r.status, r.json()

    # ---- 模型详情 ----
    st, body = api("/models?page=1&size=5")
    if isinstance(body, list):
        items = body
    elif isinstance(body, dict):
        d = body.get("data")
        items = (d.get("items") if isinstance(d, dict) else d) or body.get("items") or []
    else:
        items = []
    say("models api %s items=%d" % (st, len(items)))
    if items:
        mid = items[0]["id"]
        say("model id=%s name=%s" % (mid, items[0].get("name")))
        pg.goto(BASE + "/models/" + mid, wait_until="networkidle")
        pg.wait_for_timeout(2500)
        t = pg.inner_text("body")
        say("== model detail ==")
        say("  url=%s" % pg.url)
        for kw in ["无限画布", "模型画布", "缩小", "放大", "适配", "自动排版", "画布结构检查", "主干需", "开始 → 输入"]:
            say("  kw %-8s = %s" % (kw, kw in t))
        say("  .wb-toggle 数 = %d" % pg.locator(".wb-toggle").count())
        say("  canvas 存在 = %d" % pg.locator("canvas").count())
        say("  右侧配置面板 nodes 未选中时高度 = %s" % pg.evaluate(
            "() => { const el = document.querySelector('.wb-panel'); return el ? Math.round(el.getBoundingClientRect().width) : null; }"))
        pg.screenshot(path=os.path.join(OUT, "p15_canvas.png"))
        # 点一个节点，看配置面板是否出现
        nodes = pg.locator(".node, [data-node-id]")
        say("  可点节点数 = %d" % nodes.count())
        if nodes.count():
            nodes.first.click()
            pg.wait_for_timeout(800)
            t2 = pg.inner_text("body")
            say("  点击后右侧面板出现关键词(配置/节点 id) = %s" % (
                ("配置" in t2) or ("节点" in t2)))
            pg.screenshot(path=os.path.join(OUT, "p15_canvas_sel.png"))

    # ---- 节点详情 ----
    pg.goto(BASE + "/nodes", wait_until="networkidle")
    pg.wait_for_timeout(1200)
    say("== nodes list ==")
    t = pg.inner_text("body")
    for kw in ["安装目录", "硬件", "心跳", "SSH"]:
        say("  list kw %-6s = %s" % (kw, kw in t))
    btns = pg.locator(".el-table__row button")
    say("  行内按钮数 = %d" % btns.count())
    if btns.count():
        for i in range(min(4, btns.count())):
            say("    btn%d = %s" % (i, btns.nth(i).inner_text().strip()))
        btns.first.click()
        pg.wait_for_timeout(2000)
        d = pg.inner_text("body")
        say("  == drawer ==")
        for kw in ["安装目录", "CPU", "内存", "心跳", "硬件采样", "—", "SSH"]:
            say("    kw %-6s = %s" % (kw, kw in d))
        pg.screenshot(path=os.path.join(OUT, "p15_node_detail.png"))

    errs = [x for x in logs if ("pageerror" in x or x.startswith("[error]")) and "favicon" not in x]
    say("console_errors=%d" % len(errs))
    for e in errs[:8]:
        say("  %s" % e)
    b.close()

with open(os.path.join(OUT, "p15_detail_report.txt"), "w", encoding="utf-8") as f:
    f.write("\n".join(rep))
