"""Lead 终验第三段：无限画布交互（空态加节点 → 点节点才出配置 + 折叠/网格）。"""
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
    pg.on("pageerror", lambda e: logs.append("[pageerror] %s" % e))
    pg.on("console", lambda m: logs.append("[%s] %s" % (m.type, m.text)))

    pg.goto(BASE + "/login", wait_until="load")
    pg.fill('input[placeholder="账号"]', "admin")
    pg.fill('input[placeholder="口令"]', "Lead#UI15x")
    pg.click("button.submit")
    pg.wait_for_url(lambda u: "/login" not in u, timeout=20000)
    tok = pg.evaluate("() => localStorage.getItem('dfc_token')")
    r = ctx.request.get(BASE + "/api/v1/models?page=1&size=5", headers={"Authorization": "Bearer " + tok})
    items = r.json()
    if isinstance(items, dict):
        d = items.get("data")
        items = (d.get("items") if isinstance(d, dict) else d) or items.get("items") or []
    items = items or []
    mid = items[0]["id"]
    pg.goto(BASE + "/models/" + mid, wait_until="networkidle")
    pg.wait_for_timeout(2000)

    def panel_w():
        return pg.evaluate("() => { const els=[...document.querySelectorAll('.wb-panel, .palette-wrap')];"
                           " return els.map(e=>[e.className, Math.round(e.getBoundingClientRect().width)]); }")

    say("初始面板宽度 = %s" % panel_w())
    say("空态文案 = %s" % pg.inner_text(".canvas-empty") if pg.locator(".canvas-empty").count() else "n/a")

    # 展开左栏
    toggles = pg.locator(".wb-toggle")
    say("toggle 数 = %d" % toggles.count())
    toggles.first.click()
    pg.wait_for_timeout(600)
    say("展开左栏后 = %s" % panel_w())
    pg.screenshot(path=os.path.join(OUT, "p15_canvas_left.png"))

    # 点「添加第一个节点」
    btn = pg.get_by_text("添加第一个节点", exact=True)
    if btn.count():
        btn.first.click()
        pg.wait_for_timeout(1200)
        say("加节点后 body 含 '开始' = %s" % ("开始" in pg.inner_text("body")))
    nodes = pg.locator("[data-node-id], .gnode, .node")
    say("节点元素数 = %d" % nodes.count())
    say("未点选时右侧面板 = %s" % panel_w())
    if nodes.count():
        nodes.first.click()
        pg.wait_for_timeout(800)
        t = pg.inner_text("body")
        say("点选后右侧面板 = %s" % panel_w())
        for kw in ["节点配置", "配置", "节点类型", "删除节点"]:
            say("  点选后 kw %-6s = %s" % (kw, kw in t))
        pg.screenshot(path=os.path.join(OUT, "p15_canvas_selected.png"))
        # 全屏按钮
        fs = pg.get_by_text("全屏", exact=True)
        say("全屏按钮 = %d" % fs.count())
        if fs.count():
            fs.first.click()
            pg.wait_for_timeout(800)
            box = pg.evaluate("() => { const e=document.querySelector('.is-canvas-fullscreen');"
                              " if(!e) return null; const r=e.getBoundingClientRect();"
                              " return [Math.round(r.width), Math.round(r.height), window.innerWidth, window.innerHeight]; }")
            say("全屏后 box = %s" % box)
            pg.screenshot(path=os.path.join(OUT, "p15_canvas_full.png"))
            pg.keyboard.press("Escape")
            pg.wait_for_timeout(600)
            say("Esc 后仍有全屏 = %s" % pg.evaluate("() => !!document.querySelector('.is-canvas-fullscreen')"))

    errs = [x for x in logs if "pageerror" in x or x.startswith("[error]")]
    say("errors=%d" % len(errs))
    for e in errs[:6]:
        say("  %s" % e)
    b.close()

with open(os.path.join(OUT, "p15_canvas_report.txt"), "w", encoding="utf-8") as f:
    f.write("\n".join(rep))
