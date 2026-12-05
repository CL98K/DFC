"""task-173 真机验证：点中节点才展开右侧配置栏。
BASE 走隔离 dev server（localhost:5199，源码直出），/api 反代到 127.0.0.1:8902 真后端。
五条断言：① 初始 .wb-panel <=2px ② 点节点后 >200px ③ 点「收起」控制后 <=2px
④ 再点节点 >200px ⑤ 刷新后仍 <=2px（证明没有把「展开」写进 localStorage）
"""
import os
import sys

from playwright.sync_api import sync_playwright

BASE = "http://localhost:5199"
OUT = os.path.dirname(os.path.abspath(__file__))
LS_RIGHT = "dfc.model.canvas.right"
rep = []
bad = 0


def say(s):
    rep.append(str(s))
    print(s, flush=True)


def check(cond, label, detail=""):
    global bad
    if not cond:
        bad += 1
    say("  %s %s%s" % ("PASS" if cond else "FAIL", label, ("  " + detail) if detail else ""))


with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    ctx = b.new_context(viewport={"width": 1600, "height": 1000})
    pg = ctx.new_page()
    logs = []
    pg.on("pageerror", lambda e: logs.append("[pageerror] %s" % e))
    pg.on("console", lambda m: logs.append("[%s] %s" % (m.type, m.text)) if m.type == "error" else None)

    pg.goto(BASE + "/login", wait_until="load")
    # 清掉历史偏好，保证从「出厂默认（收起）」开始
    pg.evaluate("() => { try { localStorage.removeItem('dfc.model.canvas.left'); localStorage.removeItem('dfc.model.canvas.right'); } catch (e) {} }")
    pg.reload(wait_until="load")
    pg.fill('input[placeholder="账号"]', "admin")
    pg.fill('input[placeholder="口令"]', "Lead#UI15x")
    pg.click("button.submit")
    pg.wait_for_url(lambda u: "/login" not in u, timeout=20000)
    tok = pg.evaluate("() => localStorage.getItem('dfc_token')")
    r = ctx.request.get(BASE + "/api/v1/models?page=1&size=5", headers={"Authorization": "Bearer " + tok})
    body = r.json()
    items = body
    if isinstance(items, dict):
        d = items.get("data")
        items = (d.get("items") if isinstance(d, dict) else d) or items.get("items") or []
    items = items or []
    mid = items[0]["id"]
    say("模型 = %s（共 %d 条）" % (mid, len(items)))

    def panel_w():
        return pg.evaluate(
            "() => { const e = document.querySelector('.wb-panel');"
            " return e ? Math.round(e.getBoundingClientRect().width) : -1 }"
        )

    def ls_right():
        return pg.evaluate("() => { try { return localStorage.getItem('%s') } catch (e) { return 'n/a' } }" % LS_RIGHT)

    def click_node():
        pg.locator(".canvas .node").first.click(force=True)
        pg.wait_for_timeout(800)

    pg.goto(BASE + "/models/" + mid, wait_until="networkidle")
    pg.wait_for_timeout(2500)
    # 这个真模型是空图：先按用户路径「放一个节点」，再点它（本卡要验的就是点击那一刻）
    if pg.locator(".canvas .node").count() == 0:
        btn = pg.get_by_text("添加第一个节点", exact=True)
        if btn.count():
            btn.first.click()
            pg.wait_for_timeout(1200)
            say("已点「添加第一个节点」→ 节点数 = %d" % pg.locator(".canvas .node").count())
    say("加节点后 .wb-panel = %dpx（新建不自动选中，应仍收起）" % panel_w())
    say("节点数 = %d；左栏 = %s" % (pg.locator(".canvas .node").count(), pg.evaluate(
        "() => { const e = document.querySelector('.palette-wrap'); return e ? Math.round(e.getBoundingClientRect().width) : -1 }")))
    pg.screenshot(path=os.path.join(OUT, "canvas_select_before.png"))
    w0 = panel_w()
    say("① 初始 .wb-panel = %dpx；localStorage['%s'] = %r" % (w0, LS_RIGHT, ls_right()))
    check(w0 <= 2, "初始右侧面板收起", "%dpx <= 2px" % w0)

    click_node()
    w1 = panel_w()
    pg.screenshot(path=os.path.join(OUT, "canvas_select_after.png"))
    say("② 点节点后 .wb-panel = %dpx；localStorage['%s'] = %r" % (w1, LS_RIGHT, ls_right()))
    check(w1 > 200, "点中节点后配置栏展开", "%dpx > 200px" % w1)
    check(ls_right() in (None, "1"), "展开没有写进 localStorage（偏好仍是收起）", "值 = %r" % (ls_right(),))
    say("   面板正文可见 = %s；标题 = %r" % (
        pg.evaluate("() => { const e = document.querySelector('.wb-panel .panel-body'); return !!e && e.getBoundingClientRect().height > 20 }"),
        (pg.inner_text(".wb-panel .panel-head") if pg.locator(".wb-panel .panel-head").count() else "").strip()))

    # ③ 点卡头右侧的收起控制（真正改 rightCollapsed 的那个）
    pg.locator(".wb-toggle").nth(1).click()
    pg.wait_for_timeout(700)
    w2 = panel_w()
    say("③ 点「收起」后 .wb-panel = %dpx；localStorage['%s'] = %r" % (w2, LS_RIGHT, ls_right()))
    check(w2 <= 2, "点收起后配置栏收起", "%dpx <= 2px" % w2)

    click_node()
    w3 = panel_w()
    say("④ 再点节点后 .wb-panel = %dpx" % w3)
    check(w3 > 200, "再次点中节点又展开", "%dpx > 200px" % w3)

    pg.reload(wait_until="networkidle")
    pg.wait_for_timeout(2000)
    w4 = panel_w()
    say("⑤ 刷新后 .wb-panel = %dpx" % w4)
    check(w4 <= 2, "刷新后仍是收起（偏好没被改成展开）", "%dpx <= 2px" % w4)

    errs = [l for l in logs if l.startswith("[pageerror]")]
    say("pageerror = %d 条%s" % (len(errs), ("：" + " | ".join(errs[:3])) if errs else ""))
    check(not errs, "无 pageerror")

    b.close()

say("")
say("RESULT: %s（失败 %d 条）" % ("PASSED" if bad == 0 else "FAILED", bad))
sys.exit(1 if bad else 0)
