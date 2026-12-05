"""诊断 2：面板展开过渡结束后再 fit，节点是否回到画布中心（决定 onSelect 里的 fit 时点）。"""
from playwright.sync_api import sync_playwright

BASE = "http://localhost:5199"
JS = """() => {
  const q = s => document.querySelector(s);
  const r = e => { if (!e) return null; const b = e.getBoundingClientRect(); return {x:Math.round(b.x),y:Math.round(b.y),w:Math.round(b.width),h:Math.round(b.height),cx:Math.round(b.x+b.width/2),cy:Math.round(b.y+b.height/2)} };
  const c = q('.canvas'), n = q('.canvas .node'), p = q('.wb-panel');
  const cc = r(c), nn = r(n);
  return { canvas: cc, panel: r(p), node: nn, dx: nn && cc ? nn.cx - cc.cx : null, dy: nn && cc ? nn.cy - cc.cy : null };
}"""

with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    ctx = b.new_context(viewport={"width": 1600, "height": 1000})
    pg = ctx.new_page()
    pg.goto(BASE + "/login", wait_until="load")
    pg.evaluate("() => { try { localStorage.clear() } catch (e) {} }")
    pg.reload(wait_until="load")
    pg.fill('input[placeholder="账号"]', "admin")
    pg.fill('input[placeholder="口令"]', "Lead#UI15x")
    pg.click("button.submit")
    pg.wait_for_url(lambda u: "/login" not in u, timeout=20000)
    pg.goto(BASE + "/models/mdl_835ea2914012", wait_until="networkidle")
    pg.wait_for_timeout(2500)
    btn = pg.get_by_text("添加第一个节点", exact=True)
    if btn.count():
        btn.first.click()
        pg.wait_for_timeout(1200)
    print("收起态:", pg.evaluate(JS))
    pg.locator(".canvas .node").first.click(force=True)
    pg.wait_for_timeout(800)
    print("展开后(nextTick fit):", pg.evaluate(JS))
    # 手动再 fit 一次（浮层 ⤢）
    fitbtn = pg.locator(".dock button").nth(4)
    print("dock 按钮数 =", pg.locator(".dock button").count(), "| 第5个 title =", pg.locator(".dock button").nth(4).get_attribute("title"))
    fitbtn.click()
    pg.wait_for_timeout(700)
    print("再 fit 一次:", pg.evaluate(JS))
    b.close()
