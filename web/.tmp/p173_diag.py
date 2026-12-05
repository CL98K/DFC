"""诊断：点节点展开右栏后，节点是否仍在视口内（refitCanvas 与 160ms 过渡的时序）。"""
import os
from playwright.sync_api import sync_playwright

BASE = "http://localhost:5199"
OUT = os.path.dirname(os.path.abspath(__file__))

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

    js = """() => {
      const q = s => document.querySelector(s);
      const r = e => { if (!e) return null; const b = e.getBoundingClientRect(); return {x:Math.round(b.x),y:Math.round(b.y),w:Math.round(b.width),h:Math.round(b.height)} };
      const c = q('.canvas'), n = q('.canvas .node'), p = q('.wb-panel');
      const w = q('.world');
      return { canvas: r(c), node: r(n), panel: r(p), world: r(w),
               transform: w ? getComputedStyle(w).transform : null }
    }"""
    print("加节点后(收起):", pg.evaluate(js))
    pg.locator(".canvas .node").first.click(force=True)
    print("点击后 +0ms:", pg.evaluate(js))
    pg.wait_for_timeout(120)
    print("点击后 +120ms:", pg.evaluate(js))
    pg.wait_for_timeout(500)
    print("点击后 +620ms:", pg.evaluate(js))
    # 再手动 fit 一次，看是不是时序问题
    pg.evaluate("() => { const i = document.querySelector('.canvas'); }")
    pg.wait_for_timeout(100)
    b.close()
