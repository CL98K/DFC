"""task-203 调试：右键落点 / 空白点判定 / 第二次右键。"""
import os
from playwright.sync_api import sync_playwright

BASE = "http://localhost:5199"
OUT = os.path.dirname(os.path.abspath(__file__))


def dump(pg, tag):
    info = pg.evaluate(
        """() => {
      const el = document.querySelector('.world');
      const t = getComputedStyle(el).transform;
      const v = (t.match(/matrix\\(([^)]+)\\)/) || [0, '1,0,0,0,0,0'])[1].split(',').map(Number);
      const nodes = Array.from(document.querySelectorAll('.canvas .node')).map(e => ({
        cls: Array.from(e.classList).filter(c => c.indexOf('t-') === 0).join(','),
        title: (e.textContent || '').replace(/\\s+/g, ' ').trim().slice(0, 24),
        left: e.style.left, top: e.style.top,
        rect: [Math.round(e.getBoundingClientRect().x), Math.round(e.getBoundingClientRect().y),
               Math.round(e.getBoundingClientRect().width), Math.round(e.getBoundingClientRect().height)],
      }));
      const pops = Array.from(document.querySelectorAll('.pop')).map(e => e.className);
      const cb = document.querySelector('.canvas').getBoundingClientRect();
      return { scale: v[0], panx: v[4], pany: v[5], nodes, pops,
               canvas: [Math.round(cb.x), Math.round(cb.y), Math.round(cb.width), Math.round(cb.height)],
               dock: (() => { const d = document.querySelector('.dock'); if (!d) return null;
                 const r = d.getBoundingClientRect(); return [Math.round(r.x), Math.round(r.y), Math.round(r.width), Math.round(r.height)] })() };
    }"""
    )
    print("---", tag, flush=True)
    print("   scale=%.3f pan=(%.1f, %.1f) canvas=%s dock=%s" % (info["scale"], info["panx"], info["pany"], info["canvas"], info["dock"]), flush=True)
    print("   pops=%s" % info["pops"], flush=True)
    for n in info["nodes"]:
        print("   node %-12s %-22s left/top=%s/%s rect=%s" % (n["cls"], n["title"], n["left"], n["top"], n["rect"]), flush=True)
    return info


with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    ctx = b.new_context(viewport={"width": 1600, "height": 1000})
    pg = ctx.new_page()
    bad = []
    pg.on("pageerror", lambda e: bad.append("pageerror %s" % e))
    pg.on("response", lambda r: bad.append("HTTP %d %s" % (r.status, r.url)) if r.status >= 400 else None)
    pg.goto(BASE + "/login", wait_until="load")
    pg.evaluate("() => { try { localStorage.removeItem('dfc.model.canvas.left'); localStorage.removeItem('dfc.model.canvas.right') } catch (e) {} }")
    pg.reload(wait_until="load")
    pg.fill('input[placeholder="账号"]', "admin")
    pg.fill('input[placeholder="口令"]', "Lead#UI15x")
    pg.click("button.submit")
    pg.wait_for_url(lambda u: "/login" not in u, timeout=20000)
    pg.goto(BASE + "/models/mdl_835ea2914012", wait_until="networkidle")
    pg.wait_for_timeout(2500)
    info = dump(pg, "打开后")

    cb = info["canvas"]
    # 三个候选空白点，看各自 elementFromPoint 命中什么
    cands = [(cb[0] + 160, cb[1] + cb[3] - 140), (cb[0] + int(cb[2] * 0.6), cb[1] + 120),
             (cb[0] + int(cb[2] * 0.75), cb[1] + int(cb[3] * 0.5))]
    for (x, y) in cands:
        hit = pg.evaluate(
            """([x, y]) => { const e = document.elementFromPoint(x, y);
          if (!e) return 'null';
          const chain = []; let c = e;
          while (c && chain.length < 4) { chain.push(c.tagName.toLowerCase() + '.' + (c.className && c.className.baseVal !== undefined ? c.className.baseVal : c.className)); c = c.parentElement }
          return chain.join(' < ') }""",
            [x, y],
        )
        print("   点 (%d,%d) → %s" % (x, y, hit), flush=True)

    # 左键拖动画布（用右上空白点）
    px, py = cands[1]
    pg.mouse.move(px, py)
    pg.mouse.down()
    for i in range(1, 9):
        pg.mouse.move(px + 15 * i, py + 10 * i)
    pg.mouse.up()
    pg.wait_for_timeout(300)
    dump(pg, "左键拖动 +120,+80 后")

    # 右键
    rx, ry = cands[2]
    pg.mouse.move(rx, ry)
    pg.mouse.click(rx, ry, button="right")
    pg.wait_for_timeout(400)
    info = dump(pg, "右键后")
    print("   add-pop style =", pg.evaluate("() => { const e = document.querySelector('.add-pop'); return e ? [e.style.left, e.style.top] : null }"), flush=True)
    texts = pg.evaluate("() => Array.from(document.querySelectorAll('.add-pop .pop-item')).map(e => e.textContent.replace(/\\s+/g,' ').trim())")
    idx = 0
    for i, t in enumerate(texts):
        if not any(k in t for k in ("开始", "输入", "结束")):
            idx = i
            break
    print("   点第 %d 项 %r" % (idx, texts[idx] if texts else None), flush=True)
    pg.locator(".add-pop .pop-item").nth(idx).click()
    pg.wait_for_timeout(1800)
    dump(pg, "加节点后")

    # 第二次右键
    rx2, ry2 = rx, ry
    hit = pg.evaluate("([x,y]) => { const e = document.elementFromPoint(x,y); return e ? (e.tagName + '.' + e.className) : 'null' }", [rx2, ry2])
    print("   第二次右键点命中 = %s" % hit, flush=True)
    pg.mouse.click(rx2, ry2, button="right")
    pg.wait_for_timeout(500)
    dump(pg, "第二次右键后")
    print("   .add-pop 数 = %d  .ctx-pop 数 = %d" % (pg.locator(".add-pop").count(), pg.locator(".ctx-pop").count()), flush=True)
    print("   4xx/5xx & pageerror:", bad[:6], flush=True)
    ctx.close()
    b.close()
