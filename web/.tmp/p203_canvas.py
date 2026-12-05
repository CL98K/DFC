"""task-203 真机验证：无限画布交互（滚轮锚点缩放 / 空白左键平移 / 右键加节点 / 七类配色 / 点节点 select）。
BASE 走隔离 dev server（localhost:5199，源码直出），/api 反代到 127.0.0.1:8902 真后端。
"""
import os
from playwright.sync_api import sync_playwright

BASE = "http://localhost:5199"
OUT = os.path.dirname(os.path.abspath(__file__))
rep = []
bad = 0
http_bad = []


def say(s):
    rep.append(str(s))
    print(s, flush=True)


def check(cond, label, detail=""):
    global bad
    if not cond:
        bad += 1
    say("  %s %s%s" % ("PASS" if cond else "FAIL", label, ("  " + detail) if detail else ""))


def matrix(pg):
    return pg.evaluate(
        """() => {
      const el = document.querySelector('.world');
      const t = getComputedStyle(el).transform;
      if (!t || t === 'none') return [1, 0, 0];
      const v = (t.match(/matrix\\(([^)]+)\\)/) || [0, '1,0,0,0,0,0'])[1].split(',').map(Number);
      return [v[0], v[4], v[5]];
    }"""
    )


def canvas_box(pg):
    return pg.locator(".canvas").first.bounding_box()


def to_world(pg, sx, sy):
    cb = canvas_box(pg)
    m = matrix(pg)
    return ((sx - cb["x"] - m[1]) / m[0], (sy - cb["y"] - m[2]) / m[0])


def hit(pg, x, y):
    return pg.evaluate(
        """([x, y]) => { const e = document.elementFromPoint(x, y);
      if (!e) return '';
      const chain = []; let c = e;
      while (c && chain.length < 3) { chain.push(typeof c.className === 'string' ? c.className : c.tagName); c = c.parentElement }
      return chain.join(' < ') }""",
        [x, y],
    )


def blank_point(pg):
    """在画布里找一个真正的空白点（命中 .world，不是节点/工具条/小地图/浮层）。"""
    cb = canvas_box(pg)
    cands = []
    for fx, fy in ((0.60, 0.16), (0.72, 0.22), (0.86, 0.18), (0.62, 0.30),
                   (0.88, 0.30), (0.55, 0.40), (0.90, 0.45)):
        cands.append((int(cb["x"] + cb["width"] * fx), int(cb["y"] + cb["height"] * fy)))
    for (x, y) in cands:
        h = hit(pg, x, y)
        if h.startswith("world") and "node" not in h:
            return x, y
    raise RuntimeError("找不到空白点，最后一次命中 = %r" % (hit(pg, *cands[0]),))


def node_geo(pg):
    """每个节点的世界坐标中心 + 类型 class。"""
    m = matrix(pg)
    return pg.evaluate(
        """() => Array.from(document.querySelectorAll('.canvas .node')).map(e => ({
      cls: Array.from(e.classList).filter(c => c.indexOf('t-') === 0).join(','),
      l: parseFloat(e.style.left), t: parseFloat(e.style.top),
      w: e.offsetWidth, h: e.offsetHeight,
      title: (e.textContent || '').replace(/\\s+/g, ' ').trim().slice(0, 20),
    }))"""
    )


with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    ctx = b.new_context(viewport={"width": 1600, "height": 1000})
    pg = ctx.new_page()
    errs = []
    pg.on("pageerror", lambda e: errs.append("[pageerror] %s" % e))
    pg.on("console", lambda m: errs.append("[console.%s] %s" % (m.type, m.text)) if m.type == "error" else None)
    pg.on("response", lambda r: http_bad.append("HTTP %d %s" % (r.status, r.url)) if r.status >= 400 else None)

    pg.goto(BASE + "/login", wait_until="load")
    pg.evaluate(
        "() => { try { localStorage.removeItem('dfc.model.canvas.left');"
        " localStorage.removeItem('dfc.model.canvas.right'); } catch (e) {} }"
    )
    pg.reload(wait_until="load")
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
    mid = items[0]["id"]
    say("模型 = %s" % mid)

    pg.goto(BASE + "/models/" + mid, wait_until="networkidle")
    pg.wait_for_timeout(2500)
    if pg.locator(".canvas .node").count() == 0:
        btn = pg.get_by_text("添加第一个节点", exact=True)
        if btn.count():
            btn.first.click()
            pg.wait_for_timeout(1800)
    n0 = pg.locator(".canvas .node").count()
    say("起始节点数 = %d，canvas=%s，scale=%.2f" % (n0, canvas_box(pg), matrix(pg)[0]))

    # ---------- ① hint 文案（新口径，≤20 字）
    hint = pg.locator(".hint").inner_text().strip()
    check("右键" in hint and "拖" in hint and "缩放" in hint, "hint 已是新交互口径", repr(hint))
    check(len(hint) <= 20, "hint 字数 <= 20", "%d 字" % len(hint))

    # ---------- ② 滚轮缩放：光标为锚点 + 0.2/2.5 上下限
    cb = canvas_box(pg)
    before = matrix(pg)
    ax, ay = cb["x"] + cb["width"] * 0.32, cb["y"] + cb["height"] * 0.30
    wx0, wy0 = to_world(pg, ax, ay)
    pg.mouse.move(ax, ay)
    pg.mouse.wheel(0, -240)
    pg.wait_for_timeout(300)
    after = matrix(pg)
    wx1, wy1 = to_world(pg, ax, ay)
    check(after[0] > before[0] + 1e-6, "滚轮向上 → 放大", "%.4f → %.4f" % (before[0], after[0]))
    check(abs(wx1 - wx0) < 2 and abs(wy1 - wy0) < 2, "缩放锚在光标处（世界坐标不动）",
          "dx=%.2f dy=%.2f" % (wx1 - wx0, wy1 - wy0))
    for _ in range(30):
        pg.mouse.wheel(0, 240)
    pg.wait_for_timeout(400)
    lo = matrix(pg)[0]
    for _ in range(60):
        pg.mouse.wheel(0, -240)
    pg.wait_for_timeout(400)
    hi = matrix(pg)[0]
    check(abs(lo - 0.2) < 1e-3, "缩放下限 = 0.2", "实测 %.4f" % lo)
    check(abs(hi - 2.5) < 1e-3, "缩放上限 = 2.5", "实测 %.4f" % hi)
    pg.evaluate("() => { const s = document.querySelector('.dock select'); if (s) { s.value = '100'; s.dispatchEvent(new Event('change')) } }")
    pg.wait_for_timeout(400)

    # ---------- ③ 空白左键拖动 = 平移（不改缩放、不出框选）
    p0 = matrix(pg)
    sx, sy = blank_point(pg)
    pg.mouse.move(sx, sy)
    pg.mouse.down()
    for i in range(1, 9):
        pg.mouse.move(sx + 15 * i, sy + 10 * i)
    pg.mouse.up()
    pg.wait_for_timeout(300)
    p1 = matrix(pg)
    check(abs(p1[0] - p0[0]) < 1e-6, "左键拖动不改缩放", "%.4f → %.4f" % (p0[0], p1[0]))
    check(abs((p1[1] - p0[1]) - 120) < 8 and abs((p1[2] - p0[2]) - 80) < 8,
          "空白左键拖动平移画布", "d=(%.1f, %.1f) 期望 (120, 80)" % (p1[1] - p0[1], p1[2] - p0[2]))
    check(pg.evaluate("() => !document.querySelector('.marquee')"), "裸左键不再出框选")

    # ---------- ④ 空白右键 → 按七类分组列出、点选即插入并选中
    rx, ry = blank_point(pg)
    world_click = to_world(pg, rx, ry)
    pg.mouse.move(rx, ry)
    pg.mouse.click(rx, ry, button="right")
    pg.wait_for_timeout(400)
    check(pg.locator(".add-pop").count() == 1, "空白右键弹出添加节点面板")
    groups = pg.evaluate("() => Array.from(document.querySelectorAll('.add-pop .pop-group-title')).map(e => e.textContent.trim())")
    texts = pg.evaluate("() => Array.from(document.querySelectorAll('.add-pop .pop-item')).map(e => e.textContent.replace(/\\s+/g,' ').trim())")
    say("      分组 = %s" % groups)
    say("      项 = %s" % texts)
    check(len(groups) >= 2 and len(texts) >= 5, "面板按组列出节点清单", "%d 组 / %d 项" % (len(groups), len(texts)))

    idx = 0
    for i, t in enumerate(texts):
        if not any(k in t for k in ("开始", "输入", "结束")):
            idx = i
            break
    pg.locator(".add-pop .pop-item").nth(idx).click()
    pg.wait_for_timeout(2000)
    n1 = pg.locator(".canvas .node").count()
    check(n1 == n0 + 1, "点选后画布节点 +1", "%d → %d（点第 %d 项 %r）" % (n0, n1, idx, texts[idx] if texts else ''))
    check(pg.locator(".add-pop").count() == 0, "点选后面板关闭")
    geo = node_geo(pg)
    best = None
    for g in geo:
        cx, cy = g["l"] + g["w"] / 2, g["t"] + g["h"] / 2
        d = abs(cx - world_click[0]) + abs(cy - world_click[1])
        if best is None or d < best[0]:
            best = (d, g, cx, cy)
    check(best[0] < 90, "新节点落在右键位置（世界坐标）",
          "右键世界 (%.0f,%.0f) → 最近节点中心 (%.0f,%.0f) %s，距 %.0f"
          % (world_click[0], world_click[1], best[2], best[3], best[1]["cls"], best[0]))
    pw = pg.evaluate("() => { const e = document.querySelector('.wb-panel'); return e ? Math.round(e.getBoundingClientRect().width) : -1 }")
    check(pw > 200, "新节点被就地选中（右侧信息栏展开）", ".wb-panel = %dpx" % pw)
    check(pg.locator(".canvas .node.sel").count() >= 1, "新节点带 .sel 高亮")

    # 面板展开后画布变窄并重排了一次视口，重新取空白点再验「重开 / Esc 关闭」
    rx2, ry2 = blank_point(pg)
    pg.mouse.move(rx2, ry2)
    pg.mouse.click(rx2, ry2, button="right")
    pg.wait_for_timeout(400)
    check(pg.locator(".add-pop").count() == 1, "再次右键重新打开面板", "点 (%d,%d) 命中 %s" % (rx2, ry2, hit(pg, rx2, ry2)))
    pg.keyboard.press("Escape")
    pg.wait_for_timeout(300)
    check(pg.locator(".add-pop").count() == 0, "Esc 关闭面板")

    # ---------- ⑤ 七类配色：令牌七色两两不同；节点 --nt 与令牌一致
    toks = pg.evaluate(
        """() => {
      const cs = getComputedStyle(document.querySelector('.gc-shell'));
      const names = ['start','input','resource','vtable','operator','output','end'];
      const out = {};
      for (const n of names) out[n] = cs.getPropertyValue('--dfc-type-' + n).trim();
      return out;
    }"""
    )
    say("      令牌 = %s" % toks)
    vals = [toks[k].lower() for k in ["start", "input", "resource", "vtable", "operator", "output", "end"]]
    check(all(vals), "七个 --dfc-type-* 令牌都取到值")
    check(len(set(vals)) == 7, "七类色值两两不同", "%d/7" % len(set(vals)))
    nt = pg.evaluate(
        """() => Array.from(document.querySelectorAll('.canvas .node')).map(e => {
          const cs = getComputedStyle(e);
          const cls = Array.from(e.classList).find(c => c.indexOf('t-') === 0) || '';
          return [cls, cs.getPropertyValue('--nt').trim().toLowerCase(),
                  cs.getPropertyValue('--nc').trim().toLowerCase(),
                  cs.getPropertyValue('--dfc-type-' + cls.slice(2)).trim().toLowerCase()];
        })"""
    )
    say("      节点配色 = %s" % nt)
    check(all(row[1] and row[1].startswith('#') for row in nt), "每个节点都解析出类型色 --nt")
    check(all(row[1] == row[2] for row in nt), "--nt 与 --nc 一致（同类型恒定）")
    check(all(row[1] == row[3] for row in nt), "--nt 等于该类型的 --dfc-type-* 令牌")

    # ---------- ⑥ 点节点 → select；点空白 → select(null)
    pg.locator(".canvas .node").first.click(force=True)
    pg.wait_for_timeout(1000)
    pw2 = pg.evaluate("() => { const e = document.querySelector('.wb-panel'); return e ? Math.round(e.getBoundingClientRect().width) : -1 }")
    check(pw2 > 200, "点节点 → 右侧节点信息展开", ".wb-panel = %dpx" % pw2)
    check(pg.locator(".canvas .node.sel").count() >= 1, "点节点 → .sel 高亮")
    bx, by = blank_point(pg)
    pg.mouse.move(bx, by)
    pg.mouse.down()
    pg.mouse.up()
    pg.wait_for_timeout(500)
    check(pg.locator(".canvas .node.sel").count() == 0, "点空白 → 取消节点选中", "点 (%d,%d) 命中 %s" % (bx, by, hit(pg, bx, by)))

    pg.screenshot(path=os.path.join(OUT, "canvas203_after.png"))
    js_errs = [e for e in errs if "404" not in e]
    check(len(js_errs) == 0, "无 pageerror / JS console.error", "; ".join(js_errs[:3]))
    if http_bad:
        say("      4xx/5xx 记录 = %s" % http_bad[:6])
    ctx.close()
    b.close()

say("")
say("RESULT: %s（失败 %d 条）" % ("PASSED" if bad == 0 else "FAILED", bad))
raise SystemExit(0 if bad == 0 else 1)
