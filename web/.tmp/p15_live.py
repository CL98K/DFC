"""Lead 终验：真登录后逐页目视 + 断言用户六条整改是否真的在 dist 上生效。"""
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

    # 登录
    pg.goto(BASE + "/login", wait_until="load")
    pg.fill('input[placeholder="账号"]', "admin")
    pg.fill('input[placeholder="口令"]', "Lead#UI15x")
    pg.click("button.submit")
    pg.wait_for_url(lambda u: "/login" not in u, timeout=20000)
    say("login -> %s" % pg.url)

    def visit(path, name, shot=True):
        pg.goto(BASE + path, wait_until="networkidle")
        pg.wait_for_timeout(1200)
        body = pg.inner_text("body")
        if shot:
            pg.screenshot(path=os.path.join(OUT, "p15_%s.png" % name), full_page=True)
        return body

    # 1) 系统设置
    t = visit("/settings", "settings")
    say("== settings ==")
    say("  '按域调整' in body = %s" % ("按域调整" in t))
    say("  '当前 revision' = %s | 'ETag' = %s" % ("当前 revision" in t, "ETag" in t))
    for line in t.split("\n"):
        if "最后修改" in line:
            say("  最后修改行: %s" % line.strip())
            break

    # 2) 业务空间
    t = visit("/workspaces", "workspaces")
    say("== workspaces ==")
    for line in t.split("\n")[:6]:
        if line.strip():
            say("  head: %s" % line.strip()[:80])
    say("  副标题句数(句号计数) = %s" % t.count("。"))
    sel = pg.locator(".el-select")
    say("  select 数 = %d" % sel.count())
    widths = pg.eval_on_selector_all(
        ".el-table__header th",
        "els => els.map(e => [e.innerText.trim().slice(0,8), Math.round(e.getBoundingClientRect().width)])",
    )
    say("  列宽 = %s" % json.dumps(widths, ensure_ascii=False))

    # 3) 算子库
    t = visit("/operators", "operators")
    say("== operators ==")
    say("  有空间选择器 = %s" % ("业务空间" in t))
    say("  行数 = %d" % pg.locator(".el-table__row").count())

    # 4) 告警中心
    t = visit("/alerts", "alerts")
    say("== alerts ==")
    say("  行数 = %d" % pg.locator(".el-table__row").count())
    links = pg.locator(".el-table__row a")
    say("  执行列链接数 = %d" % links.count())
    if links.count():
        say("  首个链接 href = %s" % links.first.get_attribute("href"))

    # 5) 节点
    t = visit("/nodes", "nodes")
    say("== nodes ==")
    say("  行数 = %d" % pg.locator(".el-table__row").count())
    for kw in ["安装目录", "硬件采样", "心跳"]:
        say("  kw %s = %s" % (kw, kw in t))

    # 6) 融合模型 -> 模型详情（画布）
    t = visit("/models", "models")
    rows = pg.locator(".el-table__row")
    say("== models == rows=%d" % rows.count())
    if rows.count():
        rows.first.click()
        pg.wait_for_timeout(2000)
        car = pg.inner_text("body")
        say("  url = %s" % pg.url)
        for kw in ["无限画布", "缩小", "放大", "适配", "自动排版", "画布结构检查", "主干需"]:
            say("  kw %-8s = %s" % (kw, kw in car))
        pg.screenshot(path=os.path.join(OUT, "p15_canvas.png"), full_page=False)
        say("  可见折叠按钮 = %d" % pg.locator(".wb-toggle").count())

    # 7) 总线
    t = visit("/bus", "bus")
    say("== bus ==")
    say("  'exec_' 裸 ID 出现 = %s" % ("exec_" in t))
    say("  星图 svg = %d" % pg.locator("svg").count())

    errs = [x for x in logs if ("pageerror" in x or x.startswith("[error]")) and "favicon" not in x]
    say("console_errors=%d" % len(errs))
    for e in errs[:10]:
        say("  %s" % e)
    b.close()

with open(os.path.join(OUT, "p15_live_report.txt"), "w", encoding="utf-8") as f:
    f.write("\n".join(rep))
