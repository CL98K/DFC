"""task-110 真跑探针：打开 8899（当前 dist）→ 节点管理 → 列表 + 详情抽屉 + 接入指引。

用法（在 web/ 下）：python .tmp/p7.py
输出：.tmp/p7_nodes.png / .tmp/p7_node_detail.png / .tmp/p7_onboard.png
     .tmp/p7_nodes_console.log / .tmp/p7_report.txt
注意：8899 服务的是 dist 构建产物；源码改动只有在 Lead 重新 npm run build 之后才会出现在这里。
"""
import io
import json
import os
import sys
from playwright.sync_api import sync_playwright

BASE = "http://127.0.0.1:8899"
TOKEN = "tk_lead_probe_20261128"
OUT = os.path.dirname(os.path.abspath(__file__))

logs = []
report = []


def say(line):
    report.append(line)
    print(line)


def main():
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="chrome", headless=True)
        ctx = browser.new_context(viewport={"width": 1600, "height": 1000})
        ctx.add_init_script(
            "localStorage.setItem('dfc_token','%s');localStorage.setItem('dfc_role','super');" % TOKEN
        )
        pg = ctx.new_page()
        pg.on("console", lambda m: logs.append("[console.%s] %s" % (m.type, m.text)))
        pg.on("pageerror", lambda e: logs.append("[pageerror] %s" % e))

        pg.goto(BASE + "/nodes", wait_until="networkidle")
        pg.wait_for_timeout(1200)
        pg.screenshot(path=os.path.join(OUT, "p7_nodes.png"), full_page=True)
        list_text = pg.inner_text("body")
        say("== 列表页文本（前 400 字）==")
        say(list_text[:400].replace("\n", " | "))

        # 打开第一行详情
        rows = pg.locator(".el-table__row")
        say("列表行数：%d" % rows.count())
        if rows.count() > 0:
            rows.first.click()
            pg.wait_for_timeout(1000)
            pg.screenshot(path=os.path.join(OUT, "p7_node_detail.png"), full_page=True)
            drawer = pg.locator(".el-drawer").first
            body = drawer.inner_text() if drawer.count() else pg.inner_text("body")
            say("== 详情抽屉文本 ==")
            say(body.replace("\n", " | ")[:2000])

        # 接入指引
        try:
            btn = pg.get_by_role("button", name="接入指引").first
            if btn.count():
                btn.click()
                pg.wait_for_timeout(1200)
                pg.screenshot(path=os.path.join(OUT, "p7_onboard.png"), full_page=True)
                dlg = pg.locator(".el-dialog").last
                say("== 接入指引文本 ==")
                say((dlg.inner_text() if dlg.count() else pg.inner_text("body")).replace("\n", " | ")[:2000])
            else:
                say("未找到「接入指引」按钮")
        except Exception as e:  # noqa: BLE001
            say("接入指引打开失败：%r" % (e,))

        browser.close()

    errs = [x for x in logs if "pageerror" in x or "console.error" in x]
    say("== 控制台错误 %d 条 ==" % len(errs))
    for e in errs[:20]:
        say(e)
    with io.open(os.path.join(OUT, "p7_nodes_console.log"), "w", encoding="utf-8") as f:
        f.write("\n".join(logs))
    with io.open(os.path.join(OUT, "p7_report.txt"), "w", encoding="utf-8") as f:
        f.write("\n".join(report))
    say("OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
