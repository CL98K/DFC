# -*- coding: utf-8 -*-
"""task-24 验收：总览控制服务摘要 + 系统状态依赖块（真实后端 8899）。

· 登录取 token，Playwright(channel=chrome) 打开 :5173（vite dev 代理 /api → 8899）。
· 场景 A：总览摘要 + 跳转入口；场景 B：系统状态依赖块（含 checked_at / last_success_at / 年龄 / 质量 / 来源）。
· 场景 C：依赖接口 503 → 「依赖状态不可用」；场景 D：空 items → 「尚无依赖探测记录」；
  场景 E：service_log=false → 总览不出现跳转入口（摘要仍在，因为 overview 为真）。
· 记录 console error / 4xx。
"""
import json
import sys
import urllib.request
from pathlib import Path

from playwright.sync_api import sync_playwright

BASE = "http://localhost:5173"
API = "http://127.0.0.1:8899"
OUT = Path(__file__).resolve().parent / "ui_pages"
OUT.mkdir(parents=True, exist_ok=True)

results = []


def log(name, ok, detail=""):
    results.append({"name": name, "ok": bool(ok), "detail": detail})
    print(("PASS " if ok else "FAIL ") + name + (" :: " + detail if detail else ""))


def login():
    req = urllib.request.Request(
        API + "/api/v1/auth/login",
        data=json.dumps({"account": "admin", "password": "Dfc#Admin2026"}).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    return payload["data"]["token"]


def main():
    token = login()
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="chrome", headless=True)
        ctx = browser.new_context(viewport={"width": 1600, "height": 1100})
        page = ctx.new_page()
        console = []
        bad = []
        page.on("console", lambda m: console.append({"type": m.type, "text": m.text}) if m.type in ("error", "warning") else None)
        page.on("response", lambda r: bad.append({"status": r.status, "url": r.url}) if r.status >= 400 else None)

        def boot():
            page.add_init_script(
                f"localStorage.setItem('dfc_token', {json.dumps(token)});"
                "localStorage.setItem('dfc_role', 'super');"
            )
            page.goto(BASE + "/overview", wait_until="networkidle")
            page.wait_for_timeout(900)

        # ---------- A 总览摘要 ----------
        boot()
        summ = page.locator(".status-summary")
        log("overview: 摘要块存在", summ.count() == 1, f"count={summ.count()}")
        txt = summ.inner_text() if summ.count() else ""
        log("overview: 不恢复五张状态卡", page.locator(".component-grid").count() == 0)
        log("overview: 有 service_log 跳转入口", "查看系统状态" in txt, txt[:120].replace("\n", " | "))
        log("overview: 摘要不写死全绿", ("未见异常" in txt) or ("需要关注" in txt), txt[:160].replace("\n", " | "))
        page.screenshot(path=str(OUT / "r5_overview_summary.png"), full_page=True)

        # ---------- B 系统状态依赖块 ----------
        console.clear(), bad.clear()
        page.goto(BASE + "/service-logs", wait_until="networkidle")
        page.wait_for_timeout(1200)
        deps = page.locator(".deps-card")
        log("status: 依赖块存在", deps.count() == 1, f"count={deps.count()}")
        dtxt = deps.inner_text().replace("\n", " | ") if deps.count() else ""
        log("status: 标注基本连接探测", "基本连接探测" in dtxt, dtxt[:200])
        log("status: 显示最近尝试", "最近尝试" in dtxt, dtxt[:200])
        log("status: 显示上次成功", "上次成功" in dtxt, dtxt[:200])
        log("status: 显示年龄", "年龄" in dtxt, dtxt[:200])
        log("status: 显示质量", "质量" in dtxt, dtxt[:200])
        log("status: 显示来源", "来源：" in dtxt, dtxt[:200])
        page.screenshot(path=str(OUT / "r5_status_deps.png"), full_page=True)
        deps.screenshot(path=str(OUT / "r5_status_deps_block.png"))
        log("status: console 干净", len(console) == 0, json.dumps(console, ensure_ascii=False)[:300])
        log("status: 无 4xx 响应", len(bad) == 0, json.dumps(bad, ensure_ascii=False)[:300])

        # ---------- C 依赖 503 ----------
        console.clear(), bad.clear()
        page.route(
            "**/api/v1/system-status/dependencies*",
            lambda route: route.fulfill(
                status=503,
                content_type="application/json",
                body=json.dumps({"code": 503, "message": "暂不可用", "err": "common.not_ready"}),
            ),
        )
        page.goto(BASE + "/service-logs", wait_until="networkidle")
        page.wait_for_timeout(1200)
        dtxt2 = page.locator(".deps-card").inner_text().replace("\n", " | ")
        log("503: 依赖块不隐藏", page.locator(".deps-card").count() == 1)
        log("503: 显示不可用", "依赖状态不可用" in dtxt2, dtxt2[:200])
        # 「离线」只允许出现在解释性提示里，不允许作为状态胶囊（danger）出现
        log(
            "503: 不把依赖画成离线状态",
            page.locator(".deps-card .pill.danger").count() == 0,
            dtxt2[:200],
        )
        page.screenshot(path=str(OUT / "r5_status_deps_unavailable.png"), full_page=True)
        page.unroute("**/api/v1/system-status/dependencies*")

        # ---------- D 空 items ----------
        page.route(
            "**/api/v1/system-status/dependencies*",
            lambda route: route.fulfill(
                status=200,
                content_type="application/json",
                body=json.dumps({"code": 0, "data": {"items": [], "snapshot_revision": 1}}),
            ),
        )
        page.goto(BASE + "/service-logs", wait_until="networkidle")
        page.wait_for_timeout(1000)
        dtxt3 = page.locator(".deps-card").inner_text().replace("\n", " | ")
        log("空: 显示未上报", "尚无依赖探测记录" in dtxt3, dtxt3[:200])
        page.screenshot(path=str(OUT / "r5_status_deps_empty.png"), full_page=True)
        page.unroute("**/api/v1/system-status/dependencies*")

        # ---------- E service_log=false ----------
        page.route(
            "**/api/v1/auth/me*",
            lambda route: route.continue_(),
        )
        ctx2 = browser.new_context(viewport={"width": 1600, "height": 1100})
        p2 = ctx2.new_page()
        # 普通角色读不到全量权限矩阵：/permissions 返回 403，moduleMap 保持为空，
        # 是否可见只能由 /auth/me 的本人模块布尔决定。
        p2.route(
            "**/api/v1/permissions*",
            lambda route: route.fulfill(
                status=403,
                content_type="application/json",
                body=json.dumps({"code": 403, "message": "无权限", "err": "identity.forbidden"}),
            ),
        )
        p2.route(
            "**/api/v1/system-status/services*",
            lambda route: route.fulfill(
                status=200,
                content_type="application/json",
                body=json.dumps({"code": 0, "data": {"items": [], "snapshot_revision": 1}}),
            ),
        )

        def strip_service_log(route):
            resp = route.fetch()
            body = resp.json()
            data = body.get("data") or {}
            mods = data.get("modules") or {}
            mods["service_log"] = False
            mods["overview"] = True
            data["modules"] = mods
            # 以普通角色身份渲染，否则 super 分支恒为 true，测不到门控
            data["role"] = "normal"
            user = data.get("user")
            if isinstance(user, dict):
                user["role"] = "normal"
            route.fulfill(status=200, content_type="application/json", body=json.dumps(body))

        p2.route("**/api/v1/auth/me*", strip_service_log)
        p2.add_init_script(
            f"localStorage.setItem('dfc_token', {json.dumps(token)});"
            "localStorage.setItem('dfc_role', 'super');"
        )
        p2.goto(BASE + "/overview", wait_until="networkidle")
        p2.wait_for_timeout(1200)
        t = p2.locator(".status-summary").inner_text() if p2.locator(".status-summary").count() else ""
        log("service_log=false: 摘要仍在(overview 为真)", p2.locator(".status-summary").count() == 1, t[:100].replace("\n", " | "))
        log("service_log=false: 无系统状态跳转", "查看系统状态" not in t, t[:160].replace("\n", " | "))
        p2.screenshot(path=str(OUT / "r5_overview_no_service_log.png"), full_page=True)

        # ---------- F 总览：exited / unknown 摘要 ----------
        ctx3 = browser.new_context(viewport={"width": 1600, "height": 1100})
        p3 = ctx3.new_page()
        p3.add_init_script(
            f"localStorage.setItem('dfc_token', {json.dumps(token)});"
            "localStorage.setItem('dfc_role', 'super');"
        )

        def fake_services(route):
            route.fulfill(
                status=200,
                content_type="application/json",
                body=json.dumps(
                    {
                        "code": 0,
                        "data": {
                            "snapshot_revision": 2,
                            "items": [
                                {"component": "dfc-api", "liveness": "alive", "readiness": "ready", "quality": "valid", "stale": False},
                                {
                                    "component": "dfc-scheduler",
                                    "liveness": "unknown",
                                    "readiness": "unknown",
                                    "quality": "unknown",
                                    "reason_code": "not_collected",
                                    "quality_reason": "尚未采集到可信证据",
                                    "stale": False,
                                },
                                {"component": "dfc-resource", "liveness": "exited", "readiness": "unknown", "quality": "valid", "quality_reason": "进程已退出", "stale": False},
                                {"component": "dfc-node", "liveness": "alive", "readiness": "not_ready", "quality": "valid", "quality_reason": "健康检查未通过", "stale": True},
                            ],
                        },
                    }
                ),
            )

        p3.route("**/api/v1/services/status*", fake_services)
        p3.goto(BASE + "/overview", wait_until="networkidle")
        p3.wait_for_timeout(900)
        st = p3.locator(".status-summary").inner_text().replace("\n", " | ")
        log("F: 摘要列出异常项", "需要关注" in st, st[:260])
        log("F: exited 用 danger", p3.locator(".status-summary .pill.danger").count() == 1, st[:260])
        log("F: unknown 用中性(info)", p3.locator(".status-summary .pill.info").count() >= 1, st[:260])
        p3.screenshot(path=str(OUT / "r5_overview_summary_issues.png"), full_page=True)

        # ---------- G 依赖 unknown 不得画成离线 ----------
        p3.route(
            "**/api/v1/system-status/dependencies*",
            lambda route: route.fulfill(
                status=200,
                content_type="application/json",
                body=json.dumps(
                    {
                        "code": 0,
                        "data": {
                            "snapshot_revision": 3,
                            "items": [
                                {
                                    "component": "postgresql",
                                    "liveness": "unknown",
                                    "readiness": "unknown",
                                    "checked_at": "2026-12-03 10:00:00",
                                    "quality": "unknown",
                                    "quality_reason": "尚未采集到可信证据",
                                    "evidence_source": "none",
                                    "stale": True,
                                }
                            ],
                        },
                    }
                ),
            ),
        )
        p3.goto(BASE + "/service-logs", wait_until="networkidle")
        p3.wait_for_timeout(900)
        gtxt = p3.locator(".deps-card").inner_text().replace("\n", " | ")
        log("G: unknown 显示未知", "未知" in gtxt, gtxt[:200])
        log("G: unknown 不画成离线(danger)", p3.locator(".deps-card .pill.danger").count() == 0, gtxt[:200])
        log("G: 陈旧标记可见", "数据陈旧" in gtxt, gtxt[:200])
        p3.screenshot(path=str(OUT / "r5_status_deps_unknown.png"), full_page=True)
        p3.close()

        browser.close()

    failed = [r for r in results if not r["ok"]]
    (OUT / "task24_report.json").write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")
    print("\n%d checks, %d failed" % (len(results), len(failed)))
    for r in failed:
        print("FAILED:", r["name"], r["detail"])
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())