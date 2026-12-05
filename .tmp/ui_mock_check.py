# -*- coding: utf-8 -*-
"""静态渲染自检（18080 未启动时的替代验证，非真实联调）。

用 vite preview 提供构建产物，playwright 拦截 /api/v1/** 返回契约样例，
检查「系统状态」页渲染、精确来源匹配与错误态文案。
"""
import json, os
from playwright.sync_api import sync_playwright

BASE = "http://localhost:4173"
OUT = r"C:\Users\black\Desktop\WorkerSpace\DFC\.tmp\ui_mock"
os.makedirs(OUT, exist_ok=True)

MODULES = {k: True for k in [
    "workspace", "datasource", "model", "operator", "lineage", "resource", "node",
    "alert", "identity", "settings", "flow", "execution", "monitor", "audit",
    "schedule", "bus", "service_log"]}
ME = {"id": 1, "account": "admin", "name": "超级管理员", "role": "super",
      "role_title": "超级用户", "dept": "平台", "must_change_password": False,
      "modules": MODULES, "space_actions": {}}

def envelope(data):
    return {"code": 0, "message": "ok", "data": data}

SERVICES = {"snapshot_revision": 7, "items": [
    {"component": "dfc-api", "node_id": None, "instance_id": "api-1", "liveness": "alive",
     "readiness": "ready", "quality": "valid", "quality_reason": None, "reason_code": None,
     "age_sec": 12, "last_seen_at": "2026-12-02T13:20:00Z", "observed_at": "2026-12-02T13:20:00Z",
     "received_at": "2026-12-02T13:20:01Z", "stale": False, "evidence_source": "heartbeat",
     "evidence_revision": 31},
    {"component": "dfc-scheduler", "node_id": None, "instance_id": "sched-1", "liveness": "alive",
     "readiness": "not_ready", "quality": "valid", "quality_reason": "readiness 探测失败：connection refused",
     "reason_code": "readiness_failed", "age_sec": 41, "last_seen_at": "2026-12-02T13:19:31Z",
     "stale": False, "evidence_source": "readiness_probe", "evidence_revision": 12},
    {"component": "dfc-resource", "node_id": None, "instance_id": "res-3", "liveness": "exited",
     "readiness": "not_ready", "quality": "valid", "quality_reason": "进程已退出（exit 1）",
     "reason_code": "process_exited", "age_sec": 320, "last_seen_at": "2026-12-02T13:14:50Z",
     "stale": False, "evidence_source": "process_state", "evidence_revision": 9},
    {"component": "dfc-node", "node_id": None, "instance_id": None, "liveness": "unknown",
     "readiness": "unknown", "quality": "unknown", "quality_reason": "尚未采集到可信证据",
     "reason_code": "not_collected", "age_sec": None, "last_seen_at": None, "stale": False,
     "evidence_source": "none", "evidence_revision": 0},
    {"component": "dfc-monitor", "node_id": None, "instance_id": "mon-2", "liveness": "unknown",
     "readiness": "unknown", "quality": "unknown", "quality_reason": "最近证据超过 180 秒未更新",
     "reason_code": "stale_evidence", "age_sec": 420, "last_seen_at": "2026-12-02T13:13:00Z",
     "stale": True, "evidence_source": "heartbeat", "evidence_revision": 4},
]}

NODE7 = {"snapshot_revision": 3, "items": [
    {"component": "worker", "node_id": "7", "instance_id": "w-1", "liveness": "alive",
     "readiness": "ready", "quality": "valid", "quality_reason": None, "reason_code": None,
     "age_sec": 8, "last_seen_at": "2026-12-02T13:20:04Z", "stale": False,
     "evidence_source": "heartbeat", "evidence_revision": 22},
    {"component": "report", "node_id": "7", "instance_id": None, "liveness": "unknown",
     "readiness": "unknown", "quality": "unknown", "quality_reason": "尚未采集到可信证据",
     "reason_code": "not_collected", "age_sec": None, "last_seen_at": None, "stale": False,
     "evidence_source": "none", "evidence_revision": 0},
    {"component": "nats", "node_id": "7", "instance_id": None, "liveness": "unknown",
     "readiness": "unknown", "quality": "unknown", "quality_reason": "尚未采集到可信证据",
     "reason_code": "not_collected", "age_sec": None, "last_seen_at": None, "stale": False,
     "evidence_source": "none", "evidence_revision": 0},
]}

SOURCES = {"next_cursor": None, "has_more": False, "items": [
    {"source_id": "src-api", "scope": "control", "node_id": None, "component": "dfc-api",
     "instance_id": "api-1", "source_generation": 3, "collection_state": "available",
     "last_received_at": "2026-12-02T13:20:01Z", "oldest_available_at": "2026-12-02T10:00:00Z"},
    {"source_id": "src-sched", "scope": "control", "node_id": None, "component": "dfc-scheduler",
     "instance_id": "sched-9", "source_generation": 2, "collection_state": "stale",
     "last_received_at": "2026-12-02T13:10:00Z", "oldest_available_at": None},
    {"source_id": "src-w1", "scope": "node", "node_id": "7", "component": "dfc-worker",
     "instance_id": "w-1", "source_generation": 4, "collection_state": "available",
     "last_received_at": "2026-12-02T13:20:05Z", "oldest_available_at": "2026-12-02T12:00:00Z"},
    {"source_id": "src-w2", "scope": "node", "node_id": "7", "component": "dfc-worker",
     "instance_id": "w-2", "source_generation": 9, "collection_state": "available",
     "last_received_at": "2026-12-02T12:00:00Z", "oldest_available_at": None},
]}

ENTRIES = {"next_cursor": "c2", "has_more": True, "partial": False, "gaps": [],
           "collection_state": "available", "last_received_at": "2026-12-02T13:20:01Z",
           "items": [
               {"generation": 3, "sequence": 42, "ts": "2026-12-02T13:20:00Z", "level": "INFO",
                "logger": "dfc.api.http", "msg": "GET /api/v1/system-status/services 200 12ms",
                "trace_id": "tr-abc", "truncated": False},
               {"generation": 3, "sequence": 41, "ts": "2026-12-02T13:19:58Z", "level": "WARNING",
                "logger": "dfc.api.rate", "msg": "请求速率接近阈值", "trace_id": "", "truncated": False},
               {"generation": 3, "sequence": 40, "ts": "2026-12-02T13:19:55Z", "level": "ERROR",
                "logger": "dfc.api.db", "msg": "连接池等待超时，已回退只读查询", "trace_id": "tr-def",
                "truncated": False},
           ]}

def handler(route):
    url = route.request.url
    path = url.split("/api/v1", 1)[-1].split("?")[0]
    if path == "/auth/me":
        body = envelope(ME)
    elif path == "/system-status/services":
        body = envelope(SERVICES)
    elif path.startswith("/system-status/nodes/"):
        body = envelope(NODE7)
    elif path == "/service-logs/sources":
        body = envelope(SOURCES)
    elif "/entries" in path:
        body = envelope(ENTRIES)
    else:
        body = {"code": 404, "message": "未实现的 mock 端点 " + path, "err": "mock.missing", "trace_id": ""}
        route.fulfill(status=200, content_type="application/json", body=json.dumps(body))
        return
    route.fulfill(status=200, content_type="application/json", body=json.dumps(body))

def shot(pg, name):
    pg.wait_for_timeout(500)
    pg.screenshot(path=os.path.join(OUT, name + ".png"), full_page=True)
    print("shot", name)

with sync_playwright() as p:
    b = p.chromium.launch(channel="chrome", headless=True)
    ctx = b.new_context(viewport={"width": 1600, "height": 1100})
    ctx.add_init_script("localStorage.setItem('dfc_token','mock-token');localStorage.setItem('dfc_role','super');")
    pg = ctx.new_page()
    errs = []
    pg.on("console", lambda m: errs.append(m.type + ": " + m.text) if m.type in ("error", "warning") else None)
    pg.on("pageerror", lambda e: errs.append("pageerror: " + str(e)))
    pg.route("**/api/v1/**", handler)

    pg.goto(BASE + "/service-logs", wait_until="networkidle")
    pg.wait_for_timeout(1200)
    body = pg.inner_text("body")
    print("service-logs chars", len(body), "has 系统状态", "系统状态" in body, "has 控制服务", "控制服务" in body)
    shot(pg, "service-logs-overview")

    # 控制服务首行「查看日志」→ 精确命中 src-api
    pg.locator("button:has-text('查看日志')").first.click()
    pg.wait_for_timeout(1200)
    body = pg.inner_text("body")
    print("viewer has src-api", "src-api" in body, "entries rows", body.count("dfc.api"))
    shot(pg, "service-logs-viewer-api")

    # 切到 scheduler（实例 sched-1 vs 来源 sched-9 → 实例不一致）
    idx = pg.locator("button:has-text('查看日志')").nth(1)
    idx.click()
    pg.wait_for_timeout(1000)
    body = pg.inner_text("body")
    print("mismatch hint", "实例不一致" in body)
    shot(pg, "service-logs-mismatch")

    # 节点 7 查询
    pg.locator("input").first.fill("7")
    pg.locator("button:has-text('查询')").first.click()
    pg.wait_for_timeout(1000)
    body = pg.inner_text("body")
    print("node rows has worker/report/nats", all(x in body for x in ("worker", "report", "nats")))
    shot(pg, "service-logs-node7")

    # worker 查看日志 → 精确 w-1（即使 w-2 generation 更大）
    btns = pg.locator("button:has-text('查看日志')")
    btns.nth(5).click()
    pg.wait_for_timeout(1200)
    body = pg.inner_text("body")
    print("worker source precise", "src-w1" in body, "not w2", "src-w2" not in body)
    shot(pg, "service-logs-node-worker-viewer")

    # report 无来源
    pg.locator("button:has-text('查看日志')").nth(6).click()
    pg.wait_for_timeout(800)
    body = pg.inner_text("body")
    print("report no source", "无日志来源" in body)
    shot(pg, "service-logs-no-source")

    b.close()
    print("CONSOLE", json.dumps(errs[:10], ensure_ascii=False))
