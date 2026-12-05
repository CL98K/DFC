"""L4 验收：执行详情/审计/第二次重跑/幂等重放。"""
import json
import sys
import time
import uuid

import psycopg
import requests

BASE = "http://127.0.0.1:8899/api/v1"
DSN = "host=127.0.0.1 port=15432 dbname=dfc user=postgres password=111111"
FLOW = "fl_l4_1205095217"


def login():
    r = requests.post(f"{BASE}/auth/login", json={"account": "admin", "password": "Dfc#Admin2026"}, timeout=15)
    return r.json()["data"]["token"]


def get(path, token, **kw):
    r = requests.get(f"{BASE}{path}", headers={"Authorization": f"Bearer {token}"}, timeout=30, **kw)
    return r.status_code, r.json()


def wait_done(exe, token, timeout=120):
    deadline = time.time() + timeout
    while time.time() < deadline:
        _, body = get(f"/executions/{exe}", token)
        d = body["data"]
        if d["summary"]["status"] not in ("queued", "running"):
            return d
        time.sleep(1.0)
    return d


def run_flow(token, key):
    r = requests.post(
        f"{BASE}/flows/{FLOW}/run",
        headers={"Authorization": f"Bearer {token}", "Idempotency-Key": key},
        timeout=30,
    )
    return r.status_code, r.json()


def main():
    token = login()
    out = {}

    # 1) 第一次执行（已跑完，取详情/日志/块/审计）
    first = "exe_6127d8cfdf1c"
    st, body = get(f"/executions/{first}", token)
    out["first_detail_status"] = st
    d = body["data"]
    out["first_execution"] = {
        "status": d["summary"]["status"],
        "elapsed_ms": d["summary"]["elapsed_ms"],
        "steps": [(s["id"], s["status"], s.get("rows"), s.get("blocks_out")) for s in d.get("steps", [])],
    }
    st, body = get(f"/executions/{first}/logs", token)
    out["logs_status"] = st
    logs = body["data"]["items"]
    out["log_sample"] = [f'{x["step"]}: {x["msg"][:100]}' for x in logs[:5]]
    st, body = get(f"/executions/{first}/steps/s_read/chunks", token)
    out["s_read_chunks"] = [
        (c.get("chunk_id"), c.get("kind"), c.get("rows"), c.get("status")) for c in body["data"]["items"]
    ]
    st, body = get("/audits", token, params={"keyword": FLOW, "page": 1, "size": 50})
    out["audit_total"] = body["data"]["total"]
    out["audits"] = [
        (a["ts"], a["action"], a["result"], a["target"]) for a in body["data"]["items"][:6]
    ]

    # 2) 第二次执行：新幂等键，验重跑（upsert 不增行）
    key2 = str(uuid.uuid4())
    st, body = run_flow(token, key2)
    out["second_run_http"] = st
    exe2 = body["data"]["id"]
    time.sleep(1)
    # 3) 同一幂等键重放：必须返回同一执行
    st, body = run_flow(token, key2)
    out["replay_http"] = st
    out["replay_same_execution"] = body["data"]["id"] == exe2
    d2 = wait_done(exe2, token)
    out["second_execution"] = {
        "id": exe2,
        "status": d2["summary"]["status"],
        "steps": [(s["id"], s["status"], s.get("rows")) for s in d2.get("steps", [])],
    }

    with psycopg.connect(DSN, autocommit=True) as conn:
        out["dst_order"] = conn.execute("SELECT id, out FROM l4_e2e_1205095217.dst_order ORDER BY id").fetchall()
        out["dst_rows"] = conn.execute("SELECT count(*) FROM l4_e2e_1205095217.dst_order").fetchone()[0]
        out["src_rows"] = conn.execute("SELECT count(*) FROM l4_e2e_1205095217.src_order").fetchone()[0]
        out["sink_effects"] = conn.execute(
            "SELECT count(*) FROM dfc_sink_effect WHERE execution_id=%s", (exe2,)
        ).fetchone()[0]
    print(json.dumps(out, ensure_ascii=False, default=str, indent=2))


if __name__ == "__main__":
    sys.exit(main())
