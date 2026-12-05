"""触发一次执行，边跑边查 dfc_source_chunk 行数变化：验证「块到底写没写、写了会不会消失」。"""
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


def main():
    token = login()
    headers = {"Authorization": f"Bearer {token}"}
    key = str(uuid.uuid4())
    r = requests.post(f"{BASE}/flows/{FLOW}/run", headers={**headers, "Idempotency-Key": key}, timeout=20)
    print("run:", r.status_code, r.text[:200])
    exe = r.json()["data"]["id"]
    with psycopg.connect(DSN, autocommit=True) as conn:
        last = None
        deadline = time.time() + 90
        while time.time() < deadline:
            chunk_n = conn.execute(
                "SELECT count(*) FROM dfc_source_chunk WHERE plan_id IN "
                "(SELECT plan_id FROM dfc_source_plan WHERE execution_id=%s)",
                (exe,),
            ).fetchone()[0]
            plans = conn.execute(
                "SELECT count(*) FROM dfc_source_plan WHERE execution_id=%s", (exe,)
            ).fetchone()[0]
            steps = conn.execute(
                "SELECT step_id, status, blocks_out, rows FROM dfc_exec_step WHERE execution_id=%s ORDER BY step_id",
                (exe,),
            ).fetchall()
            cur = (chunk_n, plans, tuple(steps))
            if cur != last:
                print(time.strftime("%H:%M:%S"), "chunks=", chunk_n, "plans=", plans, "steps=", steps, flush=True)
                last = cur
            st = conn.execute("SELECT status FROM dfc_execution WHERE id=%s", (exe,)).fetchone()
            if st and st[0] not in ("queued", "running"):
                print("final:", st[0], "chunks=", chunk_n)
                break
            time.sleep(0.4)
    print("execution:", exe)


if __name__ == "__main__":
    sys.exit(main())
