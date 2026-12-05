# -*- coding: utf-8 -*-
"""排查：组件状态 instance_id 与日志来源 instance_id 是否一致。只读。"""
import json
import os
import sys
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")
import httpx

B = "http://127.0.0.1:8899/api/v1"
c = httpx.Client(timeout=20)
r = c.post(B + "/auth/login", json={"account": "admin", "password": "Dfc#Admin2026"})
print("login", r.status_code)
tok = r.json()["data"]["token"]
h = {"Authorization": "Bearer " + tok}

for path in ("/system-status/services", "/service-logs/sources?limit=200"):
    resp = c.get(B + path, headers=h)
    print("\n==", path, resp.status_code)
    print(json.dumps(resp.json(), ensure_ascii=False)[:4000], flush=True)

# ---- spool 目录里的 meta ----
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
for key in ("DFC_DB_DSN", "DFC_SERVICE_LOG_DIR", "DFC_DATA_DIR"):
    print(f"\n{key}={os.environ.get(key)}", flush=True)
