"""L4 E2E 探针：登录 + 关键资源勘察（不修改数据）。"""
from __future__ import annotations

import json
import sys

import requests

BASE = "http://127.0.0.1:8899"
S = requests.Session()


def login():
    r = S.post(BASE + "/api/v1/auth/login", json={"account": "admin", "password": "Dfc#Admin2026"}, timeout=10)
    print("login", r.status_code)
    tok = r.json()["data"]["token"]
    S.headers["Authorization"] = "Bearer " + tok
    return tok


def show(path, params=None, n=400):
    r = S.get(BASE + path, params=params, timeout=30)
    body = r.text
    print(f"\n== GET {path} params={params} -> {r.status_code}")
    try:
        j = r.json()
    except ValueError:
        print(body[:n]); return None
    print(json.dumps(j, ensure_ascii=False)[:n])
    return j


if __name__ == "__main__":
    login()
    show("/api/v1/permissions", n=300)
    show("/api/v1/workspaces", n=800)
    show("/api/v1/models", n=600)
    show("/api/v1/flows", n=600)
    show("/api/v1/operators", {"kind": "builtin"}, n=800)
    show("/api/v1/resources", n=400)
    show("/api/v1/datasources", n=600)
    show("/api/v1/nodes", n=600)
    show("/api/v1/settings", n=1200)
    show("/api/v1/executions", n=400)
