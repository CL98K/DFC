"""E2E 小工具：测试栈（https://127.0.0.1:7889）的最小 API 客户端。

只为本轮 WSL 节点端到端验证服务，最终会并入 scripts/e2e/wsl_node_e2e.py。
"""
from __future__ import annotations

import json
import ssl
import sys
import urllib.error
import urllib.request
import uuid
from pathlib import Path

BASE = "https://127.0.0.1:7889/api/v1"
ROOT = Path(r"C:\Users\black\Desktop\WorkerSpace\DFC")
OUT = ROOT / "tmp-e2e"
OUT.mkdir(exist_ok=True)
_CTX = ssl._create_unverified_context()


def req(method: str, path: str, body=None, token: str | None = None, *, idem: bool = True):
    data = None if body is None else json.dumps(body).encode("utf-8")
    r = urllib.request.Request(BASE + path, data=data, method=method)
    r.add_header("Content-Type", "application/json")
    if idem:
        r.add_header("Idempotency-Key", str(uuid.uuid4()))
    if token:
        r.add_header("Authorization", "Bearer " + token)
    try:
        with urllib.request.urlopen(r, timeout=20, context=_CTX) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw.strip() else {})
    except urllib.error.HTTPError as e:
        raw = e.read()
        return e.code, (json.loads(raw) if raw.strip() else {})


def login(account: str = "admin", password: str = "Dfc#Test2026wsl2") -> str:
    code, d = req("POST", "/auth/login", {"account": account, "password": password})
    if code != 200:
        raise SystemExit(f"登录失败 {code}: {d}")
    tok = d["data"]["token"]
    (OUT / "tok.txt").write_text(tok, encoding="utf-8")
    return tok


def token() -> str:
    p = OUT / "tok.txt"
    if p.exists():
        return p.read_text(encoding="utf-8").strip()
    return login()


def nodes(tok: str) -> list[dict]:
    code, d = req("GET", "/nodes?page_size=100", token=tok)
    if code != 200:
        raise SystemExit(f"列节点失败 {code}: {d}")
    return d["data"]["items"]


def find_node(tok: str, name: str) -> dict | None:
    for n in nodes(tok):
        if n["name"] == name:
            return n
    return None


def pretty(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, indent=2)


if __name__ == "__main__":
    tok = token()
    for n in nodes(tok):
        print(n["id"], n["name"], n["ip"], n.get("os"), n.get("arch"),
              n.get("status"), "idrev=", n.get("identity_set_revision"),
              "ctrl=", n.get("control_revision"), n.get("install_dir"))
