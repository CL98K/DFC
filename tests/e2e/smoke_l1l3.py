"""L1–L3 真实服务冒烟：登录、改初始口令，然后逐个打关键端点，打印状态码与摘要。

用法（服务已启动在 127.0.0.1:18080、库为全新初始化的目标 schema）::

    python tests/e2e/smoke_l1l3.py

环境变量 ``DFC_SMOKE_BASE`` 可改基址，``DFC_SMOKE_PASSWORD`` 可改初始口令。
"""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request

BASE = os.environ.get("DFC_SMOKE_BASE", "http://127.0.0.1:18080")
INITIAL = os.environ.get("DFC_SMOKE_PASSWORD", "DfcAdmin#2026")
READY = INITIAL + "x"

#: (方法, 路径, 期望状态码, 说明)；写请求的 body 放在 PATHS_BODY 里。
CASES: list[tuple[str, str, int, str]] = [
    ("GET", "/readyz", 200, "就绪探针（含 schema 摘要门禁）"),
    ("POST", "/api/v1/auth/login", 200, "登录"),
    ("GET", "/api/v1/auth/me", 200, "当前账户"),
    ("PUT", "/api/v1/auth/password", 200, "改初始口令"),
    ("GET", "/api/v1/auth/me", 200, "改密后 me（must_change_password 应转 false）"),
    ("GET", "/api/v1/permissions", 200, "L1 权限：17 模块目录 + 角色矩阵"),
    ("GET", "/api/v1/roles", 200, "L1 权限：角色列表"),
    ("GET", "/api/v1/users", 200, "L1 权限：账户列表"),
    ("GET", "/api/v1/audits", 200, "L1 审计日志"),
    ("GET", "/api/v1/alerts", 200, "L1 告警中心"),
    ("GET", "/api/v1/settings", 200, "L1 系统设置"),
    ("GET", "/api/v1/settings/catalog", 200, "L1 系统设置目录"),
    ("GET", "/api/v1/nodes", 200, "L1 节点管理"),
    ("GET", "/api/v1/workspaces?direction=operator", 200, "L1 业务空间（算子方向）"),
    ("GET", "/api/v1/workspaces?direction=datasource", 200, "L1 业务空间（数据源方向）"),
    ("GET", "/api/v1/workspaces", 200, "L1 业务空间（省略 direction = 不限方向，契约 §9.9.3）"),
    ("GET", "/api/v1/workspaces/ws_operator_builtin", 200, "内置算子空间（common）"),
    ("GET", "/api/v1/workspaces/ws_operator_builtin/categories", 200, "空间业务分类列表"),
    ("GET", "/api/v1/workspaces/ws_operator_builtin/references", 200, "空间引用列表"),
    ("GET", "/api/v1/workspaces/ws_operator_builtin/members", 200, "空间成员与动作"),
    ("GET", "/api/v1/datasources", 200, "L2 数据源列表"),
    ("GET", "/api/v1/models", 200, "L2 融合模型列表"),
    ("GET", "/api/v1/operators", 200, "L2 算子库列表"),
    ("GET", "/api/v1/operators?kind=builtin", 200, "L2 内置算子"),
    ("GET", "/api/v1/lineage", 200, "L3 血缘"),
    ("GET", "/api/v1/lineage/models", 200, "L3 血缘模型视图"),
    ("GET", "/api/v1/resources", 200, "L3 数据字典"),
    ("GET", "/api/v1/flows", 200, "L4 流程（只验不报错）"),
    ("GET", "/api/v1/overview", 200, "L5 总览（只验不报错）"),
    ("GET", "/api/v1/bus/overview", 200, "L5 总线（只验不报错）"),
]

BODIES: dict[str, dict] = {
    "/api/v1/auth/login": {"account": "admin", "password": INITIAL},
    "/api/v1/auth/password": {"old_password": INITIAL, "new_password": READY},
}


def call(method: str, path: str, token: str | None) -> tuple[int, str]:
    url = BASE + path
    data = None
    headers = {"Accept": "application/json"}
    body = BODIES.get(path)
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.status, resp.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", "replace")


def short(payload: str) -> str:
    try:
        parsed = json.loads(payload)
    except ValueError:
        return payload.strip()[:80]
    if isinstance(parsed, dict) and "data" in parsed:
        data = parsed["data"]
        if isinstance(data, list):
            return f"list[{len(data)}]"
        if isinstance(data, dict):
            keys = ",".join(list(data)[:8])
            return f"dict{{{keys}}}"
        return str(data)[:60]
    return payload.strip()[:60]


def main() -> int:
    token: str | None = None
    failures: list[str] = []
    for method, path, want, label in CASES:
        status, payload = call(method, path, token)
        if path == "/api/v1/auth/login" and status == 200:
            try:
                token = json.loads(payload)["data"]["token"]
            except (ValueError, KeyError):
                token = None
        mark = "ok " if status == want else "FAIL"
        print(f"{mark} {status:>3} {method:<4} {path:<52} {label} · {short(payload)}")
        if status != want:
            failures.append(f"{method} {path} → {status}（期望 {want}）{payload.strip()[:200]}")
    if failures:
        print("\n失败项：")
        for item in failures:
            print(" -", item)
        return 1
    print(f"\n全部 {len(CASES)} 项通过")
    return 0


if __name__ == "__main__":
    sys.exit(main())
