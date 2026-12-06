#!/usr/bin/env python3
"""§3.7 第 38 条：worker 隔离/监管的探针与判据（控制面到底看到了什么）。

这个脚本的目的**不是**证明 worker 已被隔离，而是把控制面能给出的证据边界写死：
`/api/v1/readiness` 的 `dependencies.worker_isolation` 目前是 node 侧填的
`{"state":"unknown","detail":"worker 运行在 NODE 主机、由节点 OS/servicectl 监管，
控制面不观测其进程"}`（`dfc/services/node/identity.py:2462-2464`）。因此：

* `unknown` 必须判 FAIL，且失败输出要说明「roles.active / readiness 200 不是隔离证明」；
* 只有 node 侧上报了非 unknown 的状态并附 detail（OS 服务停用、进程不存在、端口不可达
  等可核对证据）才判 PASS；
* `workers` 不在 `roles` 里是设计如此（worker 与 node 同主机），脚本不把它当缺失。

判据（与代码一致，改代码请同步改这里）：

.. code-block:: text

   PASS  ⇔ readiness 可达 且 ready=true
           且 roles.node.status == "active"
           且 dependencies.worker_isolation 是对象
           且 state ∈ {ok, isolated, verified}（大小写不敏感）
           且 state == "ok" 时 detail 非空

   FAIL  ⇔ 上述任一不满足；state ∈ {unknown, missing, partial, unavailable,
           error, failed, not_isolated} 一律 FAIL（契约 §5.3 第 23 条点名
           前四项均非 PASS），未知 state 也 FAIL（闭集之外不猜）。

用法::

    python deploy/scripts/node_isolation_probe.py --print-criteria
    python deploy/scripts/node_isolation_probe.py --api-base http://127.0.0.1:8000
    python deploy/scripts/node_isolation_probe.py --from-file deploy/evidence/readiness.json
    python deploy/scripts/node_isolation_probe.py --api-base ... --json

退出码：0 判据满足；1 判据不满足（含 unknown）；2 参数/读取错误。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Mapping, Sequence

SCRIPT_VERSION = "1.0"
EXIT_OK = 0
EXIT_FAIL = 1
EXIT_USAGE = 2

PASS_STATES = frozenset({"ok", "isolated", "verified"})
FAIL_STATES = frozenset(
    {
        # 契约 §5.3 第 23 条点名的四项：unknown/missing/partial/unavailable 均非 PASS。
        "unknown",
        "missing",
        "partial",
        "unavailable",
        "error",
        "failed",
        "not_isolated",
    }
)
DETAIL_REQUIRED_FOR = frozenset({"ok"})

CRITERIA = """\
判据（node_isolation_probe v1.0）
  1. GET /api/v1/readiness 可达（200 或 503 都算可达，503 仍可读 data）
  2. payload.ready is True
  3. payload.roles.node.status == "active"
  4. payload.dependencies.worker_isolation 是对象且含 state
  5. state.lower() ∈ {ok, isolated, verified}；unknown/missing/partial/unavailable/
     error/failed/not_isolated/其它 = FAIL（前四项由契约 §5.3 第 23 条点名）
  6. state == "ok" 时 detail 必须非空（说明隔离依据）
说明
  * roles 只有 api/sched/resource/node，worker 与 node 同主机，不列 worker 是设计如此；
  * 控制面不观测 worker 进程，readiness 200 / roles.active 都不能当隔离证明；
  * worker_isolation=unknown 的失败必须由 NODE 侧 OS/服务证据补齐（服务停用、进程不存在、
    端口不可达），本脚本不会把 unknown 洗成 PASS。"""


@dataclass(frozen=True)
class Check:
    name: str
    ok: bool
    detail: str


@dataclass(frozen=True)
class Assessment:
    ok: bool
    checks: tuple[Check, ...]
    message: str


def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def unwrap(payload: Any) -> dict[str, Any]:
    """兼容 503 的 `{"data": {...}}` 包裹与直接对象。"""
    root = _as_dict(payload)
    if isinstance(root.get("data"), dict) and "ready" not in root:
        return _as_dict(root["data"])
    return root


def _role_entries(value: Any) -> list[dict[str, Any]]:
    """把 readiness 的 `roles` 规范成「条目对象」列表（两种形状都吃）。

    契约里 `/api/v1/readiness` 的 `roles` 是**数组**：
    `[{"role": "node", "instance_id": ..., "state": "active"}, ...]`
    （`docs/design/接口契约.md:1853`），真机 readiness 也是这个形状
    （`deploy/evidence/task38-node-isolation-admission.txt:34`）。早期版本只按
    `{"node": {...}}` 的字典读，于是数组输入被 `_as_dict()` 吞成 `{}`，
    `node_role_active` 恒 false。这里两种形状都支持，并容忍条目里用 `name`
    代替 `role` 的写法（部分自报接口用 `name`）。
    """
    if isinstance(value, dict):
        # 字典形状：role 名在 key 上，条目内部可能不重复写 role。
        entries: list[dict[str, Any]] = []
        for name, item in value.items():
            entry = _as_dict(item)
            if not entry:
                continue
            if not str(entry.get("role") or entry.get("name") or "").strip():
                entry = {**entry, "role": str(name)}
            entries.append(entry)
        return entries
    if isinstance(value, list):
        return [_as_dict(item) for item in value if isinstance(item, dict)]
    return []


def _find_role(value: Any, role: str) -> dict[str, Any]:
    """在两种 `roles` 形状里找 `role` 条目；找不到返回 `{}`（按缺失处理）。"""
    wanted = role.strip().lower()
    for entry in _role_entries(value):
        label = str(entry.get("role") or entry.get("name") or "").strip().lower()
        if label == wanted:
            return entry
    return {}


def assess(payload: Any) -> Assessment:
    body = unwrap(payload)
    roles = body.get("roles")
    dependencies = _as_dict(body.get("dependencies"))
    isolation = dependencies.get("worker_isolation")

    checks: list[Check] = []
    checks.append(
        Check("ready", body.get("ready") is True, f"ready={body.get('ready')!r}")
    )

    node_role = _find_role(roles, "node")
    node_status = str(
        node_role.get("state") or node_role.get("status") or ""
    ).strip().lower()
    checks.append(
        Check(
            "node_role_active",
            node_status == "active",
            f"roles.node.state={node_status or '<缺失>'!r}",
        )
    )

    is_object = isinstance(isolation, dict)
    state = str(isolation.get("state") or "").strip().lower() if is_object else ""
    detail = str(isolation.get("detail") or "").strip() if is_object else ""
    checks.append(
        Check(
            "worker_isolation_present",
            is_object and bool(state),
            "dependencies.worker_isolation 存在且含 state"
            if is_object and state
            else f"dependencies.worker_isolation={isolation!r}（缺 state）",
        )
    )
    checks.append(
        Check(
            "worker_isolation_known",
            state in PASS_STATES,
            (
                f"state={state!r} 在判据闭集 {sorted(PASS_STATES)} 内"
                if state in PASS_STATES
                else (
                    f"state={state or '<缺失>'!r}：控制面未观测到 worker 隔离。"
                    "readiness 200 / roles.active 都不是隔离证明；需 NODE 侧 OS/服务证据"
                    "（worker 服务停用、进程不存在、端口不可达），不能把 unknown 当通过。"
                )
            ),
        )
    )
    checks.append(
        Check(
            "worker_isolation_detail",
            state not in DETAIL_REQUIRED_FOR or bool(detail),
            f"detail={detail!r}" if detail else "state=ok 但 detail 为空，无法核对隔离依据",
        )
    )

    ok = all(check.ok for check in checks)
    failed = [check.name for check in checks if not check.ok]
    if ok:
        message = f"PASS：worker_isolation={state}，detail={detail!r}"
    elif "worker_isolation_known" in failed:
        message = (
            f"FAIL：worker_isolation={state or '<缺失>'}。控制面不观测 worker 进程，"
            "必须补 NODE 侧 OS/服务证据；本项当前不满足调度隔离准入。"
        )
    else:
        message = "FAIL：" + "、".join(failed)
    return Assessment(ok=ok, checks=tuple(checks), message=message)


class TransportError(Exception):
    pass


def fetch_readiness(base_url: str, token: str, timeout: float = 10.0) -> dict[str, Any]:
    request = urllib.request.Request(
        base_url.rstrip("/") + "/api/v1/readiness",
        headers={"Accept": "application/json", "Authorization": f"Bearer {token}"},
        method="GET",
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read()
    except urllib.error.HTTPError as exc:  # 503 也带可读 body
        raw = exc.read()
        if exc.code not in (200, 503):
            raise TransportError(f"HTTP {exc.code}: {raw[:300]!r}") from exc
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise TransportError(str(exc)) from exc
    try:
        payload = json.loads(raw.decode("utf-8", "replace") or "null")
    except json.JSONDecodeError as exc:
        raise TransportError(f"响应不是 JSON：{exc}") from exc
    return unwrap(payload)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="node_isolation_probe.py",
        description="核对 readiness 里 worker_isolation 的证据边界；unknown 一律 FAIL。",
    )
    parser.add_argument("--api-base", default="http://127.0.0.1:8000")
    parser.add_argument("--token-env", default="DFC_TOKEN")
    parser.add_argument("--from-file", help="读取已抓取的 readiness JSON（不联网）")
    parser.add_argument("--print-criteria", action="store_true")
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--timeout", type=float, default=10.0)
    return parser


def _print(assessment: Assessment, *, as_json: bool, out: Any) -> None:
    if as_json:
        print(
            json.dumps(
                {
                    "ok": assessment.ok,
                    "message": assessment.message,
                    "checks": [
                        {"name": c.name, "ok": c.ok, "detail": c.detail}
                        for c in assessment.checks
                    ],
                },
                ensure_ascii=False,
                indent=2,
            ),
            file=out,
        )
        return
    print(f"结论：{assessment.message}", file=out)
    for check in assessment.checks:
        print(f"[{'PASS' if check.ok else 'FAIL'}] {check.name}: {check.detail}", file=out)


def main(
    argv: Sequence[str] | None = None,
    *,
    out: Any = None,
    err: Any = None,
) -> int:
    out = out or sys.stdout
    err = err or sys.stderr
    args = build_parser().parse_args(list(sys.argv[1:] if argv is None else argv))

    if args.print_criteria:
        print(CRITERIA, file=out)
        return EXIT_OK

    if args.from_file:
        try:
            with open(args.from_file, "r", encoding="utf-8") as handle:
                payload = json.load(handle)
        except (OSError, json.JSONDecodeError) as exc:
            print(f"读取 readiness JSON 失败：{exc}", file=err)
            return EXIT_USAGE
    else:
        token = os.environ.get(args.token_env)
        if not token:
            print(f"参数错误：环境变量 {args.token_env} 未设置（或用 --from-file）", file=err)
            return EXIT_USAGE
        try:
            payload = fetch_readiness(args.api_base, token, args.timeout)
        except TransportError as exc:
            print(f"读取 readiness 失败：{exc}", file=err)
            return EXIT_USAGE

    assessment = assess(payload)
    _print(assessment, as_json=args.json, out=out)
    return EXIT_OK if assessment.ok else EXIT_FAIL


if __name__ == "__main__":
    sys.exit(main())
