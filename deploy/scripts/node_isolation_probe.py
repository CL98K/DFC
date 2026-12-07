#!/usr/bin/env python3
"""§3.7 第 38 条：readiness 里 `worker_isolation` 投影合同的探针。

这个脚本的目的**不是**证明 worker 已被隔离，也不是判调度准入，而是把
`/api/v1/readiness` 的字段语义钉死（`docs/design/可观测性.md:112-114`、
`docs/design/接口契约.md:1955`）：

* `dependencies.worker_isolation` 是**服务主机信息投影**，首版 `state` 闭集只有
  `unknown`（`dfc/services/node/identity.py:WORKER_ISOLATION_STATES`）；
* 它不参与 `ready`/`blocked_reasons`，`unknown` 不会把 readiness 打成 503；
* 投影只允许 `{"state"}`，不返回自由 `detail`/秘密；
* 出现 `ok`/`isolated`/`verified` 或其它自报状态，说明投影被改写，必须判 FAIL——
  不能靠改枚举把「没观测」洗成隔离成功；
* 探针结论里的 `ok` 只表示**合同符合**；`isolation_verified` 恒为 false，
  `admission_checked` 恒为 false。真实隔离/准入由 NODE 受信 OS 入口与 worker
  本地执行门单独取证（`dfc/runtime/worker/supervisor.py::require_node_admission`）。

判据（与代码一致，改代码请同步改这里）：

.. code-block:: text

   CONTRACT-PASS 等价于 readiness 可达 且 ready=true
                   且 roles.node.state == "active"
                   且 dependencies.worker_isolation 是对象且含 state
                   且 state ∈ {unknown}（首版闭集）
                   且 投影键集 只允许 {state}（无 detail/自由字段）

   CONTRACT-FAIL 等价于 上述任一不满足；state 为 ok/isolated/verified/missing/partial/
                   unavailable/error/其它 一律 FAIL（闭集之外不猜，也不当证据）。

   两种结论都不代表隔离成功：隔离/准入必须另证，探针不提供 PASS 语义。

用法::

    python deploy/scripts/node_isolation_probe.py --print-criteria
    python deploy/scripts/node_isolation_probe.py --api-base http://127.0.0.1:8000
    python deploy/scripts/node_isolation_probe.py --from-file deploy/evidence/readiness.json
    python deploy/scripts/node_isolation_probe.py --api-base ... --json

退出码：0 合同符合（隔离仍未验证）；1 合同不符；2 参数/读取错误。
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

SCRIPT_VERSION = "2.0"
EXIT_OK = 0
EXIT_FAIL = 1
EXIT_USAGE = 2

#: 首版合同闭集（可观测性 §5、接口契约 §9.17）：worker_isolation 只是信息投影，
#: 唯一合法值是 unknown。与 `dfc/services/node/identity.py:WORKER_ISOLATION_STATES`
#: 必须同值（tests/unit/test_b5_worker_isolation.py 有漂移守卫）；本脚本要独立
#: 部署到 NODE，不能 import dfc，所以这里硬编码。
REGISTERED_STATES = frozenset({"unknown"})
#: 投影对象的合法键集：契约禁止自由 detail/秘密，只允许 state。
PROJECTION_KEYS = frozenset({"state"})

CRITERIA = """\
判据（node_isolation_probe v2.0：核对 readiness 的 worker_isolation 投影合同，不判隔离）
  1. GET /api/v1/readiness 可达（200 或 503 都算可达，503 仍可读 data）
  2. payload.ready is True
  3. payload.roles.node.state == "active"
  4. payload.dependencies.worker_isolation 是对象且含 state
  5. state ∈ {unknown}（首版合同闭集，可观测性 §5 / 接口契约 §9.17）
  6. 投影键集 只允许 {state}：不携带 detail 或其它自由字段
结论
  * 退出码 0 = 合同符合（CONTRACT-PASS），不是隔离成功：isolation_verified 恒 false，
    admission_checked 恒 false；真实隔离/准入必须由 NODE 受信 OS 入口与 worker 本地
    执行门单独取证（不能拿 readiness 200、roles.active 或 unknown 当证明）。
  * state 出现 ok/isolated/verified/missing/partial/unavailable/其它 = 合同不符（FAIL）：
    控制面只投影 unknown，肯定式状态只可能来自改写或自报，不能靠改枚举规避失败。
  * roles 只有 api/sched/resource/node；worker 与 node 同主机，不列 worker 是设计如此。
  * 本脚本不判「节点自身 unknown 禁接活」那道门：那是独立的准入检查，另证。
退出码：0 合同符合（隔离仍未验证）；1 合同不符；2 参数/读取错误。"""


@dataclass(frozen=True)
class Check:
    name: str
    ok: bool
    detail: str


@dataclass(frozen=True)
class Assessment:
    """探针结论。

    ``ok`` 只表示 **readiness 投影合同符合**；隔离与准入永远是「未验证」：
    ``isolation_verified`` / ``admission_checked`` 恒为 False，避免调用方把退出码 0
    误读成隔离成功。真实隔离/准入由 NODE 受信 OS 入口与 worker 本地执行门另证。
    """

    ok: bool
    checks: tuple[Check, ...]
    message: str
    isolation_verified: bool = False
    admission_checked: bool = False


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
    checks.append(
        Check(
            "worker_isolation_present",
            is_object and bool(state),
            "dependencies.worker_isolation 存在且含 state"
            if is_object and state
            else f"dependencies.worker_isolation={isolation!r}（缺 state）",
        )
    )
    registered = state in REGISTERED_STATES
    checks.append(
        Check(
            "worker_isolation_registered",
            registered,
            (
                f"state={state!r} 是首版合同闭集 {sorted(REGISTERED_STATES)} 的唯一值"
                "（信息投影，不参与 ready）"
                if registered
                else (
                    f"state={state or '<缺失>'!r} 不在首版合同闭集 "
                    f"{sorted(REGISTERED_STATES)} 内：readiness 只投影 unknown，"
                    "肯定式/自报状态说明字段被改写，不能当隔离证据，也不能靠改枚举规避失败。"
                )
            ),
        )
    )

    projection_keys = frozenset(isolation) if is_object else frozenset()
    extra_keys = sorted(projection_keys - PROJECTION_KEYS)
    checks.append(
        Check(
            "worker_isolation_projection_keys",
            is_object and not extra_keys,
            (
                f"投影键集={sorted(projection_keys)} 只允许 {sorted(PROJECTION_KEYS)}"
                if is_object and not extra_keys
                else (
                    f"投影携带合同外字段 {extra_keys}：首版只允许 "
                    f"{sorted(PROJECTION_KEYS)}，detail/自由文本不是可核对证据"
                    if is_object
                    else "worker_isolation 不是对象，无法核对键集"
                )
            ),
        )
    )

    ok = all(check.ok for check in checks)
    failed = [check.name for check in checks if not check.ok]
    if ok:
        message = (
            "合同符合（CONTRACT-PASS）：worker_isolation 只投影 state=unknown，"
            "不参与 ready。隔离未验证（NOT VERIFIED）：本结论不是隔离/准入证明，"
            "真实隔离与节点准入须另行取证。"
        )
    elif "worker_isolation_registered" in failed or "worker_isolation_present" in failed:
        message = (
            f"合同不符（FAIL）：worker_isolation={state or '<缺失>'}。"
            "readiness 只投影 unknown，出现其它状态即字段被改写；"
            "本探针不把任何状态解释为隔离成功，也不判节点准入。"
        )
    else:
        message = "合同不符（FAIL）：" + "、".join(failed)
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
        description=(
            "核对 readiness 里 worker_isolation 的投影合同（首版只允许 unknown）；"
            "退出码 0 只表示合同符合，隔离仍未验证。"
        ),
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
                    "probe_version": SCRIPT_VERSION,
                    "contract_ok": assessment.ok,
                    "ok": assessment.ok,
                    "isolation_verified": assessment.isolation_verified,
                    "admission_checked": assessment.admission_checked,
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
    print(
        "隔离验证：未验证（isolation_verified=false，admission_checked=false）",
        file=out,
    )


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
