"""task38 证据探针：真实 OS 进程快照 → 真实 HTTP → 真实 PostgreSQL。

为什么单独一个脚本：条目 38 ③ 的事实争议是「心跳只落 `dfc_role_lease`，
`dfc_component_status` 无 worker 行」。本脚本在本机（Windows，真实进程）上把
两条通道分开跑一遍：

1. 先只发心跳（契约 §9.13.0）：预期 `dfc_component_status` **仍为 0 行**、
   `dfc_node.heartbeat_at` 不推进——这正是当年观测到「无 worker 行」的原因；
2. 再发一份带**本机真实进程快照**的报告：预期落 `worker`/`report`/`nats` 三行
   `scope='node'` 事实，`instance_id` 形如 `<boot_id>:<pid>`；
3. 原样重放同一份报告：行内容（`evidence_revision`/`received_at`）不变。

用法（在自己的测试库上，库可由 `tests/conftest.py` 的迁移机制建出）：

    cd /c/Users/black/Desktop/WorkerSpace/DFC
    DFC_ENV=test DFC_PGPW=111111 DFC_TEST_DB=dfc_ops_real \\
      python deploy/evidence/task38-report-chain-probe.py

脚本不做任何清理：跑完库里的 node/component 行留着当证据（库是任务专用库）。
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import sys
import uuid
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tests"))

os.environ.setdefault("DFC_ENV", "test")
PASSWORD = os.environ.get("DFC_PGPW", "111111")
DBNAME = os.environ.get("DFC_TEST_DB", "dfc_ops_real")
DSN = f"postgresql://postgres:{PASSWORD}@127.0.0.1:5432/{DBNAME}"
# 与 tests/integration/test_node_reporter_api.py 的 `_deploy_config` 同口径：
# 密钥环与允许根走真实环境变量（`dfc/services/node/credentials.py` 每次调用都读）。
os.environ["DFC_SECRET_KEY"] = base64.b64encode(bytes(range(32))).decode("ascii")
os.environ.pop("DFC_SECRET_KEY_OLD", None)
os.environ["DFC_NODE_INSTALL_ROOTS_LINUX"] = json.dumps(["/opt/dfc"])
os.environ.pop("DFC_NODE_INSTALL_ROOTS_WINDOWS", None)

import psycopg  # noqa: E402

import support  # noqa: E402

import dfc.app as app_module  # noqa: E402
from dfc.cli import reporter  # noqa: E402
from dfc.services.node import heartbeat_wire  # noqa: E402
from dfc.web.handlers import node as node_handlers  # noqa: E402
from dfc.web.handlers.ext import node_identity as node_identity_handlers  # noqa: E402

DOMAIN_ROUTES = list(node_handlers.ROUTES) + list(node_identity_handlers.ROUTES)

NODE_NAME = "task38-real-chain"
INSTALL_DIR = "/opt/dfc/reporter"


def _mount_routes() -> None:
    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(p, h) for p, h in DOMAIN_ROUTES if p not in patterns]
    merged.extend(app_module.ROUTES)
    app_module.ROUTES = merged


def _query(sql: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
    with psycopg.connect(DSN) as conn:
        return conn.execute(sql, params).fetchall()


def _component_rows(node_id: str) -> list[tuple[Any, ...]]:
    return _query(
        "SELECT component, liveness, readiness, instance_id, quality, evidence_source,"
        " evidence_revision"
        " FROM dfc_component_status WHERE scope='node' AND node_id=%s"
        " ORDER BY component",
        (node_id,),
    )


def _node_facts(node_id: str) -> tuple[Any, ...]:
    rows = _query(
        "SELECT status, heartbeat_at, sampled_at, process_sampled_at, process_quality,"
        " process_quality_reason"
        " FROM dfc_node WHERE id=%s",
        (node_id,),
    )
    return rows[0] if rows else ()


def _dump_component(rows: list[tuple[Any, ...]]) -> None:
    if not rows:
        print("  (dfc_component_status 该节点 0 行)")
        return
    print("  component | liveness | readiness | instance_id | quality | source | rev")
    for row in rows:
        print("  " + " | ".join("" if v is None else str(v) for v in row))


async def _issue_token(api: Any, admin: str, node_id: str) -> str:
    listed = await api.get(f"/nodes/{node_id}/identities", token=admin)
    created = await api.post(
        f"/nodes/{node_id}/identities",
        token=admin,
        body={
            "allowed_roles": ["worker", "sampler"],
            "expected_identity_set_revision": listed.data["identity_set_revision"],
        },
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    if created.status != 201:
        raise SystemExit(f"签发令牌失败: {created.status} {created.raw[:400]}")
    return created.data["token_once"]


async def _admin_token(api: Any) -> str:
    """引导超管 token：库里可能是初始口令，也可能是上一次测试改过的口令。"""
    resp = await api.login(support.ADMIN_ACCOUNT, support.ADMIN_PASSWORD)
    if resp.status == 200:
        rotated = await api.put(
            "/auth/password",
            token=resp.data["token"],
            body={
                "old_password": support.ADMIN_PASSWORD,
                "new_password": support.ADMIN_READY_PASSWORD,
            },
        )
        if rotated.status != 200:
            raise SystemExit(f"改密失败: {rotated.status} {rotated.raw[:300]}")
        print("[引导] 用初始口令登录并完成强制改密 -> 200")
        return resp.data["token"]
    resp = await api.login(support.ADMIN_ACCOUNT, support.ADMIN_READY_PASSWORD)
    if resp.status != 200:
        raise SystemExit(f"引导超管登录失败: {resp.status} {resp.raw[:300]}")
    print("[引导] 库里口令已是上一轮测试改过的，用 ready 口令登录 -> 200")
    return resp.data["token"]


async def _scenario(api: Any) -> None:
    admin = await _admin_token(api)

    created = await api.post(
        "/nodes",
        token=admin,
        body={
            "name": f"{NODE_NAME}-{uuid.uuid4().hex[:6]}",
            "ip": f"10.240.{uuid.uuid4().int % 250}.{uuid.uuid4().int % 250 + 1}",
            "install_dir": INSTALL_DIR,
            "username": "ops-real",
            "password": "Real-Chain-Passw0rd!2026",
            "os": "linux",
            "arch": "amd64",
        },
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    if created.status != 201:
        raise SystemExit(f"登记节点失败: {created.status} {created.raw[:400]}")
    node_id = created.data["id"]
    print(f"[登记] POST /nodes -> 201 id={node_id} status={created.data['status']}"
          f" heartbeat_at={created.data['heartbeat_at']}")

    token = await _issue_token(api, admin, node_id)
    boot_id = f"task38-boot-{uuid.uuid4().hex[:8]}"
    print(f"[令牌] POST /nodes/{node_id}/identities -> 201（秘密仅首次返回）")

    # ---------------- 阶段 1：只发心跳 ----------------
    hb_body = heartbeat_wire.build_body(boot_id=boot_id, seq=1)
    hb_url = heartbeat_wire.heartbeat_url(api.base_url, node_id)
    hb_code, hb_receipt = await asyncio.to_thread(
        reporter._post, hb_url, token, hb_body, 10.0
    )
    print(f"\n[心跳] POST {hb_url}")
    print(f"  -> {hb_code} receipt={json.dumps(hb_receipt, ensure_ascii=False)[:200]}")
    rows = _component_rows(node_id)
    print(f"[心跳后] dfc_component_status node 行数 = {len(rows)}")
    _dump_component(rows)
    facts = _node_facts(node_id)
    print(f"[心跳后] dfc_node(status, heartbeat_at, sampled_at, process_sampled_at,"
          f" process_quality, process_quality_reason) = {facts}")

    # ---------------- 阶段 2：带真实进程快照的报告 ----------------
    # CPU 占用是两点差分：第一次采集必然是 `cpu_first_sample`（整份记 unknown），
    # 所以先采一次热身、隔 1.2 s 再采一次，用第二次作为「本机真实快照」。
    await asyncio.to_thread(reporter._collect_for_report)
    await asyncio.sleep(1.2)
    processes, quality, reason = await asyncio.to_thread(reporter._collect_for_report)
    count = 0 if processes is None else len(processes)
    print(f"\n[采集] reporter._collect_for_report() -> quality={quality!r}"
          f" reason={reason!r} processes={count}")
    if processes:
        for item in processes:
            print("  " + json.dumps(item, ensure_ascii=False, sort_keys=True))
    payload = reporter.build_report(
        boot_id=boot_id,
        report_seq=1,
        monotonic_elapsed_ms=4321,
        processes=processes,
        quality=quality,
    )
    url = reporter.reports_url(api.base_url, node_id)
    code, receipt = await asyncio.to_thread(reporter._post, url, token, payload, 15.0)
    print(f"\n[报告] POST {url} processes_in_payload={'processes' in payload} -> {code}")
    print(f"  receipt={json.dumps(receipt, ensure_ascii=False)[:300]}")
    rows = _component_rows(node_id)
    print(f"[报告后] dfc_component_status node 行数 = {len(rows)}")
    _dump_component(rows)
    facts = _node_facts(node_id)
    print(f"[报告后] dfc_node(status, heartbeat_at, sampled_at, process_sampled_at,"
          f" process_quality, process_quality_reason) = {facts}")

    # ---------------- 阶段 3：原样重放 ----------------
    code2, receipt2 = await asyncio.to_thread(reporter._post, url, token, payload, 15.0)
    rows2 = _component_rows(node_id)
    print(f"\n[重放] same payload -> {code2} replayed={receipt2.get('replayed') if isinstance(receipt2, dict) else '?'}")
    print(f"[重放后] 行数 = {len(rows2)} 与报告后一致 = {rows2 == rows}")
    _dump_component(rows2)

    # ---------------- 阶段 4：心跳确实不写组件事实 ----------------
    hb2 = heartbeat_wire.build_body(boot_id=boot_id, seq=2)
    hb_code2, _ = await asyncio.to_thread(reporter._post, hb_url, token, hb2, 10.0)
    rows3 = _component_rows(node_id)
    print(f"\n[心跳#2] seq=2 -> {hb_code2}; 组件行数 = {len(rows3)}（心跳不改组件事实）")

    node_view = await api.get(f"/nodes/{node_id}", token=admin)
    data = node_view.data
    print(f"[读回] GET /nodes/{node_id} -> {node_view.status} status={data['status']}"
          f" heartbeat_at={data['heartbeat_at']} sampled_at={data['sampled_at']}"
          f" cpu_cores={data['cpu_cores']} quota={data['quota']}")


def main() -> int:
    print(f"host={os.environ.get('COMPUTERNAME', '?')} python={sys.version.split()[0]} db={DBNAME}")
    print(f"dsn={DSN.split('@')[-1]}")
    _mount_routes()
    support.run(lambda: _scenario_main())
    return 0


async def _scenario_main() -> None:
    async with support.running_api(DSN) as api:
        await _scenario(api)


if __name__ == "__main__":
    raise SystemExit(main())
