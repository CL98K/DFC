"""B7：节点管理端到端（真实 PG + 真实 HTTP）。

覆盖契约 §8.6 路由、§9.6 节点逐接口（`docs/design/接口契约.md:1204-1240`）、§4 分页约定、§6.2 状态机冲突：
节点列表（共享资源、纯数组、监控采样过期时资源值必须为 null 而不是 0；DTO 字段集见
契约 :1204，墓碑三键只在详情出现，见 :1230）、
注册（`{name,ip,install_dir,username,password,ssh_port?,os?,arch?}`，见契约 :1217；
同名/同 IP 409、缺名 400 `node.name_required`、初始 pending + quota 1 / cpu_default / 修订 0；
响应绝不回显任何凭据形态，见 :1218/:1221）、
下线（必须带 Idempotency-Key 与 {expected_control_revision}，
受理即回 202、空体不再兼容）、
配额（`{quota, expected_revision}` CAS：1..当前可设置上限，CPU 已知=逻辑核数、
未知=8；监控过期与 CPU 未知都不妨碍人工 PUT；陈旧修订 409 node.quota_conflict）、
进程列表（node 模块授权者只读）；节点日志只走 §9.17 的 `/nodes/{id}/runtime-logs`，
旧 `/nodes/{id}/logs` 按契约 :1338/:2007 不注册，一律 404 `common.route_not_found`。

配额字段口径见设计 §7.1.1（`docs/design/数织云DFC架构设计.md:1335-1355`）与契约 §9.6
（`docs/design/接口契约.md:1204-1215`）：`quota` 是持久正整数（登记初值 1），
`effective_quota` 恒等于它，`active_reserved_slots` 是未释放预留槽位，
`available_slots = max(0, effective_quota - active_reserved_slots)`，
`cpu_logical_cores`（及兼容别名 `cpu_cores`）是机器事实、未知为 null。
设计 :1350-1351 明确「不引入容量评估状态或评估结论」，所以这里不断言任何
capacity_status / step_peak_mem_mb 之类的评估字段；契约 :1204 的字段清单里也没有
`quota_cap`（上限是 PUT quota 的校验规则，不是 DTO 字段），更没有 0052 迁移之后
已不存在的 `credential_configured` / `credential_revision`（凭据改由专用只写接口
`PUT /nodes/{id}/credentials` 成对替换，契约 :1218）。

说明：`dfc/web/routes.py` 不在本域写域内，这里在测试内把本域 `ROUTES` 插到
`/api/v1/.*` 兜底之前（幂等），保证真实 HTTP 打到真实 handler。
"""

from __future__ import annotations

import json
import os
import uuid
from datetime import timedelta
from typing import Any

import pytest
import psycopg

import support

from dfc import config
from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.auth import perm
from dfc.services.node import coordinator
from dfc.services.node import node as node_service
from dfc.store.pg import Database
from dfc.web.handlers import node as node_handlers
from dfc.web.handlers.ext import node_ops as node_ops_handlers

DOMAIN_ROUTES = list(node_handlers.ROUTES) + list(node_ops_handlers.ROUTES)

#: `GET /nodes` 每项字段（契约 §9.6 :1251；列表、详情、quota 响应共用同一套字段）
LIST_KEYS = {
    "id",
    "name",
    "ip",
    "os",
    "arch",
    "status",
    "cpu_logical_cores",
    "cpu_cores",
    "mem_total_mb",
    "cpu",
    "mem",
    "quota",
    "quota_source",
    "quota_revision",
    # 控制面三键（契约 §9.6 :1206；0028 落列）
    "control_revision",
    "scheduling_disabled",
    "active_drain_operation_id",
    "effective_quota",
    "active_reserved_slots",
    "available_slots",
    "running",
    "steps",
    "heartbeat_at",
    "sampled_at",
    "sample_attempt_at",
    "version",
    "last_error",
}

#: 详情额外带四项归属/凭据非秘密事实（D-175；明细见 docs/impl/文档与实现差异.md:23）。
#: 列表（契约 :1204）**不带**这四键：它们只在节点详情里出现。
OWNERSHIP_KEYS = {
    "install_dir",
    "ssh_port",
    "credentials_revision",
    "credentials_updated_at",
}

#: 详情额外带墓碑三键（契约 :1230），活动节点为 null；列表不带
DETAIL_KEYS = LIST_KEYS | {"deleted_at", "deleted_by", "delete_operation_id"} | OWNERSHIP_KEYS

#: 契约 :1250-1266：bootstrap 的 source_bundle 段必带这四个字段（`message` 仅在不可用时出现）
BUNDLE_KEYS = {"artifact", "contains", "sha256", "size_bytes", "available"}

#: 契约 :1230 的墓碑三键：只有「详情」追加，活动节点三者均为 null
TOMBSTONE_KEYS = {"deleted_at", "deleted_by", "delete_operation_id"}


def _assert_node_object(payload: dict[str, Any], *, what: str) -> None:
    """登记 / 配额回执的字段集合（契约 :1204 vs :1230）。

    :1204 写明 `GET /nodes` 每项就是那 28 个键，且「节点详情、quota 更新响应及两类
    layout 复用相同配额字段和语义」；:1230 只写「详情增加 `deleted_at` / `deleted_by` /
    `delete_operation_id`」。契约没有说 `POST /nodes` 的 201 回执与 `PUT .../quota`
    的回执是否算「详情」——文档未定（已在回报中作为设计歧义点名），因此这里按「示例为
    最小集」处理：28 键必须齐全、不得出现三键以外的任何键；墓碑三键可缺（活动节点本
    来就是 null），一旦出现就必须是 null。GET 详情仍按 :1230 严格断言 `DETAIL_KEYS`。
    """
    keys = set(payload.keys())
    missing = LIST_KEYS - keys
    extra = keys - DETAIL_KEYS
    assert not missing, f"{what} 缺字段（契约 :1204）：{sorted(missing)}"
    assert not extra, f"{what} 多了契约未定义的字段（:1204/:1230）：{sorted(extra)}"
    for tombstone in sorted(keys & TOMBSTONE_KEYS):
        assert payload[tombstone] is None, f"{what} 的活动节点 {tombstone} 必须为 null"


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


def _install_policy(monkeypatch) -> None:
    """安装目录策略已按契约 :1331/:1336 收敛为「用户自选位置」。

    安装允许根白名单（`DFC_NODE_INSTALL_ROOTS_*`）随《接口契约》撤销而移除（见
    `dfc/config.py` 与 `dfc/services/node/node.py:732 _install_dir_value`）：登记期只做
    语法校验（绝对路径、无 `.`/`..`、非根、非 UNC/设备命名空间）与「部署清单里已登记的
    保护目录」冲突校验，**不再要求落在某个根内**。因此这里不再需要给允许根。

    受保护目录清单（`DFC_NODE_PROTECTED_PATHS`，JSON 对象、键为已登记 node_id，
    《部署与运维》:103）不在这里配：它是按节点登记的，登记时 node id 由服务端生成，
    所以需要 `install` 受理成功的用例用 `_protect(node_id)` 在拿到 id 之后补登。
    """
    return None


#: 当前用例的 monkeypatch（`_protect` 用它写环境变量，测试结束自动还原）
_ACTIVE_MONKEYPATCH: list[Any] = []


def _protect(node_id: str, *paths: str) -> None:
    """为某个已登记节点补上受保护目录清单（《部署与运维》:103）。

    受保护目录是部署配置里按 node_id 索引的 JSON 对象；`install` 受理时缺这份清单就
    fail-closed（拒绝安装）。用例需要 install 成功，就必须先给该节点登记清单。
    """
    data: dict[str, Any] = {}
    raw = os.environ.get("DFC_NODE_PROTECTED_PATHS")
    if raw:
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            data = dict(parsed)
    data[str(node_id)] = list(paths) or [PROTECTED_DIR]
    value = json.dumps(data)
    if _ACTIVE_MONKEYPATCH:
        _ACTIVE_MONKEYPATCH[-1].setenv("DFC_NODE_PROTECTED_PATHS", value)
    else:  # pragma: no cover - 只在直接调 helper 时走到
        os.environ["DFC_NODE_PROTECTED_PATHS"] = value


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)
    _install_policy(monkeypatch)
    _ACTIVE_MONKEYPATCH.append(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    try:
        support.run(_main)
    finally:
        _ACTIVE_MONKEYPATCH.pop()


def _key() -> str:
    """新的 `Idempotency-Key`（D-122 之后 DELETE 必须带，没有空体兼容）。"""
    return str(uuid.uuid4())


#: 契约 :1217：登记必须带 `install_dir` + OS 账号口令（服务端加密持久化，:1218），
#: 口令只用于出站连接、绝不回显（:1221）。这些常量只出现在请求里。
REGISTER_USER = "ops-register"
REGISTER_PASSWORD = "Reg-Passw0rd!2026"
REGISTER_INSTALL_DIR = "/opt/dfc/nats"
REGISTER_INSTALL_DIR_WINDOWS = "C:\\DFC\\nats"
#: 某节点的受保护目录示例（数据目录）：与上面两条安装目录既不相同也不互为祖先
PROTECTED_DIR = "/opt/dfc/data"


def _register_body(
    name: str,
    ip: str | None = None,
    *,
    install_dir: str = REGISTER_INSTALL_DIR,
    os_name: str | None = None,
    arch: str | None = None,
    **extra: Any,
) -> dict[str, Any]:
    """契约 :1217 的登记请求体（`name`,`ip`,`install_dir`,`username`,`password`[,`os`,`arch`]）。"""
    body: dict[str, Any] = {
        "name": name,
        "install_dir": install_dir,
        "username": REGISTER_USER,
        "password": REGISTER_PASSWORD,
    }
    if ip is not None:
        body["ip"] = ip
    if os_name is not None:
        body["os"] = os_name
    if arch is not None:
        body["arch"] = arch
    body.update(extra)
    return body


def _assert_no_credential_material(payload: Any) -> None:
    """契约 :1218/:1221：节点 API/回执/列表都不返回明文、密文或哈希。

    D-175 之后详情带 `credentials_revision` / `credentials_updated_at` 两个
    **非秘密**键名（哪一版凭据、什么时候换的），它们含 `credential` 子串但本身
    不是凭据材料；先把这两个白名单键名从文本里剔掉，再拿下面那组子串兜底 ——
    既不让新键假红，也不放宽「密文/用户名/口令一律不出现」这条死线。
    """
    text = json.dumps(payload, ensure_ascii=False).lower()
    for allowed in ("credentials_revision", "credentials_updated_at"):
        text = text.replace(allowed, "")
    assert REGISTER_PASSWORD.lower() not in text, text
    assert REGISTER_USER.lower() not in text, text
    for banned in ("password", "passwd", "cipher", "credential", "username"):
        assert banned not in text, (banned, text)


#: 架构 :3736-3743 的 `dfc_node` DDL 里凭据/安装目录是 NOT NULL，种行时要一起给；
#: 这些列在实现侧迁移补齐之前不存在，所以按当前库里真实存在的列拼 INSERT。
_SEED_OPTIONAL_COLUMNS = {
    "install_dir": REGISTER_INSTALL_DIR,
    "os_username_cipher": "v1:test-envelope-username",
    "os_password_cipher": "v1:test-envelope-password",
}


async def _node_columns(dsn: str) -> set[str]:
    rows = await _fetch_all(
        dsn,
        "SELECT column_name FROM information_schema.columns WHERE table_name = 'dfc_node'",
    )
    return {row["column_name"] for row in rows}


# --------------------------------------------------------------------------- #
# 种数据
# --------------------------------------------------------------------------- #
async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-node-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-node-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _sweep(dsn: str) -> "coordinator.SweepResult":
    db = Database(dsn, name="dfc-test-node-sweep", min_size=1, max_size=2)
    await db.open()
    try:
        return await coordinator.sweep(db)
    finally:
        await db.close()


async def _seed_node(
    dsn: str,
    node_id: str,
    *,
    name: str | None = None,
    ip: str | None = None,
    status: str = "pending",
    quota: int = 1,
    running: int = 0,
    cpu_logical_cores: int | None = None,
    mem_total_mb: int | None = None,
    cpu_pct: int | None = None,
    mem_mb: int | None = None,
    sampled_at: Any = None,
    sample_attempt_at: Any = None,
    heartbeat_at: Any = None,
    version: str | None = "1.0.0",
    last_error: str | None = None,
    os_name: str | None = None,
    arch: str | None = None,
) -> str:
    # `os` / `arch` 默认留空（历史用例假设「平台未登记」）；需要平台口径的用例显式传
    # `os_name="linux", arch="amd64"`。设计把安装目录与 OS 凭据前移到登记期
    # （契约 :1217；架构 :3736-3743 把 install_dir / os_*_cipher 定为 NOT NULL），
    # 所以种行时一并补齐——按库里真实存在的列拼 INSERT，凭据列在实现侧迁移补齐后
    # 自动纳入，不必再改本函数。
    columns = [
        "id",
        "name",
        "ip",
        "status",
        "cpu_logical_cores",
        "mem_total_mb",
        "cpu_pct",
        "mem_mb",
        "quota",
        "running",
        "version",
        "last_error",
        "heartbeat_at",
        "sampled_at",
        "sample_attempt_at",
        "registered_at",
        "os",
        "arch",
    ]
    values: list[Any] = [
        node_id,
        name or node_id,
        ip or f"10.9.9.{abs(hash(node_id)) % 200 + 1}",
        status,
        cpu_logical_cores,
        mem_total_mb,
        cpu_pct,
        mem_mb,
        quota,
        running,
        version,
        last_error,
        heartbeat_at,
        sampled_at,
        sample_attempt_at,
        timeutil.now(),
        os_name,
        arch,
    ]
    existing = await _node_columns(dsn)
    for column, value in _SEED_OPTIONAL_COLUMNS.items():
        if column in existing and column not in columns:
            columns.append(column)
            values.append(value)
    placeholders = ", ".join(["%s"] * len(columns))
    await _execute(
        dsn,
        f"INSERT INTO dfc_node ({', '.join(columns)}) VALUES ({placeholders})",
        tuple(values),
    )
    return node_id


async def _seed_identity(
    dsn: str, node_id: str, principal: str, *, role: str = "worker"
) -> str:
    """种一条 active 节点身份（0028 的 Bearer 结构：只存 hash）+ 一条角色绑定。

    `delete_node` 的身份前置核对只认 `dfc_node_identity.state = 'active'`，所以这里
    直接种库（同 `test_node_agent_coordinator._seed_identity` 的做法）：删除用例要验的是
    **删除前置核对**，不该被签发接口的请求形状绑住。
    """
    await _execute(
        dsn,
        "INSERT INTO dfc_node_identity (principal, node_id, token_hash, allowed_roles_json,"
        " state, created_by, created_at, issuance_method, issuance_path,"
        " issuance_idempotency_key, issuance_request_sha256, issuance_receipt)"
        " VALUES (%s, %s, %s, %s::jsonb, 'active',"
        " (SELECT id FROM dfc_user ORDER BY id LIMIT 1), now(), 'POST', %s, %s, %s, %s::jsonb)",
        (
            principal,
            node_id,
            f"sha256:{principal}-{uuid.uuid4().hex}",
            f'["{role}"]',
            f"/nodes/{node_id}/identities",
            str(uuid.uuid4()),
            uuid.uuid4().hex + uuid.uuid4().hex,
            '{"seeded": true}',
        ),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_node_identity_binding (node_id, role, principal, revision)"
        " VALUES (%s, %s, %s, 1)",
        (node_id, role, principal),
    )
    return principal


async def _seed_execution(dsn: str, execution_id: str, *, owner: str = "alice") -> str:
    await _execute(
        dsn,
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind, trace_id,"
        " started_at, created_by, flow_owner, workspace_id)"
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


async def _seed_step(dsn: str, execution_id: str, step_id: str, *, status: str = "running") -> str:
    await _execute(
        dsn,
        "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, worker)"
        " VALUES (%s, %s, %s, %s, %s)",
        (execution_id, step_id, f"节点 {step_id}", status, "node-01"),
    )
    return step_id


async def _reserve(
    dsn: str,
    execution_id: str,
    step_id: str,
    node_id: str,
    *,
    reservation_id: str = "res_1",
    state: str = "active",
    slots: int = 1,
) -> str:
    """把 step 挂到节点上（阶段预留），用于「节点上还有在跑 step」与预留槽位账的判据。"""
    await _execute(
        dsn,
        "INSERT INTO dfc_stage_node_reservation (id, execution_id, stage_id, node_id,"
        " placement_revision, generation, slots, cpu_units, memory_bytes, state)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (reservation_id, execution_id, "stage_1", node_id, 1, 1, slots, 1, 268435456, state),
    )
    await _execute(
        dsn,
        "UPDATE dfc_exec_step SET reservation_id = %s WHERE execution_id = %s AND step_id = %s",
        (reservation_id, execution_id, step_id),
    )
    return reservation_id


async def _set_sample(
    dsn: str,
    node_id: str,
    *,
    age_seconds: int = 0,
    cpu_logical_cores: int | None = 8,
    mem_total_mb: int | None = 16384,
    cpu_pct: int | None = 25,
    mem_mb: int | None = 4096,
) -> None:
    sampled_at = timeutil.now() - timedelta(seconds=age_seconds)
    await _execute(
        dsn,
        "UPDATE dfc_node SET status = %s, cpu_logical_cores = %s, mem_total_mb = %s,"
        " cpu_pct = %s, mem_mb = %s, sampled_at = %s, sample_attempt_at = %s,"
        " heartbeat_at = %s WHERE id = %s",
        (
            "online",
            cpu_logical_cores,
            mem_total_mb,
            cpu_pct,
            mem_mb,
            sampled_at,
            sampled_at,
            sampled_at,
            node_id,
        ),
    )


# --------------------------------------------------------------------------- #
# 1. 列表 / 注册
# --------------------------------------------------------------------------- #
async def _scenario_register(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()

    empty = await api.get("/nodes", token=admin)
    assert empty.status == 200, empty.raw
    # 契约 :1278：列表是信封，空集合落在 items（total / online_count 同时为 0）
    assert empty.data["items"] == []
    assert empty.data["total"] == 0 and empty.data["online_count"] == 0

    created = await api.post(
        "/nodes",
        body=_register_body("node-a", "10.0.0.1", os_name="linux", arch="amd64"),
        token=admin,
        headers={"Idempotency-Key": _key()},
    )
    assert created.status == 201, created.raw
    assert created.data["name"] == "node-a"
    assert created.data["ip"] == "10.0.0.1"
    assert created.data["status"] == "pending"  # 契约 :1217：只登记，不连目标机探测
    # 契约 :1209：登记初值 quota=1/cpu_default/修订 0/effective=1/reserved=0/available=1
    assert created.data["quota"] == 1
    assert created.data["quota_source"] == "cpu_default"
    assert created.data["quota_revision"] == 0
    assert created.data["effective_quota"] == 1
    assert created.data["active_reserved_slots"] == 0
    assert created.data["available_slots"] == 1
    # 契约 :1204：CPU 逻辑核数未知必须为 null，不能拿 0 冒充
    assert created.data["cpu_logical_cores"] is None
    assert created.data["cpu_cores"] is None
    # 契约 :1206：控制面三键初值
    assert created.data["control_revision"] == 1
    assert created.data["scheduling_disabled"] is False
    assert created.data["active_drain_operation_id"] is None
    # 契约 :1204：DTO 就是这些键（没有 quota_cap，也没有 0052 之后不存在的 credential_*）；
    # 详情额外带墓碑三键（:1230），活动节点为 null
    _assert_node_object(created.data, what="POST /nodes 回执")
    _assert_no_credential_material(created.data)


    # 契约 :1218 / 架构 :2548-2550：口令加密持久化，且任何响应都不带明文/密文/哈希。
    # 凭据列在实现侧迁移补齐后才有，这里按库里真实存在的列校验（迁移落地即成为硬断言）。
    columns = await _node_columns(dsn)
    if {"os_username_cipher", "os_password_cipher"} <= columns:
        seeded = await _fetch_all(
            dsn,
            "SELECT install_dir, os_username_cipher, os_password_cipher"
            " FROM dfc_node WHERE id = %s",
            (created.data["id"],),
        )
        row = seeded[0]
        assert row["install_dir"] == REGISTER_INSTALL_DIR
        assert row["os_username_cipher"] and REGISTER_USER not in row["os_username_cipher"]
        assert row["os_password_cipher"] and REGISTER_PASSWORD not in row["os_password_cipher"]
        assert REGISTER_PASSWORD not in json.dumps(row)

    detail = await api.get(f"/nodes/{created.data['id']}", token=admin)
    assert detail.status == 200, detail.raw
    assert set(detail.data.keys()) == DETAIL_KEYS
    _assert_no_credential_material(detail.data)

    # D-175：详情里这四项是**非秘密**的登记/凭据事实，值必须与登记一致。
    # `install_dir` 就是登记时给的那个目录；`ssh_port` 登记省略时按 22（契约 :1217）；
    # 登记写一次凭据 → 修订号从 1 起；更新时间是绝对时间字符串（`timeutil.fmt` 形态）。
    assert detail.data["install_dir"] == REGISTER_INSTALL_DIR
    assert detail.data["ssh_port"] == 22
    assert isinstance(detail.data["credentials_revision"], int)
    assert detail.data["credentials_revision"] >= 1
    updated_at = timeutil.parse(detail.data["credentials_updated_at"])
    assert updated_at.tzinfo is not None

    # 死线：详情只描述「哪一版凭据、什么时候换的」，绝不带密文/密钥标识/明文。
    detail_text = json.dumps(detail.data, ensure_ascii=False)
    assert "os_username_cipher" not in detail_text
    assert "os_password_cipher" not in detail_text
    assert "v1:" not in detail_text

    dup_name = await api.post(
        "/nodes", body=_register_body("node-a", "10.0.0.11", os_name="linux"), token=admin,
        headers={"Idempotency-Key": _key()},
    )
    assert dup_name.status == 409 and dup_name.err == "node.exists", dup_name.raw

    dup_ip = await api.post(
        "/nodes", body=_register_body("node-b", "10.0.0.1", os_name="linux"), token=admin,
        headers={"Idempotency-Key": _key()},
    )
    assert dup_ip.status == 409 and dup_ip.err == "node.exists", dup_ip.raw

    no_name = await api.post(
        "/nodes",
        body={
            "ip": "10.0.0.9",
            "install_dir": REGISTER_INSTALL_DIR,
            "username": REGISTER_USER,
            "password": REGISTER_PASSWORD,
        },
        token=admin,
        headers={"Idempotency-Key": _key()},
    )
    assert no_name.status == 400 and no_name.err == "node.name_required", no_name.raw

    # 契约 :1221：登记字段逐项必填，缺失按各自的 node.*_required 报错
    for index, (field, error) in enumerate(
        (
            ("install_dir", "node.install_dir_required"),
            ("username", "node.username_required"),
            ("password", "node.password_required"),
        )
    ):
        body = _register_body(f"node-missing-{field}", f"10.0.1.{index + 1}", os_name="linux")
        body.pop(field)
        resp = await api.post("/nodes", body=body, token=admin, headers={"Idempotency-Key": _key()})
        assert resp.status == 400 and resp.err == error, (field, resp.raw)

    # 契约 :1217 / 部署与运维 :61：SSH 端口可省略（默认 22），显式给出必须在 1..65535
    for index, bad_port in enumerate((0, -1, 65536, 1.5, "abc", True)):
        resp = await api.post(
            "/nodes",
            body=_register_body(
                f"node-bad-port-{index}", f"10.0.2.{index + 1}", os_name="linux", ssh_port=bad_port
            ),
            token=admin,
            headers={"Idempotency-Key": _key()},
        )
        assert resp.status == 400 and resp.err == "node.ssh_port_invalid", (bad_port, resp.raw)

    # 契约 :1217 + 部署与运维 :55-63：os 已知时登记即校验安装目录语法（绝对路径、
    # 非根、无 `.`/`..`、非 UNC/设备命名空间）；校验失败 400 node.install_dir_invalid。
    # 契约 :1331/:1336 撤销「安装允许根白名单」后，`/opt`、`/tmp/...` 这类自选位置
    # 都是合法登记值，只按**语法**判非法。
    for index, bad_dir in enumerate(
        ("nats", "./dfc/nats", "/", "/opt/dfc/../etc/dfc", "//server/share/dfc", "\\\\?\\C:\\DFC")
    ):
        resp = await api.post(
            "/nodes",
            body=_register_body(
                f"node-bad-dir-{index}",
                f"10.0.3.{index + 1}",
                install_dir=bad_dir,
                os_name="linux",
                arch="amd64",
            ),
            token=admin,
            headers={"Idempotency-Key": _key()},
        )
        assert resp.status == 400 and resp.err == "node.install_dir_invalid", (bad_dir, resp.raw)

    await api.post(
        "/nodes", body=_register_body("node-0", "10.0.0.2", os_name="linux"), token=admin,
        headers={"Idempotency-Key": _key()},
    )

    listing = await api.get("/nodes", token=admin)
    assert listing.status == 200, listing.raw
    # 契约 :1278：列表稳定按 `id ASC` 排序（不再按 name）；条数与集合照旧锁住
    assert [item["id"] for item in listing.data["items"]] == sorted(
        item["id"] for item in listing.data["items"]
    )
    assert {item["name"] for item in listing.data["items"]} == {"node-0", "node-a"}
    assert len(listing.data["items"]) == 2
    for item in listing.data["items"]:
        # 契约 :1204 + :1230：列表不带墓碑三键，只带节点 DTO 字段
        assert set(item.keys()) == LIST_KEYS
        # D-175：归属/凭据四键只在详情出现，列表 27 键一个都不许变
        assert not (OWNERSHIP_KEYS & set(item.keys())), item.keys()
        _assert_no_credential_material(item)

    # D-199（设计侧定稿）：`POST /nodes` 必须带 `Idempotency-Key`。缺键不是「照旧处理」，
    # 而是参数错误——否则同一次登记重试两次就会得到 409 node.exists，调用方无从判断
    # 「上次到底成没成」。键在写库之前就要校验，所以缺键的请求不留任何行。
    missing_key = await api.post(
        "/nodes",
        body=_register_body("node-no-key", "10.0.0.99", os_name="linux"),
        token=admin,
    )
    assert missing_key.status == 400 and missing_key.err == "common.bad_param", missing_key.raw
    assert "重复提交标记" in (missing_key.message or ""), missing_key.message
    no_key_rows = await _fetch_all(
        dsn, "SELECT id FROM dfc_node WHERE name = %s", ("node-no-key",)
    )
    assert no_key_rows == [], no_key_rows

    # 同键同体重放回**原回执**、库里仍只有一行（重试不撞 409 node.exists）
    replay_key = _key()
    replay_body = _register_body("node-replay", "10.0.0.98", os_name="linux")
    first_try = await api.post(
        "/nodes", body=replay_body, token=admin, headers={"Idempotency-Key": replay_key}
    )
    assert first_try.status == 201, first_try.raw
    second_try = await api.post(
        "/nodes", body=replay_body, token=admin, headers={"Idempotency-Key": replay_key}
    )
    assert second_try.status == 201, second_try.raw
    assert second_try.data == first_try.data, (first_try.data, second_try.data)
    # 节点 id 是服务端生成的，登记名在 `name` 列——按名字数行，才证明「只写了一行」
    replay_rows = await _fetch_all(
        dsn, "SELECT id FROM dfc_node WHERE name = %s", ("node-replay",)
    )
    assert len(replay_rows) == 1, replay_rows

    # 同键异体是冲突：调用方复用了键却换了内容
    changed_body = await api.post(
        "/nodes",
        body=_register_body("node-replay-2", "10.0.0.97", os_name="linux"),
        token=admin,
        headers={"Idempotency-Key": replay_key},
    )
    assert changed_body.status == 409, changed_body.raw
    assert changed_body.err == "idempotency.conflict", changed_body.raw

    # 节点读权限：新权限模型下 `node` 是平台读模块，normal 默认可读（写仍需 super）
    await api.create_user(admin, "node_normal", role="normal", password="Normal#2026aa")
    normal = await api.login_token("node_normal", "Normal#2026aa")
    readable = await api.get("/nodes", token=normal)
    assert readable.status == 200, readable.raw
    assert readable.data["total"] == len(readable.data["items"])


# --------------------------------------------------------------------------- #
# 2. 容量采样与配额
# --------------------------------------------------------------------------- #
async def _scenario_capacity_quota(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _seed_node(dsn, "node-cap", name="node-cap", ip="10.1.1.1")

    never = await api.get("/nodes/node-cap", token=admin)
    assert never.status == 200, never.raw
    # 契约 :1160：合法样本缺失时监控值为 null（不能编造 0）；机器事实未知同样是 null
    assert never.data["cpu"] is None and never.data["mem"] is None
    assert never.data["cpu_logical_cores"] is None and never.data["cpu_cores"] is None
    assert never.data["mem_total_mb"] is None
    # 契约 :1204：DTO 字段清单里没有 quota_cap（上限只体现在 PUT quota 的 400 node.quota_range）
    assert "quota_cap" not in never.data
    # 设计 :1350-1351：不引入容量评估状态或评估结论
    assert "capacity_status" not in never.data
    assert "step_peak_mem_mb" not in never.data
    # 契约 :1160：没有报告也不影响已持久配额
    assert never.data["quota"] == 1 and never.data["quota_source"] == "cpu_default"
    assert never.data["quota_revision"] == 0 and never.data["effective_quota"] == 1

    await _set_sample(dsn, "node-cap")
    fresh = await api.get("/nodes/node-cap", token=admin)
    assert fresh.status == 200, fresh.raw
    assert fresh.data["cpu_logical_cores"] == 8
    assert fresh.data["cpu_cores"] == 8  # 契约 :1209 兼容别名同值
    assert "quota_cap" not in fresh.data  # 同上：上限不是 DTO 字段（契约 :1204）
    assert fresh.data["cpu"] == 25 and fresh.data["mem"] == 4096
    assert fresh.data["mem_total_mb"] == 16384
    # 契约 :1162：采样报告不自动调整 quota
    assert fresh.data["quota"] == 1 and fresh.data["quota_revision"] == 0

    ok = await api.put(
        "/nodes/node-cap/quota", body={"quota": 4, "expected_revision": 0}, token=admin
    )
    assert ok.status == 200, ok.raw
    assert ok.data["quota"] == 4
    assert ok.data["quota_source"] == "manual"
    assert ok.data["quota_revision"] == 1
    assert ok.data["effective_quota"] == 4
    assert ok.data["available_slots"] == 4
    # 契约 :1204：配额更新响应与详情复用同一套配额字段（墓碑三键是否随附见 _assert_node_object）
    _assert_node_object(ok.data, what="PUT /nodes/{id}/quota 回执")
    assert (await api.get("/nodes/node-cap", token=admin)).data["quota"] == 4

    # 契约 :1193 / 设计 :1495：陈旧修订 → 409 node.quota_conflict，且不写入
    conflict = await api.put(
        "/nodes/node-cap/quota", body={"quota": 2, "expected_revision": 0}, token=admin
    )
    assert conflict.status == 409 and conflict.err == "node.quota_conflict", conflict.raw
    after_conflict = await api.get("/nodes/node-cap", token=admin)
    assert after_conflict.data["quota"] == 4 and after_conflict.data["quota_revision"] == 1

    # 设计 :1344：即使请求值与旧值相同，也算一次成功 CAS（修订仍递增）
    same = await api.put(
        "/nodes/node-cap/quota", body={"quota": 4, "expected_revision": 1}, token=admin
    )
    assert same.status == 200, same.raw
    assert same.data["quota"] == 4 and same.data["quota_revision"] == 2

    # 设计 :1339-1340：只接受 JSON 整数 ≥1；bool/小数/字符串/null/0/负数非法；上限 8
    for bad in (0, -1, 9, 1.5, "abc", None, True):
        resp = await api.put(
            "/nodes/node-cap/quota", body={"quota": bad, "expected_revision": 2}, token=admin
        )
        assert resp.status == 400 and resp.err == "node.quota_range", (bad, resp.raw)
    assert (await api.get("/nodes/node-cap", token=admin)).data["quota_revision"] == 2

    # 契约 :1193：expected_revision 格式非法（缺省/负数/小数/字符串/布尔）→ 400 common.bad_param
    for bad_rev in (None, -1, 1.5, "0", True):
        resp = await api.put(
            "/nodes/node-cap/quota", body={"quota": 2, "expected_revision": bad_rev}, token=admin
        )
        assert resp.status == 400 and resp.err == "common.bad_param", (bad_rev, resp.raw)

    # 契约 :1160 / :1193：监控过期（>180s）只把监控值置 null，不清已持久配额，也不妨碍人工 PUT
    await _set_sample(dsn, "node-cap", age_seconds=600)
    stale = await api.get("/nodes/node-cap", token=admin)
    assert stale.status == 200, stale.raw
    assert stale.data["cpu"] is None and stale.data["mem"] is None
    assert stale.data["quota"] == 4 and stale.data["quota_source"] == "manual"
    assert stale.data["quota_revision"] == 2

    stale_put = await api.put(
        "/nodes/node-cap/quota", body={"quota": 2, "expected_revision": 2}, token=admin
    )
    assert stale_put.status == 200, stale_put.raw
    assert stale_put.data["quota"] == 2 and stale_put.data["quota_revision"] == 3

    # 设计 :1347-1348 / 契约 :1161,1164：预留账来自 dfc_stage_node_reservation（不是 running），
    # 且允许把 quota 下调到活动预留以下——available_slots 按 0 地板，不强杀不提前回收
    await _seed_execution(dsn, "exe_cap")
    await _seed_step(dsn, "exe_cap", "st_cap", status="running")
    await _reserve(dsn, "exe_cap", "st_cap", "node-cap", reservation_id="res_cap", slots=3)
    await _execute(dsn, "UPDATE dfc_node SET running = %s WHERE id = %s", (1, "node-cap"))
    reserved = await api.get("/nodes/node-cap", token=admin)
    assert reserved.data["active_reserved_slots"] == 3
    assert reserved.data["running"] == 1  # 契约 :1161：running 与预留账是两个量，不能互相冒充
    assert reserved.data["available_slots"] == 0  # max(0, 2-3)

    below = await api.put(
        "/nodes/node-cap/quota", body={"quota": 1, "expected_revision": 3}, token=admin
    )
    assert below.status == 200, below.raw
    assert below.data["quota"] == 1 and below.data["effective_quota"] == 1
    assert below.data["active_reserved_slots"] == 3
    assert below.data["available_slots"] == 0

    unknown = await api.put(
        "/nodes/node-ghost/quota", body={"quota": 1, "expected_revision": 0}, token=admin
    )
    assert unknown.status == 404 and unknown.err == "node.not_found", unknown.raw


# --------------------------------------------------------------------------- #
# 3. 进程列表
# --------------------------------------------------------------------------- #
async def _scenario_processes(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    await _seed_node(dsn, "node-proc", name="node-proc", ip="10.2.2.1")
    await _execute(
        dsn,
        "INSERT INTO dfc_node_process (node_id, pid, component, step_id, execution_id, cpu_pct,"
        " mem_mb, uptime_s, sampled_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
        ("node-proc", 4321, "worker", "st_1", "exe_proc", 55, 512, 60, timeutil.now()),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_node_process (node_id, pid, component, step_id, execution_id, cpu_pct,"
        " mem_mb, uptime_s, sampled_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
        ("node-proc", 4322, "nats", "st_2", "exe_proc", 5, 128, 30, timeutil.now()),
    )
    # 行本身不带「这份清单可不可信」：质量在节点行上（task-18 起由上报器整份替换时写）
    await _execute(
        dsn,
        "UPDATE dfc_node SET process_quality = 'valid', process_quality_reason = NULL,"
        " process_sampled_at = %s WHERE id = %s",
        (timeutil.now(), "node-proc"),
    )

    resp = await api.get("/nodes/node-proc/processes", token=admin)
    assert resp.status == 200, resp.raw
    # 契约 :1219：整份快照（时间 + 质量 + 行），不是裸列表
    assert isinstance(resp.data, dict), resp.data
    snapshot = resp.data
    assert snapshot["quality"] == "valid" and snapshot["quality_reason"] is None
    assert snapshot["sampled_at"]
    processes = snapshot["processes"]
    assert isinstance(processes, list) and len(processes) == 2
    first = sorted(processes, key=lambda item: item["pid"])[0]
    assert set(first.keys()) >= {"pid", "component", "step", "execution", "cpu", "mem", "uptime_s"}
    assert first["pid"] == 4321 and isinstance(first["pid"], int)
    assert first["component"] == "worker"
    assert first["step"] == "st_1" and first["execution"] == "exe_proc"
    assert first["cpu"] == 55 and first["mem"] == 512 and first["uptime_s"] == 60

    # 质量不是 valid 时不能把旧行当现状端出去
    await _execute(
        dsn,
        "UPDATE dfc_node SET process_quality = 'unknown', process_quality_reason = 'missing'"
        " WHERE id = %s",
        ("node-proc",),
    )
    degraded = await api.get("/nodes/node-proc/processes", token=admin)
    assert degraded.status == 200, degraded.raw
    assert degraded.data["quality"] == "unknown" and degraded.data["processes"] is None

    missing = await api.get("/nodes/node-ghost/processes", token=admin)
    assert missing.status == 404 and missing.err == "node.not_found", missing.raw


# --------------------------------------------------------------------------- #
# 4. 下线（登记 uninstall 维护操作；D-122）
# --------------------------------------------------------------------------- #
async def _scenario_delete_metadata(api: support.Api, dsn: str) -> None:
    """`DELETE` 只登记下线维护操作：已有未结的 install 仍然拦住，终态之后才受理。

    D-122 之后空体兼容分支已删。这里同时固定「接口不删节点行」这一条：202 只是把
    `kind='uninstall'` 记进维护流水，墓碑（`deleted_at` / `deleted_by` /
    `delete_operation_id`）由控制面 `dfc-node` 收尾时写（契约 §9.6 :1206），
    所以受理之后节点详情与清单都还在。
    """
    admin = await api.ready_token()

    await _seed_node(
        dsn,
        "node-meta2",
        name="node-meta2",
        ip="10.3.4.2",
        status="pending",
        os_name="linux",
        arch="amd64",
    )
    # 《部署与运维》:103：install 受理要求该节点在部署配置里已登记受保护目录清单，
    # 缺项一律 fail-closed；节点 id 由服务端生成，所以拿到 id 之后才补登记。
    _protect("node-meta2")
    # 安装目录与凭据只能来自 POST /nodes 的登记（:1217/:1218）；带了就是 400 node.operation_invalid
    for index, extra in enumerate(
        ({"install_dir": "/opt/dfc/nats"}, {"username": "ops"}, {"password": "Sup3r-Secret"})
    ):
        rejected = await api.post(
            "/nodes/node-meta2/operations",
            token=admin,
            body={
                "kind": "install",
                "operation_id": f"7a0c1f6d-5b1e-4b7a-8c2d-0000000000{index:02d}",
                "components": ["worker"],
                "expected_control_revision": 1,
                **extra,
            },
            headers={"Idempotency-Key": _key()},
        )
        assert rejected.status == 400 and rejected.err == "node.operation_invalid", (
            extra,
            rejected.raw,
        )

    op = await api.post(
        "/nodes/node-meta2/operations",
        token=admin,
        body={
            "kind": "install",
            "operation_id": "6b1f2c9a-4d4e-4b7a-8c2d-1e2f3a4b5c60",
            "components": ["worker"],
            # 契约 :1694：所有 kind 都要带非空 expected_control_revision
            "expected_control_revision": 1,
        },
        headers={"Idempotency-Key": "5f0d8a4c-1c1e-4a3b-9d63-6a1a1b3c7e03"},
    )
    assert op.status == 201, op.raw

    # 1) 未结的 install 维护操作挡住删除意图：409 且原因指向维护操作（不是 node.busy）
    blocked = await api.delete(
        "/nodes/node-meta2",
        token=admin,
        body={"expected_control_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert blocked.status == 409 and blocked.err == "node.operation_conflict", blocked.raw
    assert "维护操作" in (blocked.message or ""), blocked.message

    # 2) 操作进入终态之后才受理。终态必须同时写 finished_at：`dfc_node_operation_check`
    #    要求 `(state IN ('succeeded','failed')) = (finished_at IS NOT NULL)`。
    await _execute(
        dsn,
        "UPDATE dfc_node_operation SET state = %s, finished_at = %s WHERE node_id = %s",
        ("succeeded", timeutil.now(), "node-meta2"),
    )
    accepted = await api.delete(
        "/nodes/node-meta2",
        token=admin,
        body={"expected_control_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert accepted.status == 202, accepted.raw
    assert accepted.data["node_id"] == "node-meta2", accepted.data

    # 3) 接口没有删行：墓碑仍为空，节点还能被正常读出来（历史按原权限可读）
    tomb = await _fetch_all(
        dsn, "SELECT deleted_at FROM dfc_node WHERE id = %s", ("node-meta2",)
    )
    assert len(tomb) == 1 and tomb[0]["deleted_at"] is None, tomb
    alive = await api.get("/nodes/node-meta2", token=admin)
    assert alive.status == 200, alive.raw

    # 4) 维护流水两条：原来的 install（终态）与这次登记的下线记录，一条不少
    history = await _fetch_all(
        dsn,
        "SELECT kind, state FROM dfc_node_operation WHERE node_id = %s",
        ("node-meta2",),
    )
    assert {(row["kind"], row["state"]) for row in history} == {
        ("install", "succeeded"),
        ("uninstall", "awaiting_report"),
    }, history


async def _scenario_delete_cleans_never_installed(api: support.Api, dsn: str) -> None:
    """从未安装成功的节点：DELETE 不再需要调用方选处理方式，直接清理并写墓碑（200）。"""
    admin = await api.ready_token()
    await _seed_node(dsn, "node-cleanup", name="node-cleanup", ip="10.3.3.9", status="pending")

    resp = await api.delete(
        "/nodes/node-cleanup",
        token=admin,
        body={"expected_control_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert resp.status == 200, resp.raw
    assert set(resp.data.keys()) == {
        "node_id",
        "state",
        "cancelled_operations",
        "deleted_at",
        "control_revision",
    }, resp.data
    assert resp.data["node_id"] == "node-cleanup", resp.data
    assert resp.data["state"] == "deleted", resp.data
    assert resp.data["cancelled_operations"] == [], resp.data
    assert resp.data["deleted_at"], resp.data

    row = await _fetch_all(
        dsn,
        "SELECT status, deleted_at, last_error FROM dfc_node WHERE id = %s",
        ("node-cleanup",),
    )
    assert len(row) == 1 and row[0]["deleted_at"] is not None, row
    assert row[0]["status"] == "lost", row
    assert "已自动清理" in (row[0]["last_error"] or ""), row
    # 墓碑按 DDL 约束必须挂一条删除意图：它是终态 failed、零事件，不代表远端卸载过
    ops = await _fetch_all(
        dsn,
        "SELECT id, kind, state, safe_error_code FROM dfc_node_operation WHERE node_id = %s",
        ("node-cleanup",),
    )
    assert len(ops) == 1, ops
    assert ops[0]["kind"] == "uninstall" and ops[0]["state"] == "failed", ops
    assert ops[0]["safe_error_code"] == "node.abandoned", ops
    events = await _fetch_all(
        dsn,
        "SELECT 1 FROM dfc_node_operation_event WHERE operation_id = %s",
        (ops[0]["id"],),
    )
    assert events == [], "清理不得伪造执行器事件"
    audit = await _fetch_all(
        dsn,
        "SELECT action FROM dfc_audit WHERE target_id = %s AND action = '自动清理未安装节点'",
        ("node-cleanup",),
    )
    assert len(audit) == 1, audit

    # 在册列表默认看不到；带 include_deleted=true（super）能看到墓碑
    listed = await api.get("/nodes", token=admin)
    assert listed.status == 200, listed.raw
    assert "node-cleanup" not in [item["id"] for item in listed.data["items"]]
    hidden = await api.get("/nodes/node-cleanup", token=admin)
    assert hidden.status == 404 and hidden.err == "node.not_found", hidden.raw
    tomb = await api.get("/nodes/node-cleanup?include_deleted=true", token=admin)
    assert tomb.status == 200, tomb.raw
    assert tomb.data["status"] == "lost", tomb.data


async def _scenario_delete(api: support.Api, dsn: str) -> None:
    """D-122：`DELETE /nodes/{id}` 只受理带 `{expected_control_revision}` 与
    `Idempotency-Key` 的请求，登记一条 `kind='uninstall'` 维护记录并回 202。

    已上线节点没有「放弃」选项：调用方不再选择处理方式，服务端按节点事实决定是清理
    从未安装的记录（200）还是登记卸载意图（202）。空体不再被当成「直接逻辑删除」：
    少参数的旧调用方会拿到参数错误，而不是一个「已删除」的回执。
    """
    admin = await api.ready_token()
    await _seed_node(dsn, "node-del", name="node-del", ip="10.3.3.1", status="online")
    # 受理阶段会做 `control_revision = control_revision + 1` 的 CAS 并回传**递增后**的值，
    # 所以断言不能写死 1：先读请求前的基线，再断「回执 = 基线 + 1」。
    seed_revision = await _fetch_all(
        dsn, "SELECT control_revision FROM dfc_node WHERE id = %s", ("node-del",)
    )
    assert len(seed_revision) == 1, seed_revision
    before_revision = int(seed_revision[0]["control_revision"])

    # 1) 空体连幂等键都没有：参数错误，绝不当成已删除。D-199 起缺键本身就先报参数错误
    #    （文案指向重复提交标记），所以这条同时证明「键是必需的」。
    bare = await api.delete("/nodes/node-del", token=admin)
    assert bare.status == 400 and bare.err == "common.bad_param", bare.raw
    assert "重复提交标记" in (bare.message or ""), bare.message

    # 1b) 字段齐全但缺键：仍被键校验挡住（不是先过字段校验、再去写库）
    body_complete_no_key = await api.delete(
        "/nodes/node-del",
        token=admin,
        body={"expected_control_revision": 1},
    )
    assert body_complete_no_key.status == 400, body_complete_no_key.raw
    assert body_complete_no_key.err == "common.bad_param", body_complete_no_key.raw
    assert "重复提交标记" in (body_complete_no_key.message or ""), body_complete_no_key.message
    assert (
        await _fetch_all(
            dsn, "SELECT id FROM dfc_node_operation WHERE node_id = %s", ("node-del",)
        )
        == []
    )

    # 2) 有键但没有处理方式与控制版本号：字段级预校验，参数错误
    #    （`_require_delete_fields` 只判「有没有给、类型对不对」→ common.bad_param；
    #    「字段齐全但值不合语义」才落到 node.operation_invalid，见 2b）
    no_fields = await api.delete(
        "/nodes/node-del", token=admin, body={}, headers={"Idempotency-Key": _key()}
    )
    assert no_fields.status == 400 and no_fields.err == "common.bad_param", no_fields.raw
    assert "控制版本号" in (no_fields.message or ""), no_fields.message

    # 2b) 旧调用方仍带处理方式：接口已不再接受这个选择，参数错误并指出去掉它
    bad_action = await api.delete(
        "/nodes/node-del",
        token=admin,
        body={"expected_control_revision": 1, "service_action": "abandon"},
        headers={"Idempotency-Key": _key()},
    )
    assert bad_action.status == 400 and bad_action.err == "common.bad_param", bad_action.raw
    assert "处理方式" in (bad_action.message or ""), bad_action.message

    # 3) 控制版本号必须与读到的基线一致，否则让调用方重新读（陈旧值 409）
    stale = await api.delete(
        "/nodes/node-del",
        token=admin,
        body={"expected_control_revision": before_revision + 1},
        headers={"Idempotency-Key": _key()},
    )
    assert stale.status == 409 and stale.err == "node.control_conflict", stale.raw

    # 4) 正确受理：202，回执字段齐全；`control_revision` 是受理后的值（基线 + 1），
    #    不是提交前读到的基线——这条同时钉住「只递增一次」
    key = _key()
    body = {"expected_control_revision": before_revision}
    first = await api.delete(
        "/nodes/node-del", token=admin, body=body, headers={"Idempotency-Key": key}
    )
    assert first.status == 202, first.raw
    data = first.data
    assert set(data.keys()) == {
        "node_id",
        "operation_id",
        "state",
        "events_url",
        "blocked_reasons",
        "control_revision",
    }, data
    assert data["node_id"] == "node-del", data
    assert data["state"] in ("awaiting_report", "running", "unknown"), data
    assert int(data["control_revision"]) == before_revision + 1, data
    assert isinstance(data["blocked_reasons"], list), data
    assert data["events_url"] == (
        f"/api/v1/nodes/node-del/operations/{data['operation_id']}/events"
    ), data

    # 5) 节点行没被删：没有墓碑、详情照常 200（墓碑由控制面收尾写）
    rows = await _fetch_all(
        dsn, "SELECT deleted_at FROM dfc_node WHERE id = %s", ("node-del",)
    )
    assert len(rows) == 1 and rows[0]["deleted_at"] is None, rows
    detail = await api.get("/nodes/node-del", token=admin)
    assert detail.status == 200, detail.raw

    # 6) 落库的是一条 uninstall 维护记录（服务处理类路径不写安装目录）
    ops = await _fetch_all(
        dsn,
        "SELECT id, kind, state, service_action, install_dir, expected_control_revision"
        " FROM dfc_node_operation WHERE node_id = %s",
        ("node-del",),
    )
    assert len(ops) == 1, ops
    assert (ops[0]["kind"], ops[0]["state"]) == ("uninstall", "awaiting_report"), ops
    assert ops[0]["service_action"] == "uninstall", ops
    assert ops[0]["install_dir"] is None, ops
    assert int(ops[0]["expected_control_revision"]) == before_revision, ops

    # 7) 同键同内容原样重放，不新建记录
    again = await api.delete(
        "/nodes/node-del", token=admin, body=body, headers={"Idempotency-Key": key}
    )
    assert again.status == 202, again.raw
    assert again.data == data, again.raw
    still_one = await _fetch_all(
        dsn, "SELECT id FROM dfc_node_operation WHERE node_id = %s", ("node-del",)
    )
    assert len(still_one) == 1, still_one

    # 8) 换新的幂等键再提一次删除意图：已有未结下线操作，冲突并指向那一条。
    #    控制版本号要带**当前值**（上一步 CAS 已经 +1）：这里要验的是「已有未结
    #    uninstall」这条冲突，不是基线冲突（基线不符的 409 在前面的步骤 3 已覆盖）。
    current_revision = before_revision + 1
    conflict = await api.delete(
        "/nodes/node-del",
        token=admin,
        body={"expected_control_revision": current_revision},
        headers={"Idempotency-Key": _key()},
    )
    assert conflict.status == 409 and conflict.err == "node.operation_conflict", conflict.raw
    assert "下线" in (conflict.message or ""), conflict.message


async def _scenario_delete_tombstone_core(api: support.Api, dsn: str) -> None:
    """删除是两阶段的：HTTP 只登记意图，墓碑由后台收尾写（契约 :1291-1295）。

    阶段一（`DELETE /nodes/{id}`）只做三件事：把唯一一条 `kind='uninstall'` 意图挂到
    `dfc_node.delete_operation_id`、持久禁用调度（`scheduling_disabled`）、`control_revision`
    递增一次。**墓碑三键（`deleted_at` / `deleted_by` / 状态）与身份撤销都不在这一步**，
    所以在途请求不会把节点写成「已删」。身份仍是 active 也不再拦请求：契约
    :1294 把「撤销身份 + 写墓碑」交给后台收尾，在同一个节点行锁事务里一次做完。

    阶段二（`node.sweep_delete_intents`，`dfc/app.py` 每 10s 一次）才撤身份、关报告
    游标、写墓碑、把意图推到终态。这里两阶段都真跑，再钉住可见性与同 IP 重登记。
    """
    admin = await api.ready_token()
    await _seed_node(dsn, "node-core", name="node-core", ip="10.3.6.1", status="online")
    principal = await _seed_identity(dsn, "node-core", "prin-node-core")
    # 后台收尾要关闭该节点所有未关闭的报告游标（写 `closed_at`），所以先种一行未关闭的：
    # 主键含 `boot_id`、`ck_node_report_cursor_seq` 要求 `last_report_seq > 0`。
    await _execute(
        dsn,
        "INSERT INTO dfc_node_report_cursor (node_id, principal, boot_id, last_report_seq,"
        " last_received_at, payload_sha256, last_receipt)"
        " VALUES (%s, %s, %s, 1, now(), %s, %s::jsonb)",
        ("node-core", principal, "boot-node-core", "0" * 64, '{"seeded": true}'),
    )
    # 收尾不带 actor（`sweep_delete_intents` 里 `delete_node(db, node_id)` 只有两个参数），
    # `deleted_by` 于是回落到意图的 `created_by`，也就是提交这次删除的账号。
    admins = await _fetch_all(
        dsn, "SELECT id FROM dfc_user WHERE account = %s", (support.ADMIN_ACCOUNT,)
    )
    assert len(admins) == 1, admins
    operator_id = admins[0]["id"]

    # 1) 阶段一：HTTP 只登记下线意图（202），节点行、身份、报告游标都不动
    accepted = await api.delete(
        "/nodes/node-core",
        token=admin,
        body={"expected_control_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert accepted.status == 202, accepted.raw
    requested = accepted.data
    assert set(requested.keys()) == {
        "node_id",
        "operation_id",
        "state",
        "events_url",
        "blocked_reasons",
        "control_revision",
    }, requested
    intent_id = requested["operation_id"]
    assert intent_id, requested
    # 回执的控制版本号是受理后的值（种子基线 1 → 2）
    assert int(requested["control_revision"]) == 2, requested

    registered = await _fetch_all(
        dsn,
        "SELECT status, scheduling_disabled, control_revision, deleted_at, deleted_by,"
        " delete_operation_id FROM dfc_node WHERE id = %s",
        ("node-core",),
    )
    assert len(registered) == 1, registered
    # 只做了「禁调度 + 固定意图」：墓碑三键仍为空，状态也不许被改成 lost
    assert registered[0]["scheduling_disabled"] is True, registered
    assert int(registered[0]["control_revision"]) == 2, registered
    assert registered[0]["deleted_at"] is None, registered
    assert registered[0]["deleted_by"] is None, registered
    assert registered[0]["delete_operation_id"] == intent_id, registered
    # 状态由后台收尾改成 lost；请求阶段必须原样保留（卡面：status 仍为 online）
    assert registered[0]["status"] == "online", registered
    # 身份仍是 active（撤销发生在收尾），报告游标也还开着
    still_active = await _fetch_all(
        dsn,
        "SELECT principal, state FROM dfc_node_identity WHERE node_id = %s",
        ("node-core",),
    )
    assert still_active == [{"principal": principal, "state": "active"}], still_active
    open_cursor = await _fetch_all(
        dsn,
        "SELECT closed_at FROM dfc_node_report_cursor WHERE node_id = %s",
        ("node-core",),
    )
    assert len(open_cursor) == 1 and open_cursor[0]["closed_at"] is None, open_cursor
    # 收尾会把 `identity_set_revision` 也 +1（身份集合变了，令牌核验要跟着换基线）
    baseline_set = await _fetch_all(
        dsn,
        "SELECT identity_set_revision FROM dfc_node WHERE id = %s",
        ("node-core",),
    )
    assert len(baseline_set) == 1, baseline_set
    before_identity_set = int(baseline_set[0]["identity_set_revision"])

    db = Database(dsn, name="dfc-test-node-core", min_size=1, max_size=2)
    await db.open()
    try:
        # 2) 阶段二：后台收尾在同一个节点行锁事务里撤身份、关游标、写墓碑
        #    收尾只认执行痕迹，不认「现在没有占用」：先把意图摆成固定执行器跑过并报成功的
        #    样子（真机上由 `claim_next_operation` + 进度事件写），否则只会写阻塞项。
        await _execute(
            dsn,
            "UPDATE dfc_node_operation SET state = 'succeeded', finished_at = now(),"
            " last_received_at = now() WHERE id = %s",
            (intent_id,),
        )
        swept = await node_service.sweep_delete_intents(db)
        assert swept == {"scanned": 1, "finalized": 1, "blocked": 0}, swept

        # 3) 墓碑字段齐全，身份/绑定作为历史事实不级联清理
        rows = await _fetch_all(
            dsn,
            "SELECT status, scheduling_disabled, deleted_at, deleted_by, delete_operation_id,"
            " identity_set_revision FROM dfc_node WHERE id = %s",
            ("node-core",),
        )
        assert len(rows) == 1, rows
        assert rows[0]["deleted_at"] is not None, rows
        assert rows[0]["status"] == "lost", rows
        assert rows[0]["scheduling_disabled"] is True, rows
        # 收尾在同一条 UPDATE 里把身份集合版本也算 +1
        assert int(rows[0]["identity_set_revision"]) == before_identity_set + 1, rows
        # 后台收尾（sweep_delete_intents）不传 actor，`deleted_by` 回落到意图的
        # `created_by` —— 即提交本次 DELETE 的账号 id（引导超管），不是字符串 "alice"。
        assert rows[0]["deleted_by"] == operator_id, rows
        # 0073 之后墓碑的删除意图不许为空（`ck_node_tombstone_not_schedulable` +
        # `fk_node_delete_operation`）：这次直接调服务、没有登记过维护操作，服务层会在
        # 同一事务里补登记一条 uninstall 操作并挂上，`created_by` 落真实账号
        intent_id = rows[0]["delete_operation_id"]
        assert intent_id, rows
        intents = await _fetch_all(
            dsn,
            "SELECT kind, node_id, state, created_by, finished_at, blocked_reasons"
            " FROM dfc_node_operation WHERE id = %s",
            (intent_id,),
        )
        assert len(intents) == 1, intents
        assert intents[0]["node_id"] == "node-core", intents
        assert intents[0]["kind"] == "uninstall", intents
        # 终态 `state`/`finished_at` 是执行器写的（`dfc_node_operation_check` 要求成对），
        # 收尾只把阻塞项清空成空数组（`ck_node_operation_blocked_reasons`）
        assert intents[0]["state"] == "succeeded", intents
        assert intents[0]["finished_at"] is not None, intents
        assert intents[0]["blocked_reasons"] == [], intents
        # `created_by` 是提交删除请求的账号：收尾不带 actor，沿用它
        assert intents[0]["created_by"] == operator_id, intents

        identities = await _fetch_all(
            dsn,
            "SELECT principal, state, revoked_at FROM dfc_node_identity WHERE node_id = %s",
            ("node-core",),
        )
        assert len(identities) == 1 and identities[0]["state"] == "revoked", identities
        assert identities[0]["revoked_at"] is not None, identities
        # 报告游标在收尾同一事务里被关闭：后台据此判定「这个 boot 已经不再上报」
        closed_cursor = await _fetch_all(
            dsn,
            "SELECT closed_at FROM dfc_node_report_cursor WHERE node_id = %s",
            ("node-core",),
        )
        assert len(closed_cursor) == 1 and closed_cursor[0]["closed_at"] is not None, (
            closed_cursor
        )
        bindings = await _fetch_all(
            dsn,
            "SELECT role, principal FROM dfc_node_identity_binding WHERE node_id = %s",
            ("node-core",),
        )
        assert bindings == [{"role": "worker", "principal": principal}], bindings

        # 4) 已删节点再删按 404（不是 409、也不是静默成功）
        with pytest.raises(ApiError) as again:
            await node_service.delete_node(db, "node-core", actor="alice")
        assert again.value.err == "node.not_found", again.value
    finally:
        await db.close()

    # 5) 可见性同时收起：单条 404、清单不含
    detail = await api.get("/nodes/node-core", token=admin)
    assert detail.status == 404 and detail.err == "node.not_found", detail.raw
    listing = await api.get("/nodes", token=admin)
    assert listing.status == 200, listing.raw
    assert "node-core" not in {item["id"] for item in listing.data["items"]}, listing.data

    # 6) 同 IP 可重新登记拿新 ID（`WHERE deleted_at IS NULL` 的部分唯一索引），
    #    而**活跃**节点的同 IP 依旧冲突
    readd = await api.post(
        "/nodes",
        body=_register_body("node-core-readd", "10.3.6.1", os_name="linux", arch="amd64"),
        token=admin,
        headers={"Idempotency-Key": _key()},
    )
    assert readd.status == 201, readd.raw
    assert readd.data["id"] != "node-core", readd.data
    _assert_node_object(readd.data, what="POST /nodes 回执（同 IP 重登记）")
    dup_ip = await api.post(
        "/nodes",
        body=_register_body("node-core-dupe", "10.3.6.1", os_name="linux", arch="amd64"),
        token=admin,
        headers={"Idempotency-Key": _key()},
    )
    assert dup_ip.status == 409 and dup_ip.err == "node.exists", dup_ip.raw

    # 7) 契约 :1280：`include_deleted=true` 的历史视图（墓碑列表 / 墓碑详情）只对
    #    super / auditor 开放。新权限模型里 `node` 模块对 normal 与自定义角色都是可授予的
    #    平台读模块，所以「持有 node 模块」不等于「能读已删除节点的历史」。
    #    反向控制：造一个**只**持有 node 模块的自定义角色账号。
    made_role = await api.post(
        "/roles",
        token=admin,
        body={
            "key": "node_hist",
            "name": "节点历史只读",
            "copy_from": "normal",
            # 角色是实体，创建也要 CAS 版本号（`accounts._lock_permission_revision`）。
            "expected_permission_revision": await api.permission_revision(admin),
        },
    )
    assert made_role.status == 201, made_role.raw
    granted = await api.put(
        "/permissions/node_hist",
        token=admin,
        body={
            # 契约 §9.7：必须给全 16 项；全 false 打底，只开 `node`。
            "modules": {
                module_id: module_id == "node" for module_id in perm.MODULE_IDS
            },
            "expected_permission_revision": await api.permission_revision(admin),
        },
    )
    assert granted.status == 200, granted.raw
    await api.create_user(
        admin, "node_hist_user", role="node_hist", password="Hist#2026aa"
    )
    hist_user = await api.login_token("node_hist_user", "Hist#2026aa")

    # 正例：不带参数的普通列表对所有 `node.read` 持有者保持原行为（不能误伤）
    plain_list = await api.get("/nodes", token=hist_user)
    assert plain_list.status == 200, plain_list.raw

    # 负例：同一个持有 `node.read` 的非 super/auditor 账号，带参数即 403
    denied_list = await api.get("/nodes?include_deleted=true", token=hist_user)
    assert denied_list.status == 403 and denied_list.err == "auth.forbidden", denied_list.raw
    denied_detail = await api.get(
        "/nodes/node-core?include_deleted=true", token=hist_user
    )
    assert denied_detail.status == 403 and denied_detail.err == "auth.forbidden", (
        denied_detail.raw
    )
    # 不带参数的墓碑详情仍是「看不见」（404 node.not_found），不是被角色门拦成 403
    plain_detail = await api.get("/nodes/node-core", token=hist_user)
    assert plain_detail.status == 404 and plain_detail.err == "node.not_found", (
        plain_detail.raw
    )

    # 正例：super 带 include_deleted=true 能读到墓碑列表与墓碑详情（契约 :1280 的 super 一侧）
    super_list = await api.get("/nodes?include_deleted=true", token=admin)
    assert super_list.status == 200, super_list.raw
    assert "node-core" in {item["id"] for item in super_list.data["items"]}, (
        super_list.data
    )
    super_detail = await api.get("/nodes/node-core?include_deleted=true", token=admin)
    assert super_detail.status == 200, super_detail.raw
    assert super_detail.data["deleted_at"] is not None, super_detail.data
    # 收尾不带 actor，`deleted_by` 回落到意图的 `created_by`（提交请求的账号）
    assert super_detail.data["deleted_by"] == operator_id, super_detail.data

    # 负例（新权限模型，架构 :2569「auditor 仅访问审计模块……不获得运维权限」）：
    # auditor 只持有 audit 布尔，连 `node` 平台读模块都没有，墓碑视图在模块门就被拦成 403。
    await api.create_user(
        admin, "node_hist_aud", role="auditor", password="Hist#2026ab"
    )
    hist_auditor = await api.login_token("node_hist_aud", "Hist#2026ab")
    auditor_list = await api.get("/nodes?include_deleted=true", token=hist_auditor)
    assert auditor_list.status == 403 and auditor_list.err == "auth.forbidden", (
        auditor_list.raw
    )
    assert auditor_list.data["module_id"] == "node", auditor_list.data


async def _scenario_tombstone_constraints(api: support.Api, dsn: str) -> None:
    """0073 的墓碑约束是库层硬约束，不是应用层口径（架构 :3797-3798、:3922）。

    `delete_node` 走的是合法路径（见 `_scenario_delete_tombstone_core`），这里做反向证明：
    绕过服务层直插/直改的墓碑，只要还能被调度（`scheduling_disabled` 不为真）、没有删除
    意图（`delete_operation_id` 为空）或意图指向别的节点，都必须被库挡下；`deleted_at` 与
    `deleted_by` 不成对同样挡下。约束以后若被谁改松，这几条先红。
    """
    # `ready_token` 顺带把管理员账号建出来：`dfc_node_operation.created_by` 是
    # `dfc_user(id)` 外键，直插操作行必须给真实账号
    admin = await api.ready_token()
    users = await _fetch_all(
        dsn, "SELECT id FROM dfc_user ORDER BY created_at, id LIMIT 1"
    )
    assert len(users) == 1, users
    author = users[0]["id"]

    async def _seed_op(operation_id: str, node_id: str) -> None:
        # kind='uninstall' 要满足 `ck_node_operation_os_baseline`（必须带 host_identity）
        await _execute(
            dsn,
            "INSERT INTO dfc_node_operation (id, node_id, kind, state, created_by,"
            " revision, created_at, expected_control_revision, finished_at, host_identity)"
            " VALUES (%s, %s, 'uninstall', 'succeeded', %s, 1, now(), 1, now(), %s::jsonb)",
            (operation_id, node_id, author, json.dumps({"node_id": node_id})),
        )

    await _seed_node(dsn, "node-ck", name="node-ck", ip="10.4.0.1", status="lost")
    await _seed_node(dsn, "node-ck-other", name="node-ck-other", ip="10.4.0.2", status="lost")
    await _seed_op("op-ck", "node-ck")
    await _seed_op("op-ck-other", "node-ck-other")

    # 1) 墓碑但没写删除意图
    with pytest.raises(psycopg.errors.CheckViolation) as no_intent:
        await _execute(
            dsn,
            "UPDATE dfc_node SET deleted_at = now(), deleted_by = 'alice',"
            " status = 'lost', scheduling_disabled = TRUE WHERE id = 'node-ck'",
        )
    assert no_intent.value.diag.constraint_name == "ck_node_tombstone_not_schedulable", (
        no_intent.value.diag.constraint_name,
    )

    # 2) 墓碑但没停调度
    with pytest.raises(psycopg.errors.CheckViolation) as schedulable:
        await _execute(
            dsn,
            "UPDATE dfc_node SET deleted_at = now(), deleted_by = 'alice',"
            " delete_operation_id = 'op-ck', status = 'lost',"
            " scheduling_disabled = FALSE WHERE id = 'node-ck'",
        )
    assert schedulable.value.diag.constraint_name == "ck_node_tombstone_not_schedulable", (
        schedulable.value.diag.constraint_name,
    )

    # 3) 墓碑但状态仍是 online（比设计 :3798 多出来的那条超集保护）
    with pytest.raises(psycopg.errors.CheckViolation) as online:
        await _execute(
            dsn,
            "UPDATE dfc_node SET deleted_at = now(), deleted_by = 'alice',"
            " delete_operation_id = 'op-ck', status = 'online',"
            " scheduling_disabled = TRUE WHERE id = 'node-ck'",
        )
    assert online.value.diag.constraint_name == "ck_node_tombstone_not_schedulable", (
        online.value.diag.constraint_name,
    )

    # 4) 删除意图指向**别的节点**的操作（组合外键 `(id, delete_operation_id)`）
    with pytest.raises(psycopg.errors.ForeignKeyViolation) as crossed:
        await _execute(
            dsn,
            "UPDATE dfc_node SET deleted_at = now(), deleted_by = 'alice',"
            " delete_operation_id = 'op-ck', status = 'lost',"
            " scheduling_disabled = TRUE WHERE id = 'node-ck-other'",
        )
    assert crossed.value.diag.constraint_name == "fk_node_delete_operation", (
        crossed.value.diag.constraint_name,
    )

    # 5) `deleted_at` / `deleted_by` 必须成对
    with pytest.raises(psycopg.errors.CheckViolation) as unpaired:
        await _execute(
            dsn,
            "UPDATE dfc_node SET deleted_by = 'alice' WHERE id = 'node-ck'",
        )
    assert unpaired.value.diag.constraint_name == "ck_node_tombstone_actor", (
        unpaired.value.diag.constraint_name,
    )

    # 6) 合法组合能落库（同一节点、已禁调度、状态不是 online）
    await _execute(
        dsn,
        "UPDATE dfc_node SET deleted_at = now(), deleted_by = 'alice',"
        " delete_operation_id = 'op-ck', status = 'lost',"
        " scheduling_disabled = TRUE WHERE id = 'node-ck'",
    )
    rows = await _fetch_all(
        dsn,
        "SELECT delete_operation_id, status, scheduling_disabled FROM dfc_node WHERE id = %s",
        ("node-ck",),
    )
    assert rows[0]["delete_operation_id"] == "op-ck", rows

    # 7) 库里能落的事实，接口也读得到（墓碑三键在详情、需 include_deleted=true）
    history = await api.get("/nodes/node-ck?include_deleted=true", token=admin)
    assert history.status == 200, history.raw
    assert history.data["delete_operation_id"] == "op-ck", history.data
    assert history.data["deleted_by"] == "alice", history.data


async def _scenario_legacy_retirement(api: support.Api, dsn: str) -> None:
    """D-165 的历史语义 + 0060 约束 B 之后的可达面（架构 :2554、:3789）。

    D-165 原本允许把「缺安装目录/远程维护凭据」的存量活跃行做逻辑退役：用独立三键
    `legacy_retired_at/by/retirement_reason` 标记，节点标识、操作、身份与审计历史
    全部保留，只清空活动凭据与安装目录、持久禁调度，且永不出现在存活集里。

    0060 落了约束 B（`ck_node_active_row_credentials`）之后，**未退役的行必须三值齐全**，
    于是「缺三值的活跃行」在库里不再可表示；逻辑退役对活跃节点与正常墓碑
    （`delete_node` 不清三值）都只剩 400 `node.operation_invalid`。本用例实测这条
    「不可达」边界；成功路径的 SQL/审计语义由 `tests/unit/test_node_platform.py` 的
    fake-conn 用例（`test_retire_legacy_node_retires_incomplete_row`）持有，依据是
    `dfc/services/node/node.py` 里 `retire_legacy_node` 的 docstring。
    """
    admin = await api.ready_token()
    users = await _fetch_all(
        dsn, "SELECT id, account FROM dfc_user ORDER BY created_at, id LIMIT 1"
    )
    assert len(users) == 1, users
    # `legacy_retired_by` 是 dfc_user 外键：必须给真实账号，不能编一个名字
    operator = {
        "id": users[0]["id"],
        "account": users[0]["account"],
        "name": users[0]["account"],
        "role": "super",
    }
    # 1) 活跃健康节点：三值齐全，退役必须被拒，且一行都不许改
    await _seed_node(dsn, "node-active", name="node-active", ip="10.3.8.1", status="online")
    snapshot_sql = (
        "SELECT install_dir, os_username_cipher, os_password_cipher,"
        " legacy_retired_at, scheduling_disabled, status"
        " FROM dfc_node WHERE id = %s"
    )
    active_before = (await _fetch_all(dsn, snapshot_sql, ("node-active",)))[0]

    # 2) 正常墓碑：先经服务层软删（`delete_node` 只打墓碑键，**不清三值**），
    #    因此墓碑仍满足约束 B → 逻辑退役同样 400
    await _seed_node(dsn, "node-tomb", name="node-tomb", ip="10.3.8.2")
    tomb_sql = (
        "SELECT install_dir, os_username_cipher, os_password_cipher,"
        " legacy_retired_at, scheduling_disabled, status, deleted_at"
        " FROM dfc_node WHERE id = %s"
    )

    db = Database(dsn, name="dfc-test-node-legacy", min_size=1, max_size=2)
    await db.open()
    try:
        with pytest.raises(ApiError) as active:
            await node_service.retire_legacy_node(db, "node-active", actor=operator)
        assert active.value.err == "node.operation_invalid", active.value
        assert "下线" in (active.value.message or ""), active.value.message
        active_after = (await _fetch_all(dsn, snapshot_sql, ("node-active",)))[0]
        assert active_after == active_before, (active_before, active_after)

        # `delete_node` 现在只做收尾：没有执行器跑过的卸载操作就不写墓碑。这条用例要的
        # 是「墓碑行仍满足约束 B」，所以先补一条已由执行器结成功的 uninstall 操作。
        await _execute(
            dsn,
            "INSERT INTO dfc_node_operation (id, node_id, kind, state, created_by,"
            " revision, created_at, expected_control_revision, finished_at,"
            " last_received_at, host_identity)"
            " VALUES (%s, %s, 'uninstall', 'succeeded', %s, 1, now(), 1, now(), now(),"
            " %s::jsonb)",
            (
                "op-tomb-uninstall",
                "node-tomb",
                users[0]["id"],
                json.dumps({"node_id": "node-tomb"}),
            ),
        )
        assert await node_service.delete_node(db, "node-tomb", actor="alice") == "node-tomb"
        tomb_before = (await _fetch_all(dsn, tomb_sql, ("node-tomb",)))[0]
        assert tomb_before["deleted_at"] is not None, tomb_before
        # 墓碑仍三值齐全：这正是它也不可退役的原因（约束 B 对未退役行恒成立）
        assert tomb_before["install_dir"], tomb_before
        assert tomb_before["os_username_cipher"], tomb_before
        assert tomb_before["os_password_cipher"], tomb_before

        with pytest.raises(ApiError) as tomb:
            await node_service.retire_legacy_node(db, "node-tomb", actor=operator)
        assert tomb.value.err == "node.operation_invalid", tomb.value
        assert "下线" in (tomb.value.message or ""), tomb.value.message
        tomb_after = (await _fetch_all(dsn, tomb_sql, ("node-tomb",)))[0]
        assert tomb_after == tomb_before, (tomb_before, tomb_after)
        assert tomb_after["legacy_retired_at"] is None, tomb_after
        assert tomb_after["status"] == "lost", tomb_after

        # 3) 两次被拒都没有写审计：不可达路径不得留「逻辑退役遗留节点」痕迹
        retired_audit = await _fetch_all(
            dsn, "SELECT 1 AS ok FROM dfc_audit WHERE action = %s", ("逻辑退役遗留节点",)
        )
        assert retired_audit == [], retired_audit
    finally:
        await db.close()

    # 4) 约束 B 的最硬证据：只给必要列的活跃行直插会被库挡下（不是应用层拦的）
    with pytest.raises(psycopg.errors.CheckViolation) as bare:
        await _execute(
            dsn,
            "INSERT INTO dfc_node (id, name, ip, status, registered_at)"
            " VALUES ('node-bare', 'node-bare', '10.3.8.9', 'pending', now())",
        )
    assert bare.value.diag.constraint_name == "ck_node_active_row_credentials", (
        bare.value.diag.constraint_name,
    )

    # 5) HTTP：墓碑（node-tomb）默认详情 404、清单不含；带 include_deleted=true 才读得到，
    #    且键集合仍是 DETAIL_KEYS（墓碑三键这次非空，故不能用 _assert_node_object）
    hidden = await api.get("/nodes/node-tomb", token=admin)
    assert hidden.status == 404 and hidden.err == "node.not_found", hidden.raw
    listing = await api.get("/nodes", token=admin)
    assert listing.status == 200, listing.raw
    assert "node-tomb" not in {item["id"] for item in listing.data["items"]}, listing.data
    # `include_deleted=true` 只放开 `deleted_at IS NULL`（`legacy_retired_at IS NULL` 恒在
    # where 里，见 dfc/services/node/node.py:438）：普通墓碑因此会出现在清单里
    deleted_listing = await api.get("/nodes?include_deleted=true", token=admin)
    assert deleted_listing.status == 200, deleted_listing.raw
    assert "node-tomb" in {item["id"] for item in deleted_listing.data["items"]}, deleted_listing.data
    history = await api.get("/nodes/node-tomb?include_deleted=true", token=admin)
    assert history.status == 200, history.raw
    assert set(history.data) == DETAIL_KEYS, history.data
    assert history.data["status"] == "lost", history.data
    assert history.data["deleted_at"] is not None, history.data
    assert history.data["deleted_by"] == "alice", history.data
    assert TOMBSTONE_KEYS & set(history.data) == TOMBSTONE_KEYS, history.data

    # 6) 墓碑不得再受理维护操作：replay guard 走 load_alive_node → 404 node.not_found
    #    （dfc/web/handlers/replay_guards.py，已注册错误码，未新造）
    denied = await api.post(
        "/nodes/node-tomb/operations",
        token=admin,
        body={
            "kind": "install",
            "operation_id": "1f2e3d4c-5b6a-4978-8a9b-0c1d2e3f4a5b",
            "components": ["worker"],
            "expected_control_revision": 1,
        },
        headers={"Idempotency-Key": _key()},
    )
    assert denied.status == 404 and denied.err == "node.not_found", denied.raw


# --------------------------------------------------------------------------- #
# 5. 旧节点日志路由已移除（契约 :1338/:2007、可观测性 :55）
# --------------------------------------------------------------------------- #
async def _scenario_legacy_logs_removed(api: support.Api, dsn: str) -> None:
    """旧 `/nodes/{id}/logs` 未注册：任何角色都 404，且磁盘上有文件也下载不到。

    设计三处（`接口契约.md:1338`、`:2007`、`可观测性.md:55`）要求节点日志只走
    §9.17 的 `/nodes/{id}/runtime-logs`，不提供整节点文本下载或转发；未登记路径由
    `base.py` 兜底回 404 `common.route_not_found`（`测试与验收.md:426` W-SERVICE-LOG-AUTH）。
    因此这条路径不再有「只核 service_log 才放行」的闸门：super / normal / auditor
    拿到的都是同一个 404，不能被权限位或节点是否存在区分。
    """
    admin = await api.ready_token()
    await _seed_node(dsn, "node-log", name="node-log", ip="10.4.4.1")
    await api.create_user(admin, "node_auditor", role="auditor", password="Auditor#2026aa")
    await api.create_user(admin, "node_reader", role="normal", password="Normal#2026aa")
    auditor = await api.login_token("node_auditor", "Auditor#2026aa")
    normal = await api.login_token("node_reader", "Normal#2026aa")

    # 故意留一份整节点日志文件：路由没了就不该有任何下载通道，而不是「文件不存在才空」。
    path = config.LOG_DIR / "node-node-log.log"
    path.parent.mkdir(parents=True, exist_ok=True)
    marker = "节点启动完成-不可下载"
    path.write_text(marker + "\n", encoding="utf-8")
    try:
        for token, who in ((admin, "super"), (normal, "normal"), (auditor, "auditor")):
            gone = await api.get("/nodes/node-log/logs", token=token)
            assert gone.status == 404, (who, gone.raw)
            assert gone.err == "common.route_not_found", (who, gone.raw)
            assert gone.data is None, (who, gone.data)
            assert (gone.headers.get("Content-Type") or "").startswith("application/json"), (
                who,
                gone.headers,
            )
            assert gone.headers.get("Content-Disposition") is None, (who, gone.headers)
            assert marker not in gone.raw, (who, gone.raw)

        # 节点不存在也是 404，但码是路由不存在——旧路径不再能区分「节点缺失」(node.not_found)。
        missing = await api.get("/nodes/node-ghost/logs", token=admin)
        assert missing.status == 404 and missing.err == "common.route_not_found", missing.raw
    finally:
        path.unlink(missing_ok=True)

    # 规范入口仍在：`/nodes/{id}/runtime-logs` 打到真 handler（本夹具没登记日志来源，
    # 所以缺 component 先报参数错误，而不是整条路由不存在）。
    runtime = await api.get("/nodes/node-log/runtime-logs", token=admin)
    assert runtime.status == 400, runtime.raw
    assert runtime.err == "common.bad_param", runtime.raw
    assert "dfc-worker" in runtime.json["message"], runtime.raw


# --------------------------------------------------------------------------- #
# 6. 权限
# --------------------------------------------------------------------------- #
async def _scenario_perms(api: support.Api, dsn: str) -> None:
    assert (await api.get("/nodes")).status == 401
    assert (await api.get("/nodes")).err == "auth.required"

    admin = await api.ready_token()
    await _seed_node(dsn, "node-perm", name="node-perm", ip="10.5.5.1")
    await api.create_user(admin, "node_aud", role="auditor", password="Auditor#2026aa")
    auditor = await api.login_token("node_aud", "Auditor#2026aa")

    # 读：`node` 是平台读模块，normal 默认持有 → 200（原断言用 auditor，新模型下 auditor
    # 只有 audit 布尔，见架构 :2569，故读侧改由 normal 承担、auditor 作为负例）。
    await api.create_user(admin, "node_reader", role="normal", password="Normal#2026ab")
    reader = await api.login_token("node_reader", "Normal#2026ab")
    read_only = await api.get("/nodes", token=reader)
    assert read_only.status == 200, read_only.raw

    auditor_read = await api.get("/nodes", token=auditor)
    assert auditor_read.status == 403 and auditor_read.err == "auth.forbidden", (
        auditor_read.raw
    )
    assert auditor_read.data["module_id"] == "node", auditor_read.data

    denied_reg = await api.post("/nodes", body=_register_body("node-x", "10.6.9.1"), token=auditor, headers={"Idempotency-Key": _key()})
    assert denied_reg.status == 403 and denied_reg.err == "auth.forbidden", denied_reg.raw

    denied_del = await api.delete(
        "/nodes/node-perm",
        token=auditor,
        body={"expected_control_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert denied_del.status == 403 and denied_del.err == "auth.forbidden", denied_del.raw

    denied_quota = await api.put(
        "/nodes/node-perm/quota", body={"quota": 1, "expected_revision": 0}, token=auditor
    )
    assert denied_quota.status == 403 and denied_quota.err == "auth.forbidden", denied_quota.raw

    # 契约 §8.6 :495,497,500：POST /nodes 与 DELETE /nodes/{id} 是 `N-W + super`，
    # 即使拿到了「节点 / 上下线 / 调配额」的 maintenance，非 super 也必须 403
    await api.create_user(admin, "node_ops_normal", role="normal", password="Normal#2026ac")
    normal = await api.login_token("node_ops_normal", "Normal#2026ac")
    normal_reg = await api.post("/nodes", body=_register_body("node-normal-reg", "10.6.9.2"), token=normal, headers={"Idempotency-Key": _key()})
    # 锁定动作的实现：`node.py::require_operate` 调
    # `perm.assert_can(user, "node", "node.operate", "maintenance")`；`perm.can()` 对平台
    # 模块且 intent != "read" 一律返回 False（只放 `_is_super`），故 normal 持 node 仍 403。
    # 早期注释所称「assert_can 空转导致 normal 可登记」已不成立（实测 403）。
    assert normal_reg.status == 403 and normal_reg.err == "auth.forbidden", normal_reg.raw
    normal_del = await api.delete(
        "/nodes/node-perm",
        token=normal,
        body={"expected_control_revision": 1},
        headers={"Idempotency-Key": _key()},
    )
    assert normal_del.status == 403 and normal_del.err == "auth.forbidden", normal_del.raw

    # 契约 :566：整节点进程快照是 node 模块安全只读政策（对应模块授权者只读）
    await _execute(
        dsn,
        "INSERT INTO dfc_node_process (node_id, pid, step_id, execution_id, cpu_pct, mem_mb,"
        " uptime_s, sampled_at) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
        ("node-perm", 9001, "st_perm", "exe_perm", 1, 64, 10, timeutil.now()),
    )
    ops_super = await api.get("/nodes/node-perm/processes", token=admin)
    assert ops_super.status == 200, ops_super.raw
    ops_auditor = await api.get("/nodes/node-perm/processes", token=auditor)
    assert ops_auditor.status == 403 and ops_auditor.err == "auth.forbidden", (
        ops_auditor.raw
    )
    # 契约 :566 正文：进程快照是「node 模块安全只读政策，对应模块授权者只读」，
    # 不是角色白名单；normal 出厂持有 node ⇒ 200（auditor 无 node ⇒ 上一行 403）。
    ops_normal = await api.get("/nodes/node-perm/processes", token=normal)
    assert ops_normal.status == 200, ops_normal.raw
    # 快照语义由 _scenario_processes 覆盖；这里只验证授权已放行（节点主记录的
    # process_sampled_at 未回填，故 quality=unknown 属正常降级形态）。
    assert ops_normal.data["quality"] in ("valid", "unknown"), ops_normal.data

    # super 自己走通 PUT quota（`N-W + S` 联合断言通过后正常生效）
    super_quota = await api.put(
        "/nodes/node-perm/quota", body={"quota": 2, "expected_revision": 0}, token=admin
    )
    assert super_quota.status == 200, super_quota.raw
    assert super_quota.data["quota"] == 2 and super_quota.data["quota_source"] == "manual"


# --------------------------------------------------------------------------- #
# 7. 平台口径 os / arch（NATS 分平台部署的输入）
# --------------------------------------------------------------------------- #
async def _scenario_platform(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()

    # ① 不传 os/arch：201，两者为 None（旧客户端行为不变，不编造默认平台）
    legacy = await api.post(
        "/nodes", body=_register_body("node-legacy", "10.6.0.1"), token=admin,
        headers={"Idempotency-Key": _key()},
    )
    assert legacy.status == 201, legacy.raw
    assert legacy.data["os"] is None and legacy.data["arch"] is None
    _assert_node_object(legacy.data, what="POST /nodes 回执（os/arch 未提供）")

    # ② windows / amd64：201，详情与列表回读一致，库里也是归一化后的值
    win = await api.post(
        "/nodes",
        body=_register_body(
            "node-win",
            "10.6.0.2",
            install_dir=REGISTER_INSTALL_DIR_WINDOWS,
            os_name="windows",
            arch="amd64",
        ),
        token=admin,
        headers={"Idempotency-Key": _key()},
    )
    assert win.status == 201, win.raw
    assert (win.data["os"], win.data["arch"]) == ("windows", "amd64")
    win_id = win.data["id"]
    detail = await api.get(f"/nodes/{win_id}", token=admin)
    assert detail.status == 200, detail.raw
    assert (detail.data["os"], detail.data["arch"]) == ("windows", "amd64")
    stored = await _fetch_all(
        dsn, "SELECT os, arch FROM dfc_node WHERE id = %s", (win_id,)
    )
    assert stored == [{"os": "windows", "arch": "amd64"}], stored

    # ③ 大小写与空白归一化：Windows/ARM64 → windows/arm64
    arm = await api.post(
        "/nodes",
        body=_register_body("node-arm", "10.6.0.3", os_name=" Windows ", arch="ARM64"),
        token=admin,
        headers={"Idempotency-Key": _key()},
    )
    assert arm.status == 201, arm.raw
    assert (arm.data["os"], arm.data["arch"]) == ("windows", "arm64")

    # 空串/纯空白视为未提供 → NULL
    blank = await api.post(
        "/nodes",
        body=_register_body("node-blank", "10.6.0.4", os_name="   ", arch=""),
        token=admin,
        headers={"Idempotency-Key": _key()},
    )
    assert blank.status == 201, blank.raw
    assert (blank.data["os"], blank.data["arch"]) == (None, None)

    # ④ 非法值 → 400 common.bad_param，且不落库
    bad_os = await api.post(
        "/nodes",
        body=_register_body("node-bad-os", "10.6.0.5", os_name="darwin"),
        token=admin,
        headers={"Idempotency-Key": _key()},
    )
    assert bad_os.status == 400 and bad_os.err == "common.bad_param", bad_os.raw
    assert "os" not in (bad_os.message or "") and "windows" in (bad_os.message or "")
    bad_arch = await api.post(
        "/nodes",
        body=_register_body("node-bad-arch", "10.6.0.6", arch="x86_64"),
        token=admin,
        headers={"Idempotency-Key": _key()},
    )
    assert bad_arch.status == 400 and bad_arch.err == "common.bad_param", bad_arch.raw
    assert "arch" not in (bad_arch.message or "") and "amd64" in (bad_arch.message or "")
    bad_type = await api.post(
        "/nodes",
        body=_register_body("node-bad-type", "10.6.0.7", os_name=["windows"]),
        token=admin,
        headers={"Idempotency-Key": _key()},
    )
    assert bad_type.status == 400 and bad_type.err == "common.bad_param", bad_type.raw

    listing = await api.get("/nodes", token=admin)
    assert listing.status == 200, listing.raw
    by_name = {item["name"]: item for item in listing.data["items"]}
    assert set(by_name) == {"node-legacy", "node-win", "node-arm", "node-blank"}
    # 契约 :1204：列表每项就是 28 键，墓碑三键只在详情（:1230）
    assert set(by_name["node-win"].keys()) == LIST_KEYS
    assert (by_name["node-arm"]["os"], by_name["node-arm"]["arch"]) == ("windows", "arm64")

    # 存量节点（迁移不回填）两列为 NULL → 接口返回 null
    await _seed_node(dsn, "node-old-row", name="node-old-row", ip="10.6.1.1")
    old = await api.get("/nodes/node-old-row", token=admin)
    assert old.status == 200, old.raw
    assert old.data["os"] is None and old.data["arch"] is None


# --------------------------------------------------------------------------- #
# 7. 按平台取 NATS 制品（bootstrap）
# --------------------------------------------------------------------------- #
async def _scenario_bootstrap(api: support.Api, dsn: str) -> None:
    """添加节点后按 os/arch 取该装的 NATS 制品：只读、不装东西。

    windows/amd64 与 linux/arm64 必须拿到各自不同的二进制与配置模板；
    平台未知 409、上游无该平台 400，都不许猜一个默认平台。
    """
    admin = await api.ready_token()

    win = await api.post(
        "/nodes",
        body=_register_body(
            "node-bs-win",
            "10.7.0.1",
            install_dir=REGISTER_INSTALL_DIR_WINDOWS,
            os_name="windows",
            arch="amd64",
        ),
        token=admin,
        headers={"Idempotency-Key": _key()},
    )
    assert win.status == 201, win.raw
    win_plan = await api.get(f"/nodes/{win.data['id']}/bootstrap", token=admin)
    assert win_plan.status == 200, win_plan.raw
    assert win_plan.data["node"]["id"] == win.data["id"]
    # 契约 :1304-1308：Windows 在 WinRM HTTPS 与包内 WinSW 生命周期入口闭合前
    # 必须 supported=false（平台登记着，但不受理安装），并给出可读原因。
    assert win_plan.data["platform"]["supported"] is False
    assert (win_plan.data["platform"]["os"], win_plan.data["platform"]["arch"]) == (
        "windows",
        "amd64",
    )
    assert "WinRM" in win_plan.data["platform"]["reason"]
    win_bundle = win_plan.data["source_bundle"]
    # 契约 :1250-1266：node / platform / source_bundle / runtime 四段，且不再有 nats 制品路径
    assert set(win_plan.data.keys()) == {"node", "platform", "source_bundle", "runtime"}
    assert set(win_plan.data["node"].keys()) == {"id", "name", "os", "arch"}
    assert (win_plan.data["node"]["os"], win_plan.data["node"]["arch"]) == ("windows", "amd64")
    assert "windows" in win_bundle["artifact"] and "amd64" in win_bundle["artifact"]
    assert set(win_bundle.keys()) >= BUNDLE_KEYS
    # 契约 :1250：源包内容清单必含 NATS、dfc_worker.py、dfc_report.py 与固定生命周期入口
    assert {"NATS", "dfc_worker.py", "dfc_report.py"} <= set(win_bundle["contains"])
    assert any("start" in item for item in win_bundle["contains"])
    assert any("stop" in item for item in win_bundle["contains"])
    assert any("uninstall" in item for item in win_bundle["contains"])
    # 契约 :1256：sha256 优先服务端清单、否则现算；size_bytes 现取，都不写死
    if win_bundle["available"]:
        assert isinstance(win_bundle["sha256"], str) and len(win_bundle["sha256"]) == 64
        int(win_bundle["sha256"], 16)
        assert isinstance(win_bundle["size_bytes"], int) and win_bundle["size_bytes"] > 0
    else:
        # 本仓库 deploy/node-source 只有源码与 MANIFEST.json、没有归档本体
        assert win_bundle["sha256"] is None and win_bundle["size_bytes"] is None
        assert win_bundle["message"]
    # 契约 :1266：只给制品信息，不给安装脚本、命令或任意路径
    assert not {"command", "commands", "install_command", "path", "script"} & set(win_bundle.keys())
    assert win_plan.data["runtime"] == {
        "python_min_version": "3.8.10",
        "dependencies": "user_managed",
        "preflight": "read_only",
    }

    arm = await api.post(
        "/nodes",
        body=_register_body("node-bs-arm", "10.7.0.2", os_name="linux", arch="arm64"),
        token=admin,
        headers={"Idempotency-Key": _key()},
    )
    assert arm.status == 201, arm.raw
    arm_plan = await api.get(f"/nodes/{arm.data['id']}/bootstrap", token=admin)
    assert arm_plan.status == 200, arm_plan.raw
    assert (arm_plan.data["platform"]["os"], arm_plan.data["platform"]["arch"]) == ("linux", "arm64")
    arm_bundle = arm_plan.data["source_bundle"]
    assert "linux" in arm_bundle["artifact"] and "arm64" in arm_bundle["artifact"]
    # 每个平台给各自的包（契约 :1250-1252），不是同一个路径换后缀
    assert arm_bundle["artifact"] != win_bundle["artifact"]
    assert {"NATS", "dfc_worker.py", "dfc_report.py"} <= set(arm_bundle["contains"])
    for entry in ("start.sh", "stop.sh", "uninstall.sh"):
        assert entry in arm_bundle["contains"], (entry, arm_bundle["contains"])

    # 平台未知（迁移 0015 之前登记的节点 os/arch 为 NULL）→ 409，不猜平台
    legacy = await api.post("/nodes", body=_register_body("node-bs-old", "10.7.0.3"), token=admin, headers={"Idempotency-Key": _key()})
    assert legacy.status == 201, legacy.raw
    unset = await api.get(f"/nodes/{legacy.data['id']}/bootstrap", token=admin)
    assert unset.status == 409 and unset.err == "node.platform_unset", unset.raw

    # 上游 2.12.14 没有 windows/arm64 制品 → 400，不降级成 amd64
    unsupported = await api.post(
        "/nodes",
        body=_register_body(
            "node-bs-warm",
            "10.7.0.4",
            install_dir=REGISTER_INSTALL_DIR_WINDOWS,
            os_name="windows",
            arch="arm64",
        ),
        token=admin,
        headers={"Idempotency-Key": _key()},
    )
    assert unsupported.status == 201, unsupported.raw
    no_artifact = await api.get(f"/nodes/{unsupported.data['id']}/bootstrap", token=admin)
    assert no_artifact.status == 400 and no_artifact.err == "node.platform_unsupported"
    assert no_artifact.data["reason"]

    missing = await api.get("/nodes/node_nope/bootstrap", token=admin)
    assert missing.status == 404 and missing.err == "node.not_found", missing.raw

    # 只读端点也必须走权限：`node` 是平台读模块，normal 默认可读（写仍只对 super）
    await api.create_user(admin, "node_bs_normal", role="normal", password="Normal#2026ab")
    normal = await api.login_token("node_bs_normal", "Normal#2026ab")
    readable = await api.get(f"/nodes/{win.data['id']}/bootstrap", token=normal)
    assert readable.status == 200, readable.raw
    assert set(readable.data) == {"node", "platform", "source_bundle", "runtime"}, readable.data

    # 只读：取制品不改节点，也不落任何状态
    after = await api.get(f"/nodes/{win.data['id']}", token=admin)
    assert after.status == 200, after.raw
    assert (after.data["os"], after.data["arch"]) == ("windows", "amd64")
    assert after.data["status"] == "pending"


# --------------------------------------------------------------------------- #
# 判失联：文案与状态必须同时成立，且中文必须可按 UTF-8 编码
# --------------------------------------------------------------------------- #
async def _scenario_lost_reason_view(api: support.Api, dsn: str) -> None:
    """现场「`status` 仍 online、`last_error` 却写着超时判失联」+ 字符串夹孤立代理字符。

    两件事分别在接口层钉死：

    1. 判失联由 `coordinator.sweep` 的**同一条 UPDATE** 写 `status = 'lost'` 与
       `last_error = COALESCE(n.last_error, %s)`（`dfc/services/node/coordinator.py:196`），
       判据是该节点上线时冻结的 `heartbeat_policy->>'node_timeout_seconds'`
       （架构 :3696、:1054-1063），不是全局常量。所以「失联文案 + online」不可能由这条
       路径产生——若现场见到，只可能是旧进程/旧数据。
    2. 回执里的中文必须能按 UTF-8 编成字节：孤立代理字符（如 `\\udcab`）会让
       `json.dumps(data, ensure_ascii=False).encode("utf-8")` 抛
       `UnicodeEncodeError: surrogates not allowed`，客户端解析直接失败；这里连同
       原始响应体一起兜底，`\\udcXX` / `\\ud8XX` 转义一律不许出现。
    """
    admin = await api.ready_token()
    node_id = f"node-lost-{uuid.uuid4().hex[:8]}"
    await _seed_node(
        dsn,
        node_id,
        status="online",
        quota=1,
        heartbeat_at=timeutil.utcnow() - timedelta(seconds=181),
    )
    await _execute(
        dsn,
        "UPDATE dfc_node SET heartbeat_policy = %s::jsonb WHERE id = %s",
        (json.dumps({"node_timeout_seconds": 180}), node_id),
    )

    result = await _sweep(dsn)
    assert node_id in result.marked_lost, result.as_event()

    after = await api.get(f"/nodes/{node_id}", token=admin)
    assert after.status == 200, after.raw
    data = after.data
    assert data["status"] == "lost", data
    assert data["last_error"] == coordinator.LOST_REASON, data["last_error"]

    encoded = json.dumps(data, ensure_ascii=False).encode("utf-8")
    assert coordinator.LOST_REASON.encode("utf-8") in encoded
    assert "\\udc" not in after.raw and "\\ud8" not in after.raw, after.raw


# --------------------------------------------------------------------------- #
# 用例入口
# --------------------------------------------------------------------------- #
def test_node_register_and_list(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_register)


def test_node_capacity_and_quota(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_capacity_quota)


def test_node_processes(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_processes)


def test_node_delete_registers_operation(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_delete)


def test_node_delete_conflicts_with_pending_operation(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_delete_metadata)


def test_node_delete_tombstone_core(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_delete_tombstone_core)


def test_node_delete_cleans_never_installed(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_delete_cleans_never_installed)


def test_node_tombstone_constraints(api_db, monkeypatch) -> None:
    """0073：墓碑的删除意图/禁调度/成对与组合外键都是库层约束（反向用例）。"""
    _run(api_db, monkeypatch, _scenario_tombstone_constraints)


def test_legacy_node_logs_route_removed(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_legacy_logs_removed)


def test_node_permissions(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_perms)


def test_node_platform(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_platform)


def test_node_bootstrap(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_bootstrap)


def test_node_legacy_retirement(api_db, monkeypatch) -> None:
    """D-165：存量缺字段节点逻辑退役，历史保留、活动凭据清空、禁调度与远程维护。"""
    _run(api_db, monkeypatch, _scenario_legacy_retirement)


def test_node_lost_reason_and_status_agree(api_db, monkeypatch) -> None:
    """判失联的文案与状态必须同时成立，回执中文不得是孤立代理字符。"""
    _run(api_db, monkeypatch, _scenario_lost_reason_view)
