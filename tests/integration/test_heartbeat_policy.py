"""心跳策略快照冻结（架构 `docs/design/数织云DFC架构设计.md:3696`、`:1054-1063`）。

设计口径（原文要点）：

- `:3696`：`dfc_node` 与 `dfc_exec_step` 共用**闭合**结构
  `{revision, node_period_seconds, task_period_seconds, missing_times,
  node_timeout_seconds, task_timeout_seconds}`；`timeout = period × missing_times`；
  任务周期必须小于节点周期；**建立在线周期及授租时分别原子写入完整快照**；
  无快照不能上线、不能授租；已有周期/租约续心跳**不替换**快照。
- `:1054-1063`：节点心跳 60 s、缺 3 次 → 180 s 判失联（扫描 10 s 另计）；
  「现存周期/租约沿用原值，设置更新只用于新在线周期/新租约，不能追溯缩短」。
- 契约 §9.16：17 个业务键含 `heartbeat_node=60`、`heartbeat_task=30`、`missing_times=3`，
  交叉校验 `heartbeat_task < heartbeat_node`。

覆盖：

1. 六键闭合结构与 `timeout = period × missing_times`，非法结构一律拒绝；
2. `heartbeat_task >= heartbeat_node` 被设置接口与快照构建器双重拒绝；
3. 无快照的节点不能上线（建立周期时原子写入）、也不能授租；
4. 设置改动只用于新在线周期/新租约，已在线的快照僵持原值；
5. 失联判定取节点快照的 `node_timeout_seconds`，不是全局常量；无快照既不判活也不判死；
6. 迁移 0030 给现存节点回填快照（等价「受控重新建立在线周期」），已有快照不被覆盖。
"""

from __future__ import annotations

from rt_ports import PORTS

import shutil
import uuid
from datetime import timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg.types.json import Jsonb

from dfc import config
from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.runtime.worker import dispatch
from dfc.services import setting as setting_service
from dfc.services.node import coordinator, heartbeat
from dfc.store.pg import Database

import support

#: 设计默认快照：60 s × 缺 3 次 = 180 s；任务 30 s × 缺 3 次 = 90 s。
_POLICY: dict[str, int] = {
    "revision": 0,
    "node_period_seconds": 60,
    "task_period_seconds": 30,
    "missing_times": 3,
    "node_timeout_seconds": 180,
    "task_timeout_seconds": 90,
}

#: 设置写是锁定动作（契约 :1450），只有内置超级管理员可用，所以这里的 actor 必须带 role。
_ACTOR = {"id": 1, "name": "admin", "account": "admin", "role": "super"}


# --------------------------------------------------------------------------- #
# 夹具辅助
# --------------------------------------------------------------------------- #
def _scenario(body) -> Any:
    """在真实 PG 上跑一个异步场景（`support.run` 已处理 Windows 事件循环）。"""

    async def wrapper():
        db = Database(support.test_dsn(), name="dfc-heartbeat-test", min_size=1, max_size=6)
        await db.open()
        try:
            return await body(db)
        finally:
            await db.close()

    return support.run(lambda: wrapper())


def _ip(seed: str) -> str:
    import zlib

    value = zlib.crc32(seed.encode("utf-8")) % 65000
    return f"10.{(value >> 16) % 250}.{(value >> 8) % 250}.{value % 250 + 1}"


async def _seed_node(
    db: Database,
    node_id: str,
    *,
    status: str = "pending",
    policy: dict[str, int] | None = None,
    heartbeat_at: Any = None,
    registered_at: Any = None,
    quota: int = 8,
    quota_revision: int = 1,
) -> str:
    """造一个节点行；`policy=None` 表达「尚无心跳策略快照」。"""
    await db.execute(
        # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不触发解密，占位形似即可。
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, quota_revision,"
        " registered_at, heartbeat_at, heartbeat_policy, install_dir,"
        " os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, %s, %s, 0, %s, %s, %s, %s, '/opt/dfc/nats',"
        " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (
            node_id,
            f"节点-{node_id}",
            _ip(node_id),
            status,
            quota,
            quota_revision,
            registered_at or timeutil.utcnow(),
            heartbeat_at,
            Jsonb(policy) if policy is not None else None,
        ),
    )
    return node_id


async def _seed_identity(db: Database, node_id: str, principal: str) -> dict[str, Any]:
    """登记节点身份：`record_report` 的防重放游标要挂在一条真实身份上。"""
    created = await db.fetch_one("SELECT id FROM dfc_user ORDER BY id LIMIT 1")
    assert created is not None, "bootstrap 未创建任何用户，api_db 夹具异常"
    await db.execute(
        "INSERT INTO dfc_node_identity (principal, node_id, token_hash, allowed_roles_json,"
        " state, created_by, created_at, issuance_method, issuance_path,"
        " issuance_idempotency_key, issuance_request_sha256, issuance_receipt)"
        " VALUES (%s, %s, %s, %s, 'active', %s, now(), 'POST', %s, %s, %s, %s)",
        (
            principal,
            node_id,
            f"sha256:{uuid.uuid4().hex}{uuid.uuid4().hex}",
            Jsonb(["node"]),
            created["id"],
            f"/nodes/{node_id}/identities",
            str(uuid.uuid4()),
            uuid.uuid4().hex + uuid.uuid4().hex,
            Jsonb({"node_id": node_id, "principal_id": principal}),
        ),
    )
    return {"principal": principal, "certificate_serial": f"serial-{uuid.uuid4().hex}"}


def _report(*, seq: int = 1, boot_id: str = "boot-a", **extra: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "report_schema_version": 1,
        "boot_id": boot_id,
        "report_seq": seq,
        "key_id": "",
        "nonce": f"n-{uuid.uuid4().hex[:12]}",
        "collected_at": timeutil.fmt(timeutil.utcnow()),
        "monotonic_elapsed_ms": 1234,
        "components": {"worker_version": "2.0.0"},
        "capacity": {"cpu_cores": 8, "mem_total_mb": 16384},
    }
    body.update(extra)
    return body


async def _report_in(db: Database, node_id: str, identity_row: dict[str, Any], payload: dict[str, Any]):
    """在独立事务里投递一次上报；失败时事务回滚，便于断言「拒绝后什么都没变」。"""
    async with db.transaction() as conn:
        return await coordinator.accept_report(conn, node_id, identity_row, payload)


async def _policy_of_node(db: Database, node_id: str) -> Any:
    row = await db.fetch_one("SELECT heartbeat_policy FROM dfc_node WHERE id = %s", (node_id,))
    return row["heartbeat_policy"] if row else None


async def _node_row(db: Database, node_id: str) -> dict[str, Any]:
    row = await db.fetch_one(
        "SELECT status, heartbeat_at, heartbeat_policy FROM dfc_node WHERE id = %s", (node_id,)
    )
    assert row is not None, f"节点 {node_id} 不存在"
    return row


async def _flow(db: Database, flow_id: str, release: str = "v1") -> None:
    now = timeutil.utcnow()
    await db.execute(
        "INSERT INTO dfc_flow (id, name, status, release, owner, created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, 'published', %s, 'admin', %s, %s, 'ws_test', 'cat_test') ON CONFLICT (id) DO NOTHING",
        (flow_id, f"流程-{flow_id}", release, now, now),
    )


async def _execution(db: Database, execution_id: str, *, flow_id: str) -> None:
    await _flow(db, flow_id)
    await db.execute(
        "INSERT INTO dfc_execution"
        " (id, flow_id, release, run_id, status, trigger_kind, trace_id, started_at, flow_owner,"
        "  bus_placement_revision, workspace_id)"
        " VALUES (%s, %s, 'v1', %s, 'running', 'manual', %s, %s, 'admin', 1, 'ws_test')",
        (
            execution_id,
            flow_id,
            f"run-{execution_id}",
            uuid.uuid4().hex,
            timeutil.utcnow(),
        ),
    )


async def _steps(db: Database, execution_id: str, step_ids: list[str]) -> None:
    await db.executemany(
        "INSERT INTO dfc_exec_step (execution_id, step_id, name, status) VALUES (%s, %s, %s, 'pending')",
        [(execution_id, step_id, step_id) for step_id in step_ids],
    )


async def _step_policy(db: Database, execution_id: str, step_id: str) -> Any:
    row = await db.fetch_one(
        "SELECT heartbeat_policy, status FROM dfc_exec_step WHERE execution_id = %s AND step_id = %s",
        (execution_id, step_id),
    )
    assert row is not None
    return dict(row)


def _assert_policy(policy: Any, expected: dict[str, int]) -> None:
    assert isinstance(policy, dict), f"快照必须是 JSON 对象，实际是 {policy!r}"
    assert set(policy) == set(heartbeat.POLICY_KEYS), f"快照键集合必须是闭合六键：{sorted(policy)}"
    assert {key: int(value) for key, value in policy.items()} == expected


# --------------------------------------------------------------------------- #
# ① 六键闭合结构与 timeout = period × missing_times
# --------------------------------------------------------------------------- #
def test_policy_structure_is_closed_and_derived() -> None:
    """快照六键齐全、整数、`timeout = period × missing_times`（架构 `:3696`）。"""
    assert heartbeat.POLICY_KEYS == (
        "revision",
        "node_period_seconds",
        "task_period_seconds",
        "missing_times",
        "node_timeout_seconds",
        "task_timeout_seconds",
    )

    policy = heartbeat.build_policy(
        revision=3, node_period_seconds=60, task_period_seconds=30, missing_times=3
    )
    _assert_policy(policy, {**_POLICY, "revision": 3})
    # timeout 是推导值，不是入参：180 = 60 × 3、90 = 30 × 3
    assert policy["node_timeout_seconds"] == policy["node_period_seconds"] * policy["missing_times"]
    assert policy["task_timeout_seconds"] == policy["task_period_seconds"] * policy["missing_times"]

    # 换成非默认周期，推导关系仍然成立
    other = heartbeat.build_policy(
        revision=0, node_period_seconds=45, task_period_seconds=15, missing_times=4
    )
    _assert_policy(
        other,
        {
            "revision": 0,
            "node_period_seconds": 45,
            "task_period_seconds": 15,
            "missing_times": 4,
            "node_timeout_seconds": 180,
            "task_timeout_seconds": 60,
        },
    )


@pytest.mark.parametrize(
    "broken",
    [
        pytest.param({k: v for k, v in _POLICY.items() if k != "missing_times"}, id="缺键"),
        pytest.param({**_POLICY, "extra": 1}, id="多键"),
        pytest.param({**_POLICY, "node_timeout_seconds": 181}, id="timeout不匹配period乘缺次"),
        pytest.param({**_POLICY, "task_timeout_seconds": 180}, id="任务超时算错"),
        pytest.param({**_POLICY, "node_period_seconds": True}, id="布尔冒充整数"),
        pytest.param({**_POLICY, "node_period_seconds": 60.0}, id="浮点冒充整数"),
        pytest.param({**_POLICY, "task_period_seconds": "30"}, id="字符串"),
        pytest.param({**_POLICY, "missing_times": 0}, id="缺次为零"),
        pytest.param({**_POLICY, "revision": -1}, id="revision为负"),
        pytest.param(
            {**_POLICY, "task_period_seconds": 60, "task_timeout_seconds": 180}, id="任务周期等于节点周期"
        ),
    ],
)
def test_policy_validator_rejects_broken_snapshot(broken: dict[str, Any]) -> None:
    """闭合结构：缺键、多键、非正整数、等式不成立、任务周期不小于节点周期都拒绝。"""
    with pytest.raises(heartbeat.HeartbeatPolicyError):
        heartbeat.validate_policy(broken)


def test_expiry_uses_policy_timeout() -> None:
    """`is_expired` 取快照的 `node_timeout_seconds`，不是 180 常量。"""
    now = timeutil.utcnow()
    assert heartbeat.is_expired(_POLICY, now - timedelta(seconds=179), now) is False
    assert heartbeat.is_expired(_POLICY, now - timedelta(seconds=180), now) is True

    slow = heartbeat.build_policy(
        revision=1, node_period_seconds=200, task_period_seconds=100, missing_times=3
    )
    assert slow["node_timeout_seconds"] == 600
    assert heartbeat.is_expired(slow, now - timedelta(seconds=300), now) is False
    # 无快照 / 从未心跳都不判过期（判不了，不是判活）
    assert heartbeat.is_expired(None, now - timedelta(seconds=3600), now) is False
    assert heartbeat.is_expired(_POLICY, None, now) is False


# --------------------------------------------------------------------------- #
# ② heartbeat_task >= heartbeat_node 被拒
# --------------------------------------------------------------------------- #
def test_settings_cross_check_rejects_task_not_below_node(api_db: str) -> None:
    """设置接口拒绝 `heartbeat_task >= heartbeat_node`（契约 §9.16 交叉校验）。"""

    async def body(db: Database):
        for values in (
            {"heartbeat_node": 60, "heartbeat_task": 60},
            {"heartbeat_task": 90},
        ):
            with pytest.raises(ApiError) as excinfo:
                await setting_service.update(db, user=_ACTOR, values=values, ip=None)
            assert excinfo.value.err == "common.bad_param"
        # 被拒之后设置没有被写坏：快照构建器仍能产出合法快照
        return await heartbeat.snapshot_from_settings(db)

    snapshot = _scenario(body)
    _assert_policy(snapshot, _POLICY)


def test_snapshot_builder_rejects_inconsistent_settings(api_db: str) -> None:
    """即使 PG 里的值被直接改坏（绕过设置接口），快照构建器也必须拒绝而不是猜默认值。"""

    async def body(db: Database):
        # 绕过接口把「任务周期 = 节点周期」写进 PG：正是受控修正前的坏状态
        await db.execute(
            "UPDATE dfc_setting SET value = '30' WHERE key = 'heartbeat_node'"
        )
        with pytest.raises(ApiError) as excinfo:
            await heartbeat.snapshot_from_settings(db)
        assert excinfo.value.err == "setting.config_not_ready"

        # 非数字、越界同样拒绝
        await db.execute("UPDATE dfc_setting SET value = '30' WHERE key = 'heartbeat_node'")
        await db.execute("UPDATE dfc_setting SET value = 'abc' WHERE key = 'heartbeat_task'")
        with pytest.raises(ApiError) as excinfo:
            await heartbeat.snapshot_from_settings(db)
        assert excinfo.value.err == "setting.config_not_ready"

        await db.execute("UPDATE dfc_setting SET value = '0' WHERE key = 'heartbeat_task'")
        with pytest.raises(ApiError) as excinfo:
            await heartbeat.snapshot_from_settings(db)
        assert excinfo.value.err == "setting.config_not_ready"

        # 恢复成合法值后能读到，且 revision 取三个心跳键的最大值
        await db.execute(
            "UPDATE dfc_setting SET value = '90', revision = 4 WHERE key = 'heartbeat_node'"
        )
        await db.execute(
            "UPDATE dfc_setting SET value = '45', revision = 2 WHERE key = 'heartbeat_task'"
        )
        await db.execute("UPDATE dfc_setting SET value = '2', revision = 7 WHERE key = 'missing_times'")
        return await heartbeat.snapshot_from_settings(db)

    snapshot = _scenario(body)
    _assert_policy(
        snapshot,
        {
            "revision": 7,
            "node_period_seconds": 90,
            "task_period_seconds": 45,
            "missing_times": 2,
            "node_timeout_seconds": 180,
            "task_timeout_seconds": 90,
        },
    )


# --------------------------------------------------------------------------- #
# ③ 无快照不能上线、不能授租
# --------------------------------------------------------------------------- #
def test_first_good_report_establishes_online_period_snapshot(api_db: str) -> None:
    """`pending → online` 的同一条 UPDATE 里原子写入快照（架构 `:3696`）。"""

    async def body(db: Database):
        await _seed_node(db, "hb-online", status="pending", policy=None)
        identity_row = await _seed_identity(db, "hb-online", "node-hb-online")
        status, receipt = await _report_in(db, "hb-online", identity_row, _report(seq=1))
        assert status == 202, receipt
        return await _node_row(db, "hb-online")

    row = _scenario(body)
    assert row["status"] == "online"
    # §9.13.0（定稿 83）：「普通 reports 永不推进 heartbeat_at 或续租」——报告只建
    # 快照与采样，心跳列的唯一写入方是独立心跳通道。
    assert row["heartbeat_at"] is None
    _assert_policy(row["heartbeat_policy"], _POLICY)


def test_node_without_snapshot_cannot_go_online(api_db: str) -> None:
    """心跳设置不可用时拒绝上线，且节点不残留半截状态（409 `setting.config_not_ready`）。"""

    async def body(db: Database):
        await _seed_node(db, "hb-noconfig", status="pending", policy=None)
        identity_row = await _seed_identity(db, "hb-noconfig", "node-hb-noconfig")
        await db.execute(
            "DELETE FROM dfc_setting WHERE key IN"
            " ('heartbeat_node', 'heartbeat_task', 'missing_times')"
        )
        with pytest.raises(ApiError) as excinfo:
            await _report_in(db, "hb-noconfig", identity_row, _report(seq=1))
        assert excinfo.value.err == "setting.config_not_ready"
        return await _node_row(db, "hb-noconfig")

    row = _scenario(body)
    assert row["status"] == "pending", "配置不可用时不得把节点拉成 online"
    assert row["heartbeat_at"] is None, "拒绝上线时不得留下心跳时间"
    assert row["heartbeat_policy"] is None, "拒绝上线时不得写半截快照"


def test_lease_rejects_node_without_snapshot(api_db: str) -> None:
    """无快照的 online 节点不可授租：返回空列表、step 保持 pending、不扣 running。"""

    async def body(db: Database):
        await _seed_node(db, "hb-lease-none", status="online", policy=None)
        await _execution(db, "exec-lease-none", flow_id="flow-lease-none")
        await _steps(db, "exec-lease-none", ["s1"])
        pointers = await dispatch.lease_pending_steps(db, node_id="hb-lease-none", limit=1, ports=PORTS)
        step = await _step_policy(db, "exec-lease-none", "s1")
        node = await db.fetch_one("SELECT running FROM dfc_node WHERE id = 'hb-lease-none'")
        return pointers, step, node

    pointers, step, node = _scenario(body)
    assert pointers == [], "无快照不能授租（架构 `:3696`）"
    assert step["status"] == "pending"
    assert step["heartbeat_policy"] is None, "未授租的 step 不得有租约快照"
    assert int(node["running"]) == 0


def test_lease_freezes_step_snapshot(api_db: str) -> None:
    """授租时把当时的设置冻结进 `dfc_exec_step.heartbeat_policy`，之后设置改动不追溯。"""

    async def body(db: Database):
        await _seed_node(db, "hb-lease-ok", status="online", policy=_POLICY)
        await _execution(db, "exec-lease-ok", flow_id="flow-lease-ok")
        await _steps(db, "exec-lease-ok", ["s1", "s2"])

        first = await dispatch.lease_pending_steps(db, node_id="hb-lease-ok", limit=1, ports=PORTS)
        assert len(first) == 1
        first_policy = await _step_policy(db, "exec-lease-ok", "s1")

        # 改成更宽的心跳配置：只对**新租约**生效
        await setting_service.update(
            db,
            user=_ACTOR,
            values={"heartbeat_node": 120, "heartbeat_task": 60, "missing_times": 4},
            ip=None,
        )
        second = await dispatch.lease_pending_steps(db, node_id="hb-lease-ok", limit=1, ports=PORTS)
        assert len(second) == 1
        second_policy = await _step_policy(db, "exec-lease-ok", "s2")
        frozen = await _step_policy(db, "exec-lease-ok", "s1")
        return first_policy, second_policy, frozen

    first_policy, second_policy, frozen = _scenario(body)
    _assert_policy(first_policy["heartbeat_policy"], _POLICY)
    _assert_policy(
        second_policy["heartbeat_policy"],
        {
            "revision": 1,
            "node_period_seconds": 120,
            "task_period_seconds": 60,
            "missing_times": 4,
            "node_timeout_seconds": 480,
            "task_timeout_seconds": 240,
        },
    )
    # 已授出的租约沿用原值（:1054-1063「不能追溯缩短」）
    _assert_policy(frozen["heartbeat_policy"], _POLICY)


# --------------------------------------------------------------------------- #
# ④ 设置改动后已在线的节点快照不变，新上线节点用新值
# --------------------------------------------------------------------------- #
def test_online_snapshot_frozen_across_setting_change(api_db: str) -> None:
    """已在线的节点续心跳不替换快照；设置更新只用于新建立的在线周期。"""

    async def body(db: Database):
        await _seed_node(db, "hb-frozen", status="pending", policy=None)
        frozen_identity = await _seed_identity(db, "hb-frozen", "node-hb-frozen")
        await _report_in(db, "hb-frozen", frozen_identity, _report(seq=1))
        before = await _policy_of_node(db, "hb-frozen")

        await setting_service.update(
            db,
            user=_ACTOR,
            values={"heartbeat_node": 120, "heartbeat_task": 60, "missing_times": 4},
            ip=None,
        )
        # 已在线的节点继续心跳：快照僵持原值
        await _report_in(db, "hb-frozen", frozen_identity, _report(seq=2))
        after = await _policy_of_node(db, "hb-frozen")

        # 新上线的节点用新值
        await _seed_node(db, "hb-newcomer", status="pending", policy=None)
        new_identity = await _seed_identity(db, "hb-newcomer", "node-hb-newcomer")
        await _report_in(db, "hb-newcomer", new_identity, _report(seq=1))
        newcomer = await _policy_of_node(db, "hb-newcomer")
        return before, after, newcomer

    before, after, newcomer = _scenario(body)
    _assert_policy(before, _POLICY)
    _assert_policy(after, _POLICY)
    _assert_policy(
        newcomer,
        {
            "revision": 1,
            "node_period_seconds": 120,
            "task_period_seconds": 60,
            "missing_times": 4,
            "node_timeout_seconds": 480,
            "task_timeout_seconds": 240,
        },
    )


# --------------------------------------------------------------------------- #
# ⑤ 失联判定用 policy 而不是全局常量
# --------------------------------------------------------------------------- #
def test_sweep_uses_per_node_policy_timeout(api_db: str) -> None:
    """阈值取各自快照：宽策略 300 s 不判死、窄策略 60 s 已判死、无快照不判也不授权。"""

    async def body(db: Database):
        now = timeutil.utcnow()
        wide = heartbeat.build_policy(
            revision=1, node_period_seconds=100, task_period_seconds=50, missing_times=3
        )  # node_timeout_seconds = 300
        narrow = heartbeat.build_policy(
            revision=1, node_period_seconds=20, task_period_seconds=10, missing_times=3
        )  # node_timeout_seconds = 60
        # 200 s 心跳年龄：按 180 s 常量该判死，按宽策略 300 s 不该判死
        await _seed_node(
            db, "hb-wide", status="online", policy=wide, heartbeat_at=now - timedelta(seconds=200)
        )
        # 61 s 心跳年龄：按 180 s 常量不该判死，按窄策略 60 s 该判死
        await _seed_node(
            db, "hb-narrow", status="online", policy=narrow, heartbeat_at=now - timedelta(seconds=61)
        )
        # 无快照 + 心跳极旧：既不判活也不判死，单独计入 unjudged
        await _seed_node(
            db, "hb-unjudged", status="online", policy=None, heartbeat_at=now - timedelta(seconds=3600)
        )
        result = await coordinator.sweep(db)
        wide_status = (await _node_row(db, "hb-wide"))["status"]
        narrow_status = (await _node_row(db, "hb-narrow"))["status"]
        unjudged_status = (await _node_row(db, "hb-unjudged"))["status"]
        return result, wide_status, narrow_status, unjudged_status

    result, wide_status, narrow_status, unjudged_status = _scenario(body)
    assert result.marked_lost == ("hb-narrow",), "阈值必须取各自快照的 node_timeout_seconds"
    assert wide_status == "online", "200 s < 300 s，按宽策略不该判失联"
    assert narrow_status == "lost", "61 s >= 60 s，按窄策略该判失联"
    assert unjudged_status == "online", "无快照不可判失联"
    assert result.unjudged == ("hb-unjudged",), "无快照节点要单独暴露，不能被平均数埋掉"
    assert result.as_event()["unjudged"] == ["hb-unjudged"]


def test_sweep_leaves_node_without_snapshot_alone(api_db: str) -> None:
    """无快照的在线节点：sweep 不动它，也不把它算成「已判过」。"""

    async def body(db: Database):
        now = timeutil.utcnow()
        await _seed_node(
            db, "hb-nopolicy", status="online", policy=None, heartbeat_at=now - timedelta(hours=5)
        )
        await _seed_node(
            db, "hb-policy", status="online", policy=_POLICY, heartbeat_at=now - timedelta(seconds=5)
        )
        return await coordinator.sweep(db)

    result = _scenario(body)
    assert result.marked_lost == ()
    assert result.updated == 0
    assert result.nodes == 2
    assert result.unjudged == ("hb-nopolicy",)


# --------------------------------------------------------------------------- #
# ⑥ 迁移 0030：给现存节点回填快照（等价「受控重新建立在线周期」）
# --------------------------------------------------------------------------- #
def _create_database() -> str:
    name = f"dfc_test_hb_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(support.server_dsn(), autocommit=True) as conn:
        conn.execute(f'CREATE DATABASE "{name}"')
    base = support.test_dsn().rsplit("/", 1)[0]
    return f"{base}/{name}"


def _drop_database(dsn: str) -> None:
    name = dsn.rsplit("/", 1)[-1]
    with psycopg.connect(support.server_dsn(), autocommit=True) as conn:
        conn.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
def test_identity_helpers_accept_plain_snapshot() -> None:
    """`node_timeout_seconds/task_timeout_seconds` 只读六键，不做隐式补默认值。"""
    assert heartbeat.node_timeout_seconds(_POLICY) == 180
    assert heartbeat.task_timeout_seconds(_POLICY) == 90
    assert heartbeat.normalize_policy(None) is None
    assert heartbeat.normalize_policy(_POLICY) == _POLICY
    with pytest.raises(heartbeat.HeartbeatPolicyError):
        heartbeat.normalize_policy({"revision": 0})
