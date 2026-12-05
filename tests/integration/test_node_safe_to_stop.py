"""B7 续：drain 的 `safe_to_stop` 改成查得到的事实（契约 §9.13.1）。

契约要求 `safe_to_stop` 只有在「全部排空**且**本机已持久停用受管自动拉起」后才为 true。
改前实现没有「已持久停用」的事实源，于是**恒**追加 `auto_start_not_persisted_disabled`，
`safe_to_stop` 永远 false —— 诚实的占位，但不是判定。

现在的判据（`dfc/services/node/operations.py::_auto_start_disabled`）：取该节点**最近一次**
`state='succeeded'` 的生命周期操作（`install`/`stop`/`uninstall`），

- 没有这类终态操作 → 列出来（无事实可证）；
- 最近一次是 `install` → 列出来（安装只写服务定义、不注册不启动，之后可能被人工启用）；
- 最近一次是 `stop`/`uninstall`，但其 `disable_auto_start` 步骤末条事件不是 `succeeded`
  （失败、或压根没报过这一步）→ 列出来，并写清是哪一种；
- 最近一次是 `stop`/`uninstall` 且该步骤成功 → **不列**，其余六类阻塞清空时
  `safe_to_stop` 才是 true。

「其后没有成功的 install」由「取最近一条」自动覆盖：stop 之后再 install，最近一条就变成
install，判据回到 fail closed。install 本身**不** enable 自动拉起（`dfc/cli/servicectl.py:1595`
打印「下一步需人工确认后执行：注册并启动服务」），所以人工 `systemctl enable --now` 是平台外
动作，只能 fail closed。

本文件既直调 `_collect_blocked_reasons` 核对每个分支的 code/detail，也用真实 HTTP 跑一次
drain，确认 `safe_to_stop` / `blocked_reasons` 真的随事实变化。
"""

from __future__ import annotations

import json
import uuid
import zlib
from datetime import timedelta
from typing import Any

import support

from dfc.common import timeutil
from dfc.services.node import operations
from dfc.store.pg import Database
from dfc.web.handlers import node as node_handlers
from dfc.web.handlers.ext import node_operations as node_operations_handlers
from dfc.web.handlers.ext import node_ops as node_ops_handlers

DOMAIN_ROUTES = (
    list(node_handlers.ROUTES)
    + list(node_ops_handlers.ROUTES)
    + list(node_operations_handlers.ROUTES)
)

REGISTERED_DIR = "/opt/dfc/nats"
NATS_ARTIFACT_VERSION = "2.12.14"
ARTIFACT_SHA256 = "a" * 64
POLICY_SHA256 = "b" * 64

AUTO_START_CODE = "auto_start_not_persisted_disabled"


# --------------------------------------------------------------------------- #
# 路由 / 运行器
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _handler in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in DOMAIN_ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _install_policy(monkeypatch) -> None:
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_LINUX", json.dumps(["/opt/dfc"]))
    monkeypatch.setenv("DFC_NODE_INSTALL_ROOTS_WINDOWS", json.dumps(["C:\\DFC"]))
    monkeypatch.setenv("DFC_NODE_PROTECTED_PATHS", "{}")


# --------------------------------------------------------------------------- #
# 种数据
# --------------------------------------------------------------------------- #
async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-s2s-w", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    db = Database(dsn, name="dfc-test-s2s-r", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_one(sql, params)
    finally:
        await db.close()


async def _seed_node(dsn: str, node_id: str, *, running: int = 0) -> str:
    """直插一台在线、无预留、无物料/租约的节点（0060 约束 B 要求目录 + 两列密文占位）。"""
    await _execute(
        dsn,
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, version,"
        " registered_at, os, arch, install_dir,"
        " os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, 'online', 1, %s, '1.0.0', %s, 'linux', 'amd64', %s,"
        " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
        " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')",
        (
            node_id,
            f"节点 {node_id}",
            _seeded_ip(node_id),
            running,
            timeutil.now(),
            REGISTERED_DIR,
        ),
    )
    return node_id


def _seeded_ip(node_id: str) -> str:
    """由 node_id 稳定派生 IP（`uq_node_ip` 要求同库内唯一；`hash()` 带进程盐不可用）。"""
    digest = zlib.crc32(node_id.encode("utf-8"))
    return f"10.238.{(digest >> 8) % 20}.{digest % 250 + 1}"


async def _super_user_id(dsn: str) -> str:
    row = await _fetch_one(dsn, "SELECT id FROM dfc_user WHERE role = 'super' LIMIT 1")
    assert row is not None, "引导超管未创建"
    return str(row["id"])


async def _seed_operation(
    dsn: str,
    node_id: str,
    operation_id: str,
    *,
    kind: str,
    created_at: Any = None,
    state: str = "succeeded",
) -> str:
    """直插一条已结生命周期操作（只有 install 需要目录/制品/策略摘要三列）。"""
    created = created_at or timeutil.utcnow()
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
            REGISTERED_DIR if os_op else None,
            NATS_ARTIFACT_VERSION if os_op else None,
            ARTIFACT_SHA256 if os_op else None,
            POLICY_SHA256 if os_op else None,
        ),
    )
    return operation_id


async def _seed_step_event(
    dsn: str,
    operation_id: str,
    *,
    event_id: str,
    step_name: str = "disable_auto_start",
    result: str = "succeeded",
    event_seq: int = 1,
    at: Any = None,
) -> None:
    """直插一条步骤事件（`result` 闭集：waiting/running/succeeded/failed/unknown）。"""
    moment = at or timeutil.utcnow()
    await _execute(
        dsn,
        "INSERT INTO dfc_node_operation_event"
        " (operation_id, id, step_name, result, occurred_at, received_at,"
        " recorded_by, component, action, started_at, finished_at, event_seq)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, 'report', 'disable_auto_start', %s, %s, %s)",
        (
            operation_id,
            event_id,
            step_name,
            result,
            moment,
            moment,
            await _super_user_id(dsn),
            moment,
            moment,
            event_seq,
        ),
    )


async def _blocked_reasons(dsn: str, node_id: str) -> list[dict[str, str]]:
    """直调产品函数，拿到 drain 会用的同一份阻塞清单。"""
    db = Database(dsn, name="dfc-test-s2s-b", min_size=1, max_size=2)
    await db.open()
    try:
        row = await db.fetch_one("SELECT * FROM dfc_node WHERE id = %s", (node_id,))
        assert row is not None, f"节点 {node_id} 不存在"
        return await operations._collect_blocked_reasons(db, row, node_id)
    finally:
        await db.close()


def _codes(reasons: list[dict[str, str]]) -> list[str]:
    return [item["code"] for item in reasons]


def _detail(reasons: list[dict[str, str]], code: str) -> str:
    for item in reasons:
        if item["code"] == code:
            return item["detail"]
    raise AssertionError(f"{code} 不在阻塞清单里：{reasons}")


# --------------------------------------------------------------------------- #
# 用例：直调判定
# --------------------------------------------------------------------------- #
def _call_without_api(api_db: str, scenario) -> None:
    """只要库、不要 HTTP 的用例（`api_db` 负责建库、迁移、引导超管）。"""

    async def _main() -> None:
        await scenario(api_db)

    support.run(_main)


def test_no_terminal_lifecycle_operation_is_listed(api_db):
    """① 没有任何终态生命周期操作 → 列出来，detail 说清「无事实可查」。"""

    async def scenario(dsn):
        await _seed_node(dsn, "node-s2s-none")
        reasons = await _blocked_reasons(dsn, "node-s2s-none")
        assert AUTO_START_CODE in _codes(reasons), reasons
        assert "还没有成功的安装/停机/卸载操作" in _detail(reasons, AUTO_START_CODE)

    _call_without_api(api_db, scenario)


def test_latest_successful_install_is_listed(api_db):
    """② 最近一次终态操作是 install → 仍列出（之后可能被人工启用）。"""

    async def scenario(dsn):
        await _seed_node(dsn, "node-s2s-install")
        await _seed_operation(dsn, "node-s2s-install", "op-s2s-install", kind="install")
        reasons = await _blocked_reasons(dsn, "node-s2s-install")
        assert AUTO_START_CODE in _codes(reasons), reasons
        detail = _detail(reasons, AUTO_START_CODE)
        assert "最近一次成功的生命周期操作是安装" in detail, detail
        assert "op-s2s-install" in detail, detail

    _call_without_api(api_db, scenario)


def test_stop_with_auto_start_disabled_unblocks(api_db):
    """③ stop 成功且 `disable_auto_start` 成功、其余无阻塞 → 清单为空（safe_to_stop=true）。"""

    async def scenario(dsn):
        await _seed_node(dsn, "node-s2s-stop")
        await _seed_operation(dsn, "node-s2s-stop", "op-s2s-stop", kind="stop")
        await _seed_step_event(dsn, "op-s2s-stop", event_id="ev-s2s-stop-1")
        reasons = await _blocked_reasons(dsn, "node-s2s-stop")
        assert reasons == [], reasons

    _call_without_api(api_db, scenario)


def test_stop_with_failed_disable_step_stays_blocked(api_db):
    """④ 步骤失败 → 仍列出，detail 指名失败的那一步。"""

    async def scenario(dsn):
        await _seed_node(dsn, "node-s2s-failed")
        await _seed_operation(dsn, "node-s2s-failed", "op-s2s-failed", kind="stop")
        await _seed_step_event(
            dsn, "op-s2s-failed", event_id="ev-s2s-failed-1", result="failed"
        )
        reasons = await _blocked_reasons(dsn, "node-s2s-failed")
        assert AUTO_START_CODE in _codes(reasons), reasons
        detail = _detail(reasons, AUTO_START_CODE)
        assert "不是 succeeded" in detail, detail
        assert "failed" in detail, detail

    _call_without_api(api_db, scenario)


def test_stop_without_step_events_stays_blocked(api_db):
    """④ 变体：stop 成功但压根没报过 `disable_auto_start` 这一步 → 仍列出。"""

    async def scenario(dsn):
        await _seed_node(dsn, "node-s2s-missing")
        await _seed_operation(dsn, "node-s2s-missing", "op-s2s-missing", kind="stop")
        await _seed_step_event(
            dsn,
            "op-s2s-missing",
            event_id="ev-s2s-missing-1",
            step_name="worker_stop_nats",
        )
        reasons = await _blocked_reasons(dsn, "node-s2s-missing")
        assert AUTO_START_CODE in _codes(reasons), reasons
        assert "没有留下「停用受管自动拉起」步骤的事件" in _detail(reasons, AUTO_START_CODE)

    _call_without_api(api_db, scenario)


def test_uninstall_with_auto_start_disabled_unblocks(api_db):
    """⑤ uninstall 同理：步骤成功 → 不列。"""

    async def scenario(dsn):
        await _seed_node(dsn, "node-s2s-uninst")
        await _seed_operation(dsn, "node-s2s-uninst", "op-s2s-uninst", kind="uninstall")
        await _seed_step_event(dsn, "op-s2s-uninst", event_id="ev-s2s-uninst-1")
        reasons = await _blocked_reasons(dsn, "node-s2s-uninst")
        assert reasons == [], reasons

    _call_without_api(api_db, scenario)


def test_install_after_stop_blocks_again(api_db):
    """卡面「其后没有成功的 install」：stop 之后再 install → 最近一条是 install，仍列出。"""

    async def scenario(dsn):
        await _seed_node(dsn, "node-s2s-again")
        earlier = timeutil.utcnow() - timedelta(hours=2)
        later = timeutil.utcnow() - timedelta(hours=1)
        await _seed_operation(
            dsn, "node-s2s-again", "op-s2s-stop-earlier", kind="stop", created_at=earlier
        )
        await _seed_step_event(
            dsn, "op-s2s-stop-earlier", event_id="ev-s2s-earlier-1", at=earlier
        )
        await _seed_operation(
            dsn, "node-s2s-again", "op-s2s-install-later", kind="install", created_at=later
        )
        reasons = await _blocked_reasons(dsn, "node-s2s-again")
        assert AUTO_START_CODE in _codes(reasons), reasons
        detail = _detail(reasons, AUTO_START_CODE)
        assert "op-s2s-install-later" in detail, detail

    _call_without_api(api_db, scenario)


def test_other_blockers_still_win(api_db):
    """⑥ 步骤已成功但节点仍报有运行中任务 → 只有 `running_tasks`，自动拉起项不列。"""

    async def scenario(dsn):
        await _seed_node(dsn, "node-s2s-running", running=3)
        await _seed_operation(dsn, "node-s2s-running", "op-s2s-running", kind="stop")
        await _seed_step_event(dsn, "op-s2s-running", event_id="ev-s2s-running-1")
        reasons = await _blocked_reasons(dsn, "node-s2s-running")
        codes = _codes(reasons)
        assert codes == ["running_tasks"], reasons
        assert "3 个运行中任务" in _detail(reasons, "running_tasks")

    _call_without_api(api_db, scenario)


# --------------------------------------------------------------------------- #
# 用例：真实 HTTP（drain 回执里的 safe_to_stop / blocked_reasons）
# --------------------------------------------------------------------------- #
def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)
    _install_policy(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


async def _drain(api, token: str, node_id: str, *, expected: int = 1):
    return await api.post(
        f"/nodes/{node_id}/operations",
        token=token,
        body={
            "operation_id": str(uuid.uuid4()),
            "kind": "drain",
            "components": ["worker", "nats"],
            "expected_control_revision": expected,
        },
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )


def test_drain_reports_safe_to_stop_true_when_facts_prove_it(api_db, monkeypatch):
    """端到端：stop 成功 + 该步骤成功 → drain 回执 `safe_to_stop=true`、`blocked_reasons=[]`。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-s2s-drain-ok")
        await _seed_operation(dsn, "node-s2s-drain-ok", "op-s2s-drain-stop", kind="stop")
        await _seed_step_event(dsn, "op-s2s-drain-stop", event_id="ev-s2s-drain-1")

        resp = await _drain(api, token, "node-s2s-drain-ok")
        assert resp.status == 202, resp.raw
        data = resp.data
        assert data["safe_to_stop"] is True, data
        assert data["blocked_reasons"] == [], data

        row = await _fetch_one(
            dsn,
            "SELECT safe_to_stop, blocked_reasons FROM dfc_node_operation WHERE id = %s",
            (data["operation_id"],),
        )
        assert row is not None
        assert row["safe_to_stop"] is True, row
        assert row["blocked_reasons"] == [], row

    _run(api_db, monkeypatch, scenario)


def test_drain_reports_false_and_the_reason_without_evidence(api_db, monkeypatch):
    """端到端：没有任何终态操作 → `safe_to_stop=false`，原因里点名自动拉起项。"""

    async def scenario(api, dsn):
        token = await api.ready_token()
        await _seed_node(dsn, "node-s2s-drain-bare")

        resp = await _drain(api, token, "node-s2s-drain-bare")
        assert resp.status == 202, resp.raw
        data = resp.data
        assert data["safe_to_stop"] is False, data
        codes = [item["code"] for item in data["blocked_reasons"]]
        assert AUTO_START_CODE in codes, data

    _run(api_db, monkeypatch, scenario)
