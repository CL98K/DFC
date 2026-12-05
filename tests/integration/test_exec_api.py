"""B6：执行面端到端（真实 PG + 真实 HTTP）。

覆盖契约 §8.5 路由、§9.5 执行逐接口、§4 分页与 summary、§5 幂等、§6.2 状态机冲突、
§9.6.5 数据级归属：列表分页与 summary（不受过滤影响）、详情无副作用、停止意图持久化
（重复受理仍 200）、retry 需幂等键并产生新 execution + parent_id、补数能力未声明 409、
重算安全判据、块清单分页/块内容（摘要账本 + 库内载荷副本，缺内容 chunk_expired）、
日志默认页大小 20、bus/layout 只读且不自造观测数字。

说明：`dfc/web/routes.py` 不在本域写域内，尚未挂载本域路由；这里在测试内把本域
`ROUTES` 插到 `/api/v1/.*` 兜底之前（幂等），保证真实 HTTP 打到真实 handler。
"""

from __future__ import annotations

from datetime import datetime

import hashlib
import json
import pickle
import uuid
from typing import Any

import support

from dfc.common import timeutil
from dfc.common.rowschema import RowSchema
from dfc.runtime.connectors.base import (
    ENCODING_VERSION,
    LEGACY_ENCODING_VERSION,
    payload_blob,
)
from dfc.store.pg import Database
from dfc.web.handlers import exec as exec_handlers
from dfc.web.handlers.ext import exec_ops as exec_ops_handlers
from dfc.web.handlers.ext import exec_view as exec_view_handlers

DOMAIN_ROUTES = (
    list(exec_handlers.ROUTES)
    + list(exec_ops_handlers.ROUTES)
    + list(exec_view_handlers.ROUTES)
)

#: 块内容端点用的冻结行 schema（§6.3.3 的 S）。源块从 `read_spec.row_schema` 取，
#: 变换块从 `dfc_transform_chunk.row_schema` 取；列序与类型由它定，不由样本定。
CHUNK_SCHEMA = RowSchema.from_fields(
    [
        {
            "field_id": "code",
            "name": "code",
            "nullable": True,
            "missing": False,
            "type": {"kind": "string", "max_length": None},
        },
        {
            "field_id": "amount",
            "name": "amount",
            "nullable": True,
            "missing": False,
            "type": {"kind": "int64"},
        },
    ]
)

#: `GET /executions` 每项字段（契约 §9.5：13 键）
LIST_KEYS = {
    "id",
    "flow",
    "release",
    "run_id",
    "status",
    "trigger",
    "trigger_label",
    "started_at",
    "elapsed_ms",
    "blocks_done",
    "blocks_total",
    "rows_total",
    "steps_done",
    "steps_total",
}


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

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


# --------------------------------------------------------------------------- #
# 种数据（执行面没有「创建执行」HTTP 接口，种子直接进库）
# --------------------------------------------------------------------------- #
async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-exec-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-exec-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _seed_execution(
    dsn: str,
    execution_id: str,
    *,
    owner: str = "alice",
    status: str = "running",
    flow_id: str = "flow_a",
    release: str = "r1",
    trigger_kind: str = "manual",
    recovery_state: str = "ready",
    started_at: datetime | None = None,
    steps_done: int = 1,
    steps_total: int = 2,
    blocks_done: int = 10,
    blocks_total: int = 20,
    rows_total: int = 100,
    workspace_id: str = support.TEST_WORKSPACE_ID,
) -> str:
    await _execute(
        dsn,
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind, trace_id,"
        " started_at, blocks_total, blocks_done, rows_total, steps_done, steps_total, created_by,"
        " flow_owner, recovery_state, workspace_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            flow_id,
            release,
            f"run_{execution_id}",
            status,
            trigger_kind,
            "t" * 32,
            started_at or timeutil.utcnow(),
            blocks_total,
            blocks_done,
            rows_total,
            steps_done,
            steps_total,
            owner,
            owner,
            recovery_state,
            workspace_id,
        ),
    )
    return execution_id


async def _seed_workspace(dsn: str, workspace_id: str) -> None:
    """建一个业务空间（幂等），用于验证「其他冻结空间的执行不可见」。"""
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at,"
        " member_revision, direction, module_type)"
        " VALUES (%s, %s, 'active', 1, 'system', now(), 1, 'datasource', 'business')"
        " ON CONFLICT (id) DO NOTHING",
        (workspace_id, f"测试空间 {workspace_id}"),
    )


async def _seed_step(
    dsn: str,
    execution_id: str,
    step_id: str,
    *,
    name: str | None = None,
    status: str = "succeeded",
    blocks_in: int = 5,
    blocks_out: int = 5,
    rows: int = 100,
    cost_ms: int = 32,
    attempt: int = 1,
    epoch: int = 1,
    fail_reason: str | None = None,
) -> str:
    await _execute(
        dsn,
        "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, blocks_in, blocks_out,"
        " rows, lag, worker, started_at, finished_at, cost_ms, attempt, epoch, fail_reason)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            step_id,
            name or f"节点 {step_id}",
            status,
            blocks_in,
            blocks_out,
            rows,
            0,
            "node-01",
            timeutil.utcnow(),
            timeutil.utcnow(),
            cost_ms,
            attempt,
            epoch,
            fail_reason,
        ),
    )
    return step_id


async def _seed_chunk(
    dsn: str,
    execution_id: str,
    step_id: str,
    chunk_id: str,
    *,
    attempt: int = 1,
    epoch: int = 1,
    chunk_no: int = 1,
    rows: int = 3,
    size_bytes: int = 128,
    status: str = "committed",
    kind: str = "DATA",
    close_reason: str = "rows",
    edge_id: str = "__source__",
    partition_id: str = "__single__",
    output_index: int = 0,
) -> str:
    await _execute(
        dsn,
        "INSERT INTO dfc_exec_chunk (execution_id, step_id, partition_id, chunk_id, edge_id,"
        " output_index, parent_chunk_ids, payload_sha256, revision, trace_id, chunk_no, kind,"
        " attempt, epoch, rows, bytes, status, close_reason, cost_ms, worker, created_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            step_id,
            partition_id,
            chunk_id,
            edge_id,
            output_index,
            json.dumps([]),
            "a" * 64,
            1,
            "t" * 32,
            chunk_no,
            kind,
            attempt,
            epoch,
            rows,
            size_bytes,
            status,
            close_reason,
            7,
            "node-01",
            timeutil.utcnow(),
        ),
    )
    return chunk_id


async def _seed_transform_payload(
    dsn: str,
    execution_id: str,
    step_id: str,
    chunk_id: str,
    rows: list[dict[str, Any]],
    *,
    attempt: int = 1,
    epoch: int = 1,
    output_index: int = 0,
    encoding_version: str | None = ENCODING_VERSION,
    row_schema: RowSchema | None = CHUNK_SCHEMA,
) -> None:
    """写入库内载荷副本（`dfc_transform_chunk.payload`，`dfc-msgpack-rows-v1` 信封）。

    `encoding_version` 默认记当前编码器版本；传 `None` 可造「账本没记版本」的历史行，
    读取侧对这类行按隔离处理（409 `execution.chunk_encoding_unsupported`）。

    `row_schema` 是封块时冻的行 schema（§6.3.3 的 S），写入 `dfc_transform_chunk.row_schema`。
    传 `None` 可造「账本没记 schema」的历史行：此时字节仍按 `CHUNK_SCHEMA` 编码（历史上
    字节就是这么来的），但账本里没有 schema，读取侧必须按缺 schema 隔离，不许按样本补。
    """
    rows = list(rows)
    payload = payload_blob(rows, row_schema if row_schema is not None else CHUNK_SCHEMA)
    await _execute(
        dsn,
        "INSERT INTO dfc_transform_chunk (execution_id, step_id, partition_id, output_index,"
        " attempt, epoch, parent_chunk_ids, output_kind, output_chunk_id, payload_sha256,"
        " payload_bytes, row_count, payload, state, created_at, encoding_version, row_schema)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            step_id,
            "__single__",
            output_index,
            attempt,
            epoch,
            json.dumps([]),
            "DATA",
            chunk_id,
            "a" * 64,
            len(payload),
            len(rows),
            payload,
            "PUBLISHED",
            timeutil.now(),
            encoding_version,
            None if row_schema is None else json.dumps(row_schema.document),
        ),
    )


async def _seed_source_plan(
    dsn: str,
    execution_id: str,
    step_id: str,
    *,
    plan_id: str = "plan_ck",
    encoding_version: str = ENCODING_VERSION,
    row_schema: RowSchema | None = CHUNK_SCHEMA,
) -> str:
    """冻结计划（`dfc_source_plan`）：块编码版本记在这里（架构 §1234）。

    `read_spec.row_schema` 是源块的冻结行 schema（§6.3.3）：块内容端点靠它校验列序与
    类型，不靠样本。传 `None` 可造「计划没冻 schema」的行，读取侧按隔离处理。
    """
    read_spec: dict[str, Any] = {"schema": "public", "table": "t"}
    if row_schema is not None:
        read_spec["row_schema"] = row_schema.document
    await _execute(
        dsn,
        "INSERT INTO dfc_source_plan (execution_id, step_id, plan_id, source_identity, read_spec,"
        " source_version, manifest, format_version, encoding_version, plan_hash, created_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            step_id,
            plan_id,
            json.dumps({"ds_type": "postgresql"}),
            json.dumps(read_spec),
            json.dumps({"driver": "postgresql"}),
            None,
            "1",
            encoding_version,
            "a" * 64,
            timeutil.now(),
        ),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_source_partition (plan_id, partition_id, anchor_spec, owner_instance_id,"
        " lease_until, generation, epoch, updated_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
        (
            plan_id,
            "__single__",
            json.dumps({"rows": 0}),
            "node-01",
            timeutil.now(),
            1,
            1,
            timeutil.now(),
        ),
    )
    return plan_id


async def _seed_source_chunk(
    dsn: str,
    plan_id: str,
    chunk_id: str,
    payload: bytes,
    *,
    ordinal: int,
    row_count: int,
    encoding_version: str = ENCODING_VERSION,
) -> str:
    """源块（`dfc_source_chunk`）：字节 + 该块自己的编码版本（版本随块走，不靠猜）。"""
    await _execute(
        dsn,
        "INSERT INTO dfc_source_chunk (plan_id, partition_id, kind, seq_id, ordinal, chunk_id,"
        " record_range, source_version, encoding_version, payload_sha256, payload_bytes, row_count,"
        " payload, state, prepared_epoch, prepared_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            plan_id,
            "__single__",
            "DATA",
            ordinal,
            ordinal,
            chunk_id,
            json.dumps({"first": [0], "last": [row_count - 1], "rows": row_count}),
            json.dumps({"driver": "postgresql"}),
            encoding_version,
            hashlib.sha256(payload).hexdigest(),
            len(payload),
            row_count,
            payload,
            "PUBLISHED",
            1,
            timeutil.now(),
        ),
    )
    return chunk_id


async def _seed_logs(
    dsn: str,
    execution_id: str,
    count: int,
    *,
    step_id: str | None = "st_1",
    level: str = "INFO",
) -> None:
    for index in range(count):
        await _execute(
            dsn,
            "INSERT INTO dfc_exec_log (execution_id, step_id, ts, level, msg, trace_id, workspace_id)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s)",
            (
                execution_id,
                step_id,
                timeutil.utcnow(),
                "ERROR" if index == 0 and level == "MIXED" else level,
                f"第 {index} 条日志",
                "t" * 32,
                support.TEST_WORKSPACE_ID,
            ),
        )


def _key() -> str:
    return str(uuid.uuid4())


# --------------------------------------------------------------------------- #
# 1. 列表：分页 + summary（按本人可见全量统计）+ 数据级归属
# --------------------------------------------------------------------------- #
async def _scenario_list(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    created = await api.create_user(
        admin, "exec_list_alice", role="normal", password="Normal#2026aa"
    )
    assert created.status == 201, created.raw
    alice = await api.login_token("exec_list_alice", "Normal#2026aa")
    # A06（契约 §9.5 :543 / §9.9.1.1 :1581）：可见性看**执行冻结空间**的当前成员与
    # 动作，不看 flow_owner。alice 是 ws_test 的 active 成员，被授予 runtime_monitor.read。
    await _add_member(dsn, created.data["id"], {"runtime_monitor": ["read"]})
    await _seed_workspace(dsn, "ws_exec_other")

    await _seed_execution(dsn, "exe_list_run", owner="exec_list_alice", status="running")
    await _seed_execution(dsn, "exe_list_fail", owner="exec_list_alice", status="failed")
    await _seed_execution(dsn, "exe_list_ok", owner="exec_list_alice", status="succeeded")
    await _seed_execution(
        dsn, "exe_list_other", owner="someone_else", status="failed", workspace_id="ws_exec_other"
    )

    listing = await api.get("/executions", token=alice)
    assert listing.status == 200, listing.raw
    assert set(listing.data["items"][0]) == LIST_KEYS
    assert listing.data["total"] == 3, listing.data  # 其他冻结空间的执行不可见
    assert listing.data["page"] == 1 and listing.data["size"] == 10
    assert listing.data["summary"] == {"total": 3, "running": 1, "failed": 1, "stopped": 0}

    # 过滤只影响 items/total，summary 仍是「本人可见全量」
    filtered = await api.get("/executions?status=failed", token=alice)
    assert filtered.status == 200, filtered.raw
    assert filtered.data["total"] == 1
    assert filtered.data["items"][0]["id"] == "exe_list_fail"
    assert filtered.data["summary"] == {"total": 3, "running": 1, "failed": 1, "stopped": 0}

    # 分页
    paged = await api.get("/executions?page=2&size=2", token=alice)
    assert paged.status == 200, paged.raw
    assert paged.data["page"] == 2 and paged.data["size"] == 2
    assert paged.data["total"] == 3 and len(paged.data["items"]) == 1

    # 非法 status / 非法分页参数
    bad_status = await api.get("/executions?status=zzz", token=alice)
    assert bad_status.status == 400 and bad_status.err == "common.bad_param"
    bad_page = await api.get("/executions?page=0", token=alice)
    assert bad_page.status == 400 and bad_page.err == "common.bad_param"
    too_big = await api.get("/executions?size=1000", token=alice)
    assert too_big.status == 200 and too_big.data["size"] == 200

    # auditor 固定只授 audit 模块（§9.9.1「AUDITOR 无业务执行读取」），业务执行列表 403；
    # super 全局管理，全量可见。
    await api.create_user(admin, "exec_list_auditor", role="auditor", password="Auditor#2026aa")
    auditor = await api.login_token("exec_list_auditor", "Auditor#2026aa")
    auditor_list = await api.get("/executions", token=auditor)
    assert auditor_list.status == 403 and auditor_list.err == "auth.forbidden", auditor_list.raw
    assert (await api.get("/executions", token=admin)).data["total"] == 4


def test_execution_list(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_list)


# --------------------------------------------------------------------------- #
# 2. 详情：无副作用 + 形状 + 归属 404
# --------------------------------------------------------------------------- #
async def _scenario_detail(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    created = await api.create_user(
        admin, "exec_detail_alice", role="normal", password="Normal#2026aa"
    )
    assert created.status == 201, created.raw
    alice = await api.login_token("exec_detail_alice", "Normal#2026aa")
    await _add_member(dsn, created.data["id"], {"runtime_monitor": ["read"]})

    execution_id = await _seed_execution(dsn, "exe_detail", owner="exec_detail_alice")
    await _seed_step(dsn, execution_id, "st_1", status="running", blocks_in=4, blocks_out=2)
    await _seed_step(dsn, execution_id, "st_2", status="failed", fail_reason="连接超时")
    await _seed_chunk(dsn, execution_id, "st_1", "ck_1")
    await _seed_logs(dsn, execution_id, 2)

    before = await _fetch_all(dsn, "SELECT id, bus_placement, control_revision FROM dfc_execution")
    detail = await api.get(f"/executions/{execution_id}", token=alice)
    after = await _fetch_all(dsn, "SELECT id, bus_placement, control_revision FROM dfc_execution")

    assert detail.status == 200, detail.raw
    data = detail.data
    assert data["summary"]["status"] == "running"
    assert data["summary"]["flow"] == "flow_a" and data["summary"]["release"] == "r1"
    assert data["summary"]["blocks_done"] == 10 and data["summary"]["blocks_total"] == 20
    assert {step["id"] for step in data["steps"]} == {"st_1", "st_2"}
    failed_step = next(step for step in data["steps"] if step["id"] == "st_2")
    assert failed_step["fail_reason"] == "连接超时"
    ok_step = next(step for step in data["steps"] if step["id"] == "st_1")
    assert "fail_reason" not in ok_step or ok_step["fail_reason"] is None
    assert [chunk["chunk_id"] for chunk in data["chunks"]] == ["ck_1"]
    assert data["chunks"][0]["state"] in {"committed", "producing", "discarded"}
    assert len(data["logs"]) == 2
    assert set(data["logs"][0]) == {"ts", "level", "step", "msg", "trace_id"}
    assert data["control_intent"] == "run" and data["control_revision"] == 0
    assert data["recovery_state"] == "ready"
    assert data["release_json"] == {}  # 没有冻结 release 快照时是空对象，不编造

    # 严格无副作用：行数、bus_placement、control_revision 都不变
    assert after == before, (before, after)

    missing = await api.get("/executions/exe_nope", token=alice)
    assert missing.status == 404 and missing.err == "execution.not_found"

    # 冻结空间不同 → 不可见（同时证明「同一空间内不再按 flow_owner 过滤」）
    await _seed_workspace(dsn, "ws_exec_detail_other")
    await _seed_execution(
        dsn, "exe_detail_other", owner="someone_else", workspace_id="ws_exec_detail_other"
    )
    hidden = await api.get("/executions/exe_detail_other", token=alice)
    assert hidden.status == 404 and hidden.err == "execution.not_found"


def test_execution_detail(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_detail)


# --------------------------------------------------------------------------- #
# 3. 停止：只在 running/queued 可停，重复受理仍 200，意图落库
# --------------------------------------------------------------------------- #
async def _scenario_stop(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id = await _seed_execution(dsn, "exe_stop", owner="admin", status="running")

    first = await api.post(f"/executions/{execution_id}/stop", token=admin)
    assert first.status == 200, first.raw
    assert first.data["execution"]["status"] == "running"  # 真实停止由 P3 运行时执行
    # 契约 §2.1：成功信封的 message 恒为 "ok"，「已受理停止」的提示在 data 的业务字段里。
    assert first.message == "ok"
    assert first.data["message"] == "已受理停止，正在排空并核对持久状态"

    rows = await _fetch_all(
        dsn,
        "SELECT control_intent, control_revision, recovery_reason FROM dfc_execution WHERE id = %s",
        (execution_id,),
    )
    assert rows[0]["control_intent"] == "stop"
    assert rows[0]["control_revision"] == 1
    assert "停止" in (rows[0]["recovery_reason"] or "")

    # 同一停止 intent 仍处理中：重复受理返回当前 200，且不再推 revision
    again = await api.post(f"/executions/{execution_id}/stop", token=admin)
    assert again.status == 200, again.raw
    rows = await _fetch_all(dsn, "SELECT control_revision FROM dfc_execution WHERE id = %s", (execution_id,))
    assert rows[0]["control_revision"] == 1

    # queued 也可停
    queued = await _seed_execution(dsn, "exe_stop_queued", owner="admin", status="queued")
    assert (await api.post(f"/executions/{queued}/stop", token=admin)).status == 200

    # 终态不可停 → 409，message 带当前状态
    done = await _seed_execution(dsn, "exe_stop_done", owner="admin", status="succeeded")
    rejected = await api.post(f"/executions/{done}/stop", token=admin)
    assert rejected.status == 409 and rejected.err == "execution.not_stoppable"
    assert "succeeded" in rejected.message

    missing = await api.post("/executions/exe_stop_nope/stop", token=admin)
    assert missing.status == 404 and missing.err == "execution.not_found"


def test_execution_stop(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_stop)


# --------------------------------------------------------------------------- #
# 4. 重试：需幂等键、新 execution + parent_id + 新 trace
# --------------------------------------------------------------------------- #
async def _scenario_retry(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id = await _seed_execution(dsn, "exe_retry_src", owner="admin", status="failed")
    await _seed_step(dsn, execution_id, "st_1", status="failed", fail_reason="上游超时")
    await _seed_step(dsn, execution_id, "st_2", status="pending")

    no_key = await api.post(f"/executions/{execution_id}/retry", token=admin)
    assert no_key.status == 400 and no_key.err == "common.bad_param"
    assert "Idempotency-Key" not in no_key.message
    assert "请刷新页面后重新提交" in no_key.message

    key = _key()
    created = await api.post(f"/executions/{execution_id}/retry", token=admin, headers={"Idempotency-Key": key})
    assert created.status == 201, created.raw
    new_id = created.data["execution"]["id"]
    assert new_id.startswith("exe_rt_")
    assert created.data["execution"]["parent_id"] == execution_id
    assert created.data["execution"]["status"] == "queued"

    source = (await _fetch_all(dsn, "SELECT trace_id FROM dfc_execution WHERE id = %s", (execution_id,)))[0]
    child = (
        await _fetch_all(
            dsn,
            "SELECT trace_id, parent_trace_id, trigger_kind FROM dfc_execution WHERE id = %s",
            (new_id,),
        )
    )[0]
    assert child["trace_id"] != source["trace_id"]  # 新 trace
    assert child["parent_trace_id"] == source["trace_id"]
    assert child["trigger_kind"] == "retry"

    # step 复制为 pending，原执行不被就地重新派发
    copied = await _fetch_all(
        dsn,
        "SELECT step_id, status FROM dfc_exec_step WHERE execution_id = %s ORDER BY step_id",
        (new_id,),
    )
    assert [row["step_id"] for row in copied] == ["st_1", "st_2"]
    assert {row["status"] for row in copied} == {"pending"}
    untouched = await _fetch_all(dsn, "SELECT status FROM dfc_exec_step WHERE execution_id = %s", (execution_id,))
    assert {row["status"] for row in untouched} == {"failed", "pending"}

    # 同一幂等键重放：同结果、不新建
    replay = await api.post(f"/executions/{execution_id}/retry", token=admin, headers={"Idempotency-Key": key})
    assert replay.status == 201, replay.raw
    assert replay.data["execution"]["id"] == new_id
    count = await _fetch_all(dsn, "SELECT count(*) AS n FROM dfc_execution WHERE parent_id = %s", (execution_id,))
    assert count[0]["n"] == 1

    # running 不可重试
    running = await _seed_execution(dsn, "exe_retry_running", owner="admin", status="running")
    not_retryable = await api.post(
        f"/executions/{running}/retry", token=admin, headers={"Idempotency-Key": _key()}
    )
    assert not_retryable.status == 409 and not_retryable.err == "execution.not_retryable"
    assert "running" in not_retryable.message


def test_execution_retry(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_retry)


# --------------------------------------------------------------------------- #
# 5. 补数：未声明能力 409、时间类型校验、成功后新 execution
# --------------------------------------------------------------------------- #
async def _scenario_backfill(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id = await _seed_execution(dsn, "exe_bf_src", owner="admin", status="succeeded")
    await _seed_step(dsn, execution_id, "st_src", status="succeeded")

    unsupported = await api.post(
        f"/executions/{execution_id}/backfill",
        token=admin,
        body={"from": "2026-01-01T00:00:00+00:00", "to": "2026-01-02T00:00:00+00:00"},
        headers={"Idempotency-Key": _key()},
    )
    assert unsupported.status == 409 and unsupported.err == "execution.backfill_unsupported"

    await _execute(
        dsn,
        "INSERT INTO dfc_source_plan (execution_id, step_id, plan_id, source_identity, read_spec,"
        " source_version, format_version, encoding_version, plan_hash, created_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            "st_src",
            "plan_bf_1",
            json.dumps({"table": "orders"}),
            json.dumps(
                {"backfill_capability": {"time_field": "created_at", "type": "timestamptz"}},
                ensure_ascii=False,
            ),
            json.dumps({"version": 1}),
            "csv-v1",
            "utf8",
            "h" * 64,
            timeutil.now(),
        ),
    )

    created = await api.post(
        f"/executions/{execution_id}/backfill",
        token=admin,
        body={"from": "2026-01-01T00:00:00+00:00", "to": "2026-01-02T00:00:00+00:00"},
        headers={"Idempotency-Key": _key()},
    )
    assert created.status == 201, created.raw
    assert created.data["execution"]["id"].startswith("exe_bf_")
    assert created.data["execution"]["parent_id"] == execution_id
    assert created.data["execution"]["trigger_kind"] == "backfill"
    assert created.data["window"]["from"] and created.data["window"]["to"]

    # from >= to → 400（严格左闭右开）
    empty_window = await api.post(
        f"/executions/{execution_id}/backfill",
        token=admin,
        body={"from": "2026-01-02T00:00:00+00:00", "to": "2026-01-02T00:00:00+00:00"},
        headers={"Idempotency-Key": _key()},
    )
    assert empty_window.status == 400 and empty_window.err == "common.bad_param"

    # 无时区偏移 → 400（不猜时区）
    naive = await api.post(
        f"/executions/{execution_id}/backfill",
        token=admin,
        body={"from": "2026-01-01T00:00:00", "to": "2026-01-02T00:00:00"},
        headers={"Idempotency-Key": _key()},
    )
    assert naive.status == 400 and naive.err == "common.bad_param"


def test_execution_backfill(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_backfill)


# --------------------------------------------------------------------------- #
# 6. 重算：step 不存在 404、活动中 409、安全闭包齐全时新 execution
# --------------------------------------------------------------------------- #
async def _scenario_rerun(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id = await _seed_execution(dsn, "exe_rr_src", owner="admin", status="failed", flow_id="flow_rr")
    await _seed_step(dsn, execution_id, "st_a", status="succeeded")
    await _seed_step(dsn, execution_id, "st_b", status="failed", fail_reason="写入失败")
    await _seed_step(dsn, execution_id, "st_busy", status="running")

    missing = await api.post(
        f"/executions/{execution_id}/steps/st_nope/rerun", token=admin, headers={"Idempotency-Key": _key()}
    )
    assert missing.status == 404 and missing.err == "execution.step_not_found"

    # 缺少冻结 release 快照 → 安全闭包不足
    no_snapshot = await api.post(
        f"/executions/{execution_id}/steps/st_b/rerun", token=admin, headers={"Idempotency-Key": _key()}
    )
    assert no_snapshot.status == 409 and no_snapshot.err == "execution.step_not_rerunnable"

    await _execute(
        dsn,
        "INSERT INTO dfc_flow (id, name, status, release, owner, created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, 'ws_test', 'cat_test')",
        ("flow_rr", "重算流程", "published", "r1", "admin", timeutil.utcnow(), timeutil.utcnow()),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_flow_release (flow_id, release, status, owner, snapshot_json, created_at,"
        " workspace_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s)",
        (
            "flow_rr",
            "r1",
            "running",
            "admin",
            json.dumps({"steps": ["st_a", "st_b", "st_busy"]}),
            timeutil.utcnow(),
            support.TEST_WORKSPACE_ID,
        ),
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_flow_edge (flow_id, edge_id, from_step, to_step, role)"
        " VALUES (%s, %s, %s, %s, %s)",
        ("flow_rr", "e1", "st_b", "st_busy", "stream"),
    )

    busy = await api.post(
        f"/executions/{execution_id}/steps/st_busy/rerun", token=admin, headers={"Idempotency-Key": _key()}
    )
    assert busy.status == 409 and busy.err == "execution.step_not_rerunnable"

    created = await api.post(
        f"/executions/{execution_id}/steps/st_b/rerun", token=admin, headers={"Idempotency-Key": _key()}
    )
    assert created.status == 201, created.raw
    assert created.data["selected_step_id"] == "st_b"
    assert created.data["parent_id"] == execution_id
    new_id = created.data["execution"]["id"]
    assert new_id.startswith("exe_rr_")

    copied = await _fetch_all(
        dsn,
        "SELECT step_id, status FROM dfc_exec_step WHERE execution_id = %s ORDER BY step_id",
        (new_id,),
    )
    # 选中 step + 下游闭包（st_b → st_busy），不含无关上游 st_a
    assert [row["step_id"] for row in copied] == ["st_b", "st_busy"]
    assert {row["status"] for row in copied} == {"pending"}


def test_execution_rerun(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_rerun)


# --------------------------------------------------------------------------- #
# 7. 块清单 / 块内容：摘要账本 + 库内载荷副本
# --------------------------------------------------------------------------- #
async def _scenario_chunks(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id = await _seed_execution(dsn, "exe_ck", owner="admin")
    await _seed_step(dsn, execution_id, "st_ck", status="succeeded", blocks_out=3)
    await _seed_chunk(dsn, execution_id, "st_ck", "ck_1", chunk_no=1, rows=3, output_index=0)
    await _seed_chunk(dsn, execution_id, "st_ck", "ck_2", chunk_no=2, rows=0, kind="EOF", close_reason="eof")
    await _seed_transform_payload(
        dsn,
        execution_id,
        "st_ck",
        "ck_1",
        [{"code": "A", "amount": 1}, {"code": "B", "amount": 2}, {"code": "C", "amount": 3}],
    )

    listing = await api.get(f"/executions/{execution_id}/steps/st_ck/chunks", token=admin)
    assert listing.status == 200, listing.raw
    assert listing.data["total"] == 2 and listing.data["size"] == 20
    first = listing.data["items"][0]
    assert {"execution_id", "edge_id", "step_id", "partition_id", "chunk_id", "attempt", "epoch",
            "revision", "chunk_no", "rows", "bytes", "status", "state", "close_reason",
            "created_at"} <= set(first)

    only_eof = await api.get(f"/executions/{execution_id}/steps/st_ck/chunks?status=discarded", token=admin)
    assert only_eof.status == 200 and only_eof.data["total"] == 0
    bad_status = await api.get(f"/executions/{execution_id}/steps/st_ck/chunks?status=zzz", token=admin)
    assert bad_status.status == 400 and bad_status.err == "common.bad_param"
    no_step = await api.get(f"/executions/{execution_id}/steps/st_none/chunks", token=admin)
    assert no_step.status == 404 and no_step.err == "execution.step_not_found"

    content = await api.get(f"/executions/{execution_id}/steps/st_ck/chunks/ck_1", token=admin)
    assert content.status == 200, content.raw
    assert content.data["chunk_id"] == "ck_1" and content.data["attempt"] == 1
    assert content.data["columns"] == ["code", "amount"]
    assert content.data["rows"] == [["A", 1], ["B", 2], ["C", 3]]
    assert content.data["total"] == 3 and content.data["truncated"] is False

    limited = await api.get(f"/executions/{execution_id}/steps/st_ck/chunks/ck_1?limit=2", token=admin)
    assert limited.status == 200 and limited.data["rows"] == [["A", 1], ["B", 2]]
    assert limited.data["total"] == 3 and limited.data["truncated"] is True

    # 账本里没有 → chunk_not_found
    not_found = await api.get(f"/executions/{execution_id}/steps/st_ck/chunks/ck_none", token=admin)
    assert not_found.status == 404 and not_found.err == "execution.chunk_not_found"

    # 账本有、内容副本不在库内 → chunk_expired（不去 broker 现取）
    expired = await api.get(f"/executions/{execution_id}/steps/st_ck/chunks/ck_2", token=admin)
    assert expired.status == 404 and expired.err == "execution.chunk_expired"

    # 同一 chunk_id 多次尝试且不收窄 → 400（不许随便取最新）
    await _seed_chunk(dsn, execution_id, "st_ck", "ck_dup", attempt=1, chunk_no=9)
    await _seed_chunk(dsn, execution_id, "st_ck", "ck_dup", attempt=2, chunk_no=9)
    await _seed_transform_payload(
        dsn, execution_id, "st_ck", "ck_dup", [{"code": "Z", "amount": 9}], attempt=2
    )
    ambiguous = await api.get(f"/executions/{execution_id}/steps/st_ck/chunks/ck_dup", token=admin)
    assert ambiguous.status == 400 and ambiguous.err == "common.bad_param"
    narrowed = await api.get(
        f"/executions/{execution_id}/steps/st_ck/chunks/ck_dup?attempt=2", token=admin
    )
    assert narrowed.status == 200 and narrowed.data["attempt"] == 2

    # 旧兼容入口已删除：`GET /executions/{id}/chunks/{chunk}` 不注册（契约 :3/:2073
    # 不提供弃用窗口，旧路由拒绝），只认带 step 的当前路由
    compat = await api.get(f"/executions/{execution_id}/chunks/ck_1", token=admin)
    assert compat.status == 404, compat.raw
    assert compat.err == "common.route_not_found", compat.raw
    compat_ambiguous = await api.get(f"/executions/{execution_id}/chunks/ck_dup", token=admin)
    assert compat_ambiguous.status == 404, compat_ambiguous.raw
    compat_narrowed = await api.get(
        f"/executions/{execution_id}/chunks/ck_dup?attempt=2", token=admin
    )
    assert compat_narrowed.status == 404, compat_narrowed.raw
    compat_missing = await api.get(f"/executions/{execution_id}/chunks/ck_none", token=admin)
    assert compat_missing.status == 404, compat_missing.raw
    assert compat_missing.err == "common.route_not_found", compat_missing.raw


def test_chunk_list_and_content(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_chunks)


# --------------------------------------------------------------------------- #
# 7.1 块编码：只认 MessagePack（dfc-msgpack-rows-v1），旧版本/未知版本/缺版本一律 409（A09）
# --------------------------------------------------------------------------- #
async def _scenario_block_encoding(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id = await _seed_execution(dsn, "exe_enc", owner="admin")
    await _seed_step(dsn, execution_id, "st_enc", status="succeeded", blocks_out=3)
    plan_id = await _seed_source_plan(dsn, execution_id, "st_enc")

    # 源块 1：当前 MessagePack 信封，None 必须原样保留（JSON 的 null 与缺列不同）
    current = payload_blob([{"code": "A", "amount": 1}, {"code": "B", "amount": None}], CHUNK_SCHEMA)
    # 源块 2：历史 utf8-json-v1 负载，已退役：即使字节是合法 JSON 也必须 409，不回落
    legacy = json.dumps([{"code": "L", "amount": 2}], ensure_ascii=False).encode("utf-8")
    # 源块 3：自称一个不认识的版本，字节本身长得像 pickle，也不许猜
    unknown = pickle.dumps([{"code": "X", "amount": 3}], protocol=5)
    # 信封是 3 元素数组 `[ENVELOPE_VERSION, schema_hash, rows]`：首字节 0x93 + fixstr 头 0xb3
    assert current[:2] == b"\x93\xb3" and current[2:21] == b"dfc-msgpack-rows-v1", "源块 1 应是 MessagePack 信封"
    assert current[:1] != b"\x80", "源块 1 不该是 pickle"
    assert unknown.startswith(b"\x80"), "未知版本块的字节仍按 pickle 形状构造，用来证明不嗅探"

    await _seed_source_chunk(dsn, plan_id, "ck_msgpack", current, ordinal=0, row_count=2)
    await _seed_source_chunk(
        dsn,
        plan_id,
        "ck_legacy",
        legacy,
        ordinal=1,
        row_count=1,
        encoding_version=LEGACY_ENCODING_VERSION,
    )
    await _seed_source_chunk(
        dsn, plan_id, "ck_unknown", unknown, ordinal=2, row_count=1, encoding_version="pickle9-v9"
    )
    for index, chunk_id in enumerate(("ck_msgpack", "ck_legacy", "ck_unknown")):
        await _seed_chunk(
            dsn, execution_id, "st_enc", chunk_id, chunk_no=index + 1, output_index=index
        )

    current_content = await api.get(f"/executions/{execution_id}/steps/st_enc/chunks/ck_msgpack", token=admin)
    assert current_content.status == 200, current_content.raw
    assert current_content.data["columns"] == ["code", "amount"]
    assert current_content.data["rows"] == [["A", 1], ["B", None]]
    assert current_content.data["total"] == 2

    # 历史 utf8-json-v1：版本已退役 → 409，不再按 JSON 试着解
    legacy_content = await api.get(f"/executions/{execution_id}/steps/st_enc/chunks/ck_legacy", token=admin)
    assert legacy_content.status == 409, legacy_content.raw
    assert legacy_content.err == "execution.chunk_encoding_unsupported"
    assert "不受支持" in (legacy_content.message or "")

    # 未知版本：明确报错，不按字节嗅探猜测（契约 :1149-1151 → 409，不复用 404 = 内容过期）
    unknown_content = await api.get(f"/executions/{execution_id}/steps/st_enc/chunks/ck_unknown", token=admin)
    assert unknown_content.status == 409, unknown_content.raw
    assert unknown_content.err == "execution.chunk_encoding_unsupported"
    assert "编码版本" in (unknown_content.message or "")
    assert "pickle9-v9" in (unknown_content.message or "")

    # 账本没记版本（迁移 0029 之前的历史行）：无法确认编码 → 同样隔离 409，猜不得
    await _seed_chunk(dsn, execution_id, "st_enc", "ck_noversion", chunk_no=4, output_index=3)
    await _seed_transform_payload(
        dsn,
        execution_id,
        "st_enc",
        "ck_noversion",
        [{"code": "N", "amount": 0}],
        output_index=3,
        encoding_version=None,
    )
    noversion = await api.get(f"/executions/{execution_id}/steps/st_enc/chunks/ck_noversion", token=admin)
    assert noversion.status == 409, noversion.raw
    assert noversion.err == "execution.chunk_encoding_unsupported"
    assert "未记录编码版本" in (noversion.message or "")


def test_chunk_block_encoding(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_block_encoding)


# --------------------------------------------------------------------------- #
# 7.2 变换块缺冻结行 schema：历史 NULL 行一律隔离，不按样本补列序（§6.3.3）
# --------------------------------------------------------------------------- #
async def _scenario_chunk_missing_row_schema(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id = await _seed_execution(dsn, "exe_noschema", owner="admin")
    await _seed_step(dsn, execution_id, "st_ns", status="succeeded", blocks_out=2)

    # 历史行：字节按当年的 schema 编码，但账本里没有 schema（`row_schema` 之前是 NULL）
    await _seed_chunk(dsn, execution_id, "st_ns", "ck_hist", chunk_no=1, rows=2, output_index=0)
    await _seed_transform_payload(
        dsn,
        execution_id,
        "st_ns",
        "ck_hist",
        [{"code": "H", "amount": 1}, {"code": "I", "amount": 2}],
        row_schema=None,
    )
    # 对照：同样的装配，只补 schema → 可取；隔离只因为缺 schema，不是因为别的原因
    await _seed_chunk(dsn, execution_id, "st_ns", "ck_full", chunk_no=2, rows=2, output_index=1)
    await _seed_transform_payload(
        dsn,
        execution_id,
        "st_ns",
        "ck_full",
        [{"code": "C", "amount": 3}, {"code": "D", "amount": 4}],
        output_index=1,
    )

    full = await api.get(f"/executions/{execution_id}/steps/st_ns/chunks/ck_full", token=admin)
    assert full.status == 200, full.raw
    assert full.data["columns"] == ["code", "amount"]
    assert full.data["rows"] == [["C", 3], ["D", 4]]

    hist = await api.get(f"/executions/{execution_id}/steps/st_ns/chunks/ck_hist", token=admin)
    assert hist.status == 404, hist.raw
    assert hist.err == "execution.chunk_expired", hist.raw
    # detail 必须点出缺 schema：否则排查会被误导去查保留期/过期策略
    assert "schema" in (hist.message or ""), hist.raw

    # 账本行仍在：块清单照旧能看到它，只是内容取不到
    listing = await api.get(f"/executions/{execution_id}/steps/st_ns/chunks", token=admin)
    assert listing.status == 200, listing.raw
    assert {item["chunk_id"] for item in listing.data["items"]} == {"ck_hist", "ck_full"}


def test_chunk_content_missing_row_schema(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_chunk_missing_row_schema)


# --------------------------------------------------------------------------- #
# 8. 日志：默认页大小 20、过滤、steps 下拉
# --------------------------------------------------------------------------- #
async def _scenario_logs(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id = await _seed_execution(dsn, "exe_log", owner="admin")
    await _seed_step(dsn, execution_id, "st_1", name="清洗节点", status="running")
    await _seed_logs(dsn, execution_id, 25)
    await _seed_logs(dsn, execution_id, 3, step_id=None, level="ERROR")

    default_page = await api.get(f"/executions/{execution_id}/logs", token=admin)
    assert default_page.status == 200, default_page.raw
    assert default_page.data["size"] == 20
    assert default_page.data["total"] == 28
    assert len(default_page.data["items"]) == 20
    assert set(default_page.data["items"][0]) == {"ts", "level", "step", "msg", "trace_id"}
    assert "清洗节点" in default_page.data["steps"]

    errors = await api.get(f"/executions/{execution_id}/logs?level=error", token=admin)
    assert errors.status == 200 and errors.data["total"] == 3
    assert {item["level"] for item in errors.data["items"]} == {"ERROR"}

    by_step = await api.get(f"/executions/{execution_id}/logs?step=st_1&size=5", token=admin)
    assert by_step.status == 200 and by_step.data["size"] == 5 and len(by_step.data["items"]) == 5

    bad_level = await api.get(f"/executions/{execution_id}/logs?level=nope", token=admin)
    assert bad_level.status == 400 and bad_level.err == "common.bad_param"


def test_execution_logs(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_logs)


# --------------------------------------------------------------------------- #
# 9. bus / layout：只读、字段齐全、不自造观测数字
# --------------------------------------------------------------------------- #
async def _scenario_bus_layout(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    execution_id = await _seed_execution(dsn, "exe_bus", owner="admin")
    await _seed_step(dsn, execution_id, "st_1", status="running")
    await _execute(
        dsn,
        "UPDATE dfc_execution SET bus_state = %s, bus_manifest = %s, bus_placement = %s,"
        " bus_placement_revision = %s, broker_node_id = %s, home_node = %s WHERE id = %s",
        (
            "ready",
            json.dumps({"stream": "dfc_stream_1", "max_bytes": 1048576, "max_age_s": 1800}),
            json.dumps({"node": "node-01", "nats_url": "nats://127.0.0.1:4222", "stream": "dfc_stream_1"}),
            3,
            "node-01",
            "node-01",
            execution_id,
        ),
    )

    before = await _fetch_all(dsn, "SELECT bus_state, bus_placement, bus_placement_revision FROM dfc_execution")

    bus = await api.get(f"/executions/{execution_id}/bus", token=admin)
    assert bus.status == 200, bus.raw
    assert bus.data["execution_id"] == execution_id
    assert bus.data["bus_state"] == "ready"
    assert bus.data["bus_placement"]["node"] == "node-01"
    assert bus.data["stream"] == "dfc_stream_1"
    # 观测态由后台采样派生（契约 §9.5 `:1248`）：本场景一个样本都没有，只能是 missing / not_queried，
    # 不许再是硬编码的 unavailable；`tests/integration/conftest.py` 的 autouse fixture 在每个用例前后
    # 复位进程内 `bus_snapshot`，所以这里不会再因别的用例采过样而漂成 present/unavailable。
    assert bus.data["broker_observation"] in {"missing", "not_queried"}, bus.data["broker_observation"]
    # 没有 broker 客户端时不编造 0
    assert bus.data["messages"] is None and bus.data["bytes"] is None
    assert bus.data["first_seq"] is None and bus.data["last_seq"] is None
    assert bus.data["water_pct"] is None
    assert bus.data["max_bytes"] == 1048576
    assert bus.data["last_error"]

    layout = await api.get(f"/executions/{execution_id}/layout", token=admin)
    assert layout.status == 200, layout.raw
    assert layout.data["execution_id"] == execution_id
    assert layout.data["home_node"] == "node-01"
    assert layout.data["bus_placement"]["node"] == "node-01"
    assert isinstance(layout.data["stages"], list)
    assert isinstance(layout.data["nodes"], list)
    assert isinstance(layout.data["edges"], list)
    assert isinstance(layout.data["table_barriers"], list)

    after = await _fetch_all(dsn, "SELECT bus_state, bus_placement, bus_placement_revision FROM dfc_execution")
    assert after == before  # 纯读，不生成 placement

    missing = await api.get("/executions/exe_bus_nope/bus", token=admin)
    assert missing.status == 404 and missing.err == "execution.not_found"


def test_execution_bus_and_layout(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_bus_layout)


# --------------------------------------------------------------------------- #
# 10. 权限：业务执行要求「模块访问 + 冻结空间 active 成员 + 空间动作」（§9.9.1）；
#     normal 作为成员授予 runtime_monitor read/control/recovery 后可读、可停、可恢复；
#     auditor 固定只授 audit 模块，无任何业务执行权限。
# --------------------------------------------------------------------------- #
async def _add_member(
    dsn: str,
    user_id: str,
    actions: dict[str, list[str]],
    *,
    workspace_id: str = support.TEST_WORKSPACE_ID,
) -> None:
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, added_by, added_at,"
        " module_actions) VALUES (%s, %s, 'active', 'admin', now(), %s::jsonb)",
        (workspace_id, user_id, json.dumps(actions)),
    )


async def _scenario_perms(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    created = await api.create_user(
        admin, "exec_perm_normal", role="normal", password="Normal#2026aa"
    )
    assert created.status == 201, created.raw
    normal = await api.login_token("exec_perm_normal", "Normal#2026aa")
    await api.create_user(admin, "exec_perm_auditor", role="auditor", password="Auditor#2026aa")
    auditor = await api.login_token("exec_perm_auditor", "Auditor#2026aa")
    await _add_member(
        dsn,
        created.data["id"],
        {"runtime_monitor": ["read", "control", "recovery"]},
    )

    own = await _seed_execution(dsn, "exe_perm_own", owner="exec_perm_normal", status="failed")
    await _seed_step(dsn, own, "st_1", status="failed")

    assert (await api.get("/executions", token=normal)).status == 200
    assert (await api.get(f"/executions/{own}", token=normal)).status == 200
    assert (await api.get(f"/executions/{own}/layout", token=normal)).status == 200

    # 空间成员持 recovery 动作：重试创建新执行并关联 parent_id
    retried = await api.post(f"/executions/{own}/retry", token=normal, headers={"Idempotency-Key": _key()})
    assert retried.status == 201, retried.raw
    assert retried.data["execution"]["parent_id"] == own

    denied_stop = await api.post(f"/executions/{own}/stop", token=auditor)
    assert denied_stop.status == 403 and denied_stop.err == "auth.forbidden"

    anonymous = await api.get("/executions")
    assert anonymous.status == 401 and anonymous.err == "auth.required"


def test_execution_permissions(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_perms)
