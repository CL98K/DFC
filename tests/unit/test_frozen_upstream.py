"""A05：transform/load 只消费上游冻结块（单测）。

对应设计：
- `docs/design/数据源块切分设计.md:19`（源计划在读取前原子写定、随后只读）
- `docs/design/数据源块切分设计.md:23`（封块写定 range/ordinal/摘要之后才能发布）
- `docs/design/数织云DFC架构设计.md:1727`（变换持久化输入处理账与完整输出清单，冻结后再发布）

这里覆盖三条「必须失败封闭」的边界：上游还没有冻结块、上游块没封口、以及本执行有多个上游
源计划（无法确定唯一上游）。任何一条都不允许退回「重新从源库取数」。
"""

from __future__ import annotations

import hashlib

import pytest

from dfc.common.rowschema import RowSchema
from dfc.runtime.connectors.base import ENCODING_VERSION, payload_blob
from dfc.runtime.step import runner, store
from dfc.runtime.step.plan import StepPlan, TransformPlan


# §6.3.3：载荷必须绑定冻结行 schema；缺了就 fail-closed，不按样本猜列序/类型。
SCHEMA = RowSchema.from_fields(
    [
        {
            "field_id": "a",
            "name": "a",
            "nullable": True,
            "missing": False,
            "type": {"kind": "int64"},
        }
    ]
)


def _row(chunk_id: str, ordinal: int, rows: list[dict], partition: str = "__single__") -> dict:
    blob = payload_blob(rows, SCHEMA)
    return {
        "chunk_id": chunk_id,
        "partition_id": partition,
        "kind": "DATA",
        "ordinal": ordinal,
        "record_range": {"output_index": ordinal},
        "source_version": {"table": "t_demo"},
        "encoding_version": ENCODING_VERSION,
        "payload_sha256": hashlib.sha256(blob).hexdigest(),
        "payload_bytes": len(blob),
        "row_count": len(rows),
        "payload": blob,
    }


class _FakeDb:
    """只实现 `read_frozen_inputs` 用到的两条读取。"""

    is_remote_store = False

    def __init__(self, *, plans=None, chunks=None, sealed=False):
        self.plans = list(plans or [])
        self.chunks = list(chunks or [])
        self.sealed = sealed
        self.seen_sql: list[str] = []

    async def fetch_all(self, sql: str, params=()):
        self.seen_sql.append(sql)
        if "FROM dfc_source_plan" in sql:
            return [dict(row) for row in self.plans]
        if "FROM dfc_source_chunk" in sql:
            after_partition, after_ordinal, limit = params[-3], params[-2], params[-1]
            rows = [
                dict(row)
                for row in self.chunks
                if (row["partition_id"], row["ordinal"]) > (after_partition, after_ordinal)
            ]
            rows.sort(key=lambda row: (row["partition_id"], row["ordinal"]))
            return rows[: int(limit)]
        raise AssertionError(f"没预料到的 SQL：{sql}")

    async def fetch_value(self, sql: str, params=()):
        self.seen_sql.append(sql)
        if "AND kind = 'EOF'" in sql:
            return 1 if self.sealed else None
        raise AssertionError(f"没预料到的 SQL：{sql}")


class _FakeRemoteStore:
    """子进程侧替身：`is_remote_store=True` 时 store 应转成 store_call。"""

    is_remote_store = True

    def __init__(self, result: dict):
        self.result = result
        self.calls: list[tuple[str, dict]] = []

    async def store_call(self, op: str, args: dict | None = None):
        self.calls.append((op, dict(args or {})))
        return self.result


def _plan(*, uplink: bool = True) -> StepPlan:
    plan = StepPlan(
        execution_id="ex-a05",
        step_id="load-1",
        name="载入",
        epoch=1,
        attempt=1,
        partition_id="__single__",
        trace_id="tr-a05",
        worker="node-1",
        # 汇步骤的输入模式就是上游输出模式：冻结行 schema 从这里得到，
        # 解码时用它校验 schema_hash / 列序 / 类型（§6.3.3）。
        transform=TransformPlan(
            execution_id="ex-a05",
            step_id="load-1",
            operators=[],
            input_schema={
                "fields": [
                    {"name": "a", "type": "int", "nullable": True}
                ]
            },
            partition_id="__single__",
            attempt=1,
            epoch=1,
            trace_id="tr-a05",
        ),
    )
    assert plan.source is None  # A05：汇/变换不再带 SourcePlan
    return plan


def test_no_upstream_plan_means_empty_input_not_error():
    page = _asyncio(
        store.read_frozen_inputs(_FakeDb(), execution_id="ex-a05", step_id="load-1")
    )
    assert page["upstream_step_id"] is None
    assert page["chunks"] == []
    assert page["final"] is True


def test_upstream_without_any_frozen_chunk_fails_closed():
    db = _FakeDb(plans=[{"plan_id": "sp-1", "step_id": "extract-1"}], chunks=[], sealed=False)
    with pytest.raises(ValueError, match="还没有冻结块"):
        _asyncio(store.read_frozen_inputs(db, execution_id="ex-a05", step_id="load-1"))


def test_unsealed_upstream_blocks_ending_fails_closed(tmp_path, monkeypatch):
    from dfc import config

    monkeypatch.setattr(config, "DATA_DIR", str(tmp_path))
    db = _FakeDb(
        plans=[{"plan_id": "sp-1", "step_id": "extract-1"}],
        chunks=[_row("c-0", 0, [{"a": 1}])],
        sealed=False,
    )
    cursor = runner._FrozenInputs(db, _plan())
    assert _asyncio(cursor.next_chunk()).chunk_id == "c-0"
    # 拿到最后一块但上游没封口：不许把半批数据当整批收尾
    with pytest.raises(ValueError, match="还没有封口"):
        _asyncio(cursor.next_chunk())


def test_multiple_upstream_plans_fail_closed():
    db = _FakeDb(
        plans=[{"plan_id": "sp-1", "step_id": "extract-1"}, {"plan_id": "sp-2", "step_id": "extract-2"}],
        chunks=[_row("c-0", 0, [{"a": 1}])],
        sealed=True,
    )
    with pytest.raises(ValueError, match="无法确定唯一的上游冻结块"):
        _asyncio(store.read_frozen_inputs(db, execution_id="ex-a05", step_id="load-1"))


def test_paging_walks_frozen_chunks_in_order():
    db = _FakeDb(
        plans=[{"plan_id": "sp-1", "step_id": "extract-1"}],
        chunks=[_row("c-0", 0, [{"a": 0}]), _row("c-1", 1, [{"a": 1}]), _row("c-2", 2, [{"a": 2}])],
        sealed=True,
    )
    first = _asyncio(
        store.read_frozen_inputs(db, execution_id="ex-a05", step_id="load-1", limit=2)
    )
    assert [chunk["chunk_id"] for chunk in first["chunks"]] == ["c-0", "c-1"]
    assert first["final"] is False and first["sealed"] is True
    second = _asyncio(
        store.read_frozen_inputs(
            db,
            execution_id="ex-a05",
            step_id="load-1",
            after_partition=first["next_partition"],
            after_ordinal=first["next_ordinal"],
            limit=2,
        )
    )
    assert [chunk["chunk_id"] for chunk in second["chunks"]] == ["c-2"]
    assert second["final"] is True


def test_remote_store_routes_read_frozen_inputs_over_ipc():
    shim = _FakeRemoteStore({"upstream_step_id": "extract-1", "chunks": [], "final": True})
    page = _asyncio(
        store.read_frozen_inputs(shim, execution_id="ex-a05", step_id="load-1", spool=True)
    )
    assert page["upstream_step_id"] == "extract-1"
    op, args = shim.calls[0]
    assert op == "read_frozen_inputs"
    assert args["spool"] is True and args["execution_id"] == "ex-a05"


def test_frozen_cursor_decodes_chunks_then_ends(tmp_path, monkeypatch):
    from dfc import config

    monkeypatch.setattr(config, "DATA_DIR", str(tmp_path))
    db = _FakeDb(
        plans=[{"plan_id": "sp-1", "step_id": "extract-1"}],
        chunks=[_row("c-0", 0, [{"a": 0}]), _row("c-1", 1, [{"a": 1}])],
        sealed=True,
    )
    cursor = runner._FrozenInputs(db, _plan())
    seen = []
    while True:
        chunk = _asyncio(cursor.next_chunk())
        if chunk is None:
            break
        seen.append((chunk.chunk_id, chunk.rows))
    assert seen == [("c-0", [{"a": 0}]), ("c-1", [{"a": 1}])]
    assert cursor.upstream_step_id == "extract-1"


def test_frozen_cursor_empty_for_pure_sink(tmp_path, monkeypatch):
    from dfc import config

    monkeypatch.setattr(config, "DATA_DIR", str(tmp_path))
    cursor = runner._FrozenInputs(_FakeDb(), _plan())
    assert _asyncio(cursor.next_chunk()) is None


def test_spooled_payload_roundtrip_matches_digest(tmp_path, monkeypatch):
    from dfc import config
    from dfc.runtime.step import remote_store

    monkeypatch.setattr(config, "DATA_DIR", str(tmp_path))
    db = _FakeDb(
        plans=[{"plan_id": "sp-1", "step_id": "extract-1"}],
        chunks=[_row("c-0", 0, [{"a": 0}])],
        sealed=True,
    )
    page = _asyncio(
        store.read_frozen_inputs(
            db, execution_id="ex-a05", step_id="load-1", spool=True
        )
    )
    entry = page["chunks"][0]
    assert "payload" not in entry and entry["payload_ref"]["bytes"] == len(payload_blob([{"a": 0}], SCHEMA))
    chunk = runner._decode_frozen_chunk(entry, SCHEMA)
    assert chunk.chunk_id == "c-0" and chunk.rows == [{"a": 0}]

    # 摘要不一致（同 ID 不同内容）必须拒绝，不能带着来路不明的数据继续算
    entry["payload_ref"]["sha256"] = "0" * 64
    with pytest.raises(Exception, match="摘要不符"):
        runner._decode_frozen_chunk(entry, SCHEMA)


def _asyncio(coro):
    import asyncio

    return asyncio.run(coro)


# ---------------------------------------------------------------------------
# 真实 PostgreSQL：计划/分区/块与外键链路（`api_db` 夹具）
# ---------------------------------------------------------------------------


def test_source_ledger_fk_chain_real_db(api_db: str) -> None:
    """计划行 → 分区行 → 块行的外键链必须自洽，且读回口径与写入口径一致。

    `dfc_source_chunk` 同时指向 `dfc_source_plan.plan_id` 与
    `(dfc_source_partition.plan_id, partition_id)`（`base.sql:3131-3179`）。这条用例
    先**故意只写计划行**、再直接写块行，验证 `record_source_chunk` 会兜底登记分区，
    不会因为缺一行分区把已经读出来的块丢掉。
    """
    import uuid

    import support
    from dfc.common import timeutil
    from dfc.runtime.step.plan import SourcePlan
    from dfc.store.pg import Database

    execution_id = "exe_a05_ledger"
    source = SourcePlan(
        execution_id=execution_id,
        step_id="extract-1",
        plan_id="plan-a05-extract-1",
        source_identity={"ds_type": "postgresql", "ds": {"id": "ds-1"}},
        read_spec={
            "table": "t_demo",
            "partition_id": "__single__",
            "row_schema": SCHEMA.document,
        },
        source_version={"table": "t_demo"},
        plan_hash="a05" * 4,
    )

    async def scenario() -> dict:
        db = Database(api_db, name="dfc-a05-ledger", min_size=1, max_size=2)
        await db.open()
        try:
            # 0) 执行行与 step 行：`dfc_source_plan` 对 `dfc_exec_step` 有外键（§A.1.5.1）
            await db.execute(
                "INSERT INTO dfc_execution"
                " (id, flow_id, release, run_id, status, trigger_kind, trace_id, started_at,"
                " flow_owner, workspace_id)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    execution_id,
                    "flow-a05",
                    "rel-1",
                    "run-a05",
                    "running",
                    "manual",
                    uuid.uuid4().hex,
                    timeutil.utcnow(),
                    "admin",
                    support.TEST_WORKSPACE_ID,
                ),
            )
            await db.execute(
                "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, epoch, attempt)"
                " VALUES (%s, %s, %s, %s, %s, %s)",
                (execution_id, "extract-1", "提取", "running", 0, 1),
            )
            # 1) 只写计划（不写分区），模拟历史/夹具路径
            await store.record_source_plan(
                db, dict(source.to_row()), worker="rt-a05", epoch=0
            )
            await db.execute(
                "DELETE FROM dfc_source_partition WHERE plan_id = %s", (source.plan_id,)
            )
            # 2) 写块：分区行由 record_source_chunk 兜底补上，否则这里就是外键报错
            for ordinal, rows in enumerate(([{"a": 1}], [{"a": 2}])):
                blob = payload_blob(rows, SCHEMA)
                await store.record_source_chunk(
                    db,
                    plan_id=source.plan_id,
                    partition_id="__single__",
                    kind="DATA",
                    seq_id=ordinal,
                    chunk_id=f"plan-a05-extract-1-{ordinal}",
                    record_range={"output_index": ordinal},
                    source_version={"table": "t_demo"},
                    encoding_version=ENCODING_VERSION,
                    payload_sha256=hashlib.sha256(blob).hexdigest(),
                    payload_bytes=len(blob),
                    row_count=len(rows),
                    prepared_epoch=0,
                    ordinal=ordinal,
                    payload=blob,
                    state=store.STAGE_PUBLISHED,
                )
            # 3) 下游按上游 step 读冻结块（尚未封口）
            return await store.read_frozen_inputs(
                db, execution_id=execution_id, step_id="load-1"
            )
        finally:
            await db.close()

    page = support.run(scenario)
    assert page["upstream_step_id"] == "extract-1"
    assert page["sealed"] is False
    assert [chunk["chunk_id"] for chunk in page["chunks"]] == [
        "plan-a05-extract-1-0",
        "plan-a05-extract-1-1",
    ]
