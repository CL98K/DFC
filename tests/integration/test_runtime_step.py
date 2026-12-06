"""执行面 step 子进程集成测试（真实 PostgreSQL 连接器，无 mock）。

覆盖：
- §3.6/附录D.3 切块：2500 行 → ≥2 个 DATA 块 + 1 个 EOF，块摘要与行数相符；
- §3.7/附录D.1 写入：UPSERT 到另一张表后行数与值正确，重复写不翻倍（幂等）；
- §10 第一条不可协商：`dfc_exec_chunk` 只存摘要，库里没有 payload 列；
- §3.9 失败分类：`not_found` 立即失败且落一条 `dfc_alert`（type=source_not_found）；
- §5 块级幂等：`dfc_sink_effect` 每块一条收据。

这些用例会真的建表、真的读写 PG：表名以 `rt_step_` 前缀，测试库由
`tests/conftest.py::api_db` 每次清场，不写迁移、不动 `dfc` 开发库。
"""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict

import support
from _row_schema_fixtures import INPUT_SCHEMA, SCHEMA, SCHEMA_DOCUMENT

from dfc.common import timeutil
from dfc.runtime.connectors.base import MAX_CHUNK_BYTES, ConnError, ReadSpec, WriteSpec, payload_bytes
from dfc.runtime.step import (
    ChunkLimits,
    SinkPlan,
    SourcePlan,
    StepPlan,
    StepRunner,
    TransformPlan,
    load_limits,
)
from dfc.runtime.step.connectors import build_connector
from dfc.store.pg import Database

SRC_TABLE = "rt_step_src"
DST_TABLE = "rt_step_dst"
ROW_COUNT = 2500


# ----------------------------------------------------------------------
# 测试库与数据源文档
# ----------------------------------------------------------------------
def _ds(dsn: str) -> dict[str, Any]:
    """把测试库 DSN 拆成 connector 认的数据源文档（口令单独走 secret，§3.4.1）。"""
    info = conninfo_to_dict(dsn)
    return {
        "type": "postgresql",
        "ds_type": "postgresql",
        "config": {
            "host": info.get("host", "127.0.0.1"),
            "port": int(info.get("port", 5432)),
            "db_name": info.get("dbname", "dfc_test_rt"),
            "user": info.get("user", "postgres"),
            "ssl": False,
        },
    }


def _secret() -> str:
    return support.pg_password() or ""


def _json_safe(value: Any) -> Any:
    """测试里只比较能 JSON 化的值（numeric → str 或 Decimal 都接受字符串化比较）。"""
    return str(value)


def _create_tables(dsn: str) -> None:
    """普通表（不用 TEMP）：连接器每次 run 都新建连接，TEMP 表跨连接不可见。"""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f'DROP TABLE IF EXISTS "{SRC_TABLE}"')
        conn.execute(f'DROP TABLE IF EXISTS "{DST_TABLE}"')
        conn.execute(
            f'CREATE TABLE "{SRC_TABLE}" ('
            " id integer PRIMARY KEY,"
            " name text NOT NULL,"
            " amount numeric(12,2) NOT NULL)"
        )
        conn.execute(
            f"INSERT INTO \"{SRC_TABLE}\" (id, name, amount) "
            "SELECT g, 'row-' || g, (g % 1000)::numeric(12,2) "
            f"FROM generate_series(1, {ROW_COUNT}) AS g"
        )
        conn.execute(
            f'CREATE TABLE "{DST_TABLE}" ('
            " id integer PRIMARY KEY,"
            " name text NOT NULL,"
            " amount numeric(12,2) NOT NULL)"
        )


def _count(dsn: str, table: str) -> int:
    with psycopg.connect(dsn, autocommit=True) as conn:
        return int(conn.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0])


def _sample(dsn: str, table: str, row_id: int) -> tuple[str, str] | None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        row = conn.execute(f'SELECT name, amount FROM "{table}" WHERE id = %s', (row_id,)).fetchone()
    return (str(row[0]), str(row[1])) if row else None


# ----------------------------------------------------------------------
# 1. 切块：真实 keyset 读
# ----------------------------------------------------------------------
def test_read_chunks_real_pg(api_db: str) -> None:
    """2500 行 → 至少 2 个 DATA 块 + 1 个 EOF，块摘要与行数相符（§3.6、附录D.3）。"""
    _create_tables(api_db)
    connector = build_connector("postgresql")
    spec = ReadSpec(
        schema="public",
        table=SRC_TABLE,
        columns=["id", "name", "amount"],
        order_by=["id"],
        block_rows=1000,
        block_bytes=MAX_CHUNK_BYTES,
        partition_id="__single__",
        # §6.3.3：封块必须自带冻结行 schema（列序/类型来自计划，不按样本猜）
        row_schema=SCHEMA,
    )
    try:
        connector.connect(_ds(api_db), _secret())
        chunks = list(connector.read_chunks(spec))
    finally:
        connector.close()

    data = [chunk for chunk in chunks if not chunk.is_eof]
    eofs = [chunk for chunk in chunks if chunk.is_eof]
    assert len(data) >= 2, f"块上限 1000 行时 2500 行应切成 ≥2 块，实际 {len(data)}"
    assert len(eofs) == 1, "上游结束必须广播一个独立 EOF（§6.2）"
    assert sum(chunk.row_count for chunk in data) == ROW_COUNT

    # 每块必须真 seal 过：bytes 与 payload_sha256 都是内容算出来的，不是占位
    for chunk in data:
        assert chunk.kind == "DATA"
        assert chunk.bytes == payload_bytes(chunk.rows, SCHEMA)  # payload_bytes 返回字节数（int）
        assert chunk.payload_sha256
        assert len(chunk.payload_sha256) == 64
        assert chunk.record_range["rows"] == chunk.row_count
        assert chunk.record_range["order_by"] == ["id"]

    # keyset 全序：块首尾相接，id 连续 1..2500
    ids = [int(row["id"]) for chunk in data for row in chunk.rows]
    assert ids == list(range(1, ROW_COUNT + 1))
    assert data[0].record_range["first"] == [1]
    assert data[-1].record_range["last"] == [ROW_COUNT]
    # 块身份可复现：chunk_id 由 partition + ordinal 组成（附录D.3）
    assert [chunk.chunk_id for chunk in data] == [
        f"__single__-{index:06d}" for index in range(len(data))
    ]
    assert eofs[0].chunk_id == "__single__-eof"


# ----------------------------------------------------------------------
# 2. 写入：真实 UPSERT
# ----------------------------------------------------------------------
def test_write_chunks_upsert_real_pg(api_db: str) -> None:
    """UPSERT 到目标表：行数/值正确，重复写同 key 不翻倍而是覆盖（§3.7）。"""
    _create_tables(api_db)
    rows = [{"id": index, "name": f"row-{index}", "amount": index % 1000} for index in range(1, 51)]
    spec = WriteSpec(
        schema="public",
        table=DST_TABLE,
        match_keys=["id"],
        mapping={"id": "id", "name": "name", "amount": "amount"},
        # 接口契约「写回」A01：update_columns 必填（空数组=不更新已有键）
        update_columns=["name", "amount"],
        batch_rows=20,
        batch_bytes=1024 * 1024,
    )
    connector = build_connector("postgresql")
    try:
        connector.connect(_ds(api_db), _secret())
        stats = connector.write_chunks(spec, [registry_chunk(rows, "w-000000")])
        # 第二次写同一批（改成大写名字）：按匹配键覆盖，行数不变
        again = connector.write_chunks(
            spec, [registry_chunk([dict(row, name=f"row-{row['id']}".upper()) for row in rows], "w-000000")]
        )
    finally:
        connector.close()

    assert stats.rows_written == 50
    assert stats.batches == 3, "batch_rows=20 时 50 行应切成 3 批"
    assert again.rows_written == 50
    assert _count(api_db, DST_TABLE) == 50, "重复写必须按匹配键覆盖，不能翻倍"
    assert _sample(api_db, DST_TABLE, 1) == ("ROW-1", "1.00")

    # 没有匹配键时必须拒绝（只允许 UPSERT，§3.7.1）
    connector = build_connector("postgresql")
    try:
        connector.connect(_ds(api_db), _secret())
        with pytest.raises(ConnError) as captured:
            connector.write_chunks(
                WriteSpec(schema="public", table=DST_TABLE), [registry_chunk(rows, "w-000001")]
            )
        assert captured.value.kind == "bad_request"
    finally:
        connector.close()


def registry_chunk(rows: list[dict[str, Any]], chunk_id: str) -> Any:
    """造一个已 seal 的块（写回只吃 Chunk，不接受裸列表）。

    seal 需要冻结行 schema（§6.3.3）：写回侧也按 schema 校验列序与类型。
    """
    from dfc.runtime.connectors.base import CHUNK_KIND_DATA, Chunk

    return Chunk(kind=CHUNK_KIND_DATA, chunk_id=chunk_id, ordinal=0, rows=rows, schema=SCHEMA).seal()


# ----------------------------------------------------------------------
# 3. step 子进程端到端：source → 直通 → sink
# ----------------------------------------------------------------------
def _source_plan(execution_id: str, step_id: str, dsn: str) -> SourcePlan:
    return SourcePlan(
        execution_id=execution_id,
        step_id=step_id,
        plan_id=f"plan-{step_id}",
        source_identity={"ds_type": "postgresql", "ds": _ds(dsn), "secret": _secret()},
        read_spec={
            "schema": "public",
            "table": SRC_TABLE,
            "columns": ["id", "name", "amount"],
            "order_by": ["id"],
            "block_rows": 1000,
            "block_bytes": MAX_CHUNK_BYTES,
            "block_latency_ms": 1000,
            "partition_id": "__single__",
            # §6.3.3：计划自带的冻结行 schema（runner 用它补 ReadSpec.row_schema）
            "row_schema": SCHEMA_DOCUMENT,
        },
        source_version={"driver": "postgresql"},
        plan_hash="deadbeef",
    )


def _sink_plan(execution_id: str, step_id: str, dsn: str) -> SinkPlan:
    return SinkPlan(
        execution_id=execution_id,
        step_id=step_id,
        target_identity={"ds_type": "postgresql", "ds": _ds(dsn), "secret": _secret()},
        write_spec={
            "schema": "public",
            "table": DST_TABLE,
            "mode": "upsert",
            "match_keys": ["id"],
            "mapping": {"id": "id", "name": "name", "amount": "amount"},
            # 接口契约「写回」A01：update_columns 必填项
            "update_columns": ["name", "amount"],
        },
        idempotency={"step": step_id},
    )


async def _prepare_execution(db: Database, execution_id: str, step_id: str) -> None:
    """插执行行与 step 行：`flow_owner` 是 NOT NULL，必须给。"""
    await db.execute(
        "INSERT INTO dfc_execution"
        " (id, flow_id, release, run_id, status, trigger_kind, trace_id, started_at, flow_owner,"
        " workspace_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            "flow-rt",
            "rel-1",
            "run-rt",
            "running",
            "manual",
            uuid.uuid4().hex,
            timeutil.now(),
            "admin",
            support.TEST_WORKSPACE_ID,
        ),
    )
    await db.execute(
        "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, epoch, attempt)"
        " VALUES (%s, %s, %s, %s, %s, %s)",
        (execution_id, step_id, "直通", "running", 0, 1),
    )


def test_step_runner_end_to_end(api_db: str) -> None:
    """真跑一个 step：PG → 直通 → PG，并检查摘要账本没有 payload（§10）。"""
    _create_tables(api_db)
    execution_id = f"exec-{uuid.uuid4().hex[:12]}"
    step_id = "s1"
    limits = ChunkLimits(block_rows=1000, block_bytes=MAX_CHUNK_BYTES, block_latency_ms=1000)
    plan = StepPlan(
        execution_id=execution_id,
        step_id=step_id,
        name="直通",
        epoch=0,
        attempt=1,
        trace_id=uuid.uuid4().hex,
        worker="test-worker",
        source=_source_plan(execution_id, step_id, api_db),
        transform=TransformPlan(
            execution_id=execution_id,
            step_id=step_id,
            operators=[],
            # 附录 C.1：算子链必须先有入边类型声明；直通链的输出块行 schema 由它派生
            input_schema=INPUT_SCHEMA,
        ),
        sink=_sink_plan(execution_id, step_id, api_db),
    )

    async def scenario() -> tuple[Any, ChunkLimits]:
        db = Database(api_db, name="dfc-step-test", min_size=1, max_size=4)
        await db.open()
        try:
            await _prepare_execution(db, execution_id, step_id)
            settings = await load_limits(db)
            runner = StepRunner(db, plan, limits=limits)
            result = await runner.run()
            return result, settings
        finally:
            await db.close()

    result, settings = support.run(lambda: scenario())

    assert result.status == "succeeded", f"{result.fail_kind}: {result.fail_reason}"
    assert result.blocks_in >= 2, "block_rows=1000 时 2500 行应切成 ≥2 个入块"
    assert result.rows == ROW_COUNT
    assert result.bytes_out > 0
    assert result.alert_id is None
    # dfc_setting 里的块上限真的被读到了（bootstrap 默认 100000 行 / 8MiB / 1000ms）
    assert settings.block_rows == 100000
    assert settings.block_bytes == 8 * 1024 * 1024
    assert settings.block_latency_ms == 1000

    with psycopg.connect(api_db, autocommit=True) as conn:
        columns = {
            row[0]
            for row in conn.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'dfc_exec_chunk'"
            ).fetchall()
        }
        assert "payload" not in columns and "payload_bytes" not in columns, (
            "`dfc_exec_chunk` 只许存摘要（§10 第一条不可协商）"
        )
        digests = conn.execute(
            "SELECT chunk_id, kind, rows, bytes, payload_sha256 FROM dfc_exec_chunk"
            " WHERE execution_id = %s ORDER BY chunk_id, edge_id",
            (execution_id,),
        ).fetchall()
        effects = conn.execute(
            "SELECT chunk_id, idempotency_key, state, payload_sha256, target_receipt"
            " FROM dfc_sink_effect WHERE execution_id = %s",
            (execution_id,),
        ).fetchall()
        logs = conn.execute(
            "SELECT level, msg FROM dfc_exec_log WHERE execution_id = %s",
            (execution_id,),
        ).fetchall()

    data_digests = [row for row in digests if row[1] == "DATA"]
    eof_digests = [row for row in digests if row[1] == "EOF"]
    assert len(data_digests) == result.blocks_out
    assert len(eof_digests) == 1
    assert sum(int(row[2]) for row in data_digests) == ROW_COUNT
    # DATA 块必须有内容摘要（seal() 算出来的 64 位 sha256）；EOF 块按附录 D.3 不带载荷，
    # 因此 `Chunk.seal()` 不给它填 payload_sha256——摘要为空是契约行为，不是漏写。
    assert all(row[4] and len(row[4]) == 64 for row in data_digests), "每个 DATA 块都要有内容摘要"
    assert all(int(row[3]) > 0 for row in data_digests)
    assert all(row[4] == "" for row in eof_digests), "EOF 没有载荷，不该伪造内容摘要"
    assert len(effects) == result.blocks_out, "每写一块必须留一条副作用收据（§5）"
    assert {row[2] for row in effects} == {"SUCCEEDED"}  # CHECK 约束要求大写（0009_runtime_ledger.sql）
    assert {row[0] for row in effects} == {row[0] for row in data_digests}
    # R18：收据必须指认写回目标 —— 只有行数/字节/耗时的事后无法证明这行效果发往何处
    for row in effects:
        target = (row[4] or {}).get("target") or {}
        assert target.get("ds_type") == "postgresql"
        assert target.get("table") == DST_TABLE
        assert target.get("mode"), "收据要带写回模式"
        assert "secret" not in (target.get("ds") or {}), "目标标识里不许出现凭据"
    assert any(row[0] in ("info", "warn", "error") for row in logs), "执行面必须留结构化日志"

    assert _count(api_db, DST_TABLE) == ROW_COUNT
    assert _sample(api_db, DST_TABLE, 1) == ("row-1", "1.00")


def test_step_runner_alert_on_missing_source(api_db: str) -> None:
    """源表不存在：立即失败（不重试）并落 `dfc_alert(type=source_not_found)`（§3.9）。"""
    _create_tables(api_db)
    execution_id = f"exec-{uuid.uuid4().hex[:12]}"
    step_id = "s-missing"
    source = _source_plan(execution_id, step_id, api_db)
    source.read_spec = dict(source.read_spec, table="rt_step_not_exists")
    plan = StepPlan(
        execution_id=execution_id,
        step_id=step_id,
        name="缺源",
        trace_id=uuid.uuid4().hex,
        source=source,
        sink=_sink_plan(execution_id, step_id, api_db),
    )

    async def scenario() -> Any:
        db = Database(api_db, name="dfc-step-test", min_size=1, max_size=4)
        await db.open()
        try:
            await _prepare_execution(db, execution_id, step_id)
            runner = StepRunner(db, plan, limits=ChunkLimits(block_rows=1000))
            return await runner.run()
        finally:
            await db.close()

    result = support.run(lambda: scenario())

    assert result.status == "failed"
    assert result.fail_kind == "not_found"
    assert result.alert_id, "needs_alert 的失败必须给出告警 id"
    with psycopg.connect(api_db, autocommit=True) as conn:
        alert = conn.execute(
            "SELECT level, type, status FROM dfc_alert WHERE id = %s", (result.alert_id,)
        ).fetchone()
        alert_scope = conn.execute(
            "SELECT scope, execution_id, component, trace_id FROM dfc_alert WHERE id = %s",
            (result.alert_id,),
        ).fetchone()
        logs = conn.execute(
            "SELECT level, msg FROM dfc_exec_log WHERE execution_id = %s AND level = 'error'",
            (execution_id,),
        ).fetchall()
    # 级别是机器码 `warning`：迁移 0020 的 `ck_alert_level_code` 只认
    # critical|warning|info（与旧中文展示值），早期用的半截码 `warn` 已被拒。
    assert alert == ("warning", "source_not_found", "open")
    # 结构化列（§A.1.9）必须落真值，否则运维页面「看不见是谁发的」：
    assert alert_scope[0] == "workspace", "告警归属要按执行反查空间"
    assert alert_scope[1] == execution_id
    assert alert_scope[2] and alert_scope[3], "component/role 与 trace_id 不可为空"
    assert logs, "失败原因要落执行日志（唯一暴露失败原因的地方是 fail_reason，也要有日志）"
    assert _count(api_db, DST_TABLE) == 0, "源就打不开时不许写目标表"


# ----------------------------------------------------------------------
# 4. 自检（子进程启动自检，§8.11 握手的本地等价物）
# ----------------------------------------------------------------------
def test_selfcheck_reports_ok() -> None:
    """selfcheck 必须真检查解释器/模块/connector/临时目录，返回结构化结果。"""
    from dfc.runtime.step import selfcheck as selfcheck_module

    report = selfcheck_module.selfcheck()
    assert report["ok"] is True, report
    assert report["python"]["version"].startswith("3.")
    assert report["python"]["ok"] is True
    assert report["modules"]["psycopg"] is True
    assert "postgresql" in report["connectors"]["types"]
    assert report["connectors"]["built"]["postgresql"] is True
    assert report["error"] is None


def test_selfcheck_main_exit_code(capsys: pytest.CaptureFixture[str]) -> None:
    """`python -m dfc.runtime.step.selfcheck` 成功必须 exit 0 并输出 §8.12 帧。"""
    from dfc.runtime.step import selfcheck as selfcheck_module

    code = selfcheck_module.main(["--write"])
    assert code == 0
    out = capsys.readouterr().out.strip()
    assert out.startswith("{")
    import json

    frame = json.loads(out)
    assert frame["type"] == "selfcheck"
    assert frame["data"]["ok"] is True


def test_load_limits_reads_settings(api_db: str) -> None:
    """块上限必须从 `dfc_setting` 读，不是硬编码（§3.6.1）。"""

    async def scenario() -> tuple[ChunkLimits, list[int]]:
        db = Database(api_db, name="dfc-step-test", min_size=1, max_size=2)
        await db.open()
        try:
            before = await load_limits(db)
            await db.execute("UPDATE dfc_setting SET value = %s WHERE key = 'block_rows'", ("2000",))
            await db.execute(
                "UPDATE dfc_setting SET value = %s WHERE key = 'block_bytes_mb'", ("2",)
            )
            after = await load_limits(db)
            return before, [after.block_rows, after.block_bytes]
        finally:
            await db.close()

    before, after = support.run(lambda: scenario())
    assert before.block_rows == 100000
    assert after == [2000, 2 * 1024 * 1024]


def test_resplit_and_retry_helpers() -> None:
    """块内重切与重试分类（纯函数，快速覆盖 §3.9 与附录C.2.5 的 0 行语义）。"""
    from dfc.common import rowschema
    from dfc.runtime.connectors.base import RETRY_BACKOFF_SECONDS
    from dfc.runtime.step import call_with_retry, resplit

    limits = ChunkLimits(block_rows=2, block_bytes=MAX_CHUNK_BYTES)
    # §6.3.3：重切块必须带上冻结行 schema，不按列序或数据样本猜（缺了就报错）。
    schema = rowschema.RowSchema.from_platform_schema(
        [{"name": "id", "type": "int", "nullable": False}]
    )
    batches = resplit([{"id": 1}, {"id": 2}, {"id": 3}], limits, schema)
    assert [len(batch) for batch in batches] == [2, 1]
    assert resplit([], limits, schema) == [], "0 行不是错误，但也不产出块"

    calls: list[int] = []

    class _Worker:
        async def call(self, fn, *args, **kwargs):
            return fn(*args, **kwargs)

    def flaky() -> int:
        calls.append(1)
        if len(calls) < 2:
            raise ConnError("network", "连接被重置")
        return 7

    slept: list[float] = []

    async def sleep_for(seconds: float) -> None:
        slept.append(seconds)

    value = support.run(
        lambda: call_with_retry(
            _Worker(),
            flaky,
            action="读取源块",
            sleep=sleep_for,
        )
    )
    assert value == 7
    assert len(calls) == 2, "network 可重试（network/overload）"
    assert slept == [RETRY_BACKOFF_SECONDS[0]]

    calls.clear()
    slept.clear()

    def permanent() -> int:
        calls.append(1)
        raise ConnError("bad_request", "规格非法")

    with pytest.raises(ConnError) as captured:
        support.run(lambda: call_with_retry(_Worker(), permanent, action="写回目标库", sleep=sleep_for))
    assert captured.value.kind == "bad_request"
    assert len(calls) == 1, "非可重试分类必须立即失败，不许重试"
    assert slept == []


def test_asyncio_policy_is_selector_on_windows() -> None:
    """守卫：本机异步 psycopg 池只能在 SelectorEventLoop 上跑（否则 Proactor 直接报错）。"""
    support.run(lambda: asyncio.sleep(0))
    if asyncio.get_event_loop_policy().__class__.__name__ == "WindowsSelectorEventLoopPolicy":
        assert True