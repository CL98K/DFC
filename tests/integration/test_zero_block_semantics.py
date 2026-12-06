"""D-245「ZERO 块语义」收口：零产出只是控制面完成事实，不是第三种块。

裁定原文（`docs/design/数据源块切分设计.md:52`）：「`ZERO` 只是零输出的控制面完成事实名称，
不是第三种外部 kind，也不是一条空 DATA……完成零输出不插入 source/transform/edge ZERO 行、
不调用 publish、不伪造 PubAck/broker sequence，也不预留任何输出边 message/wire/payload
预算。」以及 `docs/design/数织云DFC架构设计.md:3735`：「新 source、transform 和 edge 均不
生产 ZERO 块；新 source/edge 写入拒绝 ZERO……历史 DDL 的 ZERO 枚举只用于兼容已有记录，
不是新写许可。」

本文件锁四件事（都是真实 PG，无 mock）：

1. 零输出落 COMPLETE 事实：`dfc_transform_input` 一行，`output_manifest=[]`、
   `output_count=0`、`manifest_sha256=canonical_digest([])`、`state='COMPLETE'`；
   同一组父块重复调用不新增行（幂等）。
2. 零输出**不**产生任何 `ZERO` 行（三张块表全查），也不占 `output_index`。
3. `output_index` 是持久分配：进程内游标从 0 重来时，第二个输出块不能撞主键被静默丢弃；
   重放同一个 `output_chunk_id` 取回原序号，不重新分配。
4. 迁移 `0089_zero_block_write_guard.sql` 把「拒绝新写 ZERO」变成 PG 强制（NOT VALID，
   历史行只读保留）。

测试库由 `tests/conftest.py::api_db` 每次清场，不写开发库 `dfc`。
"""

from __future__ import annotations

from typing import Any

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict

import support

from dfc.common import jsonx, rowschema
from dfc.runtime.connectors.base import MAX_CHUNK_BYTES
from dfc.runtime.step import (
    ChunkLimits,
    SinkPlan,
    SourcePlan,
    StepPlan,
    StepRunner,
    TransformPlan,
    store,
)
from dfc.store.pg import Database

EXEC = "exe_zero"
STEP = "s1"
ZERO_TABLES = (
    # (表, 列名, 附加 WHERE)
    ("dfc_exec_chunk", "kind"),
    ("dfc_transform_chunk", "output_kind"),
    ("dfc_edge_chunk", "kind"),
)


# --------------------------------------------------------------------------- #
# 种子：一条 execution + 一个 step（块表/输入账都有 FK 指过来）
# --------------------------------------------------------------------------- #
def _seed(dsn: str) -> None:
    statements = [
        (
            "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind,"
            " trace_id, started_at, flow_owner, workspace_id)"
            " VALUES (%s, %s, %s, %s, %s, 'cron', %s, now(), %s, %s)"
            " ON CONFLICT (id) DO NOTHING",
            (EXEC, "flw_zero", "v1", "run_zero", "running", "trace-zero", "admin", "ws_test"),
        ),
        (
            "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, epoch, attempt)"
            " VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING",
            (EXEC, STEP, "过滤", "running", 0, 1),
        ),
    ]
    with psycopg.connect(dsn, autocommit=True) as conn:
        for sql, params in statements:
            conn.execute(sql, params)


def _run(dsn: str, scenario) -> Any:
    _seed(dsn)
    return support.run(lambda: scenario(dsn))


async def _zero_rows(db: Database) -> dict[str, int]:
    counts: dict[str, int] = {}
    for table, column in ZERO_TABLES:
        value = await db.fetch_value(
            f"SELECT count(*) FROM {table} WHERE execution_id = %s AND {column} = 'ZERO'",
            (EXEC,),
        )
        counts[table] = int(value or 0)
    return counts


# --------------------------------------------------------------------------- #
# 1. 零产出 → COMPLETE 事实，不是 ZERO 块
# --------------------------------------------------------------------------- #
def test_zero_output_writes_complete_fact_not_zero_block(api_db):
    async def scenario(dsn):
        async with Database(dsn, name="t215-zero", min_size=1, max_size=2) as db:
            identity = await store.record_transform_completion(
                db,
                execution_id=EXEC,
                step_id=STEP,
                partition_id="__single__",
                parent_chunk_ids=["src-c1"],
                attempt=1,
                epoch=0,
                trace_id="trace-zero",
            )

            rows = await db.fetch_all(
                "SELECT input_identity, parent_chunk_ids, output_manifest, output_count,"
                " manifest_sha256, state FROM dfc_transform_input"
                " WHERE execution_id = %s AND step_id = %s",
                (EXEC, STEP),
            )
            assert len(rows) == 1, rows
            row = rows[0]
            # 冻结的空清单 + 规范摘要（设计 :52「冻结 output_manifest=[]、output_count=0
            # 及空清单规范摘要」）
            assert row["output_manifest"] == [], row["output_manifest"]
            assert row["output_count"] == 0, row["output_count"]
            assert row["manifest_sha256"] == jsonx.canonical_digest([]), row["manifest_sha256"]
            assert row["state"] == "COMPLETE", row["state"]
            assert row["parent_chunk_ids"] == ["src-c1"], row["parent_chunk_ids"]
            # 身份前缀刻意避开 adopt_input 的资源清单前缀（那是 task-216 的绑定身份）
            assert row["input_identity"] == identity
            assert identity.startswith(store.TRANSFORM_COMPLETION_IDENTITY + ":"), identity
            assert not identity.startswith("dfc.transform_input.v1:"), identity

            # 不插 ZERO 行、不占输出号、不写任何块账
            assert await _zero_rows(db) == {table: 0 for table, _ in ZERO_TABLES}
            assert int(await db.fetch_value("SELECT count(*) FROM dfc_transform_chunk")) == 0
            assert int(await db.fetch_value("SELECT count(*) FROM dfc_edge_chunk")) == 0

    _run(api_db, scenario)


def test_zero_output_completion_is_idempotent(api_db):
    """同一组父块重放（新 attempt/epoch）不新增行——零产出不因重派而翻倍。"""

    async def scenario(dsn):
        async with Database(dsn, name="t215-zero-idem", min_size=1, max_size=2) as db:
            first = await store.record_transform_completion(
                db,
                execution_id=EXEC,
                step_id=STEP,
                partition_id="__single__",
                parent_chunk_ids=["src-c1"],
                attempt=1,
                epoch=0,
            )
            second = await store.record_transform_completion(
                db,
                execution_id=EXEC,
                step_id=STEP,
                partition_id="__single__",
                parent_chunk_ids=["src-c1"],
                attempt=2,
                epoch=0,
            )
            assert first == second
            count = await db.fetch_value(
                "SELECT count(*) FROM dfc_transform_input"
                " WHERE execution_id = %s AND step_id = %s",
                (EXEC, STEP),
            )
            assert int(count) == 1, count

            # 不同父块是另一条事实（不能合并成一行）
            other = await store.record_transform_completion(
                db,
                execution_id=EXEC,
                step_id=STEP,
                partition_id="__single__",
                parent_chunk_ids=["src-c2"],
                attempt=1,
                epoch=0,
            )
            assert other != first
            assert int(
                await db.fetch_value(
                    "SELECT count(*) FROM dfc_transform_input WHERE execution_id = %s",
                    (EXEC,),
                )
            ) == 2

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 2. output_index 持久分配：进程内游标重置不能丢块
# --------------------------------------------------------------------------- #
async def _record(db: Database, *, output_chunk_id: str, output_index: int, attempt: int = 1):
    await store.record_transform_chunk(
        db,
        execution_id=EXEC,
        step_id=STEP,
        partition_id="__single__",
        output_index=output_index,
        attempt=attempt,
        epoch=0,
        parent_chunk_ids=["src-c1"],
        output_kind="DATA",
        output_chunk_id=output_chunk_id,
        payload_sha256="a" * 64,
        payload_bytes=10,
        row_count=1,
        payload=b"x",
    )


def test_output_index_is_persistent_not_process_cursor(api_db):
    """两个输出块都传 `output_index=0`（模拟重派后内存游标从 0 重来）→ 必须都落库。"""

    async def scenario(dsn):
        async with Database(dsn, name="t215-idx", min_size=1, max_size=2) as db:
            await _record(db, output_chunk_id="src-c1-o000", output_index=0)
            # 第二个块：`StepRunner._output_index` 若还是 0，这里传进来就是 0
            await _record(db, output_chunk_id="src-c1-o001", output_index=0)

            rows = await db.fetch_all(
                "SELECT output_chunk_id, output_index FROM dfc_transform_chunk"
                " WHERE execution_id = %s AND step_id = %s ORDER BY output_index",
                (EXEC, STEP),
            )
            assert [r["output_chunk_id"] for r in rows] == ["src-c1-o000", "src-c1-o001"], rows
            assert [int(r["output_index"]) for r in rows] == [0, 1], rows

    _run(api_db, scenario)


def test_replayed_output_chunk_keeps_original_index(api_db):
    """重放同一个 output_chunk_id 取回原序号，不重新分配、不新插行。"""

    async def scenario(dsn):
        async with Database(dsn, name="t215-replay", min_size=1, max_size=2) as db:
            await _record(db, output_chunk_id="src-c1-o000", output_index=0)
            await _record(db, output_chunk_id="src-c1-o001", output_index=1)

            replayed = await store.allocate_output_index(
                db,
                execution_id=EXEC,
                step_id=STEP,
                partition_id="__single__",
                output_chunk_id="src-c1-o000",
            )
            assert replayed == 0, replayed

            await _record(db, output_chunk_id="src-c1-o000", output_index=0, attempt=2)
            count = await db.fetch_value(
                "SELECT count(*) FROM dfc_transform_chunk WHERE execution_id = %s",
                (EXEC,),
            )
            assert int(count) == 2, count

            fresh = await store.allocate_output_index(
                db,
                execution_id=EXEC,
                step_id=STEP,
                partition_id="__single__",
                output_chunk_id="src-c1-o002",
            )
            assert fresh == 2, fresh

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 3. 迁移 0089：新写 ZERO 必须被 PG 拒绝，历史行仍可只读
# --------------------------------------------------------------------------- #
def test_zero_kind_is_rejected_by_write_guard(api_db):
    async def scenario(dsn):
        async with Database(dsn, name="t215-guard", min_size=1, max_size=2) as db:
            # DATA 照旧可写（收窄没有误伤正常写入）
            await store.record_chunk(
                db,
                execution_id=EXEC,
                step_id=STEP,
                chunk_id="src-c1",
                kind="DATA",
                payload_sha256="b" * 64,
                rows=1,
                bytes_=8,
                attempt=1,
                epoch=0,
                trace_id="trace-zero",
            )
            # ZERO 被 0089 的新约束拒绝
            with pytest.raises(psycopg.errors.CheckViolation):
                await store.record_chunk(
                    db,
                    execution_id=EXEC,
                    step_id=STEP,
                    chunk_id="src-c2",
                    kind="ZERO",
                    payload_sha256="c" * 64,
                    rows=0,
                    bytes_=0,
                    attempt=1,
                    epoch=0,
                    trace_id="trace-zero",
                )
            # 三条新约束都在（且都是 NOT VALID：不为历史行做全表校验）
            rows = await db.fetch_all(
                "SELECT conname, convalidated FROM pg_constraint"
                " WHERE conname IN ('ck_exec_chunk_kind_no_zero',"
                " 'ck_transform_chunk_output_kind_no_zero', 'ck_edge_chunk_kind_no_zero')"
                " ORDER BY conname"
            )
            assert [r["conname"] for r in rows] == [
                "ck_edge_chunk_kind_no_zero",
                "ck_exec_chunk_kind_no_zero",
                "ck_transform_chunk_output_kind_no_zero",
            ], rows
            assert all(r["convalidated"] is False for r in rows), rows
            # 拒绝 ZERO 后仍是一行 DATA
            assert int(await db.fetch_value("SELECT count(*) FROM dfc_exec_chunk")) == 1

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 4. 真跑一个 step：filter 把每行都滤掉 → 走 runner 的零输出分支
#    上面几条用例只锁 `store.*` 的函数边界；这一条才锁「runner 真的会调它」。
# --------------------------------------------------------------------------- #
Z215_SRC = "z215_src"
Z215_DST = "z215_dst"
Z215_ROWS = 12

def _io_tree(fields):
    """input_schema 走现行 io-tree 合同（structure + mapping），旧 fields 已被拒绝。"""
    return {"structure": support.io_structure(fields), "mapping": support.io_mapping(fields)}



def _ds(dsn: str) -> dict[str, Any]:
    info = conninfo_to_dict(dsn)
    return {
        "type": "postgresql",
        "ds_type": "postgresql",
        "config": {
            "host": info.get("host", "127.0.0.1"),
            "port": int(info.get("port", 5432)),
            "db_name": info.get("dbname", "dfc_test_zero"),
            "user": info.get("user", "postgres"),
            "ssl": False,
        },
    }


def _secret() -> str:
    return support.pg_password() or ""


def _make_tables(dsn: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f'DROP TABLE IF EXISTS "{Z215_SRC}"')
        conn.execute(f'DROP TABLE IF EXISTS "{Z215_DST}"')
        conn.execute(
            f'CREATE TABLE "{Z215_SRC}" ('
            " id integer PRIMARY KEY, name text NOT NULL, amount numeric(12,2) NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{Z215_SRC}" (id, name, amount) '
            f"SELECT g, 'row-' || g, (g)::numeric(12,2) FROM generate_series(1, {Z215_ROWS}) AS g"
        )
        conn.execute(
            f'CREATE TABLE "{Z215_DST}" ('
            " id integer PRIMARY KEY, name text NOT NULL, amount numeric(12,2) NOT NULL)"
        )


def test_filter_dropping_every_row_writes_complete_fact(api_db):
    """`filter` 把整块都滤掉时：落 COMPLETE 事实、不写 sink、不写任何块账。"""
    _make_tables(api_db)
    limits = ChunkLimits(block_rows=1000, block_bytes=MAX_CHUNK_BYTES, block_latency_ms=1000)
    plan = StepPlan(
        execution_id=EXEC,
        step_id=STEP,
        name="全过滤",
        epoch=0,
        attempt=1,
        trace_id="trace-zero",
        worker="test-worker",
        source=SourcePlan(
            execution_id=EXEC,
            step_id=STEP,
            plan_id=f"plan-{STEP}",
            source_identity={"ds_type": "postgresql", "ds": _ds(api_db), "secret": _secret()},
            read_spec={
                "schema": "public",
                "table": Z215_SRC,
                "columns": ["id", "name", "amount"],
                "order_by": ["id"],
                "block_rows": 1000,
                "block_bytes": MAX_CHUNK_BYTES,
                "block_latency_ms": 1000,
                "partition_id": "__single__",
                # 源块的行 schema 只能来自发布快照冻结的 `read_spec.row_schema`
                # （§6.3.3）：封块要绑定的行 schema 是封闭联合，缺了就明确失败。
                "row_schema": rowschema.RowSchema.from_platform_schema(
                    [
                        {"name": "id", "type": "int", "nullable": False},
                        {"name": "name", "type": "string", "nullable": False},
                        {"name": "amount", "type": "decimal(12,2)", "nullable": False},
                    ]
                ).document,
            },
            source_version={"driver": "postgresql"},
            plan_hash="deadbeef",
        ),
        transform=TransformPlan(
            execution_id=EXEC,
            step_id=STEP,
            operators=[{"op": "filter", "expr": "$.id > 999999"}],
            input_schema=_io_tree(
                [
                    {"name": "id", "type": "int"},
                    {"name": "name", "type": "string"},
                    # 类型必须显式给到精度/标度：封块要绑定的行 schema 是封闭联合
                    # （§6.3.3），`decimal` 不带精度无法定案，只能明确报错。
                    {"name": "amount", "type": "decimal(12,2)"},
                ]
            ),
        ),
        sink=SinkPlan(
            execution_id=EXEC,
            step_id=STEP,
            target_identity={"ds_type": "postgresql", "ds": _ds(api_db), "secret": _secret()},
            write_spec={
                "schema": "public",
                "table": Z215_DST,
                "mode": "upsert",
                "match_keys": ["id"],
                "mapping": {"id": "id", "name": "name", "amount": "amount"},
            },
            idempotency={"step": STEP},
        ),
    )

    async def scenario(dsn):
        async with Database(dsn, name="t215-runner", min_size=1, max_size=2) as db:
            runner = StepRunner(db, plan, limits=limits)
            result = await runner.run()
            assert result.status == "succeeded", result
            assert result.blocks_in == 1, result
            assert result.blocks_out == 0, result
            assert result.rows == 0, result

            rows = await db.fetch_all(
                "SELECT output_manifest, output_count, manifest_sha256, state"
                " FROM dfc_transform_input WHERE execution_id = %s AND step_id = %s",
                (EXEC, STEP),
            )
            assert len(rows) == 1, rows
            assert rows[0]["output_manifest"] == [], rows[0]
            assert rows[0]["output_count"] == 0, rows[0]
            assert rows[0]["manifest_sha256"] == jsonx.canonical_digest([]), rows[0]
            assert rows[0]["state"] == "COMPLETE", rows[0]

            # 零产出既没有 ZERO 行，也没有 transform 输出块；sink 也没收到东西
            assert await _zero_rows(db) == {table: 0 for table, _ in ZERO_TABLES}
            assert int(await db.fetch_value("SELECT count(*) FROM dfc_transform_chunk")) == 0

    _run(api_db, scenario)
    with psycopg.connect(api_db, autocommit=True) as conn:
        assert int(conn.execute(f'SELECT count(*) FROM "{Z215_DST}"').fetchone()[0]) == 0
