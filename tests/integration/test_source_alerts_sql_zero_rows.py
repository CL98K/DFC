"""SQL 内存源「零行 / 失败回滚」→ source_alerts → 父情况收口（D-115 集成）。

合同依据（先读的外部口径）：
- `docs/design/接口契约.md:2000` / `:2024` —— `source.no_data` 的唯一 active 键是
  ``(execution_id, resource_id, type='source.no_data')``，`step_id` 只进 detail；
  收口只认「有新记录到达」（`data_resumed`）与「监测结束」（`monitoring_ended`）。
- `docs/design/可观测性.md:210` —— 告警必须来自真实观测；PG 不可用不得假报。
- `docs/design/未决项.md:57` —— 成功空读要成为「空」的证据，前提是全部分片已分配、
  健康、事实新鲜、未暂停、未背压；缺观测一律 unknown。

本文件验证「**零观测不平行**」：

1. 真实 SQL 源（本库内的内存表）读到 0 行时，connector 只产出 EOF 块、总
   ``row_count == 0``，并且**不产生** ``read_facts``（SQL 是批式源，没有逐分区轮询
   事实）；执行账本照实记 ``rows=0``，但 ``observe_steps`` 只能得到 unknown ——
   一条 ``source.no_data`` 都不许落库。
2. 执行失败回滚：陈旧 epoch 的进度事件在事务里先插 IPC 收据、再更新 step 计数时
   撞上 ``StaleEpoch``，整个事务回滚 —— 该 event_seq 的收据不存在、``dfc_exec_step.rev``
   不变；回滚掉的零观测不参与后续判定，也不会把父 source 情况收口。
3. 正例去重：同一 source 两次「不同 event_seq 的 0 行」只维护一条 active 告警，
   id 与 revision 都不新增（按 source 去重，不是按 step/事件）。

另外断言：单分片读取失败（``records=None``）是 unknown，已开的 active 告警不被
「子信号错误」收口；只有真实来数（``records>0``）才收口为 ``data_resumed``。

降级说明（为什么不走端到端 HTTP / 真调度）：

- 告警读取没有真实 HTTP 接口：``grep -n "Alert" dfc/web/routes.py`` 无命中，
  ``tests/integration/test_alerts_api.py`` 自己要先把
  ``dfc/web/handlers/ext/alerts.py::ROUTES`` 桥接进路由表才能访问
  ``/api/v1/alerts``。本用例仍用 ``support.running_api`` 起真实 app 并断言
  ``/readyz`` 200（同一库、同一密钥环），告警状态直接断言服务层写入的真实
  ``dfc_alert`` 行。
- SQL 批式 connector 从不设置 ``read_facts``（``BaseConnector.read_facts`` 默认
  None，只有 kafka connector 赋值），所以「SQL 源零行」在生产里只能表现为
  ``rows=0`` + 无事实 = unknown；本用例因此分三段都用生产代码：
  (a) 真实 ``PostgresConnector.read_chunks`` 读空表，证明零行且无事实；
  (b) 真实 ``WorkerSupervisor._persist_event`` 把进度/事实落库（含真实事务回滚）；
  (c) 真实 ``SourceNoDataMonitor.load/observe/tick`` 从库里读出来判定并写告警。
"""

from __future__ import annotations

import psycopg
from psycopg.conninfo import conninfo_to_dict
from psycopg.types.json import Jsonb

import support
from dfc.runtime.connectors.base import ConnError, ReadSpec
from dfc.runtime.connectors.sql import PostgresConnector
from dfc.runtime.step.plan import StepPlan
from dfc.runtime.worker.supervisor import StaleEpoch, WorkerSupervisor
from dfc.services.exec.source_alerts import SourceNoDataMonitor
from dfc.store.pg import Database

EXECUTION_ID = "exe_sqlq"
FLOW_ID = "flw_sqlq"
WORKSPACE_ID = "ws_sqlq"
CATEGORY_ID = "cat_sqlq"
RESOURCE_ID = "src_sqlq"
TABLE = "dfc_sqlq_zero_rows"

#: 假时钟只作用于 `tick(now=...)` 与事实的 `observed_at`，两者同域（真实判定新鲜度）。
T0 = 1_000_000.0
#: 启动宽限 5s + 连续空闲超时 60s = 65s（`alert_threshold_sec` 由两者相加）。
GRACE_SEC = 5
TIMEOUT_SEC = 60

SNAPSHOT = {
    "nodes": [
        {
            "step_id": "s1",
            "name": "SQL 抽取",
            "role": "extract",
            "resource_id": RESOURCE_ID,
            "step_ids": ["s1", "s1b"],
            # 真实 SQL 批式源（`dfc/runtime/connectors/sql.py`）。
            "datasource_type": "postgresql",
            "read": {
                "ds_id": "ds_sqlq",
                "table": TABLE,
                "no_data_alert": {
                    "enabled": True,
                    "startup_grace_sec": GRACE_SEC,
                    "timeout_sec": TIMEOUT_SEC,
                    "severity": "critical",
                },
            },
        }
    ]
}


# ---------------------------------------------------------------------------
# 夹具：真实 SQL 源
# ---------------------------------------------------------------------------


def _connector_ds(dsn: str) -> tuple[dict, str]:
    """把测试库 DSN 转成 connector 的 `ds` + `secret`（口令只从 secret 来）。"""
    info = conninfo_to_dict(dsn)
    ds = {
        "id": "ds_sqlq",
        "config": {
            "host": info.get("host") or "127.0.0.1",
            "port": int(info.get("port") or 5432),
            "db_name": info.get("dbname") or "",
            "user": info.get("user") or "",
        },
    }
    return ds, info.get("password") or ""


def _read_empty_sql_source(dsn: str) -> None:
    """真实 connector 读一张 0 行的内存表：只有 EOF、0 行、无读取事实。

    「内存源」按项目现有做法落在测试库自身（UNLOGGED 表：写不进 WAL，进程/事务
    结束即丢，等价于内存表），DSN 指向 `dfc_test` 自身，不引入新依赖。
    """
    with psycopg.connect(dsn) as conn:
        conn.execute(f"CREATE UNLOGGED TABLE IF NOT EXISTS {TABLE} (id integer PRIMARY KEY)")
        conn.commit()

    ds, secret = _connector_ds(dsn)
    connector = PostgresConnector()
    connector.connect(ds, secret)
    try:
        spec = ReadSpec(schema="public", table=TABLE, partition_id="0")
        chunks = list(connector.read_chunks(spec))
        assert [chunk.kind for chunk in chunks] == ["EOF"], (
            f"空表读只应产出 EOF 块，实际 {[chunk.kind for chunk in chunks]}"
        )
        assert sum(chunk.row_count for chunk in chunks) == 0
        assert connector.read_facts is None, "SQL 批式源不得伪造逐分区读取事实"

        # 失败路径：表消失 → 真实 ConnError(not_found)，而不是空读。
        with psycopg.connect(dsn) as conn:
            conn.execute(f"DROP TABLE {TABLE}")
            conn.commit()
        try:
            list(connector.read_chunks(spec))
        except ConnError as exc:
            assert exc.kind == "not_found", (exc.kind, exc.message)
        else:  # pragma: no cover - 失败路径必须报错
            raise AssertionError("读取已消失的表必须抛 ConnError(not_found)")
    finally:
        connector.close()


def _seed(dsn: str) -> None:
    with psycopg.connect(dsn) as conn:
        conn.execute(
            "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at,"
            " member_revision, direction, module_type)"
            " VALUES (%s, '零行空间', 'active', 1, 'system', now(), 1, 'datasource', 'business')"
            " ON CONFLICT (id) DO NOTHING",
            (WORKSPACE_ID,),
        )
        conn.execute(
            "INSERT INTO dfc_asset_classification (id, workspace_id, name, shared, revision,"
            " created_by, created_at) VALUES (%s, %s, '默认分类', false, 1, 'system', now())"
            " ON CONFLICT DO NOTHING",
            (CATEGORY_ID, WORKSPACE_ID),
        )
        conn.execute(
            "INSERT INTO dfc_flow (id, name, status, owner, created_at, updated_at,"
            " workspace_id, category_id) VALUES (%s, '零行流程', 'published', 'admin',"
            " '2026-11-20 10:00:00', '2026-11-20 10:00:00', %s, %s) ON CONFLICT (id) DO NOTHING",
            (FLOW_ID, WORKSPACE_ID, CATEGORY_ID),
        )
        conn.execute(
            "INSERT INTO dfc_flow_release (flow_id, release, status, owner, snapshot_json,"
            " created_at, workspace_id) VALUES (%s, 'v1', 'running', 'admin', %s,"
            " '2026-11-20 10:00:00', %s) ON CONFLICT (flow_id, release) DO NOTHING",
            (FLOW_ID, Jsonb(SNAPSHOT), WORKSPACE_ID),
        )
        conn.execute(
            "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind,"
            " trace_id, started_at, flow_owner, workspace_id)"
            " VALUES (%s, %s, 'v1', %s, 'running', 'cron', %s, '2026-11-20 10:00:00',"
            " 'admin', %s) ON CONFLICT (id) DO NOTHING",
            (EXECUTION_ID, FLOW_ID, f"run_{EXECUTION_ID}", f"trace-{EXECUTION_ID}", WORKSPACE_ID),
        )
        for step_id, name in (("s1", "抽取 A"), ("s1b", "抽取 B")):
            conn.execute(
                "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, rows)"
                " VALUES (%s, %s, %s, 'running', 0) ON CONFLICT DO NOTHING",
                (EXECUTION_ID, step_id, name),
            )
        conn.commit()


# ---------------------------------------------------------------------------
# 断言辅助
# ---------------------------------------------------------------------------


async def _alerts(db, execution_id: str) -> list[dict]:
    return await db.fetch_all(
        "SELECT id, revision, level, condition_state, resolution_reason, resolved_at, ts,"
        " last_seen_at, safe_message, evidence_json"
        " FROM dfc_alert WHERE type = 'source.no_data' AND execution_id = %s ORDER BY ts",
        (execution_id,),
    )


async def _committed_seqs(db, step_id: str) -> list[int]:
    rows = await db.fetch_all(
        "SELECT event_seq FROM dfc_ipc_receipt"
        " WHERE execution_id = %s AND step_id = %s ORDER BY event_seq",
        (EXECUTION_ID, step_id),
    )
    return [int(row["event_seq"]) for row in rows]


async def _step_counters(db, step_id: str) -> dict:
    return await db.fetch_one(
        "SELECT rows, rev FROM dfc_exec_step WHERE execution_id = %s AND step_id = %s",
        (EXECUTION_ID, step_id),
    )


def _event(seq: int, *, read_facts: list[dict] | None = None) -> dict:
    """一条真实的子进程进度事件（形状见 `Supervisor._on_progress`）。

    `read_facts=None` 时**不写该键**，正是 SQL 批式 connector 上报的形状
    （`runner._current_read_facts()` 对没有事实的 connector 返回 None）。
    """
    data: dict = {
        "type": "counter",
        "event_seq": seq,
        "blocks_in": 0,
        "blocks_out": 0,
        "rows": 0,
        "chunk_id": f"c{seq}",
        "status": "running",
    }
    if read_facts is not None:
        data["read_facts"] = read_facts
    return data


def _fact(*, records: int | None = 0, poll_ok: bool = True, observed_at: float) -> dict:
    return {
        "partition": "0",
        "assigned": True,
        "poll_ok": poll_ok,
        "records": records,
        "paused": False,
        "backpressure": False,
        "observed_at": observed_at,
    }


# ---------------------------------------------------------------------------
# 用例
# ---------------------------------------------------------------------------


def test_sql_zero_rows_and_rollback_never_fabricate_alert(api_db: str) -> None:
    """零行/失败回滚 → unknown；父 source 只被「真实来数」收口。"""
    _read_empty_sql_source(api_db)
    _seed(api_db)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            ready = await api.get("/readyz", path_prefix="")
            assert ready.status == 200, ready.body
            assert ready.json["dependencies"]["database"]["state"] == "ok"

            async with Database(api_db) as db:
                supervisor = WorkerSupervisor(db, api_db, backend_seconds=5.0)
                monitor = await SourceNoDataMonitor.load(
                    db, EXECUTION_ID, workspace_id=WORKSPACE_ID, trace_id=f"trace-{EXECUTION_ID}"
                )
                assert monitor.enabled, "快照里的 no_data_alert 必须被冻进执行计划"

                async def _persist(step_id: str, seq: int, *, facts=None, epoch: int = 0):
                    await supervisor._persist_event(
                        StepPlan(execution_id=EXECUTION_ID, step_id=step_id, epoch=epoch),
                        _event(seq, read_facts=facts),
                        counters={"blocks_in": 0, "blocks_out": 0, "rows": 0},
                    )

                # (1) 真实 SQL 零行：账本记 rows=0，但没有读取事实 → 不许告警。
                for step_id in ("s1", "s1b"):
                    await _persist(step_id, 1, facts=None)
                counters = await _step_counters(db, "s1")
                assert int(counters["rows"]) == 0, "SQL 零行必须如实记在 step 账本里"
                assert counters["rev"] == 1

                await monitor.tick(db, now=T0 + 80)
                assert await _alerts(db, EXECUTION_ID) == [], (
                    "零观测（无读取事实）不得凭空造出 source.no_data 告警"
                )

                # (2) 同一 source 的「成功空读」两次（不同 event_seq）→ 只一条 active，按 source 去重。
                await _persist(
                    "s1", 2, facts=[_fact(records=0, observed_at=T0 + 80)]
                )
                await _persist(
                    "s1b", 2, facts=[_fact(records=0, observed_at=T0 + 80)]
                )
                await monitor.tick(db, now=T0 + 90)
                assert await _alerts(db, EXECUTION_ID) == [], (
                    f"启动宽限内不得告警（grace={GRACE_SEC}s）"
                )
                await monitor.tick(db, now=T0 + 160)
                opened = await _alerts(db, EXECUTION_ID)
                assert len(opened) == 1, opened
                alert_id = opened[0]["id"]
                revision = int(opened[0]["revision"])
                assert opened[0]["condition_state"] == "active"
                assert opened[0]["level"] == "critical"
                assert opened[0]["resolution_reason"] is None
                evidence = opened[0]["evidence_json"]
                assert evidence["resource_id"] == RESOURCE_ID
                assert evidence["execution_id"] == EXECUTION_ID

                await _persist(
                    "s1", 3, facts=[_fact(records=0, observed_at=T0 + 161)]
                )
                await _persist(
                    "s1b", 3, facts=[_fact(records=0, observed_at=T0 + 161)]
                )
                await monitor.tick(db, now=T0 + 170)
                again = await _alerts(db, EXECUTION_ID)
                assert len(again) == 1, "同一 source 的重复 0 行不得新增告警行"
                assert again[0]["id"] == alert_id
                assert int(again[0]["revision"]) == revision, (
                    "仍在空读、告警已开：不得再写一次（revision 不变）"
                )

                # (3) 失败回滚：陈旧 epoch 的事件整事务回滚，零观测不得与已提交观测平行。
                with_facts = [_fact(records=0, observed_at=T0 + 170)]
                stale_plan = StepPlan(execution_id=EXECUTION_ID, step_id="s1", epoch=7)
                try:
                    await supervisor._persist_event(
                        stale_plan,
                        _event(9, read_facts=with_facts),
                        counters={"blocks_in": 0, "blocks_out": 0, "rows": 0},
                    )
                except StaleEpoch:
                    pass
                else:  # pragma: no cover - 陈旧 epoch 必须被拒
                    raise AssertionError("陈旧 epoch 的进度事件必须抛 StaleEpoch")

                assert 9 not in await _committed_seqs(db, "s1"), (
                    "回滚后该 event_seq 的 IPC 收据不得残留"
                )
                counters = await _step_counters(db, "s1")
                assert int(counters["rev"]) == 3, "回滚后 step 计数与 rev 不得前进"
                assert int(counters["rows"]) == 0, "回滚不得改出非零行数"

                await monitor.tick(db, now=T0 + 175)
                after_rollback = await _alerts(db, EXECUTION_ID)
                assert len(after_rollback) == 1 and after_rollback[0]["id"] == alert_id, (
                    "回滚掉的零观测既不许开新告警，也不许把已有告警收口"
                )

                # (4) 子信号失败 → unknown，父情况不被错误收口。
                await _persist(
                    "s1",
                    10,
                    facts=[_fact(records=None, poll_ok=False, observed_at=T0 + 180)],
                )
                await monitor.tick(db, now=T0 + 185)
                failed = await _alerts(db, EXECUTION_ID)
                assert len(failed) == 1 and failed[0]["id"] == alert_id
                assert failed[0]["condition_state"] == "active"
                assert failed[0]["resolved_at"] is None
                assert failed[0]["resolution_reason"] is None

                # (5) 真实来数才收口：data_resumed，且是同一行。
                await _persist(
                    "s1", 11, facts=[_fact(records=5, observed_at=T0 + 190)]
                )
                await monitor.tick(db, now=T0 + 191)
                resumed = await _alerts(db, EXECUTION_ID)
                assert len(resumed) == 1 and resumed[0]["id"] == alert_id
                assert resumed[0]["condition_state"] == "resolved"
                assert resumed[0]["resolution_reason"] == "data_resumed"
                assert resumed[0]["resolved_at"] is not None

                # 库内 event_seq 单调：回滚点不留下「平行」的观测。
                seqs = await _committed_seqs(db, "s1")
                assert seqs == [1, 2, 3, 10, 11], seqs
                assert seqs == sorted(seqs)

    support.run(_main)
