"""冻结 SQL 源：运行期拒绝无数据监测计划 + 真实 SQL 零行/失败回滚不伪造告警（集成）。

合同依据（先读的外部口径）：
- `docs/design/数织云DFC架构设计.md:944`（§5.3.1「源节点无数据预警」）—— 只有持续读取
  且适配器具备**可信空轮询**观测能力的源可启用；监测资格按**执行冻结**的源类型 / 读取
  模式 / idle capability 判定，不回查当前数据源类型；运行期必须再核冻结资格，材料缺失、
  矛盾或历史非法启用须**明确拒绝该计划并保留安全原因**，不猜 Kafka、不用当前类型修复
  旧快照，也不制造「永久 unknown」的合法监测计划；合法冻结的 SQL/有限批源不产生监测计划。
- `docs/design/测试与验收.md:341`（W-SOURCE-IDLE-GATE）—— 合法冻结 SQL/finite 零监测
  计划；非法或缺失冻结资格明确拒绝并留原因。
- `docs/design/接口契约.md:2000` / `:2024` —— `source.no_data` 的唯一 active 键是
  ``(execution_id, resource_id, type='source.no_data')``，收口只认「有新记录到达」
  （`data_resumed`）与「监测结束」（`monitoring_ended`）。

本文件验证「零观测不平行」在**按冻结资格**口径下的形态：

1. 冻结快照里的源是 `postgresql`（真实 SQL 批式 connector，从不产生 `read_facts`）且
   历史配置启用了 `no_data_alert` —— 运行期计划集**为空**，拒绝原因
   ``frozen_illegal_enable`` 落在 ``NoDataPlanSet.notes`` 并写
   ``dfc.services.exec.no_data`` 的 WARNING 审计日志：既不是静默跳过，也不是制造一条
   「永久 unknown」的合法监测计划。
   - 即便手工喂一条「全部分片已分配、健康、未暂停、未背压、事实新鲜」的可信空轮询观测，
     ``tick`` 也不得落任何 ``source.no_data`` 行 —— 资格看冻结，不看观测有多完美。
2. 真实 SQL 源零行：connector 只产 EOF、``row_count == 0``、且**不产生** ``read_facts``；
   执行账本照实记 ``rows=0``。
3. 执行失败回滚：陈旧 epoch 的进度事件在事务里先插 IPC 收据、再更新 step 计数时撞上
   ``StaleEpoch``，整个事务回滚 —— 该 event_seq 的收据不存在、``dfc_exec_step.rev`` 不变。

Kafka 冻结源的告警生命周期（宽限 → active → 按 source 去重 → unknown 不收口 → 来数收口）
在 ``tests/integration/test_source_alerts_frozen_gate.py``：同口径下只有可信连续源可监测，
SQL 源拿不到计划，所以生命周期覆盖搬到了那份用例里。

降级说明（为什么不走端到端 HTTP / 真调度）：

- 告警读取没有真实 HTTP 接口：``grep -n "Alert" dfc/web/routes.py`` 无命中，
  ``tests/integration/test_alerts_api.py`` 自己要先把
  ``dfc/web/handlers/ext/alerts.py::ROUTES`` 桥接进路由表才能访问
  ``/api/v1/alerts``。本用例仍用 ``support.running_api`` 起真实 app 并断言
  ``/readyz`` 200（同一库、同一密钥环），告警状态直接断言服务层写入的真实
  ``dfc_alert`` 行。
- 三段都用生产代码：(a) 真实 ``PostgresConnector.read_chunks`` 读空表，证明零行且无事实；
  (b) 真实 ``WorkerSupervisor._persist_event`` 把进度落库（含真实事务回滚）；
  (c) 真实 ``no_data.load_plan_set`` / ``SourceNoDataMonitor.load/tick`` 走冻结资格门禁
  并做判定。
"""

from __future__ import annotations

import logging

import psycopg
from psycopg.conninfo import conninfo_to_dict
from psycopg.types.json import Jsonb

import support
from dfc.runtime.connectors.base import ConnError, ReadSpec
from dfc.runtime.connectors.sql import PostgresConnector
from dfc.runtime.step.plan import StepPlan
from dfc.runtime.worker.supervisor import StaleEpoch, WorkerSupervisor
import functools
from rt_ports import PORTS

_WorkerSupervisor = functools.partial(WorkerSupervisor, ports=PORTS)
from dfc.services.exec import no_data as no_data_adapter
from dfc.services.exec.source_alerts import SourceNoDataMonitor
from dfc.services.flow import nodata as nodata_service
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
            # 真实 SQL 批式源（`dfc/runtime/connectors/sql.py`）：读到头即结束，
            # 没有可信空轮询能力 —— 冻结下来的类型就是 `postgresql`。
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
    """一条真实的逐分区读取事实（kafka connector 上报的形状）。"""
    return {
        "partition": "0",
        "assigned": True,
        "poll_ok": poll_ok,
        "records": records,
        "paused": False,
        "backpressure": False,
        "observed_at": observed_at,
    }


def _empty_poll_observation():
    """一条「完美」的可信空轮询观测：分片已分配、健康、无积压、未暂停、事实新鲜。"""
    shard = nodata_service.ShardObservation(partition_id="0", records=0)
    return nodata_service.SourceObservation(shards=(shard,), observed_at=T0 + 1_000)


# ---------------------------------------------------------------------------
# 用例
# ---------------------------------------------------------------------------


def test_frozen_sql_source_is_refused_and_never_monitored(api_db: str, caplog) -> None:
    """冻结 SQL + 历史启用 → 明确拒绝（带原因、留审计日志），零计划零告警。"""
    # 0) 纯函数层：冻结资格门禁本身就必须拒绝，而不是「按计划形状」放行。
    refused = nodata_service.frozen_plan_set(SNAPSHOT)
    assert refused.plans == (), "冻结 SQL 源不得产生无数据监测计划"
    assert [note.reason for note in refused.refusals] == [
        nodata_service.REJECT_ILLEGAL_ENABLE
    ], refused.notes

    _read_empty_sql_source(api_db)
    _seed(api_db)

    caplog.set_level(logging.WARNING, logger=no_data_adapter.__name__)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            ready = await api.get("/readyz", path_prefix="")
            assert ready.status == 200, ready.body
            assert ready.json["dependencies"]["database"]["state"] == "ok"

            async with Database(api_db) as db:
                supervisor = _WorkerSupervisor(db, api_db, backend_seconds=5.0)

                # 1) 运行期走真实发布快照：拒绝原因必须可读，不能静默变成永久 unknown。
                plan_set = await no_data_adapter.load_plan_set(db, EXECUTION_ID)
                assert plan_set.plans == (), "合法冻结的 SQL/有限批源不产生监测计划"
                assert len(plan_set.refusals) == 1, plan_set.notes
                note = plan_set.refusals[0]
                assert note.reason == nodata_service.REJECT_ILLEGAL_ENABLE
                assert note.refused is True
                assert note.resource_id == RESOURCE_ID
                assert note.step_id == "s1"
                assert note.datasource_type == "postgresql", "原因里要留冻结的类型，便于审计"
                assert "postgresql" in note.detail
                assert "连续" in note.detail or "continuous" in note.detail
                assert await no_data_adapter.load_plans(db, EXECUTION_ID) == []

                monitor = await SourceNoDataMonitor.load(
                    db, EXECUTION_ID, workspace_id=WORKSPACE_ID, trace_id=f"trace-{EXECUTION_ID}"
                )
                assert monitor.enabled is False
                assert monitor.plans == []
                assert [note.reason for note in monitor.refusals] == [
                    nodata_service.REJECT_ILLEGAL_ENABLE
                ]

                # 2) 审计落点：拒绝必须留 WARNING 日志（执行 id / 资源 / 原因 / 冻结类型）。
                refusals_logged = [
                    record.getMessage()
                    for record in caplog.records
                    if record.levelno == logging.WARNING
                    and nodata_service.REJECT_ILLEGAL_ENABLE in record.getMessage()
                ]
                assert refusals_logged, "被拒绝的监测计划必须落审计日志"
                line = refusals_logged[-1]
                assert EXECUTION_ID in line
                assert RESOURCE_ID in line
                assert "postgresql" in line

                async def _persist(step_id: str, seq: int, *, facts=None, epoch: int = 0):
                    await supervisor._persist_event(
                        StepPlan(execution_id=EXECUTION_ID, step_id=step_id, epoch=epoch),
                        _event(seq, read_facts=facts),
                        counters={"blocks_in": 0, "blocks_out": 0, "rows": 0},
                    )

                # 3) 真实 SQL 零行：账本记 rows=0，但没有读取事实。
                for step_id in ("s1", "s1b"):
                    await _persist(step_id, 1, facts=None)
                counters = await _step_counters(db, "s1")
                assert int(counters["rows"]) == 0, "SQL 零行必须如实记在 step 账本里"
                assert counters["rev"] == 1

                # 4) 观测再完美也不许造告警：零计划 → 零事实，永久 unknown 也不许有。
                events = await monitor.tick(db, {RESOURCE_ID: _empty_poll_observation()}, now=T0 + 1_000)
                assert events == [], events
                assert await _alerts(db, EXECUTION_ID) == [], (
                    "冻结 SQL 源不得因「成功空读」造出 source.no_data 告警"
                )

                # 5) 失败回滚：陈旧 epoch 的事件整事务回滚，零观测不得与已提交观测平行。
                await _persist("s1", 2, facts=None)
                with_facts = [_fact(records=0, observed_at=T0 + 1_000)]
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
                assert int(counters["rev"]) == 2, "回滚后 step 计数与 rev 不得前进"
                assert int(counters["rows"]) == 0, "回滚不得改出非零行数"

                seqs = await _committed_seqs(db, "s1")
                assert seqs == [1, 2], seqs
                assert seqs == sorted(seqs)

                # 6) 监测器仍不因「库里出现了观测」而复活。
                assert await monitor.tick(db, now=T0 + 2_000) == []
                assert await _alerts(db, EXECUTION_ID) == []

    support.run(_main)
