"""运行期「源无数据」监测资格门禁：按执行冻结判定，两向编辑都不许改写历史事实。

口径（`docs/design/数织云DFC架构设计.md:944` §5.3.1，`docs/design/测试与验收.md:341`
W-SOURCE-IDLE-GATE）：

- 运行期监测资格按**执行冻结**的源类型 / 读取模式 / 可信空轮询 capability 判定，不回查
  当前数据源类型；当前数据源被编辑不使旧执行改换资格；当前授权、身份撤销仍必须生效。
- 运行期必须再核冻结资格：冻结材料缺失、矛盾或历史非法启用 → **明确拒绝该监测计划并保留
  安全原因**，不擅自补成 Kafka、不用当前类型修复旧快照，也不制造「永久 unknown」的合法
  监测计划；合法冻结的 SQL/有限批源不产生监测计划；「已知不支持」与「暂时观测未知」区分。

本文件四个用例各覆盖一个方向：

1. ``test_current_kafka_frozen_sql_is_refused`` —— ①当前数据源已改成 kafka、冻结快照是
   SQL：**不监测**（按冻结），拒绝原因 ``frozen_illegal_enable`` 可读，喂完美空轮询观测
   也不落告警。
2. ``test_current_sql_frozen_kafka_still_monitored`` —— ②当前数据源是 SQL、冻结快照是
   kafka：**仍按冻结**生成计划，并走完真实告警生命周期（宽限 → active critical → 按
   source 去重 → unknown 不收口 → 来数 ``data_resumed`` 收口）。
3. ``test_frozen_material_missing_or_conflict_is_refused`` —— ③冻结材料缺失 / 类型矛盾 /
   capability 矛盾 / 历史非法启用 / 读取模式无法识别 / 告警配置非法：每类都有明确 reason
   与 detail，``strict`` 分支抛错，DB 路径同样拒绝且不猜 Kafka。
4. ``test_revoked_authorization_refuses_gate`` —— ④冻结资格合法（kafka），但当前跨空间
   引用被撤销（``revoked``）或源资产被逻辑删除（``invalid`` 墓碑）：拒绝
   ``authorization_revoked``；重新授权的 active 行让计划恢复。
5. ``test_draft_edit_does_not_retro_apply_to_running_execution`` —— 改草稿不追溯既有执行：
   草稿里同一个 source 被改成 SQL 有限批（还带着非法启用的告警配置），既有执行仍按冻结的
   kafka 出计划，冻结快照行本身也不被草稿污染。

降级说明：告警没有真实 HTTP 读取接口（见 ``test_source_alerts_sql_zero_rows.py`` 的说明），
这里直接断言服务层写入的 ``dfc_alert`` 行与 ``dfc_ipc_receipt`` 驱动的真实观测链路。
"""

from __future__ import annotations

import json

import psycopg
from psycopg.types.json import Jsonb

import support
from dfc.runtime.step.plan import StepPlan
from dfc.runtime.worker.supervisor import WorkerSupervisor
import functools
from rt_ports import PORTS

_WorkerSupervisor = functools.partial(WorkerSupervisor, ports=PORTS)
from dfc.services.exec import no_data as no_data_adapter
from dfc.services.exec import source_alerts as source_alerts_service
from dfc.services.exec.source_alerts import SourceNoDataMonitor
from dfc.services.flow import nodata as nodata_service
from dfc.store.pg import Database

EXECUTION_ID = "exe_gate"
FLOW_ID = "flw_gate"
WORKSPACE_ID = "ws_gate"
SOURCE_WORKSPACE_ID = "ws_gate_src"
CATEGORY_ID = "cat_gate"
#: 源空间自己的分类（`dfc_datasource` 的 (workspace_id, category_id) 有复合外键）。
SOURCE_CATEGORY_ID = "cat_gate_src"
RESOURCE_ID = "src_gate"
DS_ID = "ds_gate"
REF_ID = "ref_gate"

#: 假时钟只作用于 `tick(now=...)` 与事实的 `observed_at`，两者同域（真实判定新鲜度）。
T0 = 1_000_000.0
GRACE_SEC = 5
TIMEOUT_SEC = 60
ALERT = {
    "enabled": True,
    "startup_grace_sec": GRACE_SEC,
    "timeout_sec": TIMEOUT_SEC,
    "severity": "critical",
}


# ---------------------------------------------------------------------------
# 快照构造：冻结材料
# ---------------------------------------------------------------------------


def _node(
    *,
    datasource_type: str | None = "kafka",
    read_mode: str | None = "continuous",
    idle_capability=None,
    read_extra: dict | None = None,
    node_extra: dict | None = None,
) -> dict:
    read: dict = {"ds_id": DS_ID, "topic": "orders", "no_data_alert": dict(ALERT)}
    if read_mode is not None:
        read["read_mode"] = read_mode
    if idle_capability is not None:
        read["idle_capability"] = idle_capability
    if read_extra:
        read.update(read_extra)
    node: dict = {
        "step_id": "s1",
        "name": "Kafka 抽取",
        "role": "extract",
        "resource_id": RESOURCE_ID,
        "step_ids": ["s1", "s1b"],
        "read": read,
    }
    if datasource_type is not None:
        node["datasource_type"] = datasource_type
    if node_extra:
        node.update(node_extra)
    return node


def _snapshot(**kwargs) -> dict:
    return {"nodes": [_node(**kwargs)]}


# ---------------------------------------------------------------------------
# 夹具
# ---------------------------------------------------------------------------


def _seed(dsn: str, snapshot: dict) -> None:
    """两个空间（目标空间 + 跨空间引用的源空间）、流程、发布快照与运行中的执行。"""
    with psycopg.connect(dsn) as conn:
        for ws_id, name in ((WORKSPACE_ID, "门禁空间"), (SOURCE_WORKSPACE_ID, "源空间")):
            conn.execute(
                "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at,"
                " member_revision, direction, module_type)"
                " VALUES (%s, %s, 'active', 1, 'system', now(), 1, 'datasource', 'business')"
                " ON CONFLICT (id) DO NOTHING",
                (ws_id, name),
            )
        for cat_id, ws_id in ((CATEGORY_ID, WORKSPACE_ID), (SOURCE_CATEGORY_ID, SOURCE_WORKSPACE_ID)):
            conn.execute(
                "INSERT INTO dfc_asset_classification (id, workspace_id, name, shared, revision,"
                " created_by, created_at) VALUES (%s, %s, '默认分类', false, 1, 'system', now())"
                " ON CONFLICT DO NOTHING",
                (cat_id, ws_id),
            )
        conn.execute(
            "INSERT INTO dfc_flow (id, name, status, owner, created_at, updated_at,"
            " workspace_id, category_id) VALUES (%s, '门禁流程', 'published', 'admin',"
            " '2026-11-20 10:00:00', '2026-11-20 10:00:00', %s, %s) ON CONFLICT (id) DO NOTHING",
            (FLOW_ID, WORKSPACE_ID, CATEGORY_ID),
        )
        conn.execute(
            "INSERT INTO dfc_flow_release (flow_id, release, status, owner, snapshot_json,"
            " created_at, workspace_id) VALUES (%s, 'v1', 'running', 'admin', %s,"
            " '2026-11-20 10:00:00', %s) ON CONFLICT (flow_id, release) DO NOTHING",
            (FLOW_ID, Jsonb(snapshot), WORKSPACE_ID),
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


def _datasource(dsn: str, ds_type: str) -> None:
    """当前数据源（**今天**的类型；门禁不许读它，它只是「当前状态」的对照）。"""
    with psycopg.connect(dsn) as conn:
        conn.execute(
            "INSERT INTO dfc_datasource (id, name, type, type_label, host, db_name, db_user,"
            " status, created_at, updated_at, workspace_id, category_id)"
            " VALUES (%s, '门禁数据源', %s, %s, '127.0.0.1', 'orders', 'dfc', 'connected', now(),"
            " now(), %s, %s) ON CONFLICT (id) DO NOTHING",
            (DS_ID, ds_type, ds_type, SOURCE_WORKSPACE_ID, SOURCE_CATEGORY_ID),
        )
        conn.commit()


def _reference(dsn: str, state: str, *, ref_id: str = REF_ID) -> None:
    """一条跨空间固定版本引用（源资产 = 本测试的数据源）。"""
    with psycopg.connect(dsn) as conn:
        conn.execute(
            "INSERT INTO dfc_workspace_reference"
            " (id, target_workspace_id, source_workspace_id, source_asset_kind, source_asset_id,"
            "  source_version_id, admission, source_contract_hash, state, revision, created_by,"
            "  created_at)"
            " VALUES (%s, %s, %s, 'datasource', %s, 'v1', 'source_member', %s, %s, 1, 'system',"
            " now()) ON CONFLICT (id) DO NOTHING",
            (ref_id, WORKSPACE_ID, SOURCE_WORKSPACE_ID, DS_ID, "a" * 64, state),
        )
        conn.commit()


def _set_reference_state(dsn: str, state: str, *, ref_id: str = REF_ID) -> None:
    with psycopg.connect(dsn) as conn:
        conn.execute(
            "UPDATE dfc_workspace_reference SET state = %s WHERE id = %s", (state, ref_id)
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


def _event(seq: int, *, read_facts: list[dict] | None = None) -> dict:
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


def _perfect_empty_poll():
    """全部分片已分配、健康、未暂停、未背压、事实新鲜的一条可信空轮询观测。"""
    shard = nodata_service.ShardObservation(partition_id="0", records=0)
    return nodata_service.SourceObservation(shards=(shard,), observed_at=T0 + 1_000)


def _refusal(snapshot: dict) -> nodata_service.NoDataPlanNote:
    """纯函数层：断言被拒绝（零计划 + 单一原因 + strict 抛错），返回原因 note。"""
    plan_set = nodata_service.frozen_plan_set(snapshot)
    assert plan_set.plans == (), f"被拒绝的冻结资格不得产出计划：{plan_set.notes}"
    assert len(plan_set.refusals) == 1, plan_set.notes
    note = plan_set.refusals[0]
    assert note.refused is True
    try:
        nodata_service.frozen_plan_set(snapshot, strict=True)
    except nodata_service.NoDataAlertError as exc:
        assert note.reason in str(exc), str(exc)
    else:  # pragma: no cover - strict 必须抛错
        raise AssertionError("strict 模式下冻结资格非法必须抛 NoDataAlertError")
    return note


# ---------------------------------------------------------------------------
# ① 当前 kafka、冻结 SQL → 按冻结，不监测
# ---------------------------------------------------------------------------


def test_current_kafka_frozen_sql_is_refused(api_db: str) -> None:
    """当前数据源被改成 kafka，不使旧执行改换资格：冻结 SQL → 拒绝且零告警。"""
    frozen = _snapshot(datasource_type="postgresql")
    _seed(api_db, frozen)
    _datasource(api_db, "kafka")  # 当前数据源类型

    async def _main() -> None:
        async with Database(api_db) as db:
            plan_set = await no_data_adapter.load_plan_set(db, EXECUTION_ID)
            assert plan_set.plans == (), "按冻结：SQL 源不得因为「当前是 kafka」变成可监测"
            assert [note.reason for note in plan_set.refusals] == [
                nodata_service.REJECT_ILLEGAL_ENABLE
            ], plan_set.notes
            note = plan_set.refusals[0]
            assert note.datasource_type == "postgresql", "原因留冻结类型，不是当前类型"
            assert "kafka" not in note.detail, "拒绝原因不得被当前数据源类型污染"

            monitor = await SourceNoDataMonitor.load(
                db, EXECUTION_ID, workspace_id=WORKSPACE_ID, trace_id=f"trace-{EXECUTION_ID}"
            )
            assert monitor.enabled is False
            assert monitor.plans == []
            assert [note.reason for note in monitor.refusals] == [
                nodata_service.REJECT_ILLEGAL_ENABLE
            ]

            # 观测再完美也不许落告警：零计划，而不是「永久 unknown 的合法计划」。
            events = await monitor.tick(
                db, {RESOURCE_ID: _perfect_empty_poll()}, now=T0 + 1_000
            )
            assert events == [], events
            assert await _alerts(db, EXECUTION_ID) == []

            # 调度器路径同样按冻结拒绝：登记 monitor（好在结束时收口），但不产事件。
            source_alerts_service.reset_monitors()
            try:
                scheduled = await source_alerts_service.tick_execution_monitors(
                    db, now=T0 + 2_000
                )
                assert scheduled == [], scheduled
                registered = source_alerts_service._MONITORS[EXECUTION_ID]
                assert registered.enabled is False
                assert registered.refusals, "被拒绝的执行也要留下原因，便于审计"
                assert await _alerts(db, EXECUTION_ID) == []
            finally:
                source_alerts_service.reset_monitors()

    support.run(_main)


# ---------------------------------------------------------------------------
# ② 当前 SQL、冻结 kafka → 仍按冻结监测，并走完告警生命周期
# ---------------------------------------------------------------------------


def test_current_sql_frozen_kafka_still_monitored(api_db: str) -> None:
    """当前数据源是 SQL，冻结快照是 kafka：计划仍按冻结生成，生命周期照常。"""
    frozen = _snapshot()  # 冻结 kafka / continuous
    _seed(api_db, frozen)
    _datasource(api_db, "postgresql")  # 当前数据源类型

    async def _main() -> None:
        async with Database(api_db) as db:
            supervisor = _WorkerSupervisor(db, api_db, backend_seconds=5.0)
            monitor = await SourceNoDataMonitor.load(
                db, EXECUTION_ID, workspace_id=WORKSPACE_ID, trace_id=f"trace-{EXECUTION_ID}"
            )
            assert monitor.enabled is True, "按冻结：kafka 源必须可监测，哪怕当前类型是 SQL"
            assert monitor.refusals == ()
            assert [plan.resource_id for plan in monitor.plans] == [RESOURCE_ID]
            assert [plan.datasource_type for plan in monitor.plans] == ["kafka"]
            assert [plan.read_mode for plan in monitor.plans] == ["continuous"]

            async def _persist(seq: int, *, facts=None):
                for step_id in ("s1", "s1b"):
                    await supervisor._persist_event(
                        StepPlan(execution_id=EXECUTION_ID, step_id=step_id, epoch=0),
                        _event(seq, read_facts=facts),
                        counters={"blocks_in": 0, "blocks_out": 0, "rows": 0},
                    )

            # (1) 可信空轮询（records=0）→ 启动宽限内不告警。
            await _persist(1, facts=[_fact(records=0, observed_at=T0 + 80)])
            await monitor.tick(db, now=T0 + 80)
            assert await _alerts(db, EXECUTION_ID) == [], f"grace={GRACE_SEC}s 内不得告警"

            # (2) 连续空闲超过 grace+timeout → 一条 active critical。
            await _persist(2, facts=[_fact(records=0, observed_at=T0 + 81)])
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

            # (3) 仍在空读：按 source 去重，不新增行、revision 不变。
            await _persist(3, facts=[_fact(records=0, observed_at=T0 + 161)])
            await monitor.tick(db, now=T0 + 170)
            again = await _alerts(db, EXECUTION_ID)
            assert len(again) == 1 and again[0]["id"] == alert_id
            assert int(again[0]["revision"]) == revision

            # (4) 观测未知（poll 失败）→ unknown，既不开新告警也不收口。
            await _persist(4, facts=[_fact(records=None, poll_ok=False, observed_at=T0 + 180)])
            await monitor.tick(db, now=T0 + 185)
            unknown = await _alerts(db, EXECUTION_ID)
            assert len(unknown) == 1 and unknown[0]["id"] == alert_id
            assert unknown[0]["condition_state"] == "active"
            assert unknown[0]["resolved_at"] is None
            assert unknown[0]["resolution_reason"] is None

            # (5) 真实来数 → data_resumed 收口同一行。
            await _persist(5, facts=[_fact(records=5, observed_at=T0 + 190)])
            await monitor.tick(db, now=T0 + 191)
            resumed = await _alerts(db, EXECUTION_ID)
            assert len(resumed) == 1 and resumed[0]["id"] == alert_id
            assert resumed[0]["condition_state"] == "resolved"
            assert resumed[0]["resolution_reason"] == "data_resumed"
            assert resumed[0]["resolved_at"] is not None

            seqs = await _committed_seqs(db, "s1")
            assert seqs == [1, 2, 3, 4, 5], seqs

    support.run(_main)


# ---------------------------------------------------------------------------
# ③ 冻结材料缺失 / 矛盾 / 历史非法启用 → 明确拒绝（不猜 Kafka、不造永久 unknown）
# ---------------------------------------------------------------------------


def test_frozen_material_missing_or_conflict_is_refused(api_db: str) -> None:
    """每类非法冻结资格都有明确 reason + detail，strict 抛错，DB 路径同样拒绝。"""
    # 缺 datasource_type（node 与 read 都没有）：不许按 Kafka 猜，也不许查当前类型补。
    missing = _refusal(_snapshot(datasource_type=None))
    assert missing.reason == nodata_service.REJECT_MATERIAL_MISSING
    assert "datasource_type" in missing.detail
    assert "Kafka" in missing.detail or "kafka" in missing.detail

    # node 与 read 的冻结类型矛盾。
    conflict = _refusal(
        _snapshot(read_extra={"datasource_type": "kafka"}, node_extra={"datasource_type": "postgresql"})
    )
    assert conflict.reason == nodata_service.REJECT_MATERIAL_CONFLICT
    assert "矛盾" in conflict.detail

    # 类型能力与显式 capability 矛盾。
    capability = _refusal(_snapshot(idle_capability=False))
    assert capability.reason == nodata_service.REJECT_MATERIAL_CONFLICT
    assert "idle_capability" in capability.detail

    # 历史非法启用：kafka 被冻结成有限批读取。
    bounded = _refusal(_snapshot(read_mode="bounded"))
    assert bounded.reason == nodata_service.REJECT_ILLEGAL_ENABLE
    assert "有限批" in bounded.detail

    # 读取模式无法识别：不猜，也不当作 continuous。
    unknown_mode = _refusal(_snapshot(read_mode="turbo"))
    assert unknown_mode.reason == nodata_service.REJECT_MATERIAL_CONFLICT
    assert "读取模式" in unknown_mode.detail

    # 告警配置非法（timeout 低于下限 60）。
    bad_alert = _refusal(_snapshot(read_extra={"no_data_alert": {**ALERT, "timeout_sec": 10}}))
    assert bad_alert.reason == nodata_service.REJECT_ALERT_INVALID

    # enabled=false 是「未启用」而不是拒绝：理由与拒绝分开记。
    disabled = nodata_service.frozen_plan_set(
        _snapshot(read_extra={"no_data_alert": {**ALERT, "enabled": False}})
    )
    assert disabled.plans == ()
    assert disabled.refusals == ()
    assert [note.reason for note in disabled.skipped] == [nodata_service.SKIP_DISABLED]

    # 「未启用」不是拒绝：合法冻结的 SQL 有限批源只要没启用，就是零计划而非告警项。
    sql_disabled = nodata_service.frozen_plan_set(
        _snapshot(
            datasource_type="postgresql",
            read_mode="bounded",
            read_extra={"no_data_alert": {**ALERT, "enabled": False}},
        )
    )
    assert sql_disabled.plans == ()
    assert sql_disabled.refusals == (), sql_disabled.notes
    assert [note.reason for note in sql_disabled.skipped] == [nodata_service.SKIP_DISABLED]

    # DB 路径：快照缺类型 + 当前数据源是 kafka → 仍拒绝（不查当前类型修复旧快照）。
    _seed(api_db, _snapshot(datasource_type=None))
    _datasource(api_db, "kafka")

    async def _main() -> None:
        async with Database(api_db) as db:
            monitor = await SourceNoDataMonitor.load(
                db, EXECUTION_ID, workspace_id=WORKSPACE_ID, trace_id=f"trace-{EXECUTION_ID}"
            )
            assert monitor.enabled is False
            assert [note.reason for note in monitor.refusals] == [
                nodata_service.REJECT_MATERIAL_MISSING
            ], monitor.notes
            refused_note = monitor.refusals[0]
            assert refused_note.datasource_type is None, "缺冻结类型时不许把当前类型写进原因"
            assert "不回查当前数据源类型" in refused_note.detail
            assert await monitor.tick(db, {RESOURCE_ID: _perfect_empty_poll()}, now=T0 + 1_000) == []
            assert await _alerts(db, EXECUTION_ID) == []

    support.run(_main)


# ---------------------------------------------------------------------------
# ④ 授权撤销仍然生效
# ---------------------------------------------------------------------------


def test_revoked_authorization_refuses_gate(api_db: str) -> None:
    """冻结资格合法（kafka），但当前引用被撤销 / 源资产被逻辑删除 → 拒绝且留原因。"""
    _seed(api_db, _snapshot())
    _datasource(api_db, "kafka")
    _reference(api_db, "active")

    async def _load(db):
        return await SourceNoDataMonitor.load(
            db, EXECUTION_ID, workspace_id=WORKSPACE_ID, trace_id=f"trace-{EXECUTION_ID}"
        )

    async def _main() -> None:
        async with Database(api_db) as db:
            granted = await _load(db)
            assert granted.enabled is True, "有效授权下 kafka 冻结源必须可监测"
            assert granted.refusals == ()

            _set_reference_state(api_db, "revoked")
            revoked = await _load(db)
            assert revoked.enabled is False, "当前授权撤销必须让旧执行失去监测资格"
            assert [note.reason for note in revoked.refusals] == [
                nodata_service.REJECT_AUTHORIZATION_REVOKED
            ], revoked.notes
            assert "revoked" in revoked.refusals[0].detail
            assert await revoked.tick(db, {RESOURCE_ID: _perfect_empty_poll()}, now=T0 + 1_000) == []
            assert await _alerts(db, EXECUTION_ID) == []

            # 源资产被逻辑删除：既有引用被置 invalid 墓碑，解析侧同样「不可再用」。
            _set_reference_state(api_db, "invalid")
            invalid = await _load(db)
            assert invalid.enabled is False
            assert [note.reason for note in invalid.refusals] == [
                nodata_service.REJECT_AUTHORIZATION_REVOKED
            ]

            # 重新授权（新的 active 行）→ 计划恢复；旧 revoked 行不影响新授权。
            _reference(api_db, "active", ref_id="ref_gate_regranted")
            regranted = await _load(db)
            assert regranted.enabled is True, regranted.notes
            assert regranted.refusals == ()

    support.run(_main)


def test_draft_edit_does_not_retro_apply_to_running_execution(api_db: str) -> None:
    """改草稿不追溯既有执行：资格只由冻结快照决定（架构 §5.3.1）。"""
    snapshot = _snapshot()
    _seed(api_db, snapshot)
    _datasource(api_db, "kafka")
    _reference(api_db, "active")

    # 草稿把同一 source 改成 SQL 有限批，并且仍然 enabled（对草稿来说这是非法启用）。
    draft_read = {
        "ds_id": DS_ID,
        "table": "orders_snapshot",
        "read_mode": "bounded",
        "no_data_alert": dict(ALERT),
    }
    with psycopg.connect(api_db) as conn:
        conn.execute(
            "INSERT INTO dfc_flow_step (flow_id, step_id, name, kind, topic_out, read_json,"
            " x, y, w, h) VALUES (%s, 's1', 'SQL 抽取', 'extract', NULL, %s, 100, 100, 240, 120)"
            " ON CONFLICT (flow_id, step_id) DO UPDATE SET kind = EXCLUDED.kind,"
            " name = EXCLUDED.name, read_json = EXCLUDED.read_json",
            (FLOW_ID, json.dumps(draft_read, ensure_ascii=False)),
        )

    async def _main() -> None:
        async with Database(api_db) as db:
            plan_set = await no_data_adapter.load_plan_set(db, EXECUTION_ID)
            assert [plan.datasource_type for plan in plan_set.plans] == ["kafka"], (
                "草稿改动不得改写既有执行的资格"
            )
            assert plan_set.refusals == (), plan_set.notes
            assert [plan.read_mode for plan in plan_set.plans] == ["continuous"]

            # 冻结快照行本身也没被草稿污染（草稿是草稿，发布版本不可变）。
            row = await db.fetch_one(
                "SELECT snapshot_json FROM dfc_flow_release WHERE flow_id = %s AND release = 'v1'",
                (FLOW_ID,),
            )
            frozen_snapshot = (row or {}).get("snapshot_json") or {}
            if isinstance(frozen_snapshot, str):  # 该库列按 text 返回时自行解析
                frozen_snapshot = json.loads(frozen_snapshot)
            frozen_node = frozen_snapshot.get("nodes", [{}])[0]
            assert frozen_node.get("datasource_type") == "kafka"
            # 冻结材料可以落在 node 级或 read 里（发布期写 node 级，两者运行期等价）。
            frozen_mode = frozen_node.get("read_mode") or frozen_node.get("read", {}).get("read_mode")
            assert frozen_mode == "continuous"
            assert frozen_node.get("read", {}).get("table") is None

    support.run(_main)
