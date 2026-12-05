"""D-115 集成：step 上报可信读取事实 → IPC 收据 → `SourceNoDataMonitor` 聚合。

链路是「真相在库里」的端到端验证：把逐分区可信读取事实按 step 已有的进度上报通道
形状写进 `dfc_ipc_receipt.result_json.read_facts`（生产里由 runner → child → supervisor
自动落库），再由 `SourceNoDataMonitor.load/observe/tick/close` 从库里读出来判定。

覆盖：
1. 全部分区成功空读并超过「启动宽限 + 连续空闲超时」→ 触发无数据告警；
2. 单分区读取失败 → 未知（unknown），已有告警不解除；
3. 分区缺失 / 过期 / rebalance / 零分区 / 旧格式 → 未知，不触发；
4. 有来数（非空读）→ 计时重置、告警恢复；
5. 启动宽限过期后才累计，两阶段（grace + timeout）相加。

全部走真实 PostgreSQL（`api_db` 夹具）；假时钟只作用于 `tick(now=...)` 与事实的
`observed_at`，二者同域，以便真实判定新鲜度。
"""

from __future__ import annotations

import json

import psycopg
from psycopg.types.json import Jsonb

import support
from dfc.services.exec import source_alerts as source_alerts_service
from dfc.services.flow import nodata as nodata_service
from dfc.store.pg import Database

NODATA_KEY = "no_data_alert"


def _snapshot(
    *,
    resource_id: str = "src_d115",
    timeout_sec: int = 60,
    grace_sec: int = 5,
    severity: str = "critical",
) -> str:
    return json.dumps(
        {
            "nodes": [
                {
                    "step_id": "s1",
                    "role": "extract",
                    "resource_id": resource_id,
                    "step_ids": ["s1", "s1b"],
                    "datasource_type": "kafka",
                    "read": {
                        "ds_id": "ds_d115",
                        "table": "orders",
                        NODATA_KEY: {
                            "enabled": True,
                            "timeout_sec": timeout_sec,
                            "startup_grace_sec": grace_sec,
                            "severity": severity,
                        },
                    },
                }
            ]
        },
        ensure_ascii=False,
    )


def _seed(dsn: str, statements: list[tuple[str, tuple]]) -> None:
    with psycopg.connect(dsn) as conn:
        for sql, params in statements:
            conn.execute(sql, params)
        conn.commit()


def _seed_statements(
    execution_id: str,
    *,
    flow_id: str = "flw_d115",
    snapshot: str | None = None,
) -> list[tuple[str, tuple]]:
    statements: list[tuple[str, tuple]] = [
        (
            "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at,"
            " member_revision, direction, module_type) VALUES (%s, %s, 'active', 1, 'system', now(), 1, 'datasource', 'business')"
            " ON CONFLICT (id) DO NOTHING",
            ("ws_d115", "无数据空间"),
        ),
        (
            "INSERT INTO dfc_asset_classification (id, workspace_id, name, shared, revision,"
            " created_by, created_at) VALUES ('cat_d115', 'ws_d115', '默认分类', false, 1,"
            " 'system', now()) ON CONFLICT DO NOTHING",
            (),
        ),
        (
            "INSERT INTO dfc_flow (id, name, status, owner, created_at, updated_at,"
            " workspace_id, category_id) VALUES (%s, %s, 'published', 'admin', '2026-11-20 10:00:00',"
            " '2026-11-20 10:00:00', %s, 'cat_d115') ON CONFLICT (id) DO NOTHING",
            (flow_id, "无数据流程", "ws_d115"),
        ),
        (
            "INSERT INTO dfc_flow_release (flow_id, release, status, owner, snapshot_json,"
            " created_at, workspace_id) VALUES (%s, 'v1', 'running', 'admin', %s,"
            " '2026-11-20 10:00:00', 'ws_d115')"
            " ON CONFLICT (flow_id, release) DO NOTHING",
            (flow_id, snapshot or _snapshot()),
        ),
        (
            "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind,"
            " trace_id, started_at, flow_owner, workspace_id)"
            " VALUES (%s, %s, 'v1', %s, 'running', 'cron', %s, '2026-11-20 10:00:00',"
            " 'admin', %s) ON CONFLICT (id) DO NOTHING",
            (execution_id, flow_id, f"run_{execution_id}", f"trace-{execution_id}", "ws_d115"),
        ),
    ]
    for step_id, name in (("s1", "抽取 A"), ("s1b", "抽取 B")):
        statements.append(
            (
                "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, rows)"
                " VALUES (%s, %s, %s, 'running', 0) ON CONFLICT DO NOTHING",
                (execution_id, step_id, name),
            )
        )
    return statements


def _fact(
    partition: str = "0",
    *,
    records: int | None = 0,
    poll_ok: bool = True,
    assigned: bool = True,
    paused: bool = False,
    backpressure: bool = False,
    observed_at: float | None = None,
) -> dict:
    fact: dict = {
        "partition": partition,
        "assigned": assigned,
        "poll_ok": poll_ok,
        "records": records,
        "paused": paused,
        "backpressure": backpressure,
    }
    if observed_at is not None:
        fact["observed_at"] = observed_at
    return fact


def _receipt_statement(
    execution_id: str,
    step_id: str,
    read_facts: list[dict] | None,
    *,
    legacy: bool = False,
) -> tuple[str, tuple]:
    """一条 IPC 进度收据；`legacy=True` 表示旧格式（`result_json` 无 `read_facts`）。

    固定 (epoch=0, event_seq=1) 并 DO UPDATE，等价于「该 step 的最新一条进度」。
    """
    payload: dict = {"type": "counter", "epoch": 0, "blocks_in": 0, "blocks_out": 0, "rows": 0}
    if not legacy:
        payload["read_facts"] = read_facts if read_facts is not None else []
    return (
        "INSERT INTO dfc_ipc_receipt (execution_id, step_id, epoch, event_seq, payload_hash,"
        " result_json) VALUES (%s, %s, 0, 1, %s, %s)"
        " ON CONFLICT (execution_id, step_id, epoch, event_seq)"
        " DO UPDATE SET payload_hash = EXCLUDED.payload_hash,"
        " result_json = EXCLUDED.result_json",
        (execution_id, step_id, "0" * 64, Jsonb(payload)),
    )


async def _rows(db, execution_id: str) -> list[dict]:
    return await db.fetch_all(
        "SELECT id, level, condition_state, resolution_reason, safe_message, evidence_json"
        " FROM dfc_alert WHERE type = 'source.no_data' AND execution_id = %s ORDER BY ts",
        (execution_id,),
    )


def _evidence(row: dict) -> dict:
    raw = row.get("evidence_json")
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8", "replace")
    if isinstance(raw, str) and raw.strip():
        return json.loads(raw)
    return {}


def _run_with_db(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with Database(api_db) as db:
            await scenario(db)

    support.run(_main)


# --- 1. 全部分区成功空读并超时 → 触发；有来数 → 恢复；再空 → 新建 ----------------


def test_empty_reads_open_alert_and_data_resumes(api_db: str) -> None:
    execution_id = "exe_d115"
    _seed(
        api_db,
        _seed_statements(execution_id)
        + [
            _receipt_statement(execution_id, "s1", [_fact("0", records=0, observed_at=1_000_000.0)]),
            _receipt_statement(
                execution_id, "s1b", [_fact("0", records=0, observed_at=1_000_000.0)]
            ),
        ],
    )

    async def _scenario(db) -> None:
        monitor = await source_alerts_service.SourceNoDataMonitor.load(
            db, execution_id, workspace_id="ws_d115", flow_id="flw_d115"
        )
        assert monitor.enabled is True
        assert [plan.resource_id for plan in monitor.plans] == ["src_d115"]
        assert monitor.plans[0].alert == {
            "enabled": True,
            "timeout_sec": 60,
            "startup_grace_sec": 5,
            "severity": "critical",
        }

        t0 = 1_000_000.0
        # 观测从库里真实读出来（不经 observations 注入）
        observations = await monitor.observe(db, now=t0)
        shards = observations["src_d115"].shards
        assert {s.partition_id for s in shards} == {"0"}
        assert all(s.records == 0 for s in shards)
        assert observations["src_d115"].aggregate() == (True, False, "")

        # 宽限（5s）+ 超时（60s）内不建
        assert await monitor.tick(db, now=t0) == []
        assert await monitor.tick(db, now=t0 + 60) == []
        assert await _rows(db, execution_id) == []

        # 越阈值（65s）建一条 active
        opened = await monitor.tick(db, now=t0 + 66)
        assert len(opened) == 1
        alert = opened[0]
        assert alert["condition_state"] == "active"
        assert alert["level"] == "critical"
        assert "66" in alert["safe_message"] and "65" in alert["safe_message"]
        assert _evidence(alert)["code"] == "no_data_timeout"
        assert _evidence(alert)["state"] == "no_data"

        # 仍空：不重复事件
        assert await monitor.tick(db, now=t0 + 70) == []
        assert len(await _rows(db, execution_id)) == 1

        # 有来数：写一条 records>0 的新鲜事实 → 恢复（resolve 同一行）
        _seed(
            api_db,
            [
                _receipt_statement(
                    execution_id, "s1", [_fact("0", records=7, observed_at=t0 + 80)]
                ),
                _receipt_statement(
                    execution_id, "s1b", [_fact("0", records=3, observed_at=t0 + 80)]
                ),
            ],
        )
        resumed = await monitor.tick(db, now=t0 + 80)
        assert len(resumed) == 1
        assert resumed[0]["id"] == alert["id"]
        assert resumed[0]["condition_state"] == "resolved"
        assert resumed[0]["resolution_reason"] == "data_resumed"

        # 再次全空：重新走宽限，之后新建一条（不把旧行翻回 active）
        _seed(
            api_db,
            [
                _receipt_statement(
                    execution_id, "s1", [_fact("0", records=0, observed_at=t0 + 160)]
                ),
                _receipt_statement(
                    execution_id, "s1b", [_fact("0", records=0, observed_at=t0 + 160)]
                ),
            ],
        )
        assert await monitor.tick(db, now=t0 + 160) == []
        again = await monitor.tick(db, now=t0 + 230)
        assert len(again) == 1
        assert again[0]["id"] != alert["id"]
        assert again[0]["condition_state"] == "active"
        rows = await _rows(db, execution_id)
        assert len(rows) == 2
        assert {row["condition_state"] for row in rows} == {"active", "resolved"}

        # 结束监测：收口幂等
        closed = await monitor.close(db)
        assert len(closed) == 1
        assert closed[0]["condition_state"] == "resolved"
        assert closed[0]["resolution_reason"] == "monitoring_ended"
        assert await monitor.close(db) == []
        assert all(row["condition_state"] == "resolved" for row in await _rows(db, execution_id))

    _run_with_db(api_db, _scenario)


# --- 2. 单分区读取失败 → 未知，已有告警不解除 -----------------------------------


def test_single_partition_failure_keeps_existing_alert(api_db: str) -> None:
    execution_id = "exe_d115_fail"
    _seed(
        api_db,
        _seed_statements(execution_id)
        + [
            _receipt_statement(execution_id, "s1", [_fact("0", records=0, observed_at=1_000_000.0)]),
            _receipt_statement(
                execution_id, "s1b", [_fact("0", records=0, observed_at=1_000_000.0)]
            ),
        ],
    )

    async def _scenario(db) -> None:
        monitor = await source_alerts_service.SourceNoDataMonitor.load(
            db, execution_id, workspace_id="ws_d115", flow_id="flw_d115"
        )
        t0 = 1_000_000.0
        assert await monitor.tick(db, now=t0) == []
        opened = await monitor.tick(db, now=t0 + 66)
        assert len(opened) == 1 and opened[0]["condition_state"] == "active"
        alert_id = opened[0]["id"]

        # s1b 读取失败（poll_ok=False、records=None）→ 该逻辑 source 未知
        _seed(
            api_db,
            [
                _receipt_statement(
                    execution_id, "s1b",
                    [_fact("0", records=None, poll_ok=False, observed_at=t0 + 70)],
                )
            ],
        )
        observations = await monitor.observe(db, now=t0 + 70)
        assert observations["src_d115"].aggregate()[0] is False

        # 未知：既不新触发，也不解除已有告警
        assert await monitor.tick(db, now=t0 + 70) == []
        assert await monitor.tick(db, now=t0 + 80) == []
        rows = await _rows(db, execution_id)
        assert len(rows) == 1
        assert rows[0]["id"] == alert_id
        assert rows[0]["condition_state"] == "active"
        assert rows[0]["resolution_reason"] is None

    _run_with_db(api_db, _scenario)


# --- 3. 缺失 / 过期 / rebalance / 零分区 / 旧格式 → 未知，不触发 ------------------


def test_untrustworthy_facts_never_trigger(api_db: str) -> None:
    t0 = 1_000_000.0
    scenarios = {
        # 分区缺失：s1b 完全没有收据
        "exe_d115_missing": {
            "s1": [_fact("0", records=0, observed_at=t0)],
        },
        # 观测过期：两分区事实都太旧（stale）
        "exe_d115_stale": {
            "s1": [_fact("0", records=0, observed_at=t0 - 500)],
            "s1b": [_fact("0", records=0, observed_at=t0 - 500)],
        },
        # 重平衡：分区未稳定分配
        "exe_d115_rebalance": {
            "s1": [_fact("0", records=0, assigned=False, observed_at=t0)],
            "s1b": [_fact("0", records=0, observed_at=t0)],
        },
        # 零分区：事实列表为空
        "exe_d115_empty_partitions": {
            "s1": [],
            "s1b": [],
        },
    }
    for execution_id, facts_by_step in scenarios.items():
        statements = _seed_statements(execution_id)
        for step_id, facts in facts_by_step.items():
            statements.append(_receipt_statement(execution_id, step_id, facts))
        _seed(api_db, statements)

    # 旧格式：result_json 无 read_facts
    _seed(
        api_db,
        _seed_statements("exe_d115_legacy")
        + [
            _receipt_statement("exe_d115_legacy", "s1", None, legacy=True),
            _receipt_statement("exe_d115_legacy", "s1b", None, legacy=True),
        ],
    )

    async def _scenario(db) -> None:
        for execution_id in list(scenarios) + ["exe_d115_legacy"]:
            monitor = await source_alerts_service.SourceNoDataMonitor.load(
                db, execution_id, workspace_id="ws_d115", flow_id="flw_d115"
            )
            assert monitor.enabled is True
            observations = await monitor.observe(db, now=t0)
            eligible, has_data, _reason = observations["src_d115"].aggregate()
            assert (eligible, has_data) == (False, False), execution_id
            # 即使在阈值之外多拍，也绝不触发
            assert await monitor.tick(db, now=t0) == []
            assert await monitor.tick(db, now=t0 + 66) == []
            assert await monitor.tick(db, now=t0 + 500) == []
            assert await _rows(db, execution_id) == [], execution_id

    _run_with_db(api_db, _scenario)


# --- 4. 两阶段宽限相加：grace 到期仍不建，grace+timeout 才建 --------------------


def test_two_stage_grace_is_additive(api_db: str) -> None:
    execution_id = "exe_d115_grace"
    _seed(
        api_db,
        _seed_statements(
            execution_id, snapshot=_snapshot(timeout_sec=60, grace_sec=5)
        )
        + [
            _receipt_statement(execution_id, "s1", [_fact("0", records=0, observed_at=1_000_000.0)]),
            _receipt_statement(
                execution_id, "s1b", [_fact("0", records=0, observed_at=1_000_000.0)]
            ),
        ],
    )

    async def _scenario(db) -> None:
        monitor = await source_alerts_service.SourceNoDataMonitor.load(
            db, execution_id, workspace_id="ws_d115", flow_id="flw_d115"
        )
        t0 = 1_000_000.0
        # 计时从首次具备判定条件的那一拍起算（t0）
        assert await monitor.tick(db, now=t0) == []
        # 启动宽限内（elapsed=4 < grace 5s）
        assert await monitor.tick(db, now=t0 + 4) == []
        # 宽限已过，但连续空闲未到 65s（若只算 timeout=60s，这里就会误报）
        assert await monitor.tick(db, now=t0 + 64) == []
        assert await _rows(db, execution_id) == []
        # 达到 grace(5)+timeout(60)=65s 才建
        opened = await monitor.tick(db, now=t0 + 65)
        assert len(opened) == 1
        assert opened[0]["condition_state"] == "active"

    _run_with_db(api_db, _scenario)
