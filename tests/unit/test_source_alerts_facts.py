"""D-114（台账 70）：step 读取事实经 IPC 到控制侧聚合的实测证据。

链路：`dfc/runtime/step/runner.py` 把 connector 的 `read_facts` 塞进进度事件 →
`dfc/runtime/worker/supervisor.py:1035-1037` 落进 `dfc_ipc_receipt.result_json` →
`dfc/services/exec/source_alerts.py` 读收据、聚合成 `ShardObservation` →
`nodata.evaluate_no_data` → **控制侧**调 `alerts_service.ensure_source_alert/resolve_source_alert`。

这里用内存假 db 覆盖三段：收据形状、聚合判定、告警服务入口参数；不接触 PostgreSQL。
"""

from __future__ import annotations

import pathlib

import pytest

from dfc.runtime.step import store as step_store
from dfc.runtime.step.plan import StepPlan
from dfc.runtime.worker import supervisor as supervisor_mod
from rt_ports import PORTS
import functools

_WS = functools.partial(supervisor_mod.WorkerSupervisor, ports=PORTS)
from dfc.services.exec import source_alerts
from dfc.services.flow import nodata
from dfc.services.system import alerts as alerts_service

import support

ALERT = {
    "enabled": True,
    "timeout_sec": 60,
    "startup_grace_sec": 30,
    "severity": "critical",
}
GRACE = 30.0
THRESHOLD = 90.0
BASE = 1000.0
PLAN = nodata.NoDataPlan(
    resource_id="src_1",
    step_ids=("s1",),
    ds_id="ds_1",
    table="orders",
    datasource_type="kafka",
    alert=dict(ALERT),
)


def _fact(*, records=0, poll_ok=True, observed_at=BASE, partition="0") -> dict:
    """`KafkaSource.read_facts` 的形状（`dfc/runtime/connectors/kafka.py:395-425`）。"""
    return {
        "partition": partition,
        "assigned": True,
        "poll_ok": poll_ok,
        "records": records,
        "paused": False,
        "backpressure": False,
        "observed_at": observed_at,
    }


# -- 第一段：supervisor 把 read_facts 透传进收据 ------------------------------- #


class _Cursor:
    def __init__(self, rowcount: int = 1) -> None:
        self.rowcount = rowcount
        self._rows: list[dict] = []

    async def fetchone(self):
        return self._rows[0] if self._rows else None


class _ReceiptConn:
    def __init__(self, statements: list) -> None:
        self._statements = statements

    async def execute(self, sql: str, params: tuple = ()):
        self._statements.append((" ".join(sql.split()), params))
        return _Cursor(1)


class _Transaction:
    def __init__(self, conn: _ReceiptConn) -> None:
        self._conn = conn

    async def __aenter__(self) -> _ReceiptConn:
        return self._conn

    async def __aexit__(self, *_exc) -> bool:
        return False


class ReceiptDb:
    """只实现 `_persist_event` 用到的 `transaction()/execute()`，不连库。"""

    def __init__(self) -> None:
        self.statements: list[tuple[str, tuple]] = []

    def transaction(self) -> _Transaction:
        return _Transaction(_ReceiptConn(self.statements))


def _persist(data: dict, *, execution_id: str = "exe_1", step_id: str = "s1", epoch: int = 4):
    db = ReceiptDb()
    supervisor = _WS(db, "postgresql://unused")
    plan = StepPlan(execution_id=execution_id, step_id=step_id, epoch=epoch)
    support.run(lambda: supervisor._persist_event(plan, data))
    assert db.statements, "应当写了一条 IPC 收据"
    sql, params = db.statements[0]
    assert "INSERT INTO dfc_ipc_receipt" in sql
    blob = params[5]
    payload = getattr(blob, "obj", blob)
    return params, payload


def test_receipt_carries_read_facts_written_by_supervisor() -> None:
    facts = [_fact(partition="0"), _fact(partition="1", records=3)]
    params, payload = _persist({"event_seq": 3, "status": "running", "read_facts": facts})
    assert params[0] == "exe_1" and params[1] == "s1" and params[2] == 4 and params[3] == 3
    assert payload["type"] == "event" and payload["epoch"] == 4
    assert payload["status"] == "running"
    assert payload["read_facts"] == facts        # 原样透传，不改写分区事实


def test_receipt_keeps_legacy_shape_when_no_read_facts() -> None:
    _params, payload = _persist({"event_seq": 1, "status": "running"})
    assert "read_facts" not in payload           # 旧子进程/批式源：不写该键
    _params, payload = _persist({"event_seq": 2, "status": "running", "read_facts": None})
    assert "read_facts" not in payload           # 显式 None 也不落键


def test_receipt_rejects_event_without_seq() -> None:
    db = ReceiptDb()
    supervisor = _WS(db, "postgresql://unused")
    plan = StepPlan(execution_id="exe_1", step_id="s1", epoch=4)
    with pytest.raises(supervisor_mod.IpcDivergence):
        support.run(lambda: supervisor._persist_event(plan, {"status": "running"}))
    assert db.statements == []


# -- 第二段：控制侧把收据聚合进告警服务 --------------------------------------- #


class ChainDb:
    """`observe_steps` 只读收据；告警写入被替换成记录器，因此不接触 PG。"""

    def __init__(self, rows) -> None:
        self.rows = list(rows)
        self.statements: list[tuple[str, tuple]] = []

    async def fetch_all(self, sql: str, params: tuple = ()):
        self.statements.append((" ".join(sql.split()), params))
        return list(self.rows)


@pytest.fixture
def alert_calls(monkeypatch):
    calls = {"ensure": [], "resolve": [], "resolve_execution": []}

    async def ensure(db, **kwargs):
        calls["ensure"].append(kwargs)
        return {"id": "alert_1", "condition_state": "active", **kwargs}

    async def resolve(db, **kwargs):
        calls["resolve"].append(kwargs)
        return {"id": "alert_1", "condition_state": "resolved", **kwargs}

    async def resolve_execution(db, **kwargs):
        calls["resolve_execution"].append(kwargs)
        return []

    monkeypatch.setattr(alerts_service, "ensure_source_alert", ensure)
    monkeypatch.setattr(alerts_service, "resolve_source_alert", resolve)
    monkeypatch.setattr(alerts_service, "resolve_execution_sources", resolve_execution)
    return calls


def _receipt_row(facts, *, step_id="s1", payload_extra=None) -> dict:
    payload = {"type": "event", "epoch": 4, "status": "running"}
    if facts is not None:
        payload["read_facts"] = facts
    if payload_extra:
        payload.update(payload_extra)
    return {"step_id": step_id, "epoch": 4, "event_seq": 9, "result_json": payload}


def test_empty_read_only_opens_after_measured_threshold(alert_calls) -> None:
    db = ChainDb([_receipt_row([_fact(records=0)])])
    monitor = source_alerts.SourceNoDataMonitor("exe_1", [PLAN])
    support.run(lambda: monitor.tick(db, now=BASE))
    assert alert_calls["ensure"] == []                       # 宽限内：零告警
    events = support.run(lambda: monitor.tick(db, now=BASE + THRESHOLD))
    assert len(alert_calls["ensure"]) == 1
    kwargs = alert_calls["ensure"][0]
    assert kwargs["execution_id"] == "exe_1"
    assert kwargs["resource_id"] == "src_1"
    assert kwargs["level"] == "critical"
    assert kwargs["target"] == "exe_1/src_1"
    assert kwargs["component"] == "dfc-worker"
    assert kwargs["step_id"] == "s1"
    assert kwargs["evidence"]["state"] == "no_data"
    assert kwargs["evidence"]["code"] == nodata.REASON_TIMEOUT
    assert kwargs["evidence"]["resource_id"] == "src_1"
    assert kwargs["evidence"]["resource_type"] == "flow_source"
    assert kwargs["evidence"]["execution_id"] == "exe_1"
    message = kwargs["safe_message"]
    assert "已连续 90" in message and "阈值 90 秒" in message
    assert "没有从数据源读到任何新记录" in message
    assert "orders" not in message            # 安全文案不含表名/客户值
    assert events and events[0]["condition_state"] == "active"
    # 收据查询走的是 IPC 收据表，不是告警表
    assert all("dfc_ipc_receipt" in sql for sql, _ in db.statements)
    assert all("dfc_alert" not in sql for sql, _ in db.statements)


def test_data_resumed_resolves_active_alert(alert_calls) -> None:
    db = ChainDb([_receipt_row([_fact(records=0)])])
    monitor = source_alerts.SourceNoDataMonitor("exe_1", [PLAN])
    support.run(lambda: monitor.tick(db, now=BASE))
    support.run(lambda: monitor.tick(db, now=BASE + THRESHOLD))
    assert len(alert_calls["ensure"]) == 1

    db.rows = [_receipt_row([_fact(records=4, observed_at=BASE + 100)])]
    events = support.run(lambda: monitor.tick(db, now=BASE + 100))
    assert len(alert_calls["resolve"]) == 1
    kwargs = alert_calls["resolve"][0]
    assert kwargs["execution_id"] == "exe_1"
    assert kwargs["resource_id"] == "src_1"
    assert kwargs["resolution_reason"] == alerts_service.RESOLUTION_DATA_RESUMED
    assert events and events[0]["condition_state"] == "resolved"
    assert monitor.timings["src_1"].alert_active is False


def test_unknown_observation_neither_opens_nor_resolves(alert_calls) -> None:
    """读取失败（poll_ok=False / records=None）不等于「空读」，不能伪装成正常。"""
    monitor = source_alerts.SourceNoDataMonitor("exe_1", [PLAN])
    monitor.timings = {"src_1": nodata.NoDataTiming(empty_since=BASE, alert_active=True)}
    db = ChainDb([_receipt_row([_fact(records=None, poll_ok=False, observed_at=BASE + 50)])])
    events = support.run(lambda: monitor.tick(db, now=BASE + 50))
    assert events == []
    assert alert_calls["ensure"] == []
    assert alert_calls["resolve"] == []
    assert monitor.timings["src_1"].alert_active is True      # 已开的告警不被误收口
    assert monitor.timings["src_1"].empty_since is None       # 计时清零，不把失败算作无数据


@pytest.mark.parametrize(
    "rows",
    [
        [],                                                   # 缺收据
        [_receipt_row(None)],                                 # 旧格式：没有 read_facts 键
        [_receipt_row([])],                                   # 空 facts
        [{"step_id": "s1", "epoch": 4, "event_seq": 9, "result_json": "{not json"}],
        [_receipt_row(None, payload_extra={"read_facts": "oops"})],
    ],
)
def test_missing_or_legacy_receipts_stay_unknown(alert_calls, rows) -> None:
    monitor = source_alerts.SourceNoDataMonitor("exe_1", [PLAN])
    monitor.timings = {"src_1": nodata.NoDataTiming(empty_since=BASE, alert_active=True)}
    events = support.run(lambda: monitor.tick(ChainDb(rows), now=BASE + THRESHOLD * 2))
    assert events == []
    assert alert_calls == {"ensure": [], "resolve": [], "resolve_execution": []}
    assert monitor.timings["src_1"].alert_active is True
    assert monitor.timings["src_1"].empty_since is None


def test_supervisor_receipt_end_to_end_opens_alert(alert_calls) -> None:
    """闭环：supervisor 真实写出的 result_json 直接喂给聚合侧。"""
    _params, payload = _persist(
        {"event_seq": 3, "status": "running", "read_facts": [_fact(records=0)]}
    )
    db = ChainDb([{"step_id": "s1", "epoch": 4, "event_seq": 3, "result_json": payload}])
    monitor = source_alerts.SourceNoDataMonitor("exe_1", [PLAN])
    support.run(lambda: monitor.tick(db, now=BASE))
    assert alert_calls["ensure"] == []
    support.run(lambda: monitor.tick(db, now=BASE + THRESHOLD))
    assert len(alert_calls["ensure"]) == 1
    assert alert_calls["ensure"][0]["evidence"]["code"] == nodata.REASON_TIMEOUT


# -- 第三段：调度器一拍建/收口 ------------------------------------------------ #


class TickDb(ChainDb):
    """`tick_execution_monitors` 用到的三处查询：执行列表、执行→发布、发布快照、收据。"""

    def __init__(self, executions, snapshot, rows) -> None:
        super().__init__(rows)
        self.executions = list(executions)
        self.snapshot = snapshot

    async def fetch_all(self, sql: str, params: tuple = ()):
        text = " ".join(sql.split())
        if "dfc_ipc_receipt" in text:
            return await super().fetch_all(sql, params)
        if "FROM dfc_execution WHERE status" in text:
            return list(self.executions)
        return []

    async def fetch_one(self, sql: str, params: tuple = ()):
        text = " ".join(sql.split())
        if "FROM dfc_execution WHERE id" in text:
            return {"flow_id": "flow_1", "release": "r1"}
        if "dfc_flow_release" in text:
            # 运行期门禁要 `workspace_id`（查跨空间引用是否已撤销）+ 冻结快照本体。
            return {"workspace_id": "ws_1", "snapshot_json": self.snapshot}
        return None

    async def fetch_value(self, sql: str, params: tuple = ()):
        if "dfc_flow_release" in sql:
            return self.snapshot
        return None


def _snapshot() -> dict:
    return {
        "nodes": [
            {
                "step_id": "s1",
                "resource_id": "src_1",
                "datasource_type": "kafka",
                "read": {"no_data_alert": dict(ALERT)},
            }
        ]
    }


def test_tick_execution_monitors_builds_then_closes_monitor(alert_calls) -> None:
    execution = {"id": "exe_1", "workspace_id": "ws_1", "flow_id": "flow_1", "trace_id": "tr_1"}
    db = TickDb([execution], _snapshot(), [_receipt_row([_fact(records=0)])])
    source_alerts.reset_monitors()
    try:
        support.run(lambda: source_alerts.tick_execution_monitors(db, now=BASE))
        assert alert_calls["ensure"] == []                   # 宽限内
        support.run(lambda: source_alerts.tick_execution_monitors(db, now=BASE + THRESHOLD))
        assert len(alert_calls["ensure"]) == 1
        assert alert_calls["ensure"][0]["workspace_id"] == "ws_1"
        assert alert_calls["ensure"][0]["trace_id"] == "tr_1"

        db.executions = []                                   # 执行离开监控状态 → 收口
        support.run(lambda: source_alerts.tick_execution_monitors(db, now=BASE + THRESHOLD + 5))
        assert len(alert_calls["resolve"]) == 1
        assert alert_calls["resolve"][0]["resolution_reason"] == alerts_service.RESOLUTION_MONITORING_ENDED
        # 已收口后再拍一拍：不重复收口
        support.run(lambda: source_alerts.tick_execution_monitors(db, now=BASE + THRESHOLD + 10))
        assert len(alert_calls["resolve"]) == 1
    finally:
        source_alerts.reset_monitors()


# -- 第四段：无数据告警不在 step 进程里产生，也不由 step 直写 PG 告警 ---------- #


class _RemoteStore:
    """`RemoteStore` 的形状（`is_remote_store=True` + `store_call`），只记录 RPC。"""

    is_remote_store = True

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []

    async def store_call(self, op: str, args: dict | None = None):
        self.calls.append((op, dict(args or {})))
        return "alert-from-parent"


def test_step_side_alert_is_an_rpc_not_a_sql_write() -> None:
    remote = _RemoteStore()
    alert_id = support.run(
        lambda: step_store.raise_alert(
            remote,
            level="warning",
            type_="source_not_found",
            title="step s1 读不到源",
            target="src_1",
            execution_id="exe_1",
            step_id="s1",
            epoch=4,
            trace_id="tr_1",
        )
    )
    assert alert_id == "alert-from-parent"
    assert [op for op, _ in remote.calls] == ["raise_alert"]
    assert "INSERT" not in str(remote.calls)              # 子进程不发 SQL，只发 RPC


def test_step_side_never_emits_no_data_alerts() -> None:
    root = pathlib.Path(__file__).resolve().parents[2]
    for rel in (
        "dfc/runtime/step/runner.py",
        "dfc/runtime/step/store.py",
        "dfc/runtime/connectors/kafka.py",
    ):
        text = (root / rel).read_text(encoding="utf-8")
        assert "services/exec/source_alerts" not in text, rel
        assert "services.exec.source_alerts" not in text, rel
        assert "source.no_data" not in text, rel
    # 聚合器自己不写告警行，落库一律经 alerts_service（参数契约见上面的断言）
    text = (root / "dfc/services/exec/source_alerts.py").read_text(encoding="utf-8")
    assert "INSERT INTO dfc_alert" not in text
    assert "UPDATE dfc_alert" not in text
    assert "alerts_service.ensure_source_alert" in text
    assert "alerts_service.resolve_source_alert" in text
