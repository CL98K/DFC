"""独立节点心跳 wire（契约 §9.13.0 / `docs/impl/文档与实现差异.md` 定稿 83）的纯协议层用例。

为什么要这个文件：节点在线判据此前**只**由上报表推进（`identity.py::_advance_node_sample`
写 `heartbeat_at`），于是「只上报指标、不心跳」与「只上报、心跳已死」在库内无法区分，
运维也无法在指标采集卡住时仍看到节点活着。定稿 83 要求独立心跳：封闭字段的
`POST /internal/nodes/{id}/heartbeat`、按 `(node_id, principal, boot_id)` 的持久游标，
且「普通 reports 永不推进 `heartbeat_at`」。

本文件钉住三件事（都不连库、不发请求）：

1. 请求体的**封闭字段集与形态**：未知字段、bool 序号、非 v4 nonce、非毫秒 UTC 时间一律
   400；规范摘要与键序无关（重放判定只认内容）。
2. `classify`（纯函数）对游标的判定矩阵：首次、重放、异体同序号、倒退序号、已关闭 boot。
3. 生产侧 `reporter.HeartbeatLoop`：序号严格递增、每次新 nonce、网络未知时**原样重发**、
   游标落盘可续、失败不抛异常更不退出进程，以及「指标采集被阻塞时心跳仍在推进」
   （`reporter.run` 里心跳不在采集链路上）。
"""

from __future__ import annotations

import datetime as dt
import json
import threading
import time

import pytest

from dfc.cli import reporter
from dfc.common.errors import ApiError
from dfc.services.node import heartbeat_ingest, heartbeat_wire

UTC = dt.timezone.utc

#: 一个合法的 UUIDv4（nonce 必须是 v4，且**每次新序号都用新的**）
NONCE_A = "3f2504e0-4f89-41d3-9a0c-0305e82c3301"
NONCE_B = "9b2f7f44-0f1f-4a3e-8f8f-1d2c3b4a5e6f"


def _body(**over: object) -> dict[str, object]:
    """一份最小合法心跳体；`over` 覆盖个别字段用于构造非法输入。"""
    body: dict[str, object] = {
        "heartbeat_schema_version": 1,
        "key_id": "key-1",
        "boot_id": "boot-1",
        "heartbeat_seq": 1,
        "nonce": NONCE_A,
        "sent_at": "2026-12-06T10:00:00.000Z",
    }
    body.update(over)
    return body


# --------------------------------------------------------------------------- #
# 1. 封闭字段集：未知字段、版本、序号形态
# --------------------------------------------------------------------------- #
def test_unknown_field_is_rejected() -> None:
    """契约 §9.13.0「封闭字段集」：多一个字段就 400，不做「忽略未知字段」。"""
    with pytest.raises(ApiError) as excinfo:
        heartbeat_wire.normalize_body(_body(metrics={"cpu": 1}))
    assert excinfo.value.err == "common.bad_param"


def test_schema_version_must_be_one() -> None:
    with pytest.raises(ApiError) as excinfo:
        heartbeat_wire.normalize_body(_body(heartbeat_schema_version=2))
    assert excinfo.value.err == "common.bad_param"


@pytest.mark.parametrize("seq", [True, False, 0, -1, 9223372036854775808, 1.5, "1", None])
def test_heartbeat_seq_must_be_a_positive_int64(seq: object) -> None:
    """序号是 1..2^63-1 的**整数**：bool、浮点、字符串、越界一律 400。

    bool 尤其要拒：Python 里 `True == 1`，放过它会让「序号」变成布尔字段的静默别名。
    """
    with pytest.raises(ApiError) as excinfo:
        heartbeat_wire.normalize_body(_body(heartbeat_seq=seq))
    assert excinfo.value.err == "common.bad_param"


def test_heartbeat_seq_accepts_max_int64() -> None:
    parsed = heartbeat_wire.normalize_body(_body(heartbeat_seq=9223372036854775807))
    assert parsed.seq == 9223372036854775807


# --------------------------------------------------------------------------- #
# 2. nonce / sent_at 的形态
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    "nonce",
    [
        "",
        "not-a-uuid",
        "3f2504e04f8941d39a0c0305e82c3301",  # 32 位 hex 无连字符
        "3f2504e0-4f89-11d3-9a0c-0305e82c3301",  # v1，不是 v4
        "3f2504e0-4f89-41d3-0a0c-0305e82c3301",  # v4 形态但 variant 段不是 8/9/a/b
        "3f2504e0-4f89-41d3-9a0c-0305e82c330g",  # 非法十六进制
        NONCE_A.upper(),  # 规范 v4 是小写
    ],
)
def test_nonce_must_be_canonical_uuid4(nonce: str) -> None:
    with pytest.raises(ApiError) as excinfo:
        heartbeat_wire.normalize_body(_body(nonce=nonce))
    assert excinfo.value.err == "common.bad_param"


@pytest.mark.parametrize(
    "sent_at",
    [
        "2026-12-06T10:00:00Z",  # 缺毫秒
        "2026-12-06T10:00:00.000+00:00",  # 偏移式，不是 Z
        "2026-12-06 10:00:00.000Z",  # 空格分隔
        "2026-12-06T10:00:00.0000Z",  # 4 位小数
        "2026-12-06T10:00:00.000z",  # 小写 z
        "",
        None,
    ],
)
def test_sent_at_must_be_utc_rfc3339_millis(sent_at: object) -> None:
    with pytest.raises(ApiError) as excinfo:
        heartbeat_wire.normalize_body(_body(sent_at=sent_at))
    assert excinfo.value.err == "common.bad_param"


def test_missing_field_is_rejected() -> None:
    body = _body()
    del body["nonce"]
    with pytest.raises(ApiError) as excinfo:
        heartbeat_wire.normalize_body(body)
    assert excinfo.value.err == "common.bad_param"


def test_normalized_body_exposes_parsed_sent_at() -> None:
    parsed = heartbeat_wire.normalize_body(_body())
    assert parsed.sent_at == dt.datetime(2026, 12, 6, 10, 0, 0, tzinfo=UTC)
    assert parsed.sent_at_text == "2026-12-06T10:00:00.000Z"


# --------------------------------------------------------------------------- #
# 3. 规范摘要：只认内容，不认键序
# --------------------------------------------------------------------------- #
def test_digest_ignores_key_order() -> None:
    first = _body()
    flipped = dict(reversed(list(_body().items())))
    assert heartbeat_wire.normalize_body(first).digest == heartbeat_wire.normalize_body(flipped).digest


def test_digest_changes_with_any_field() -> None:
    base = heartbeat_wire.normalize_body(_body()).digest
    variants = [
        _body(heartbeat_seq=2),
        _body(nonce=NONCE_B),
        _body(sent_at="2026-12-06T10:00:00.001Z"),
        _body(boot_id="boot-2"),
        _body(key_id="key-2"),
    ]
    assert all(heartbeat_wire.normalize_body(item).digest != base for item in variants)


# --------------------------------------------------------------------------- #
# 4. 判定矩阵（纯函数）
# --------------------------------------------------------------------------- #
def _cursor(*, seq: int = 1, nonce: str = NONCE_A, digest: str | None = None, closed: bool = False):
    body = heartbeat_wire.normalize_body(_body(heartbeat_seq=seq, nonce=nonce))
    return {
        "last_heartbeat_seq": seq,
        "last_nonce": nonce,
        "payload_sha256": digest if digest is not None else body.digest,
        "closed_at": "2026-12-06T10:00:01.000+00:00" if closed else None,
    }


def test_first_heartbeat_must_start_at_one() -> None:
    """契约「首次 1」：没有游标却报 3 是乱序，不是「允许缺号」。"""
    body = heartbeat_wire.normalize_body(_body(heartbeat_seq=3))
    assert heartbeat_wire.classify(None, body) == heartbeat_wire.OUT_OF_ORDER
    first = heartbeat_wire.normalize_body(_body(heartbeat_seq=1))
    assert heartbeat_wire.classify(None, first) == heartbeat_wire.ACCEPT


def test_same_seq_same_body_is_replay() -> None:
    body = heartbeat_wire.normalize_body(_body())
    assert heartbeat_wire.classify(_cursor(), body) == heartbeat_wire.REPLAY


def test_same_seq_different_body_is_conflict() -> None:
    body = heartbeat_wire.normalize_body(_body(sent_at="2026-12-06T10:00:00.500Z"))
    assert heartbeat_wire.classify(_cursor(), body) == heartbeat_wire.CONFLICT


def test_last_nonce_with_new_seq_is_conflict() -> None:
    """契约「last_nonce 配新序号」= 409 report_conflict：同一 nonce 不能承载两段事实。"""
    body = heartbeat_wire.normalize_body(_body(heartbeat_seq=2, nonce=NONCE_A))
    assert heartbeat_wire.classify(_cursor(seq=1, nonce=NONCE_A), body) == heartbeat_wire.CONFLICT


def test_backwards_sequence_is_out_of_order() -> None:
    body = heartbeat_wire.normalize_body(_body(heartbeat_seq=5, nonce=NONCE_B))
    assert heartbeat_wire.classify(_cursor(seq=9, nonce=NONCE_A), body) == heartbeat_wire.OUT_OF_ORDER


def test_higher_sequence_with_new_nonce_is_accepted() -> None:
    """允许缺号：seq 从 1 跳到 5 是正常的（客户端丢包/重启后探测对齐）。"""
    body = heartbeat_wire.normalize_body(_body(heartbeat_seq=5, nonce=NONCE_B))
    assert heartbeat_wire.classify(_cursor(seq=1, nonce=NONCE_A), body) == heartbeat_wire.ACCEPT


def test_closed_boot_never_reopens() -> None:
    body = heartbeat_wire.normalize_body(_body(heartbeat_seq=2, nonce=NONCE_B))
    assert heartbeat_wire.classify(_cursor(closed=True), body) == heartbeat_wire.OUT_OF_ORDER


def test_classify_rejects_unknown_verdict_inputs_are_contained() -> None:
    """总表：判定只会给出四种结论之一（防止以后加分支时漏掉一格）。"""
    assert set(heartbeat_wire.VERDICTS) == {
        heartbeat_wire.ACCEPT,
        heartbeat_wire.REPLAY,
        heartbeat_wire.CONFLICT,
        heartbeat_wire.OUT_OF_ORDER,
    }


# --------------------------------------------------------------------------- #
# 5. 路径与生产侧报文
# --------------------------------------------------------------------------- #
def test_heartbeat_url_is_the_internal_single_endpoint() -> None:
    url = heartbeat_wire.heartbeat_url("https://dfc.example.com/", "node-1")
    assert url == "https://dfc.example.com/api/v1/internal/nodes/node-1/heartbeat"


def test_build_body_is_closed_and_self_consistent() -> None:
    sent_at = dt.datetime(2026, 12, 6, 10, 0, 0, 123456, tzinfo=UTC)
    body = heartbeat_wire.build_body(boot_id="boot-1", seq=7, nonce=NONCE_B, sent_at=sent_at)
    assert set(body) == heartbeat_wire.FIELD_NAMES
    assert body["sent_at"] == "2026-12-06T10:00:00.123Z"  # 截到毫秒，不带微秒尾巴
    # 自己造的报文必须能过自己的校验（否则生产侧会持续被 400 打回）
    assert heartbeat_wire.normalize_body(body).seq == 7


def test_build_body_generates_uuid4_nonce_by_default() -> None:
    body = heartbeat_wire.build_body(boot_id="boot-1", seq=1)
    parsed = heartbeat_wire.normalize_body(body)
    assert heartbeat_wire.is_uuid4(parsed.nonce)


# --------------------------------------------------------------------------- #
# 6. 生产侧发送循环
# --------------------------------------------------------------------------- #
class _Recorder:
    """假的 `reporter._post`：记录每次发送的完整报文，并按脚本回状态码。"""

    def __init__(self, statuses: list[int] | None = None, *, raises: bool = False) -> None:
        self.sent: list[dict[str, object]] = []
        self.statuses = list(statuses or [])
        self.raises = raises
        self.lock = threading.Lock()

    def __call__(self, url, token, payload, timeout, context=None):
        with self.lock:
            self.sent.append(payload)
            index = len(self.sent) - 1
        if self.raises:
            raise TimeoutError("模拟网络栈直接把异常抛出来")
        status = self.statuses[index] if index < len(self.statuses) else 202
        receipt = {"accepted": True} if status in (200, 202) else {"code": "x"}
        return status, receipt


def _loop(recorder, tmp_path, *, interval: float = 60.0) -> reporter.HeartbeatLoop:
    return reporter.HeartbeatLoop(
        api_url="https://dfc.example.com",
        node_id="node-1",
        token="tok",
        boot_id="boot-1",
        interval=interval,
        timeout=1.0,
        state_dir=tmp_path,
        post=recorder,
    )


def test_send_once_uses_increasing_seq_and_fresh_nonce(tmp_path) -> None:
    recorder = _Recorder()
    loop = _loop(recorder, tmp_path)
    assert loop.send_once() == 202
    assert loop.send_once() == 202
    first, second = recorder.sent
    assert first["heartbeat_seq"] == 1
    assert second["heartbeat_seq"] == 2
    # 新序号必须新 nonce（同一个 nonce 配新序号会被服务端判 conflict）
    assert first["nonce"] != second["nonce"]
    assert (loop.state_dir / reporter.HEARTBEAT_STATE_FILE).is_file()


def test_state_resumes_after_restart(tmp_path) -> None:
    recorder = _Recorder()
    assert _loop(recorder, tmp_path).send_once() == 202
    # 新进程（同 boot）：从落盘游标继续，不回到 1（回到 1 会被判 out_of_order）
    restarted = _loop(recorder, tmp_path)
    assert restarted.send_once() == 202
    assert [item["heartbeat_seq"] for item in recorder.sent] == [1, 2]


def test_new_boot_restarts_sequence_at_one(tmp_path) -> None:
    recorder = _Recorder()
    assert _loop(recorder, tmp_path).send_once() == 202
    fresh = reporter.HeartbeatLoop(
        api_url="https://dfc.example.com",
        node_id="node-1",
        token="tok",
        boot_id="boot-2",
        interval=60.0,
        timeout=1.0,
        state_dir=tmp_path,
        post=recorder,
    )
    assert fresh.send_once() == 202
    assert [item["heartbeat_seq"] for item in recorder.sent] == [1, 1]
    assert recorder.sent[0]["boot_id"] != recorder.sent[1]["boot_id"]


def test_network_unknown_retries_the_identical_body(tmp_path) -> None:
    """契约「网络结果未知只重试原 body」：同 seq、同 nonce、同 sent_at 原样再发。"""
    recorder = _Recorder([0, 0, 202])
    loop = _loop(recorder, tmp_path)
    assert loop.send_once() == 202
    assert len(recorder.sent) == 3
    assert recorder.sent[0] == recorder.sent[1] == recorder.sent[2]


def test_conflict_moves_to_a_new_sequence(tmp_path) -> None:
    recorder = _Recorder([409, 202])
    loop = _loop(recorder, tmp_path)
    assert loop.send_once() == 202
    assert recorder.sent[0]["heartbeat_seq"] == 1
    assert recorder.sent[1]["heartbeat_seq"] == 2
    assert recorder.sent[0]["nonce"] != recorder.sent[1]["nonce"]


def test_client_clock_skew_keeps_sequence_when_nothing_accepted(tmp_path) -> None:
    """400 clock_skew：本序号没被接受 → 仍是 seq=1，但换新 nonce 与新 sent_at。"""
    recorder = _Recorder([400, 202])
    loop = _loop(recorder, tmp_path)
    assert loop.send_once() == 202
    first, second = recorder.sent
    assert first["heartbeat_seq"] == 1 and second["heartbeat_seq"] == 1
    assert first["nonce"] != second["nonce"]
    # sent_at 是毫秒精度（契约要求三位小数），两次调用可能落在同一毫秒：只要求不倒退。
    assert second["sent_at"] >= first["sent_at"]


def test_send_once_swallows_transport_exceptions(tmp_path) -> None:
    """心跳失败只告警：`_post` 自己抛异常也绝不能把上报进程带走。"""
    recorder = _Recorder([202], raises=True)
    loop = _loop(recorder, tmp_path)
    assert loop.send_once() == 0
    assert loop.failures == 1


def test_loop_thread_sends_repeatedly_and_stops(tmp_path) -> None:
    recorder = _Recorder()
    loop = _loop(recorder, tmp_path, interval=0.02)
    loop.start()
    try:
        deadline = time.monotonic() + 2.0
        while len(recorder.sent) < 3 and time.monotonic() < deadline:
            time.sleep(0.01)
    finally:
        loop.close(wait=2.0)
    assert len(recorder.sent) >= 3
    assert not loop.is_alive()


def test_heartbeat_progresses_while_metric_collection_is_blocked(monkeypatch, tmp_path) -> None:
    """必验项「阻塞指标采集但心跳仍推进」：心跳不在采集链路上。

    `_collect_for_report` 卡在一个一直不放的 Event 上（模拟进程探测/驱动查询挂住），
    心跳循环仍必须按自己的周期发出 3 跳以上——这正是定稿 83 拒绝「用报告延命」的理由。
    """
    recorder = _Recorder()
    release = threading.Event()

    def _blocked():
        release.wait(10.0)
        return None, "unknown", "blocked"

    monkeypatch.setattr(reporter, "_collect_for_report", _blocked)
    monkeypatch.setattr(reporter, "_post", recorder)
    monkeypatch.setattr(reporter.bus_samples, "collect", lambda **kwargs: None)
    # 日志链路绑定的是真 HTTPS 发送器：这里换成不吃网络的空实现，避免 DNS 超时掩盖心跳行为。
    monkeypatch.setattr(reporter.LogUploader, "run_once", lambda self: 0)
    monkeypatch.setenv("DFC_LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setenv("DFC_STATE_DIR", str(tmp_path / "state"))

    done = threading.Event()

    def _main() -> None:
        try:
            reporter.run(
                api_url="https://dfc.example.com",
                node_id="node-1",
                token="tok",
                interval=0.05,
                timeout=0.5,
                once=True,
                heartbeat_interval=0.02,
            )
        finally:
            done.set()

    worker = threading.Thread(target=_main, daemon=True)
    worker.start()
    try:
        deadline = time.monotonic() + 5.0
        while len(recorder.sent) < 3 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert len(recorder.sent) >= 3, "指标采集被阻塞时心跳没有推进"
    finally:
        release.set()
        worker.join(5.0)
    assert done.is_set()


def test_run_sends_one_heartbeat_before_the_first_report(monkeypatch, tmp_path) -> None:
    """`once=True` 的连通性自检必须留下 heartbeat_at：首跳在采集之前同步发出。"""
    recorder = _Recorder()
    observed: list[str] = []

    def _collect():
        observed.append("collect")
        return None, "unknown", "not-collected"

    monkeypatch.setattr(reporter, "_collect_for_report", _collect)
    monkeypatch.setattr(reporter, "_post", recorder)
    monkeypatch.setattr(reporter.bus_samples, "collect", lambda **kwargs: None)
    monkeypatch.setenv("DFC_LOG_DIR", str(tmp_path / "logs"))
    monkeypatch.setenv("DFC_STATE_DIR", str(tmp_path / "state"))

    assert (
        reporter.run(
            api_url="https://dfc.example.com",
            node_id="node-1",
            token="tok",
            interval=0.05,
            timeout=0.5,
            once=True,
            heartbeat_interval=0.05,
        )
        == 0
    )
    assert observed == ["collect"]
    # 第一跳必是 seq=1 的心跳（上报的报文带 report_seq，心跳带 heartbeat_seq）
    assert recorder.sent[0]["heartbeat_seq"] == 1
    assert "report_seq" not in recorder.sent[0]
    assert any("report_seq" in item for item in recorder.sent[1:])
    # 心跳报文里没有指标/进程内容：心跳不证明 worker/NATS/任务健康（契约 §9.13.0）
    assert set(recorder.sent[0]) == heartbeat_wire.FIELD_NAMES


def test_state_file_is_written_atomically(tmp_path) -> None:
    """落盘用临时文件 + `os.replace`：半截 JSON 会让重启后的游标读崩（退化成 seq=1 → 409）。"""
    recorder = _Recorder()
    loop = _loop(recorder, tmp_path)
    assert loop.send_once() == 202
    path = tmp_path / reporter.HEARTBEAT_STATE_FILE
    data = json.loads(path.read_text(encoding="utf-8"))
    assert data["boot_id"] == "boot-1"
    assert data["last_seq"] == 1
    assert [item.name for item in tmp_path.iterdir() if item.name.endswith(".tmp")] == []


# --------------------------------------------------------------------------- #
# 服务端写入面：心跳只碰 dfc_node / 心跳游标，不碰采样列之外的任何东西
# --------------------------------------------------------------------------- #
def _sql_constants(module: object) -> list[tuple[str, str]]:
    found: list[tuple[str, str]] = []
    for name in dir(module):
        if name.startswith("_"):
            value = getattr(module, name)
            if isinstance(value, str) and value.lstrip().upper().startswith(
                ("SELECT", "INSERT", "UPDATE", "DELETE")
            ):
                found.append((name, value))
    return found


def test_ingest_sql_only_touches_node_and_cursor_tables() -> None:
    """§9.13.0：心跳「只推进在线状态」，不得续租任务、不得写采样。

    把它钉成静态用例是为了守住最容易回退的一步：有人为了「顺手续租」在心跳链路上
    加一条 `dfc_task_lease` 写入，行为测试只有在造出租约行时才看得见，静态检查每次都看得见。
    """
    allowed = {"dfc_node", "dfc_node_heartbeat_cursor"}
    seen: set[str] = set()
    for name, sql in _sql_constants(heartbeat_ingest):
        upper = sql.upper()
        for table in allowed:
            if table.upper() in upper:
                seen.add(table)
        lowered = sql.lower()
        assert "lease" not in lowered, f"{name} 不得触碰租约：{sql}"
        assert "sampled_at" not in lowered, f"{name} 不得写采样列：{sql}"
        for forbidden in ("dfc_task", "dfc_counter", "dfc_node_report_cursor"):
            assert forbidden not in lowered, f"{name} 越界写入 {forbidden}：{sql}"
        if upper.lstrip().startswith(("INSERT", "UPDATE", "DELETE")):
            assert any(t.upper() in upper for t in allowed), f"{name} 写到了别的表：{sql}"
    assert "dfc_node_heartbeat_cursor" in seen, "心跳游标表必须由本模块维护"
