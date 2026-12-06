"""进程快照的离线校验（不连库、不发请求）：校验、DTO 口径、组件标签。

集成闭环在 `tests/integration/test_node_process_snapshot.py`；这里钉住三件纯逻辑：

1. `identity._process_sample` 对 `component` 的取舍——只认 A.1.6 的 CHECK 枚举
   （report|worker|nats|step），缺省留 NULL，其它取值整份拒绝（不猜成 worker）；
2. `node.process_snapshot_dto` 的质量口径——valid 才回行，陈旧判 stale，
   unknown 一律 `processes=null`，且行字段是给人看的短名；
3. 采集侧角色 → 落库组件的映射（`reporter.COMPONENT_BY_ROLE`）覆盖所有受管角色，
   取值不越出接收端的枚举。
"""

from __future__ import annotations

import os
import time
from datetime import datetime, timedelta, timezone

import pytest

from dfc.cli import reporter
from dfc.common import timeutil
from dfc.services.node import identity as identity_service
from dfc.services.node import node as node_service

STALE = identity_service.PROCESS_SNAPSHOT_STALE_SECONDS


# --------------------------------------------------------------------------- #
# 1. 上报校验：component 枚举
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("component", ["report", "worker", "nats", "step"])
def test_process_sample_accepts_known_components(component: str) -> None:
    sample = identity_service._process_sample({"processes": [{"pid": 10, "component": component}]})
    assert sample["quality"] == "good"
    assert sample["rows"] == [
        {
            "pid": 10,
            "component": component,
            "step_id": None,
            "execution_id": None,
            "cpu_pct": None,
            "mem_mb": None,
            "uptime_s": None,
        }
    ]


def test_process_sample_keeps_component_null_when_absent() -> None:
    """老版本上报（task-11 之前的行没有 component）不能被拒，也不能被编成某一类。"""
    sample = identity_service._process_sample({"processes": [{"pid": 11}]})
    assert sample["quality"] == "good"
    assert sample["rows"][0]["component"] is None


def test_process_sample_strips_surrounding_space() -> None:
    """采集端偶尔带空白：去空白后仍在枚举内就接受，不因此整份丢弃。"""
    sample = identity_service._process_sample({"processes": [{"pid": 14, "component": " worker "}]})
    assert sample["quality"] == "good"
    assert sample["rows"][0]["component"] == "worker"


@pytest.mark.parametrize("component", ["", "  ", "dfc-worker", "WORKER", "/usr/bin/nats", 5, True])
def test_process_sample_rejects_unknown_component(component) -> None:
    sample = identity_service._process_sample(
        {"processes": [{"pid": 12, "component": "worker"}, {"pid": 13, "component": component}]}
    )
    # 整份拒绝：好的一条也不写，reason 指到具体字段
    assert sample["quality"] == "unknown"
    assert sample["reason"] == "process_component_invalid"
    assert sample["present"] is True
    assert sample["reported"] == 2
    assert sample["rows"] is None


def test_process_components_match_migration_enum() -> None:
    """常量与迁移 0042 的 CHECK 枚举必须一致（DDL 是 A.1.6 的那四个短名）。"""
    assert identity_service.PROCESS_COMPONENTS == ("report", "worker", "nats", "step")


# --------------------------------------------------------------------------- #
# 2. 诊断视图 DTO：质量口径
# --------------------------------------------------------------------------- #
ROW = {
    "pid": 10,
    "component": "worker",
    "step_id": "st-1",
    "execution_id": "ex-1",
    "cpu_pct": 5,
    "mem_mb": 7,
    "uptime_s": 9,
}


def _node_row(quality: str, reason: str | None, sampled_at: datetime | None) -> dict:
    return {
        "process_quality": quality,
        "process_quality_reason": reason,
        "process_sampled_at": sampled_at,
    }


def test_dto_returns_rows_only_when_valid_and_fresh() -> None:
    now = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    dto = node_service.process_snapshot_dto(
        _node_row("valid", None, now - timedelta(seconds=30)), [ROW], now=now
    )
    assert dto["quality"] == "valid"
    assert dto["quality_reason"] is None
    assert dto["sampled_at"] == timeutil.fmt(now - timedelta(seconds=30))  # 控制面时区（Asia/Shanghai）
    # 行字段是页面/契约的短名：step/execution/cpu/mem，不是 *_id 与 *_pct
    assert dto["processes"] == [
        {
            "pid": 10,
            "component": "worker",
            "step": "st-1",
            "execution": "ex-1",
            "cpu": 5,
            "mem": 7,
            "uptime_s": 9,
        }
    ]


def test_dto_marks_stale_snapshot_unknown_without_rows() -> None:
    now = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    sampled = now - timedelta(seconds=STALE + 1)
    dto = node_service.process_snapshot_dto(_node_row("valid", None, sampled), [ROW], now=now)
    assert dto["quality"] == "unknown"
    assert dto["quality_reason"] == "stale"
    assert dto["processes"] is None
    assert dto["sampled_at"] == timeutil.fmt(sampled)  # 仍回上次成功时刻，只是不当现状


def test_dto_accepts_snapshot_exactly_at_threshold() -> None:
    now = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    dto = node_service.process_snapshot_dto(
        _node_row("valid", None, now - timedelta(seconds=STALE)), [ROW], now=now
    )
    assert dto["quality"] == "valid"  # 「超过 180 秒」才陈旧，恰好 180 秒还不算
    assert dto["processes"] is not None


def test_dto_treats_valid_without_timestamp_as_missing() -> None:
    dto = node_service.process_snapshot_dto(_node_row("valid", None, None), [ROW])
    assert (dto["quality"], dto["quality_reason"], dto["processes"]) == ("unknown", "missing", None)


@pytest.mark.parametrize(
    "quality,reason,expected",
    [
        ("unknown", "missing", "missing"),
        ("unknown", "too_many_processes", "too_many_processes"),
        ("unknown", None, "missing"),  # 没写原因的 unknown 也不能变成「没有进程」
        ("", None, "missing"),
        ("good", None, "unknown"),  # 不认识的质量值一律当不可信
    ],
)
def test_dto_never_returns_rows_for_unknown_quality(quality, reason, expected) -> None:
    dto = node_service.process_snapshot_dto(_node_row(quality, reason, None), [ROW])
    assert dto["quality"] == "unknown"
    assert dto["quality_reason"] == expected
    assert dto["processes"] is None


# --------------------------------------------------------------------------- #
# 3. 采集侧：角色 → 组件
# --------------------------------------------------------------------------- #
def test_component_mapping_covers_managed_roles_and_migration_enum() -> None:
    assert set(reporter.MANAGED_EXECUTABLES) <= set(reporter.COMPONENT_BY_ROLE)
    assert set(reporter.COMPONENT_BY_ROLE.values()) == set(identity_service.PROCESS_COMPONENTS)
    assert reporter.SNAPSHOT_STALE_SECONDS == identity_service.PROCESS_SNAPSHOT_STALE_SECONDS
    assert reporter.MAX_SNAPSHOT_PROCESSES == identity_service.MAX_REPORT_PROCESSES


def _stat_line(pid: int, comm: str, *, ppid: int) -> str:
    rest = ["0"] * 22
    rest[0] = "S"
    rest[1] = str(ppid)
    rest[11] = "100"
    rest[12] = "50"
    rest[19] = "50000"
    rest[21] = "256"
    return f"{pid} ({comm}) " + " ".join(rest) + "\n"


def _add_process(root, pid: int, comm: str, *, ppid: int, cmdline=None) -> None:
    directory = root / str(pid)
    directory.mkdir()
    (directory / "comm").write_text(comm + "\n", encoding="utf-8")
    (directory / "stat").write_text(_stat_line(pid, comm, ppid=ppid), encoding="utf-8")
    if cmdline is not None:
        (directory / "cmdline").write_text("\0".join(cmdline) + "\0", encoding="utf-8")


def test_collect_snapshot_tags_every_row_with_component(monkeypatch, tmp_path) -> None:
    """采集行必须带 `component`，否则接收端只能落 NULL，页面分组就没了依据。"""
    monkeypatch.setattr(reporter, "_clock_ticks", lambda: 100)
    monkeypatch.setattr(reporter, "_page_size", lambda: 4096)

    root = tmp_path / "proc"
    root.mkdir()
    (root / "uptime").write_text("1000.00 500.00\n", encoding="utf-8")
    _add_process(root, 10, "dfc-report", ppid=1)
    _add_process(root, 20, "dfc-worker", ppid=1)
    _add_process(root, 31, "nats-server", ppid=20, cmdline=["nats-server", "-c", "/opt/dfc/nats.conf"])
    _add_process(
        root,
        30,
        "python3.11",
        ppid=20,
        cmdline=[
            "/opt/dfc/.venv/bin/python",
            "-c",
            "from multiprocessing.spawn import spawn_main; spawn_main()",
            "--step-id",
            "step-a",
            "--execution-id",
            "exec-a",
        ],
    )

    rows, quality, reason = reporter.collect_snapshot(proc_root=str(root))
    assert (quality, reason) == ("good", None)
    assert rows is not None
    assert {row["pid"]: row["component"] for row in rows} == {10: "report", 20: "worker", 31: "nats", 30: "step"}
    for row in rows:
        assert row["component"] in identity_service.PROCESS_COMPONENTS
    # 可读标签仍随行带上（服务端不落库），命令行/环境不进 payload
    assert {row["pid"]: row["name"] for row in rows}[10] == "dfc-report"
    assert not (set().union(*(set(row) for row in rows)) & set(identity_service.FORBIDDEN_REPORT_KEYS))


def test_collect_snapshot_recognizes_node_source_launchers(monkeypatch, tmp_path) -> None:
    """节点包用 `py/dfc_worker.py` 这类薄脚本起组件，也必须被认成 worker/report。"""
    monkeypatch.setattr(reporter, "_clock_ticks", lambda: 100)
    monkeypatch.setattr(reporter, "_page_size", lambda: 4096)

    root = tmp_path / "proc"
    root.mkdir()
    (root / "uptime").write_text("1000.00 500.00\n", encoding="utf-8")
    _add_process(
        root,
        41,
        "python",
        ppid=1,
        cmdline=["/home/xcl/dfc-runtime/bin/python", "/home/xcl/dfc/node/py/dfc_worker.py", "--node-id", "node_x"],
    )
    _add_process(
        root,
        42,
        "python",
        ppid=1,
        cmdline=["/home/xcl/dfc-runtime/bin/python", "/home/xcl/dfc/node/py/dfc_report.py", "--node-id", "node_x"],
    )

    rows, quality, reason = reporter._collect_snapshot(root, 1000)
    assert (quality, reason) == ("good", None)
    assert rows is not None
    assert {row["pid"]: row["component"] for row in rows} == {41: "worker", 42: "report"}


@pytest.mark.skipif(os.name != "nt", reason="Windows 进程 API 路径")
def test_windows_collect_snapshot_lists_managed_processes() -> None:
    """§3-66：Windows 节点没有 /proc 时也必须给出 good 快照，而不是 unknown。"""

    rows, quality, reason = reporter.collect_snapshot()
    assert (quality, reason) == ("good", None)
    assert rows is not None
    own = os.getpid()
    mine = [row for row in rows if row["pid"] == own]
    assert len(mine) == 1, rows
    assert mine[0]["component"] == "report"
    assert set(row["component"] for row in rows) <= {"report", "worker", "nats", "step"}
    assert len(rows) <= reporter.MAX_SNAPSHOT_PROCESSES
# --------------------------------------------------------------------------- #
# 4. Windows 采集端：角色归属只由「可执行名 + 命令行」决定（§3-66 子场景）
# --------------------------------------------------------------------------- #
def _win_row(
    pid: int,
    name: str,
    *,
    ppid: int = 1,
    cpu_seconds: float = 0.0,
    rss: int = 0,
    age_s: float = 300.0,
    now: float | None = None,
) -> dict[str, object]:
    """一条 `_win_process_table()` 形状的表项（字段见 reporter._win_process_table）。"""
    base = now if now is not None else time.time()
    return {
        "pid": pid,
        "ppid": ppid,
        "name": name,
        "cpu_seconds": cpu_seconds,
        "rss": rss,
        "started": base - age_s,
    }


def test_windows_snapshot_without_python_processes_is_good(monkeypatch: pytest.MonkeyPatch) -> None:
    """§3-66 / 契约 :1848：只有 dfc 自有守护进程、没有任何 python 时，快照仍然 good。

    命令行只用来区分 python 进程的角色；表里没有 python 进程就不缺这份数据，
    不能因为「取不到命令行」把整份快照降级成 unknown（那样节点会长期显示采集失败）。
    """

    monkeypatch.setattr(
        reporter,
        "_win_process_table",
        lambda: [
            _win_row(7001, "dfc-report.exe", ppid=1, cpu_seconds=2.0, rss=64 * 1024 * 1024),
            _win_row(7002, "dfc-worker.exe", ppid=7001, cpu_seconds=5.0, rss=48 * 1024 * 1024),
        ],
    )
    monkeypatch.setattr(reporter, "_win_process_cmdlines", lambda: None)

    rows, quality, reason = reporter._collect_snapshot_windows(256)

    assert (quality, reason) == ("good", None)
    assert rows is not None
    assert {row["pid"]: row["component"] for row in rows} == {7001: "report", 7002: "worker"}


def test_windows_snapshot_clamps_cpu_pct_to_core_count(monkeypatch: pytest.MonkeyPatch) -> None:
    """§3-66 / 架构 :4058：落库的 cpu_pct 是整数百分比，单进程不得超过整机逻辑核数 ×100。

    表里的 cpu_seconds 是累计 CPU 时间；这里给一个「100 秒内烧掉 10000 秒 CPU」的不可能样本，
    采集端必须把百分比夹到 100 × 逻辑核数，而不是把 10000 直接写进 INTEGER 列。
    """

    now = time.time()
    monkeypatch.setattr(
        reporter,
        "_win_process_table",
        lambda: [
            _win_row(
                7101,
                "dfc-report.exe",
                ppid=1,
                cpu_seconds=10_000.0,
                rss=64 * 1024 * 1024,
                age_s=100.0,
                now=now,
            )
        ],
    )
    monkeypatch.setattr(reporter, "_win_process_cmdlines", lambda: {7101: ["dfc-report.exe"]})
    monkeypatch.setattr(reporter, "_win_cpu_count", lambda: 4)

    rows, quality, reason = reporter._collect_snapshot_windows(256)

    assert (quality, reason) == ("good", None)
    assert rows is not None
    assert len(rows) == 1
    assert rows[0]["pid"] == 7101
    # 100 秒内累积 10000 秒 CPU 时间 → 原始比例 10000%，夹到 4 核上限 400%。
    assert rows[0]["cpu_pct"] == 400
    assert 0 <= rows[0]["cpu_pct"] <= 100 * 4


def test_windows_snapshot_refuses_when_cmdlines_unknown_and_python_present(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """§3-66 / 契约 :1848：有 python 进程却取不到命令行 → 整份 unknown，绝不猜角色。

    命令行是区分 dfc_worker / dfc_report / step 子进程的唯一证据（架构 :1541 也禁止采集
    无关进程的命令行与参数）；缺这份证据时给出 good 会把「不知道是什么」的行当成受管进程
    报上去，因此必须整份 unknown 并带上原因。
    """

    monkeypatch.setattr(
        reporter,
        "_win_process_table",
        lambda: [
            _win_row(7201, "dfc-report.exe", ppid=1, cpu_seconds=1.0, rss=1024 * 1024),
            _win_row(7202, "python.exe", ppid=7201, cpu_seconds=1.0, rss=1024 * 1024),
        ],
    )
    monkeypatch.setattr(reporter, "_win_process_cmdlines", lambda: None)

    rows, quality, reason = reporter._collect_snapshot_windows(256)

    assert rows is None
    assert quality == "unknown"
    assert reason == "process_cmdline_unavailable"


def test_windows_snapshot_with_empty_known_cmdlines_drops_unclassified_python(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """§3-66 / 契约 :1848：命令行「已知但为空」时，无法归类的 python 进程不进行，其余照常 good。

    与上一条的区别在证据状态：命令行表取到了（不是 None），只是没有这个 pid 的条目——
    这种进程归不到 report/worker/nats/step 任何一类，按「宁缺勿错」丢弃；dfc-report 自身
    由可执行名就能归类，快照仍然是 good。
    """

    now = time.time()
    monkeypatch.setattr(
        reporter,
        "_win_process_table",
        lambda: [
            _win_row(7301, "dfc-report.exe", ppid=1, cpu_seconds=1.0, rss=1024 * 1024, now=now),
            _win_row(7302, "python.exe", ppid=7301, cpu_seconds=1.0, rss=1024 * 1024, now=now),
        ],
    )
    monkeypatch.setattr(reporter, "_win_process_cmdlines", lambda: {})

    rows, quality, reason = reporter._collect_snapshot_windows(256)

    assert (quality, reason) == ("good", None)
    assert rows is not None
    assert [row["pid"] for row in rows] == [7301]


@pytest.mark.skipif(os.name != "nt", reason="Windows 进程 API 路径")
def test_windows_collect_snapshot_rows_are_field_complete() -> None:
    """§3-66：本机真实调用采集端，返回的每一行都要字段齐全、类型正确。

    覆盖的是「接口对外可读」这一点（契约 :1848 的 processes 行、接口契约 :1351-1353 的
    pid/component 口径）：上游渲染与落库都直接取 pid/component/name，缺字段或类型漂移
    在下游才炸；quality/reason 也必须是字符串口径（reason 允许 None）。
    """

    rows, quality, reason = reporter.collect_snapshot()

    assert isinstance(quality, str), quality
    assert quality in {"good", "unknown"}, quality
    assert reason is None or isinstance(reason, str), reason
    assert rows is not None, f"本机应能采集到受管进程，实际 unknown({reason})"
    assert len(rows) >= 1

    own = [row for row in rows if row["pid"] == os.getpid()]
    assert len(own) == 1, rows
    assert own[0]["component"] == "report"

    for row in rows:
        assert {"pid", "component", "name"} <= set(row), row
        assert isinstance(row["pid"], int) and row["pid"] > 0, row
        assert row["component"] in {"report", "worker", "nats", "step"}, row
        assert isinstance(row["name"], str) and row["name"], row
