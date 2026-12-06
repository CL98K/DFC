"""进程快照的离线校验（不连库、不发请求）：校验、DTO 口径、组件标签。

集成闭环在 `tests/integration/test_node_process_snapshot.py`；这里钉住三件纯逻辑：

1. `identity._process_sample` 对 `component` 的取舍——只认 A.1.6 的 CHECK 枚举
   （report|worker|nats|step），缺省留 NULL，其它取值整份拒绝（不猜成 worker）；
2. `node.process_snapshot_dto` 的质量口径——valid 才回行，陈旧判 stale，
   unknown 一律 `processes=null`，且行字段是给人看的短名；
3. 采集侧角色 → 落库组件的映射（`reporter.COMPONENT_BY_ROLE`）覆盖所有受管角色，
   取值不越出接收端的枚举；
4. §9.6 CPU 唯一口径——单逻辑核等价百分比、同身份相邻有效采样的累计 CPU 秒差 / 单调时间差，
   两 OS 同一套减法；首样/身份变化/PID 复用/计数回退/窗口无效一律整份 unknown，不填 0 不沿用
   旧值（台账第 80 条的平台不对称就钉在这里）。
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

class _FakeClock:
    """假单调时钟（秒）：口径的分母是 Δt，用例不能真的睡 10 秒。"""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = float(start)

    def __call__(self) -> float:
        return self.now

    def tick(self, seconds: float) -> None:
        self.now += float(seconds)


def _install_sampler(monkeypatch, *, clock=None):
    """换一份干净的 CPU 采样器（口径状态是模块级单例，用例之间必须隔离）。"""
    sampler = reporter._ProcessCpuSampler(clock=clock if clock is not None else _FakeClock())
    monkeypatch.setattr(reporter, "_PROCESS_CPU_SAMPLER", sampler)
    return sampler


def _collect_twice(monkeypatch, fn, *args, **kwargs):
    """首样只建内部基线（§9.6），第二次才是有效差分——离线用例统一取第二次。

    时钟用假表、Δt 恒为 1 秒：真实连续两次调用的间隔可能恰好是 0（属「窗口无效」），
    会把本来想测角色/字段的用例误判成 unknown。
    """
    clock = _FakeClock()
    monkeypatch.setattr(reporter, "_PROCESS_CPU_SAMPLER", reporter._ProcessCpuSampler(clock=clock))
    fn(*args, **kwargs)  # 首样：只建基线，结果丢弃
    clock.tick(1.0)
    return fn(*args, **kwargs)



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

    rows, quality, reason = _collect_twice(monkeypatch, reporter.collect_snapshot, proc_root=str(root))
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

    rows, quality, reason = _collect_twice(monkeypatch, reporter._collect_snapshot, root, 1000)
    assert (quality, reason) == ("good", None)
    assert rows is not None
    assert {row["pid"]: row["component"] for row in rows} == {41: "worker", 42: "report"}


@pytest.mark.skipif(os.name != "nt", reason="Windows 进程 API 路径")
def test_windows_collect_snapshot_lists_managed_processes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """§3-66：Windows 节点没有 /proc 时也必须给出 good 快照，而不是 unknown。"""

    rows, quality, reason = _collect_twice(monkeypatch, reporter.collect_snapshot)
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

    # 进程身份是「pid + OS 启动标识」：两次采样必须给同一个 started，否则会被判成 PID 复用
    now = time.time()
    monkeypatch.setattr(
        reporter,
        "_win_process_table",
        lambda: [
            _win_row(7001, "dfc-report.exe", ppid=1, cpu_seconds=2.0, rss=64 * 1024 * 1024, now=now),
            _win_row(7002, "dfc-worker.exe", ppid=7001, cpu_seconds=5.0, rss=48 * 1024 * 1024, now=now),
        ],
    )
    monkeypatch.setattr(reporter, "_win_process_cmdlines", lambda: None)

    rows, quality, reason = _collect_twice(monkeypatch, reporter._collect_snapshot_windows, 256)

    assert (quality, reason) == ("good", None)
    assert rows is not None
    assert {row["pid"]: row["component"] for row in rows} == {7001: "report", 7002: "worker"}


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

    rows, quality, reason = _collect_twice(monkeypatch, reporter._collect_snapshot_windows, 256)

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

    rows, quality, reason = _collect_twice(monkeypatch, reporter._collect_snapshot_windows, 256)

    assert (quality, reason) == ("good", None)
    assert rows is not None
    assert [row["pid"] for row in rows] == [7301]


@pytest.mark.skipif(os.name != "nt", reason="Windows 进程 API 路径")
def test_windows_collect_snapshot_rows_are_field_complete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """§3-66：本机真实调用采集端，返回的每一行都要字段齐全、类型正确。

    覆盖的是「接口对外可读」这一点（契约 :1848 的 processes 行、接口契约 :1351-1353 的
    pid/component 口径）：上游渲染与落库都直接取 pid/component/name，缺字段或类型漂移
    在下游才炸；quality/reason 也必须是字符串口径（reason 允许 None）。
    """

    rows, quality, reason = _collect_twice(monkeypatch, reporter.collect_snapshot)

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


# --------------------------------------------------------------------------- #
# 5. §9.6 CPU 唯一口径：单逻辑核等价百分比（Linux/Windows 同一套合计）
#
# 口径 = 同一采集器实例、同一 boot、同一进程身份（pid + OS 启动标识）的相邻两次**有效**
# 采样的 `100 * Δ(用户+内核累计 CPU 秒) / Δ(单调时钟秒)`。任何一步不成立都整份 unknown，
# 不填 0、不沿用旧值——0 在页面上等于「这个进程空闲」，那是编出来的结论。
# --------------------------------------------------------------------------- #
def _write_cpu_proc(
    root,
    pid: int,
    comm: str,
    *,
    utime: int,
    stime: int,
    start_ticks: int = 50_000,
    ppid: int = 1,
) -> None:
    """写一份 `/proc/<pid>/{comm,stat}`：utime/stime 是 USER_HZ 计数的**累计**值。"""
    directory = root / str(pid)
    directory.mkdir(exist_ok=True)
    (directory / "comm").write_text(comm + "\n", encoding="utf-8")
    rest = ["0"] * 22
    rest[0] = "S"
    rest[1] = str(ppid)
    rest[11] = str(utime)  # utime
    rest[12] = str(stime)  # stime
    rest[19] = str(start_ticks)  # starttime：Linux 侧的「OS 启动标识」
    rest[21] = "256"  # rss pages
    (directory / "stat").write_text(
        f"{pid} ({comm}) " + " ".join(rest) + "\n", encoding="utf-8"
    )


@pytest.fixture()
def linux_proc(monkeypatch, tmp_path):
    """只含一个受管进程（pid 8001 = dfc-report）的假 /proc；累计 CPU 值可随时改写。"""
    monkeypatch.setattr(reporter, "_clock_ticks", lambda: 100)
    monkeypatch.setattr(reporter, "_page_size", lambda: 4096)
    root = tmp_path / "proc"
    root.mkdir()
    (root / "uptime").write_text("1000.00 500.00\n", encoding="utf-8")
    _write_cpu_proc(root, 8001, "dfc-report", utime=100, stime=50)  # 累计 1.5s
    return root


def test_linux_first_sample_is_unknown_not_zero(monkeypatch, linux_proc) -> None:
    """首样只建立内部基线：整份 unknown + 明确原因，绝不填 0（0 会被读成「空闲」）。"""
    _install_sampler(monkeypatch)

    rows, quality, reason = reporter.collect_snapshot(proc_root=str(linux_proc))

    assert (rows, quality, reason) == (None, "unknown", "cpu_first_sample")


def test_linux_second_sample_uses_cumulative_delta(monkeypatch, linux_proc) -> None:
    """第二次采样按「累计 CPU 秒差 / 单调时间差」给数，不是存活期平均。"""
    clock = _FakeClock()
    _install_sampler(monkeypatch, clock=clock)
    reporter.collect_snapshot(proc_root=str(linux_proc))  # 基线 1.5s
    _write_cpu_proc(linux_proc, 8001, "dfc-report", utime=250, stime=50)  # 3.0s
    clock.tick(10.0)

    rows, quality, reason = reporter.collect_snapshot(proc_root=str(linux_proc))

    assert (quality, reason) == ("good", None)
    assert rows is not None and len(rows) == 1
    # (3.0s - 1.5s) / 10s = 15%
    assert rows[0]["cpu_pct"] == pytest.approx(15.0)


def test_linux_multithread_delta_keeps_values_above_100(monkeypatch, linux_proc) -> None:
    """多线程进程占满 2.45 个逻辑核就是 245%：不按核数归一、不截顶 100。"""
    clock = _FakeClock()
    _install_sampler(monkeypatch, clock=clock)
    reporter.collect_snapshot(proc_root=str(linux_proc))  # 基线 1.5s
    _write_cpu_proc(linux_proc, 8001, "dfc-report", utime=2550, stime=50)  # 26.0s
    clock.tick(10.0)

    rows, quality, reason = reporter.collect_snapshot(proc_root=str(linux_proc))

    assert (quality, reason) == ("good", None)
    assert rows is not None
    assert rows[0]["cpu_pct"] == pytest.approx(245.0)


def test_linux_pid_reuse_reports_identity_changed(monkeypatch, linux_proc) -> None:
    """同 pid、不同 starttime = PID 被复用：旧进程的累计值绝不能算到新进程头上。

    这里故意让新进程的累计 CPU 与基线**完全一样**——按旧基线硬减会得到 0%（「空闲」），
    正是 §9.6 禁止的那种编造。
    """
    clock = _FakeClock()
    _install_sampler(monkeypatch, clock=clock)
    reporter.collect_snapshot(proc_root=str(linux_proc))
    _write_cpu_proc(linux_proc, 8001, "dfc-report", utime=100, stime=50, start_ticks=90_000)
    clock.tick(10.0)

    rows, quality, reason = reporter.collect_snapshot(proc_root=str(linux_proc))

    assert (rows, quality, reason) == (None, "unknown", "cpu_identity_changed")


def test_linux_counter_regression_is_unknown(monkeypatch, linux_proc) -> None:
    """累计 CPU 变小 = 计数回退（身份没变）：不许截到 0，整份 unknown。"""
    clock = _FakeClock()
    _install_sampler(monkeypatch, clock=clock)
    reporter.collect_snapshot(proc_root=str(linux_proc))
    _write_cpu_proc(linux_proc, 8001, "dfc-report", utime=10, stime=0)
    clock.tick(10.0)

    rows, quality, reason = reporter.collect_snapshot(proc_root=str(linux_proc))

    assert (rows, quality, reason) == (None, "unknown", "cpu_counter_regressed")


@pytest.mark.parametrize("seconds", [0.0, -5.0, 180.5, 600.0])
def test_linux_invalid_interval_is_unknown(monkeypatch, linux_proc, seconds: float) -> None:
    """间隔非正或超过 180 秒 → 时间窗口无效（休眠/挂起后的差值不代表当前负载）。"""
    clock = _FakeClock()
    _install_sampler(monkeypatch, clock=clock)
    reporter.collect_snapshot(proc_root=str(linux_proc))
    _write_cpu_proc(linux_proc, 8001, "dfc-report", utime=250, stime=50)
    clock.tick(seconds)

    rows, quality, reason = reporter.collect_snapshot(proc_root=str(linux_proc))

    assert (rows, quality, reason) == (None, "unknown", "cpu_interval_invalid")


def test_linux_interval_exactly_180s_is_still_valid(monkeypatch, linux_proc) -> None:
    """上限是「不超过 180 秒」：恰好 180 秒仍然有效。"""
    clock = _FakeClock()
    _install_sampler(monkeypatch, clock=clock)
    reporter.collect_snapshot(proc_root=str(linux_proc))  # 1.5s
    _write_cpu_proc(linux_proc, 8001, "dfc-report", utime=18100, stime=50)  # 181.5s
    clock.tick(180.0)

    rows, quality, reason = reporter.collect_snapshot(proc_root=str(linux_proc))

    assert (quality, reason) == ("good", None)
    assert rows is not None
    # 180s 的 CPU 摊在 180s 上 = 100%（单核满载）
    assert rows[0]["cpu_pct"] == pytest.approx(100.0)


def test_linux_boot_change_drops_baseline(monkeypatch, linux_proc) -> None:
    """boot 变了（机器重启）：旧 boot 的累计值不可比，这一轮按基线轮返回 unknown。"""
    clock = _FakeClock()
    _install_sampler(monkeypatch, clock=clock)
    (linux_proc / "stat").write_text("cpu 1 0 0 0\nbtime 1700000000\n", encoding="utf-8")
    reporter.collect_snapshot(proc_root=str(linux_proc))
    (linux_proc / "stat").write_text("cpu 1 0 0 0\nbtime 1700099999\n", encoding="utf-8")
    _write_cpu_proc(linux_proc, 8001, "dfc-report", utime=250, stime=50)
    clock.tick(10.0)

    rows, quality, reason = reporter.collect_snapshot(proc_root=str(linux_proc))

    assert (rows, quality, reason) == (None, "unknown", "cpu_first_sample")


def test_sampler_restart_drops_baseline(monkeypatch, linux_proc) -> None:
    """采集器重启（新实例）：内存里的基线随之消失，不许跨实例沿用。"""
    clock = _FakeClock()
    _install_sampler(monkeypatch, clock=clock)
    reporter.collect_snapshot(proc_root=str(linux_proc))
    _install_sampler(monkeypatch, clock=clock)  # 重启：实例与基线都没了
    _write_cpu_proc(linux_proc, 8001, "dfc-report", utime=250, stime=50)
    clock.tick(10.0)

    rows, quality, reason = reporter.collect_snapshot(proc_root=str(linux_proc))

    assert (rows, quality, reason) == (None, "unknown", "cpu_first_sample")


def test_sampler_rejects_non_finite_counters() -> None:
    """NaN / inf 计数不许进除法：整份 unknown，不产出垃圾百分比。"""
    sampler = reporter._ProcessCpuSampler(clock=lambda: 0.0)
    sampler.observe({1: (5.0, 1.0)}, boot_id="b", monotonic=0.0)

    percentages, reason = sampler.observe({1: (5.0, float("nan"))}, boot_id="b", monotonic=1.0)

    assert (percentages, reason) == (None, "cpu_sample_not_finite")


def test_sampler_empty_scope_is_valid_not_unknown() -> None:
    """确实没有受管进程时返回空 map + 无原因：调用方据此给 `[]` + good（空是结论）。"""
    sampler = reporter._ProcessCpuSampler(clock=lambda: 0.0)

    assert sampler.observe({}, boot_id="b", monotonic=0.0) == ({}, None)


def test_sampler_forgets_disappeared_processes() -> None:
    """本轮没采到的 pid 不留基线：再出现算新进程，不能拿旧累计值硬减。"""
    sampler = reporter._ProcessCpuSampler(clock=lambda: 0.0)
    assert sampler.observe({7: (1.0, 10.0)}, boot_id="b", monotonic=0.0) == (
        None,
        "cpu_first_sample",
    )
    assert sampler.observe({7: (1.0, 20.0)}, boot_id="b", monotonic=10.0)[0] == {7: 100.0}
    assert sampler.observe({}, boot_id="b", monotonic=20.0) == ({}, None)
    percentages, reason = sampler.observe({7: (1.0, 40.0)}, boot_id="b", monotonic=30.0)
    assert (percentages, reason) == (None, "cpu_first_sample")


# --- Windows 侧：同一套减法、同一单位（对照取证的单测级） ------------------- #
def _win_table(state: dict, *, now: float):
    """`_win_process_table()` 的替身：只产出 .exe（不需要命令行归属那一支）。"""

    def table() -> list[dict]:
        return [
            _win_row(
                pid,
                "dfc-report.exe",
                ppid=1,
                cpu_seconds=float(cpu_seconds),
                rss=1024 * 1024,
                age_s=300.0,
                now=float(state.get("now", now)),
            )
            for pid, cpu_seconds in state["cpu"].items()
        ]

    return table


def test_windows_first_sample_is_unknown_not_zero(monkeypatch) -> None:
    """Windows 首样与 Linux 同语义：整份 unknown，不填 0。"""
    _install_sampler(monkeypatch)
    state = {"cpu": {9101: 100.0}, "now": time.time()}
    monkeypatch.setattr(reporter, "_win_process_table", _win_table(state, now=state["now"]))

    rows, quality, reason = reporter._collect_snapshot_windows(256)

    assert (rows, quality, reason) == (None, "unknown", "cpu_first_sample")


def test_windows_uses_the_same_delta_formula_as_linux(monkeypatch) -> None:
    """同一 10 秒窗口、同样 +1.5s 累计 CPU：Windows 与 Linux 都必须给出 15%。"""
    clock = _FakeClock()
    _install_sampler(monkeypatch, clock=clock)
    state = {"cpu": {9201: 100.0}, "now": time.time()}
    monkeypatch.setattr(reporter, "_win_process_table", _win_table(state, now=state["now"]))
    reporter._collect_snapshot_windows(256)  # 基线
    state["cpu"][9201] = 101.5
    clock.tick(10.0)

    rows, quality, reason = reporter._collect_snapshot_windows(256)

    assert (quality, reason) == ("good", None)
    assert rows is not None
    assert rows[0]["cpu_pct"] == pytest.approx(15.0)


def test_windows_keeps_over_100_percent_without_core_clamp(monkeypatch) -> None:
    """台账第 80 条：删掉 `100*cpu_count` 截断——异常值要暴露，不能被核数抹平。"""
    clock = _FakeClock()
    _install_sampler(monkeypatch, clock=clock)
    state = {"cpu": {9301: 100.0}, "now": time.time()}
    monkeypatch.setattr(reporter, "_win_process_table", _win_table(state, now=state["now"]))
    reporter._collect_snapshot_windows(256)  # 基线 100s
    state["cpu"][9301] = 1100.0  # 10 秒里累计 +1000 秒 CPU
    clock.tick(10.0)

    rows, quality, reason = reporter._collect_snapshot_windows(256)

    assert (quality, reason) == ("good", None)
    assert rows is not None
    # 1000 秒 / 10 秒 = 10000%：既不是 100，也不是 100 × 逻辑核数
    assert rows[0]["cpu_pct"] == pytest.approx(10_000.0)


def test_windows_start_time_change_means_pid_reuse(monkeypatch) -> None:
    """Windows 侧的「OS 启动标识」是进程创建时刻：变了就是 PID 复用。"""
    clock = _FakeClock()
    _install_sampler(monkeypatch, clock=clock)
    base = time.time()
    state = {"cpu": {9401: 100.0}, "now": base}
    monkeypatch.setattr(reporter, "_win_process_table", _win_table(state, now=base))
    reporter._collect_snapshot_windows(256)
    state["now"] = base + 5.0  # 同一个 pid，创建时刻变了
    state["cpu"][9401] = 100.0
    clock.tick(10.0)

    rows, quality, reason = reporter._collect_snapshot_windows(256)

    assert (rows, quality, reason) == (None, "unknown", "cpu_identity_changed")


def test_windows_boot_change_drops_baseline(monkeypatch) -> None:
    """Windows 的 boot 标识变了同样作废旧基线（与 Linux 的 boot_id 同语义）。"""
    clock = _FakeClock()
    _install_sampler(monkeypatch, clock=clock)
    state = {"cpu": {9501: 100.0}, "now": time.time()}
    monkeypatch.setattr(reporter, "_win_process_table", _win_table(state, now=state["now"]))
    monkeypatch.setattr(reporter, "_win_boot_id", lambda: "boot:111")
    reporter._collect_snapshot_windows(256)
    monkeypatch.setattr(reporter, "_win_boot_id", lambda: "boot:222")
    state["cpu"][9501] = 200.0
    clock.tick(10.0)

    rows, quality, reason = reporter._collect_snapshot_windows(256)

    assert (rows, quality, reason) == (None, "unknown", "cpu_first_sample")


# --------------------------------------------------------------------------- #
# 6. 接收端不做二次归一：>100 的百分比原样到 DTO，GET 也不补采样
# --------------------------------------------------------------------------- #
def test_receiver_keeps_percentage_above_100() -> None:
    """落库列是 INTEGER，但取值不截顶：245% 进库仍是 245（四舍五入不算归一）。"""
    sample = identity_service._process_sample(
        {"processes": [{"pid": 10, "component": "worker", "cpu_pct": 245.4}]}
    )
    assert sample["quality"] == "good"
    assert sample["rows"][0]["cpu_pct"] == 245


def test_dto_passes_percentage_above_100_through_unchanged() -> None:
    now = datetime.now(timezone.utc)
    dto = node_service.process_snapshot_dto(
        _node_row("valid", None, now), [{**ROW, "cpu_pct": 245}], now=now
    )
    assert dto["quality"] == "valid"
    assert dto["processes"] is not None
    assert dto["processes"][0]["cpu"] == 245


def test_get_path_never_triggers_collection(monkeypatch) -> None:
    """§9.6：GET 只读已落库快照，不补采样（否则读接口会偷偷改变观测结果）。"""
    monkeypatch.setattr(
        reporter, "collect_snapshot", lambda **_: pytest.fail("GET 不得触发新的进程采样")
    )
    dto = node_service.process_snapshot_dto(
        _node_row("valid", None, datetime.now(timezone.utc)), [ROW]
    )
    assert dto["quality"] == "valid"


def test_non_finite_sample_does_not_poison_next_baseline() -> None:
    """R06：一次 NaN 只应影响当轮，不能写进 `_last` 让之后每轮都变 NaN。"""
    sampler = reporter._ProcessCpuSampler(clock=lambda: 0.0)
    assert sampler.observe({1: (5.0, 1.0)}, boot_id="b", monotonic=0.0) == (
        None, "cpu_first_sample",
    )
    # 本轮 CPU 累计是 NaN：整份 unknown，且不能成为下一轮基线
    assert sampler.observe({1: (5.0, float("nan"))}, boot_id="b", monotonic=5.0) == (
        None, "cpu_sample_not_finite",
    )
    # 下一轮恢复正常计数：仍以第 1 轮的有效基线做差，而不是首样/NaN
    assert sampler.observe({1: (5.0, 3.0)}, boot_id="b", monotonic=10.0) == ({1: 20.0}, None)
