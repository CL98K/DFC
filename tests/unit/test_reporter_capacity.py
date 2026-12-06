"""`dfc-report` 的容量采集：CPU 使用率与已用内存（不连库、不发请求）。

契约要求上报的是**结构化观测**，采不到就不写该键，绝不编造 0（见
`dfc/cli/reporter.py` 模块 docstring）。这里覆盖三件事：

- 键集：完整 / 部分 / 全失败三种情形下 `collect_capacity()` 写了哪些键，且使用率采集
  失败不影响 `cpu_cores`/`mem_total_mb`/`disk_free_mb`；
- 算术：`/proc/stat` 解析与两次采样差分的边界（全 idle、全忙、同一 tick、四舍五入）；
- 真实调用：本机跑一次，断言类型与范围；以及「只用标准库」的静态约束。
"""

from __future__ import annotations

import io
import sys
from pathlib import Path
from typing import Any

import pytest

from dfc.cli import reporter


@pytest.fixture(autouse=True)
def _reset_cpu_baseline() -> Any:
    """`cpu_pct` 的基线是模块级状态，用例之间必须隔离。"""
    reporter._CPU_BASELINE.clear()
    yield
    reporter._CPU_BASELINE.clear()


def _fake_proc_files(monkeypatch: pytest.MonkeyPatch, files: dict[str, str]) -> None:
    """把 `/proc/...` 的读取换成固定内容；未给出的路径一律当作不存在。"""

    def _open(path: Any, *args: Any, **kwargs: Any) -> io.StringIO:
        key = str(path)
        if key in files:
            return io.StringIO(files[key])
        raise FileNotFoundError(key)

    monkeypatch.setattr("builtins.open", _open)


def _service_only(monkeypatch: pytest.MonkeyPatch, samples: list[Any]) -> None:
    """把两平台读取函数都打桩：Linux 依次返回给定样本，Windows 返回 None。"""
    queue = list(samples)

    def _linux() -> Any:
        return queue.pop(0) if queue else None

    monkeypatch.setattr(reporter, "_proc_stat_cpu_sample", _linux)
    monkeypatch.setattr(reporter, "_win_cpu_sample", lambda: None)


PROC_STAT_IDLE = (
    "cpu  100 0 50 800 10 0 40 0 0 0\n"
    "cpu0 50 0 25 400 5 0 20 0 0 0\n"
)
MEMINFO = "MemTotal:       33554432 kB\nMemFree:         1048576 kB\nMemAvailable:   12582912 kB\n"


# --- ① 键集：完整 / 部分 / 全失败 -------------------------------------------------


def test_collect_capacity_full_sample(monkeypatch: pytest.MonkeyPatch) -> None:
    _fake_proc_files(monkeypatch, {"/proc/stat": PROC_STAT_IDLE, "/proc/meminfo": MEMINFO})
    monkeypatch.setattr(reporter, "_win_cpu_sample", lambda: None)
    monkeypatch.setattr(reporter, "_disk_free_mb", lambda: 51200)

    capacity = reporter.collect_capacity()

    # (100+50+800+10+40) - (800+10) = 1000-810 = 190 → 19%
    assert capacity["cpu_pct"] == 19
    # (33554432-12582912) kB = 20480 MB
    assert capacity["mem_mb"] == 20480
    assert capacity["mem_total_mb"] == 32768
    assert capacity["disk_free_mb"] == 51200
    assert capacity["cpu_cores"] == reporter.os.cpu_count()


def test_collect_capacity_partial_only_cpu(monkeypatch: pytest.MonkeyPatch) -> None:
    """只有 CPU 能采到时，内存使用率缺席，其它容量键照旧。"""
    _fake_proc_files(monkeypatch, {"/proc/stat": PROC_STAT_IDLE})
    monkeypatch.setattr(reporter, "_win_cpu_sample", lambda: None)
    monkeypatch.setattr(reporter, "_win_memory_mb", lambda: None)
    monkeypatch.setattr(reporter, "_disk_free_mb", lambda: 1024)

    capacity = reporter.collect_capacity()

    assert capacity["cpu_pct"] == 19
    assert "mem_mb" not in capacity
    assert "mem_total_mb" not in capacity
    assert capacity["disk_free_mb"] == 1024
    assert capacity["cpu_cores"] == reporter.os.cpu_count()


def test_collect_capacity_all_failures_omit_usage(monkeypatch: pytest.MonkeyPatch) -> None:
    """两平台都读不到时：不写 `cpu_pct`/`mem_mb`，且不写 0。"""
    _fake_proc_files(monkeypatch, {})
    monkeypatch.setattr(reporter, "_win_cpu_sample", lambda: None)
    monkeypatch.setattr(reporter, "_win_memory_mb", lambda: None)
    monkeypatch.setattr(reporter, "_disk_free_mb", lambda: None)

    capacity = reporter.collect_capacity()

    assert "cpu_pct" not in capacity
    assert "mem_mb" not in capacity
    assert "mem_total_mb" not in capacity
    assert "disk_free_mb" not in capacity
    assert capacity["cpu_cores"] == reporter.os.cpu_count()


# --- ② 解析与差分 ----------------------------------------------------------------


def test_proc_stat_parse_counts_first_eight_fields() -> None:
    """total 只累加前八个字段（guest/guest_nice 已计入 user/nice，不重复算）。"""
    import builtins

    original = builtins.open
    builtins.open = lambda path, *a, **k: io.StringIO(PROC_STAT_IDLE)  # type: ignore[assignment]
    try:
        assert reporter._proc_stat_cpu_sample() == (1000, 810)
    finally:
        builtins.open = original  # type: ignore[assignment]


def test_cpu_pct_first_call_is_boot_average(monkeypatch: pytest.MonkeyPatch) -> None:
    """首次没有基线：按自开机以来的平均值给真实数字，而不是 None/0。"""
    _service_only(monkeypatch, [(1000, 400)])
    assert reporter._cpu_pct() == 60


def test_cpu_pct_delta_all_idle(monkeypatch: pytest.MonkeyPatch) -> None:
    _service_only(monkeypatch, [(1000, 400), (1100, 500)])
    assert reporter._cpu_pct() == 60  # 基线（开机平均）
    assert reporter._cpu_pct() == 0  # 区间内 total 增长全落在 idle 上


def test_cpu_pct_delta_all_busy(monkeypatch: pytest.MonkeyPatch) -> None:
    _service_only(monkeypatch, [(1000, 400), (1100, 400)])
    assert reporter._cpu_pct() == 60
    assert reporter._cpu_pct() == 100  # idle 完全没动


def test_cpu_pct_delta_rounds_to_integer(monkeypatch: pytest.MonkeyPatch) -> None:
    _service_only(monkeypatch, [(1000, 400), (1300, 500)])
    reporter._cpu_pct()
    # total 差 300，idle 差 100 ⇒ 66.67% ⇒ 67
    assert reporter._cpu_pct() == 67


def test_cpu_pct_same_tick_returns_none(monkeypatch: pytest.MonkeyPatch) -> None:
    """两次调用落在同一 tick（计数没推进）时宁可缺席，也不报假 0。"""
    _service_only(monkeypatch, [(1000, 400), (1000, 400)])
    assert reporter._cpu_pct() == 60
    assert reporter._cpu_pct() is None


def test_platform_readers_disagree_returns_none(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(reporter, "_proc_stat_cpu_sample", lambda: None)
    monkeypatch.setattr(reporter, "_win_cpu_sample", lambda: None)
    assert reporter._cpu_pct() is None


def test_windows_reader_is_used_when_proc_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    """Windows 只有 `GetSystemTimes`：累计值同样能用差分算使用率。"""
    monkeypatch.setattr(reporter, "_proc_stat_cpu_sample", lambda: None)
    samples = [(2000, 1000), (2400, 1100)]

    def _windows() -> Any:
        return samples.pop(0) if samples else None

    monkeypatch.setattr(reporter, "_win_cpu_sample", _windows)
    assert reporter._cpu_pct() == 50  # 开机平均
    # total 差 400，idle 差 100 ⇒ 75%
    assert reporter._cpu_pct() == 75


def test_mem_used_mb_reads_meminfo(monkeypatch: pytest.MonkeyPatch) -> None:
    _fake_proc_files(monkeypatch, {"/proc/meminfo": MEMINFO})
    monkeypatch.setattr(reporter, "_win_memory_mb", lambda: None)
    assert reporter._mem_used_mb() == 20480


def test_mem_used_mb_without_available_is_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    """没有 `MemAvailable`（老内核）时按「取不到」处理，不猜。"""
    _fake_proc_files(monkeypatch, {"/proc/meminfo": "MemTotal: 33554432 kB\nMemFree: 1048576 kB\n"})
    monkeypatch.setattr(reporter, "_win_memory_mb", lambda: None)
    assert reporter._mem_used_mb() is None


# --- ③ 本机真实调用 ---------------------------------------------------------------


def test_collect_capacity_real_host_has_sane_ranges() -> None:
    capacity = reporter.collect_capacity()

    assert isinstance(capacity.get("cpu_cores"), int) and capacity["cpu_cores"] > 0
    if sys.platform.startswith(("linux", "win")):
        # 两个平台都支持使用率采集；首次调用给的是自开机以来的平均值
        assert isinstance(capacity.get("cpu_pct"), int)
        assert not isinstance(capacity.get("cpu_pct"), bool)
        assert 0 <= capacity["cpu_pct"] <= 100
        assert isinstance(capacity.get("mem_mb"), int)
        assert capacity["mem_mb"] > 0


def test_collect_capacity_real_host_second_call_is_delta() -> None:
    """第二次调用切到区间差分：同一进程内基线已被记住。"""
    reporter.collect_capacity()
    assert "linux" in reporter._CPU_BASELINE or "windows" in reporter._CPU_BASELINE
    second = reporter.collect_capacity()
    if "cpu_pct" in second:  # 同一 tick 内可能缺席，缺席是允许的
        assert 0 <= second["cpu_pct"] <= 100


# --- ④ 只用标准库 -----------------------------------------------------------------


def test_reporter_imports_only_standard_library() -> None:
    source = Path(reporter.__file__).read_text(encoding="utf-8")
    modules = {
        line.split()[1].split(".")[0]
        for line in source.splitlines()
        if line.startswith(("import ", "from "))
    }
    allowed = {
        "__future__",
        "argparse",
        "ctypes",
        "datetime",
        "dfc",
        # ENOSPC/EDQUOT 按 errno 判定；标准库，不破坏「reporter 只依赖标准库」。
        "errno",
        "hashlib",
        # 断连（http.client.RemoteDisconnected）不是 URLError，必须单独捕获；
        # http 同样是标准库，不破坏「reporter 只依赖标准库」的约束。
        "http",
        "importlib",
        "json",
        "logging",
        # §9.6 进程 CPU 口径要用 math.isfinite 判非有限数；标准库，不破坏本约束。
        "math",
        "os",
        "pathlib",
        # task-209 采集环境用 platform，预检版本解析用 re；两者均为标准库。
        "platform",
        "re",
        "secrets",
        "shutil",
        "signal",
        "ssl",
        "sys",
        "threading",
        "time",
        "typing",
        "urllib",
        "uuid",
    }
    assert modules <= allowed, modules - allowed
    # 采集路径必须是标准库：新增第三方依赖会在这里被点名
    assert "psutil" not in source
