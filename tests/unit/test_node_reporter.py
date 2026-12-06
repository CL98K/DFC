"""`dfc-report` 上报内容的离线校验（不连库、不发请求）。

集成闭环在 `tests/integration/test_node_reporter_api.py`；这里只管「发出去的东西对不对」：
序号从 1 起、时间格式与控制面同一口径、容量是整数而不是字符串、绝不夹带契约禁止的键。
"""

from __future__ import annotations

import os
import re

import pytest

from dfc.cli import reporter
from dfc.services.node import identity as identity_service

TIME_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")


def test_build_report_shape_and_defaults() -> None:
    payload = reporter.build_report(boot_id="boot-x", report_seq=7, monotonic_elapsed_ms=4321)
    assert payload["report_schema_version"] == reporter.REPORT_SCHEMA_VERSION == 1
    assert payload["boot_id"] == "boot-x"
    assert payload["report_seq"] == 7
    assert payload["monotonic_elapsed_ms"] == 4321
    assert TIME_RE.match(payload["collected_at"]), payload["collected_at"]
    # nonce 每次新生成，用来区分「新的一次发送」与「失败原样重发」
    assert re.fullmatch(r"[0-9a-f]{16}", payload["nonce"])
    assert isinstance(payload["components"], dict)
    assert isinstance(payload["capacity"], dict)


def test_build_report_uses_given_capacity_and_components() -> None:
    payload = reporter.build_report(
        boot_id="b",
        report_seq=1,
        monotonic_elapsed_ms=0,
        capacity={"cpu_cores": 8, "mem_total_mb": 16384},
        components={"agent": "dfc-report", "worker_version": "0.1.0"},
        collected_at="2026-01-02 03:04:05",
    )
    assert payload["capacity"] == {"cpu_cores": 8, "mem_total_mb": 16384}
    assert payload["components"]["worker_version"] == "0.1.0"
    assert payload["collected_at"] == "2026-01-02 03:04:05"


def test_collect_capacity_reports_real_cores() -> None:
    capacity = reporter.collect_capacity()
    assert capacity.get("cpu_cores") == os.cpu_count()
    # 内存/磁盘取不到时按契约「未提供」处理，不编造数字
    for key in ("mem_total_mb", "disk_free_mb"):
        if key in capacity:
            assert isinstance(capacity[key], int) and capacity[key] > 0


def test_payload_carries_no_forbidden_keys() -> None:
    """契约禁止把命令、路径、口令类字段塞进报告（`FORBIDDEN_REPORT_KEYS`）。"""
    payload = reporter.build_report(boot_id="b", report_seq=1, monotonic_elapsed_ms=0)
    offenders = _all_keys(payload) & set(identity_service.FORBIDDEN_REPORT_KEYS)
    assert not offenders, offenders


def test_reports_url_tolerates_trailing_slash() -> None:
    assert (
        reporter.reports_url("http://127.0.0.1:8899/", "n1")
        == "http://127.0.0.1:8899/api/v1/internal/nodes/n1/reports"
    )


def test_main_requires_node_token(monkeypatch, tmp_path) -> None:
    monkeypatch.delenv("DFC_NODE_TOKEN", raising=False)
    missing = tmp_path / "absent.token"
    code = reporter.main(
        ["--api-url", "http://127.0.0.1:1", "--node-id", "n1", "--token-file", str(missing)]
    )
    assert code == 2  # 读不到令牌就不该开始循环


def test_parser_requires_api_url_and_node_id() -> None:
    with pytest.raises(SystemExit):
        reporter.build_parser().parse_args(["--node-id", "n1"])
    with pytest.raises(SystemExit):
        reporter.build_parser().parse_args(["--api-url", "http://x"])


def _all_keys(value: object) -> set[str]:
    found: set[str] = set()
    if isinstance(value, dict):
        for key, item in value.items():
            found.add(str(key))
            found |= _all_keys(item)
    elif isinstance(value, list):
        for item in value:
            found |= _all_keys(item)
    return found


# --------------------------------------------------------------------------- #
# 受管进程快照（`collect_snapshot`）：过滤、整份拒绝、读不到就是 unknown
# --------------------------------------------------------------------------- #
#: 采集周期与上限是契约数字（`未决项.md` D-118 / `部署与运维.md:85`），不是随手改的默认值。
def test_cadence_and_limits_match_contract() -> None:
    assert reporter.DEFAULT_INTERVAL == 60
    assert reporter.MAX_SNAPSHOT_PROCESSES == 256
    assert reporter.SNAPSHOT_STALE_SECONDS == 180
    assert identity_service.MAX_REPORT_PROCESSES == 256
    assert identity_service.PROCESS_SNAPSHOT_STALE_SECONDS == 180


def _stat_line(
    pid: int,
    comm: str,
    *,
    ppid: int,
    utime: int = 100,
    stime: int = 50,
    starttime_ticks: int = 50_000,
    rss_pages: int = 256,
) -> str:
    """造一行 `/proc/<pid>/stat`：字段号 N 对应 `rest[N-3]`（`rest[0]` 是 state，字段 3）。"""
    rest = ["0"] * 22
    rest[0] = "S"  # 字段 3：state
    rest[1] = str(ppid)  # 字段 4：ppid
    rest[11] = str(utime)  # 字段 14：utime
    rest[12] = str(stime)  # 字段 15：stime
    rest[19] = str(starttime_ticks)  # 字段 22：starttime
    rest[21] = str(rss_pages)  # 字段 24：rss
    return f"{pid} ({comm}) " + " ".join(rest) + "\n"


def _fake_proc(tmp_path, *, uptime_s: float = 1000.0):
    root = tmp_path / "proc"
    root.mkdir(parents=True)
    (root / "uptime").write_text(f"{uptime_s:.2f} 500.00\n", encoding="utf-8")
    return root


def _add_process(root, pid: int, comm: str, *, ppid: int, cmdline=None, **stat_kwargs) -> None:
    directory = root / str(pid)
    directory.mkdir()
    (directory / "comm").write_text(comm + "\n", encoding="utf-8")
    (directory / "stat").write_text(
        _stat_line(pid, comm, ppid=ppid, **stat_kwargs), encoding="utf-8"
    )
    if cmdline is not None:
        (directory / "cmdline").write_text("\0".join(cmdline) + "\0", encoding="utf-8")


def _collect(root, **kwargs):
    # hz / 页大小固定下来，cpu_pct、mem_mb 才能按契约数字算（Windows 上没有 os.sysconf）
    kwargs.setdefault("proc_root", str(root))
    return reporter.collect_snapshot(**kwargs)


def test_collect_snapshot_selects_only_managed_processes(monkeypatch, tmp_path) -> None:
    """只认 dfc-report / dfc-worker / worker 拉起的 nats-server 与 DFC step 子进程。"""
    monkeypatch.setattr(reporter, "_clock_ticks", lambda: 100)
    monkeypatch.setattr(reporter, "_page_size", lambda: 4096)
    root = _fake_proc(tmp_path)

    _add_process(root, 10, "dfc-report", ppid=1)
    _add_process(root, 20, "dfc-worker", ppid=1)
    # worker 直接拉起的 step 子进程：multiprocessing spawn 起法 + --step-id/--execution-id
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
    # worker 自己起的本机 nats-server
    _add_process(root, 31, "nats-server", ppid=20, cmdline=["nats-server", "-c", "/opt/dfc/nats.conf"])
    # 以下都不属于受管范围：无关 shell、无关 python、非 DFC 的 nats-server、别人的子进程
    _add_process(root, 40, "bash", ppid=1, cmdline=["bash", "-l"])
    _add_process(root, 41, "python3.11", ppid=1, cmdline=["python3.11", "-m", "http.server"])
    _add_process(root, 50, "nats-server", ppid=1, cmdline=["/usr/bin/nats-server", "-c", "/etc/nats.conf"])

    # §9.6 CPU 唯一口径：百分比来自相邻两次有效采样的累计差，首样只建基线，
    # 整份快照记 `quality=unknown`（这是设计行为，不是失败），下一轮才有数
    monkeypatch.setattr(reporter, "_PROCESS_CPU_SAMPLER", reporter._ProcessCpuSampler())
    assert _collect(root)[1:] == ("unknown", "cpu_first_sample")
    rows, quality, reason = _collect(root)

    assert quality == "good" and reason is None
    assert rows is not None
    assert {row["pid"] for row in rows} == {10, 20, 30, 31}
    assert {row["pid"]: row["name"] for row in rows} == {
        10: "dfc-report",
        20: "dfc-worker",
        30: "step",
        31: "nats-server",
    }
    step = next(row for row in rows if row["pid"] == 30)
    assert step["step_id"] == "step-a"
    assert step["execution_id"] == "exec-a"
    # 行字段严格对齐接收端落库列；命令行/环境之类只用于识别，绝不进 payload
    for row in rows:
        assert isinstance(row["pid"], int) and row["pid"] > 0
        # §9.6：单逻辑核等价百分比要保留小数（0.1% 精度），不再取整成 int
        assert isinstance(row["cpu_pct"], (int, float)) and not isinstance(row["cpu_pct"], bool)
        assert row["cpu_pct"] >= 0
        assert isinstance(row["mem_mb"], int) and row["mem_mb"] >= 0
        assert isinstance(row["uptime_s"], int) and row["uptime_s"] == 500
    assert not (_all_keys(rows) & {"argv", "cmdline", "env", "cwd", "exe", "command"})
    assert not (_all_keys(rows) & set(identity_service.FORBIDDEN_REPORT_KEYS))


def test_collect_snapshot_rejects_whole_sample_over_limit(monkeypatch, tmp_path) -> None:
    """超 256 条整份拒绝：不截断、不部分成功（契约 D-118）。"""
    monkeypatch.setattr(reporter, "_clock_ticks", lambda: 100)
    monkeypatch.setattr(reporter, "_page_size", lambda: 4096)

    small = _fake_proc(tmp_path / "small")
    for pid in (101, 102, 103):
        _add_process(small, pid, "dfc-worker", ppid=1)
    # §9.6：超上限在算 CPU 之前就整份拒绝，所以先正常采一轮把基线建起来，
    # 下面的「恰好等于上限」才是 good 而不是首样的 unknown
    monkeypatch.setattr(reporter, "_PROCESS_CPU_SAMPLER", reporter._ProcessCpuSampler())
    assert _collect(small)[1:] == ("unknown", "cpu_first_sample")
    assert _collect(small, max_processes=2) == (None, "unknown", "too_many_processes")
    # 恰好等于上限不算超限
    assert _collect(small, max_processes=3)[1:] == ("good", None)

    big = _fake_proc(tmp_path / "big")
    for pid in range(2000, 2000 + reporter.MAX_SNAPSHOT_PROCESSES + 1):  # 257 条
        _add_process(big, pid, "dfc-worker", ppid=1)
    assert _collect(big) == (None, "unknown", "too_many_processes")


def test_collect_snapshot_empty_only_when_readable(monkeypatch, tmp_path) -> None:
    """`[]` 是「采到了、确实没有」的结论；读不到只能 unknown。"""
    monkeypatch.setattr(reporter, "_clock_ticks", lambda: 100)
    monkeypatch.setattr(reporter, "_page_size", lambda: 4096)

    readable = _fake_proc(tmp_path / "readable")  # 只有 uptime，没有任何受管进程
    assert _collect(readable) == ([], "good", None)

    assert _collect(tmp_path / "no-proc") == (None, "unknown", "proc_unavailable")

    no_uptime = tmp_path / "no-uptime"
    (no_uptime / "proc").mkdir(parents=True)
    _add_process(no_uptime / "proc", 11, "dfc-worker", ppid=1)
    assert _collect(no_uptime / "proc") == (None, "unknown", "uptime_unreadable")


def test_collect_snapshot_unreadable_process_is_unknown(monkeypatch, tmp_path) -> None:
    """某个进程读不到（hidepid / 权限）就不能假装已经数完：整份记 unknown。"""
    monkeypatch.setattr(reporter, "_clock_ticks", lambda: 100)
    monkeypatch.setattr(reporter, "_page_size", lambda: 4096)
    root = _fake_proc(tmp_path)
    _add_process(root, 77, "dfc-worker", ppid=1)

    real_reader = reporter._read_proc_file

    def blocked(path):
        if path.parent.name == "77" and path.name == "stat":
            raise reporter._SnapshotUnavailable("stat")
        return real_reader(path)

    monkeypatch.setattr(reporter, "_read_proc_file", blocked)
    assert _collect(root) == (None, "unknown", "proc_unreadable:77")


def test_collect_for_report_swallows_unexpected_errors(monkeypatch) -> None:
    def boom(**kwargs):
        raise RuntimeError("采集崩了")

    monkeypatch.setattr(reporter, "collect_snapshot", boom)
    assert reporter._collect_for_report() == (None, "unknown", "collect_failed:RuntimeError")


# --------------------------------------------------------------------------- #
# 报告载荷：质量不是 good 就不带 processes 键（省略 ≠ 空数组）
# --------------------------------------------------------------------------- #
def test_build_report_omits_processes_unless_quality_good() -> None:
    common = {"boot_id": "b", "report_seq": 1, "monotonic_elapsed_ms": 0}
    row = {"pid": 4242, "name": "dfc-worker", "cpu_pct": 3, "mem_mb": 12, "uptime_s": 90}

    assert "processes" not in reporter.build_report(**common)  # 默认就是「未提供」
    assert "processes" not in reporter.build_report(**common, processes=None, quality="good")
    assert "processes" not in reporter.build_report(**common, processes=[row], quality="unknown")
    # 合法空数组是结论，要原样发出去
    assert reporter.build_report(**common, processes=[], quality="good")["processes"] == []
    assert reporter.build_report(**common, processes=[row], quality="good")["processes"] == [row]


def test_run_omits_processes_when_collection_fails(monkeypatch) -> None:
    sent: list[tuple[str, dict]] = []

    def fake_post(url, token, payload, timeout):
        sent.append((url, payload))
        return 202, {"accepted": True}

    monkeypatch.setattr(reporter, "_post", fake_post)
    monkeypatch.setattr(reporter, "_collect_for_report", lambda: (None, "unknown", "proc_unavailable"))
    code = reporter.run(
        api_url="http://127.0.0.1:1", node_id="n1", token="t", interval=0, once=True
    )
    assert code == 0
    # 一轮上报 = 一次报告 + 一次独立心跳（接口契约 §9.13.0：报告不推进 heartbeat_at，
    # 心跳走自己的通道与自己的周期），两条请求各自只发一次。
    reports = [body for url, body in sent if url.endswith("/reports")]
    beats = [body for url, body in sent if url.endswith("/heartbeat")]
    assert len(reports) == 1, sent
    assert len(beats) == 1, sent
    assert "processes" not in reports[0]  # 采集失败 → 不带该字段，而不是空数组
    assert "processes" not in beats[0], "心跳体只带心跳字段"

    monkeypatch.setattr(
        reporter, "_collect_for_report", lambda: ([{"pid": 7, "name": "dfc-worker"}], "good", None)
    )
    sent.clear()
    assert reporter.run(
        api_url="http://127.0.0.1:1", node_id="n1", token="t", interval=0, once=True
    ) == 0
    reports = [body for url, body in sent if url.endswith("/reports")]
    assert reports and reports[0]["processes"] == [{"pid": 7, "name": "dfc-worker"}]


# --------------------------------------------------------------------------- #
# 接收端校验：省略 / 空 / 超限 / 非法 四类必须分得清
# --------------------------------------------------------------------------- #
def test_process_sample_distinguishes_absent_empty_and_invalid() -> None:
    sample = identity_service._process_sample
    row = {"pid": 1, "cpu_pct": 1.4, "mem_mb": 2.6, "uptime_s": 3, "step_id": "s1"}

    missing = sample({"boot_id": "b"})
    assert (missing["present"], missing["reported"], missing["quality"], missing["reason"]) == (
        False,
        None,
        "unknown",
        "missing",
    )

    empty = sample({"processes": []})
    assert (empty["present"], empty["reported"], empty["quality"], empty["reason"]) == (
        True,
        0,
        "good",
        None,
    )
    assert empty["rows"] == []

    ok = sample({"processes": [row]})
    assert ok["quality"] == "good" and ok["present"] is True
    # 规范化：cpu/mem 四舍五入成整数（列类型 INTEGER），name 之类不落库；
    # task-18 起 component 随行落库，缺省留 NULL（不猜成某一类）
    assert ok["rows"] == [
        {
            "pid": 1,
            "component": None,
            "step_id": "s1",
            "execution_id": None,
            "cpu_pct": 1,
            "mem_mb": 3,
            "uptime_s": 3,
        }
    ]

    too_many = sample({"processes": [{"pid": pid} for pid in range(1, 258)]})
    assert (too_many["quality"], too_many["reason"], too_many["reported"]) == (
        "unknown",
        "too_many_processes",
        257,
    )
    assert too_many["rows"] is None  # 整份拒绝：没有任何可落库的行

    cases = [
        ({"processes": "nope"}, "processes_not_list"),
        ({"processes": [1]}, "process_not_object"),
        ({"processes": [{"pid": 0}]}, "process_pid_invalid"),
        ({"processes": [{"pid": True}]}, "process_pid_invalid"),
        ({"processes": [{"pid": 5}, {"pid": 5}]}, "process_pid_duplicate"),
        ({"processes": [{"pid": 5, "cpu_pct": "1"}]}, "process_cpu_pct_invalid"),
        ({"processes": [{"pid": 5, "mem_mb": -1}]}, "process_mem_mb_invalid"),
        ({"processes": [{"pid": 5, "uptime_s": 1.5}]}, "process_uptime_invalid"),
    ]
    for payload, expected_reason in cases:
        bad = sample(payload)
        assert (bad["quality"], bad["reason"], bad["rows"]) == ("unknown", expected_reason, None)


def test_post_returns_retryable_when_control_plane_drops_connection(monkeypatch) -> None:
    """控制面重启瞬间 getresponse() 抛 RemoteDisconnected 时，_post 必须返回可重试的 0。

    这条断链若向上冒泡会带走整个 reporter 进程（现场：api 重启一次，节点永久失联），
    所以它必须被收敛成 status=0 / code=network，让主循环下一轮继续。
    """
    import http.client

    def boom(*args, **kwargs):
        raise http.client.RemoteDisconnected("Remote end closed connection without response")

    monkeypatch.setattr(reporter.urllib.request, "urlopen", boom)
    status, receipt = reporter._post("https://127.0.0.1:18999/x", "token", {"a": 1}, 1.0)
    assert status == 0
    assert receipt["code"] == "network"
    assert "RemoteDisconnected" in receipt["message"]


def test_post_returns_retryable_on_plain_oserror(monkeypatch) -> None:
    monkeypatch.setattr(reporter.urllib.request, "urlopen", lambda *a, **k: (_ for _ in ()).throw(OSError("重置")))
    status, receipt = reporter._post("https://127.0.0.1:18999/x", "token", {"a": 1}, 1.0)
    assert status == 0 and receipt["code"] == "network"
