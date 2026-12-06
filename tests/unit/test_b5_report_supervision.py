# -*- coding: utf-8 -*-
"""§5.3-22：report 由 OS 监管、心跳在 report 进程内独立有界循环。

本条判据（`docs/impl/文档与实现差异.md:438`）：
「指标阻塞不阻心跳、report 崩溃 OS 恢复、独立发送/接收及持久游标验证」，
且「不新增第四服务或双重 watchdog」。

生产实现已存在（`dfc/cli/reporter.py` 归 Lead，本文件只验证，不改它）：
- `HeartbeatLoop` 有自己的线程 `dfc-heartbeat`（daemon）、自己的游标文件
  `heartbeat_state.json`、自己的失败计数；`send_once` 绝不抛异常。
- 游标持久化在同进程重启后端继续（`tests/unit/test_b5_node_heartbeat_wire.py` 已覆盖
  序号递增/重启续号/换 boot 归 1/未知结果原样重发）。

本文件补的是本条此前**没有自动化证据**的三处：进程内线程独立性（指标阻塞）、
OS 侧重启策略与 report 退出码契约的对齐、以及「没有第四个服务/双重 watchdog」。
"""

from __future__ import annotations

import threading
import time

import pytest

from dfc.cli import reporter, servicectl


# --------------------------------------------------------------------------- #
# 进程内独立有界心跳：主循环（指标采集）阻塞时心跳照常发送
# --------------------------------------------------------------------------- #


def _loop(tmp_path, post, *, interval: float = 0.02) -> reporter.HeartbeatLoop:
    return reporter.HeartbeatLoop(
        api_url="https://api.example.test",
        node_id="11111111-1111-4111-8111-111111111111",
        token="tok",
        boot_id="boot-aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
        interval=interval,
        timeout=1.0,
        state_dir=tmp_path,
        post=post,
    )


def _accepting(recorder: list) -> object:
    def post(url: str, token: str, payload: dict, timeout: float) -> tuple[int, dict]:
        recorder.append(payload["heartbeat_seq"])
        return 200, {"heartbeat_seq": payload["heartbeat_seq"]}

    return post


def test_heartbeat_keeps_sending_while_the_metrics_loop_is_blocked(tmp_path) -> None:
    """指标采集把主线程卡满时，心跳线程必须照常按周期发送。

    契约把「采集卡住」与「进程已死」分开观测（`dfc/cli/reporter.py:1424`）：
    心跳不能等采集完成才发，否则节点会在指标卡死时被判失联。
    """
    sent: list = []
    loop = _loop(tmp_path, _accepting(sent))
    loop.send_once()  # 与主循环一致：启动时先同步发一跳
    loop.start()
    try:
        # 模拟主循环里的阻塞采集：真实采集是 I/O / ctypes 等待，会释放 GIL，
        # 心跳线程因此照常按周期发送（主线程整段卡 0.3 秒，远大于 0.02 秒周期）。
        time.sleep(0.3)
        blocked_sends = len(sent)
    finally:
        loop.close(wait=5.0)

    assert blocked_sends >= 5, f"主循环阻塞期间只发了 {blocked_sends} 跳：{sent}"
    assert sent == sorted(sent) and len(set(sent)) == len(sent), sent


def test_heartbeat_survives_a_cpu_bound_main_loop_without_losing_the_cursor(
    tmp_path,
) -> None:
    """已知限制：纯 CPU 忙等（GIL 不让出）会拖慢心跳频率，但不会丢序号或卡死。

    真实采集不会整段忙等（psutil / subprocess / HTTP 都会释放 GIL）；这里把已知边界
    固定成断言，避免把「忙等也能按周期发」写成结论。
    """
    sent: list = []
    loop = _loop(tmp_path, _accepting(sent), interval=0.02)
    loop.send_once()
    loop.start()
    try:
        deadline = time.monotonic() + 0.3
        while time.monotonic() < deadline:
            pass
        busy_sends = len(sent)
    finally:
        loop.close(wait=5.0)

    assert busy_sends >= 1, sent
    assert sent == sorted(sent) and len(set(sent)) == len(sent), sent


def test_heartbeat_thread_is_daemon_and_shutdown_is_bounded(tmp_path) -> None:
    """心跳线程是 daemon 且 `close(wait=)` 能收住：退出不被心跳拖住（有界）。"""
    sent: list = []
    loop = _loop(tmp_path, _accepting(sent))
    loop.start()
    thread = loop._thread
    assert isinstance(thread, threading.Thread)
    assert thread.daemon is True
    assert thread.name == "dfc-heartbeat"
    assert loop.is_alive() is True

    loop.close(wait=5.0)
    assert loop.is_alive() is False


def test_transport_failures_are_bounded_and_never_escape(tmp_path) -> None:
    """心跳链路故障不得带走上报进程：重试次数有界，异常不外抛。"""
    calls: list = []

    def exploding(url: str, token: str, payload: dict, timeout: float) -> tuple[int, dict]:
        calls.append(payload["heartbeat_seq"])
        raise OSError("模拟：心跳链路断开")

    loop = _loop(tmp_path, exploding)
    status = loop.send_once()

    assert status == 0
    assert len(calls) == reporter.HEARTBEAT_ATTEMPTS == 3
    assert loop.failures == 1
    # 未确认的 body 要留着原样重发，不能丢（服务端按摘要判重放）
    assert loop._pending is not None


# --------------------------------------------------------------------------- #
# OS 侧监管：report 崩溃由 OS 拉起，且凭据类退出码不进入重启循环
# --------------------------------------------------------------------------- #


def test_missing_token_exits_two_which_the_unit_treats_as_do_not_restart(tmp_path) -> None:
    """report 读不到令牌时退出码 2；systemd 单元对 2 禁止重启（否则空转撞同一份凭据）。"""
    code = reporter.main(
        [
            "--api-url",
            "https://api.example.test",
            "--node-id",
            "11111111-1111-4111-8111-111111111111",
            "--token-file",
            str(tmp_path / "missing.token"),
        ]
    )
    assert code == 2


def test_linux_report_unit_restarts_on_failure_but_not_on_exit_two(tmp_path) -> None:
    units = servicectl.render_service_definitions(str(tmp_path / "node"), "linux")
    report = units["dfc-report.service"]

    assert "Restart=on-failure" in report
    assert "RestartSec=30" in report
    assert "RestartPreventExitStatus=2" in report
    # 停止靠 SIGTERM 且有界：系统停服务不会挂住
    assert "KillSignal=SIGTERM" in report
    assert "TimeoutStopSec=" in report
    # 其它两个组件不继承 report 的「凭据错误不重启」判定
    assert "RestartPreventExitStatus" not in units["dfc-nats.service"]
    assert "RestartPreventExitStatus" not in units["dfc-worker.service"]


def test_windows_report_service_restarts_on_failure_and_resets_the_counter(tmp_path) -> None:
    definitions = servicectl.render_service_definitions(str(tmp_path / "node"), "windows")
    report = definitions["dfc-report.xml"]

    assert '<onfailure action="restart" delay="10 sec"/>' in report
    assert '<onfailure action="restart" delay="30 sec"/>' in report
    assert "<resetfailure>1 hour</resetfailure>" in report
    assert "<log mode=\"roll\"/>" in report
    # 服务形态是 OS 监管的常驻服务，不是「跑一次就退出」的入口
    assert "<startmode>" in report


def test_there_is_no_fourth_service_and_no_double_watchdog(tmp_path) -> None:
    """OS 只监管 NATS/worker/report 三个进程；report 不再自带看门狗或外部监管者。"""
    assert servicectl.START_ORDER == ("nats", "worker", "report")
    for os_name in ("linux", "windows"):
        definitions = servicectl.render_service_definitions(str(tmp_path / os_name), os_name)
        assert len(definitions) == 3, definitions.keys()
        report = dict(definitions).get("dfc-report.service") or definitions["dfc-report.xml"]
        # 只禁真正的第二监管者：外部监控进程、自举脚本、watchdog 参数/可执行。
        # （定义里有一句「没有外部 watchdog」的自述，所以不能裸禁 watchdog 字样。）
        for banned in ("dfc-monitor", "start.cmd", "--watchdog", "watchdog.exe", "supervise"):
            assert banned not in report, f"{os_name} 的 report 定义里出现了 {banned}"


def test_service_definition_headers_no_longer_claim_install_only_writes_files(
    tmp_path,
) -> None:
    """§5.3-21 之后 install 自己注册并启动，定义头部的自述不能再说「未注册、未启动」。"""
    for os_name in ("linux", "windows"):
        definitions = servicectl.render_service_definitions(str(tmp_path / os_name), os_name)
        for name, text in definitions.items():
            assert "未注册、未启动" not in text, f"{os_name}/{name} 仍宣称 install 不注册"
