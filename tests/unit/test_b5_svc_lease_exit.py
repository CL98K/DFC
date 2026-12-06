"""§5.3-24：角色退出码 4（租约占用）的有界重试，以及它与 servicectl 工件错误码 4 的分界。

规则原文：角色退出码 4 是租约占用，不是成功/HA/standby；要结合租约持有证据有界重试，
不混 servicectl 工件错误码 4，也不许用无限重启冒充可用性。
"""

from __future__ import annotations

import os

import pytest
from test_servicectl import _Clock, _FakeChild, _FakeLock, _config, _install_root

import dfc.cli.common as common
import dfc.cli.servicectl as sc


class _Probe:
    def __init__(self, held: bool = False, pid: int | None = None) -> None:
        self.lock_held = held
        self.pid = pid


def _setup(tmp_path, monkeypatch, *, tail: str = "", alive_after_start: bool = True):
    root = _install_root(tmp_path)
    fd = os.open(os.devnull, os.O_RDONLY)
    monkeypatch.setattr(sc, "require_ownership", lambda cfg: {})
    monkeypatch.setattr(sc, "probe_supervisor", lambda r: sc.SupervisorState(False, None, "", None))
    monkeypatch.setattr(sc, "_component_process_pids", lambda r, c: [])
    monkeypatch.setattr(sc, "acquire_lock", lambda path: _FakeLock(fd))
    monkeypatch.setattr(sc, "_write_lock_pid", lambda lock, pid: None)
    monkeypatch.setattr(sc, "_log_tail", lambda p: tail)
    probes = {"n": 0}

    def fake_probe(r, c, os_name):
        # 第一次是启动前探测（必须「没有在跑」），之后才是启动后核验
        probes["n"] += 1
        if probes["n"] == 1 or not alive_after_start:
            return _Probe(False, None)
        return _Probe(True, 4242)

    monkeypatch.setattr(sc, "probe_component", fake_probe)
    cfg = sc.Config(root=root, os_name="linux", arch="amd64")
    return root, cfg, fd


def test_role_exit_code_four_is_enough_evidence_to_retry(tmp_path, monkeypatch):
    """退出码 4 本身就是租约占用的证据：日志被轮转/为空时也必须重试，不能当普通崩溃。"""
    _, cfg, fd = _setup(tmp_path, monkeypatch, tail="")
    clock = _Clock()
    children = [_FakeChild(11, sc.LEASE_HELD_EXIT), _FakeChild(4242, None)]
    calls: list[int] = []

    def fake_popen(argv, **kwargs):
        calls.append(1)
        return children.pop(0)

    try:
        result = sc.start_component(cfg, "nats", popen=fake_popen, sleep=clock.sleep, now=clock.now)
    finally:
        os.close(fd)
    assert result.status == "started" and result.pid == 4242
    assert len(calls) == 2, "退出码 4 必须重试一次"


def test_lease_retry_respects_the_count_cap(tmp_path, monkeypatch):
    """次数上限必须在时间上限之内单独收口：不许无限重启。"""
    _, cfg, fd = _setup(tmp_path, monkeypatch, tail="租约 worker/n1 被 a:1 持有，本实例 b:2 不抢租")
    monkeypatch.setattr(sc, "LEASE_MAX_RETRIES", 2)
    clock = _Clock()
    calls: list[int] = []

    def fake_popen(argv, **kwargs):
        calls.append(1)
        return _FakeChild(9, sc.LEASE_HELD_EXIT)

    try:
        with pytest.raises(sc.Failure) as found:
            sc.start_component(cfg, "nats", popen=fake_popen, sleep=clock.sleep, now=clock.now)
    finally:
        os.close(fd)
    assert found.value.code == sc.EXIT_FAILED, found.value.message
    assert len(calls) == 3, calls
    assert "租约" in found.value.message and "持有者" in found.value.message, found.value.message


def test_lease_retry_budget_closes_on_count_and_on_time():
    """判定单点：次数与已等时长任一超标就不再重试（时钟不前进也不会无限）。"""
    assert sc._lease_retry_decision(attempts=1, waited=5.0, now=5.0, lease_until=100.0).retry is True
    assert sc._lease_retry_decision(
        attempts=sc.LEASE_MAX_RETRIES, waited=0.0, now=0.0, lease_until=1e9
    ).retry is False
    assert sc._lease_retry_decision(attempts=1, waited=100.0, now=100.0, lease_until=100.0).retry is False
    reason = sc._lease_retry_decision(
        attempts=sc.LEASE_MAX_RETRIES, waited=0.0, now=0.0, lease_until=1e9
    ).reason
    assert "上限" in reason, reason


def test_lease_wait_gives_up_after_the_window_and_reports_holder_facts(tmp_path, monkeypatch):
    """时间上界也要在，且收口时把持有者事实（次数/已等秒数/日志尾）写进错误。"""
    _, cfg, fd = _setup(tmp_path, monkeypatch, tail="租约 nats/n1 被 a:1 持有（epoch=16）")
    clock = _Clock()
    calls: list[int] = []

    def fake_popen(argv, **kwargs):
        calls.append(1)
        return _FakeChild(9, sc.LEASE_HELD_EXIT)

    try:
        with pytest.raises(sc.Failure) as found:
            sc.start_component(cfg, "nats", popen=fake_popen, sleep=clock.sleep, now=clock.now)
    finally:
        os.close(fd)
    message = found.value.message
    assert found.value.code == sc.EXIT_FAILED
    assert "租约" in message and "持有者" in message, message
    assert "epoch=16" in message, message
    assert 1 < len(calls) <= sc.LEASE_MAX_RETRIES + 1, calls


def test_role_lease_code_is_the_role_contract_not_a_servicectl_invention():
    """4 号码的唯一来源是角色合同的 ``EXIT_LEASE``；servicectl 只是读它，不自己发明。"""
    assert sc.LEASE_HELD_EXIT == common.EXIT_LEASE == 4


def test_artifact_code_four_never_enters_the_lease_retry_path(tmp_path):
    """servicectl 的 4 是工件错误，走 ``verify_artifacts`` 立刻失败，不进租约重试。"""
    cfg = _config(tmp_path, os_name="linux", arch="amd64")
    sums = cfg.artifact_dir.parent / "SHA256SUMS"
    sums.write_text("deadbeef  dist/nats-server\n", encoding="utf-8")
    with pytest.raises(sc.Failure) as found:
        sc.verify_artifacts(cfg.artifact_dir, "linux", "amd64")
    assert found.value.code == sc.EXIT_ARTIFACT, found.value.message
    assert "租约" not in found.value.message

    assert sc.LEASE_HELD_EXIT == sc.EXIT_ARTIFACT  # 同值不同义
    assert sc._retryable_lease_exit(4) is True
    assert sc._retryable_lease_exit(1) is False  # 普通崩溃不是租约
    assert sc._retryable_lease_exit(None) is False  # 还活着也不是
