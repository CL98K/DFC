"""B5 审计 D07：`node_offline_timing.py` 的恢复断言与解除阻断失败处置。

审计原文（§15 D07）：`deploy/scripts/node_offline_timing.py:255-256,591-609,622`
用 unblock 前旧 snapshot / 任意 resolved 充恢复，failed unblock 仍 exit0；
需重取同 incident 当前事实。

这里不碰真机：runner/client/sleep 全用替身，只验证判定与取数顺序。
"""

from __future__ import annotations

import importlib.util
import io
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "deploy" / "scripts"


def _load(name: str, filename: str):
    module_name = f"dfc_b5_offline_{name}"
    spec = importlib.util.spec_from_file_location(module_name, SCRIPTS / filename)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


offline = _load("node_offline_timing", "node_offline_timing.py")

BASE = datetime(2026, 12, 1, tzinfo=timezone.utc)


def _alert(*, state="lost", resolution="heartbeat_recovered", condition=None, detected_seconds=185.0):
    alert = {
        "type": "node.offline",
        "node_id": "node-1",
        "reason": offline.DEFAULT_REASON,
        "state": state,
        "raised_at": (BASE + timedelta(seconds=detected_seconds)).isoformat().replace("+00:00", "Z"),
        "data": {
            "node_id": "node-1",
            "state": state,
            "timeout_seconds": 180.0,
            "last_heartbeat_at": BASE.isoformat().replace("+00:00", "Z"),
        },
    }
    if resolution:
        alert["resolution_reason"] = resolution
    if condition:
        alert["condition_state"] = condition
    return alert


def _checks(assessment):
    return {check.name: check for check in assessment.checks}


def test_recovery_must_use_post_unblock_snapshot():
    """阻断期间取到的旧快照不能当恢复证据。"""
    stale = [_alert(state="lost", resolution=None)]

    assessment = offline.evaluate_alerts(stale, node_id="node-1", recovery_alerts=[])

    assert not assessment.ok
    failed = {c.name for c in assessment.checks if not c.ok}
    assert failed == {"heartbeat_recovered"}, failed
    assert "解除阻断后" in _checks(assessment)["heartbeat_recovered"].detail


def test_recovery_passes_when_fresh_snapshot_shows_heartbeat_recovered():
    stale = [_alert(state="lost", resolution=None)]
    fresh = [_alert(state="resolved", resolution=offline.RECOVERY_REASON)]

    assessment = offline.evaluate_alerts(stale, node_id="node-1", recovery_alerts=fresh)

    assert assessment.ok, assessment.message


def test_arbitrary_resolved_condition_is_not_heartbeat_recovery():
    """任意 resolved 收口（condition_state=resolved、无 resolution_reason）不算恢复。"""
    alert = _alert(state="lost", resolution=None, condition="resolved")

    assessment = offline.evaluate_alerts([alert], node_id="node-1")

    assert not assessment.ok
    assert "heartbeat_recovered" in {c.name for c in assessment.checks if not c.ok}


class FakeRunner:
    def __init__(self, unblock_code: int = 0, journal: list | None = None):
        self.unblock_code = unblock_code
        self.calls: list[tuple[tuple[str, ...], float]] = []
        self.journal = journal if journal is not None else []

    def run(self, argv, timeout=60.0):
        argv = tuple(argv)
        self.calls.append((argv, timeout))
        self.journal.append(("run", " ".join(argv)))
        code = 0 if "-I" in argv or "add" in argv else self.unblock_code
        stderr = "" if code == 0 else "ruleset locked"
        return code, "", stderr


class FakeClient:
    def __init__(self, snapshots, journal: list | None = None):
        self.snapshots = list(snapshots)
        self.fetches = 0
        self.journal = journal if journal is not None else []

    def fetch(self):
        index = min(self.fetches, len(self.snapshots) - 1)
        self.fetches += 1
        self.journal.append(("fetch", index))
        return self.snapshots[index]


def _argv(*extra):
    return [
        "--node-id", "node-1",
        "--platform", "linux",
        "--peer-host", "10.0.0.1",
        "--peer-port", "5432",
        "--duration", "240",
        "--execute", "--confirm",
        "--poll-wait", "10",
        *extra,
    ]


def _run_main(monkeypatch, runner, client, *, extra=()):
    monkeypatch.setenv("DFC_TOKEN", "t0ken")
    out, err = io.StringIO(), io.StringIO()
    code = offline.main(
        _argv(*extra),
        runner=runner,
        client=client,
        out=out,
        err=err,
        sleep=lambda _s: None,
    )
    return code, out.getvalue(), err.getvalue()


def test_main_refetches_alerts_after_unblock(monkeypatch):
    """解除阻断后必须重取同一 incident 的当前事实，恢复断言基于新快照。"""
    journal: list = []
    runner = FakeRunner(journal=journal)
    client = FakeClient(
        [[_alert(state="lost", resolution=None)],          # 阻断窗口内：只有 lost
         [_alert(state="resolved", resolution=offline.RECOVERY_REASON)]],  # 解除后：收口
        journal=journal,
    )

    code, out, err = _run_main(monkeypatch, runner, client)

    assert code == offline.EXIT_OK, (code, out, err)
    assert client.fetches >= 2, "解除阻断后没有重新抓取告警，恢复断言只能用旧快照"
    kinds = [kind for kind, _ in journal]
    assert kinds == ["run", "fetch", "run", "fetch"], journal
    assert "heartbeat_recovered" in out


def test_failed_unblock_never_reports_success(monkeypatch):
    """解除阻断失败=防火墙规则仍在，必须非零退出并保留手工处置指引。"""
    journal: list = []
    runner = FakeRunner(unblock_code=3, journal=journal)
    client = FakeClient([[_alert(state="lost", resolution=None)]], journal=journal)

    code, out, err = _run_main(monkeypatch, runner, client)

    assert code != offline.EXIT_OK, "解除阻断失败却返回成功：网络还在被阻断"
    assert code == offline.EXIT_FAIL
    assert "手工删除" in err
    assert "FAIL" in out
    assert client.fetches == 1, "规则没撤掉时不该假装能观测到心跳恢复"


@pytest.mark.parametrize("flag", ["--poll-wait"])
def test_poll_wait_flag_is_advertised(flag):
    parser = offline.build_parser()
    args = parser.parse_args(["--node-id", "n1", flag, "15"])
    assert getattr(args, flag.lstrip("-").replace("-", "_")) == 15.0
