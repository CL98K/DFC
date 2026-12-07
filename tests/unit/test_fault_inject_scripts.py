"""§3.7 36/37/38 故障注入脚本的行为测试。

这些测试**不接触真机**：所有命令执行、HTTP、sleep 都用替身，dry-run 路径必须证明
「一个子进程都没起、一个请求都没发」。真机执行由 `deploy/evidence/task36-*.txt` 记录。
"""

from __future__ import annotations

import ast
import importlib.util
import io
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = ROOT / "deploy" / "scripts"
EVIDENCE = ROOT / "deploy" / "evidence"

EXPECTED_SCENARIOS = {
    "kill-single",
    "kill-all",
    "launcher-fault",
    "host-reboot",
    "network-partition",
    "pg-fault",
    "crash-loop",
    "disabled-boot",
    "concurrent-recover",
    "ack-loss",
}
EVIDENCE_FIELDS = ("时间:", "版本:", "环境:", "命令:", "观测:", "结论:", "未通过项:")


def _load(name: str, filename: str):
    module_name = f"dfc_fault_scripts_{name}"
    spec = importlib.util.spec_from_file_location(module_name, SCRIPTS / filename)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


fault = _load("fault_inject", "fault_inject.py")
offline = _load("node_offline_timing", "node_offline_timing.py")
probe = _load("node_isolation_probe", "node_isolation_probe.py")


class FakeRunner:
    def __init__(self, returncode: int = 0):
        self.calls: list[tuple[tuple[str, ...], float]] = []
        self.returncode = returncode

    def run(self, argv, *, timeout, env=None):
        self.calls.append((tuple(argv), timeout))
        return fault.CommandResult(self.returncode, "", "")


class BoomRunner:
    def run(self, argv, *, timeout, env=None):  # pragma: no cover - 不该被调用
        raise AssertionError(f"dry-run 不应执行命令：{argv}")


class FakeHttp:
    def __init__(self):
        self.requests: list[tuple[str, str]] = []

    def request(self, method, path, body):
        self.requests.append((method, path))
        return fault.HttpResult(200, {"items": [], "data": []})


def _base_args(**overrides):
    args = ["--node-id", "node-1", "--platform", "windows"]
    for key, value in overrides.items():
        flag = "--" + key.replace("_", "-")
        if isinstance(value, bool):
            if value:
                args.append(flag)
        else:
            args.extend([flag, str(value)])
    return args


def _run(monkeypatch, argv, *, runner=None):
    out, err = io.StringIO(), io.StringIO()

    def _forbidden(*a, **k):  # pragma: no cover - 触发即失败
        raise AssertionError("dry-run 不应触碰 subprocess")

    monkeypatch.setattr(fault.subprocess, "run", _forbidden)
    code = fault.main(
        argv,
        runner=runner or BoomRunner(),
        out=out,
        err=err,
        sleep=lambda seconds: (_ for _ in ()).throw(
            AssertionError(f"dry-run 不应 sleep({seconds})")
        ),
    )
    return code, out.getvalue(), err.getvalue()


# --------------------------------------------------------------------------- #
# fault_inject：场景与参数
# --------------------------------------------------------------------------- #
def test_scenario_catalog_covers_all_ten_clause_cases():
    assert set(fault.TITLES) == EXPECTED_SCENARIOS
    assert set(fault.REQUIRED_PARAMS) == EXPECTED_SCENARIOS


def test_list_prints_every_scenario():
    out = io.StringIO()
    assert fault.main(["--list"], out=out) == fault.EXIT_OK
    text = out.getvalue()
    for key in EXPECTED_SCENARIOS:
        assert key in text


def test_missing_scenario_is_usage_error():
    err = io.StringIO()
    assert fault.main(["--node-id", "n1"], err=err) == fault.EXIT_USAGE
    assert "--scenario" in err.getvalue()


@pytest.mark.parametrize("scenario", sorted(EXPECTED_SCENARIOS))
def test_dry_run_executes_nothing_for_every_scenario(tmp_path, monkeypatch, scenario):
    extra = {
        "kill-single": {"pid": 4321},
        "network-partition": {"peer_host": "10.1.2.3", "peer_port": 5432},
        "pg-fault": {"pg_service": "postgresql-x64-16"},
        "crash-loop": {"loops": 2},
        "concurrent-recover": {"control_revision": 7},
    }.get(scenario, {})
    evidence = tmp_path / f"{scenario}.txt"
    argv = _base_args(scenario=scenario, evidence_out=evidence, **extra)

    runner = FakeRunner()
    code, out, _ = _run(monkeypatch, argv, runner=runner)

    assert code == fault.EXIT_OK
    assert out.strip(), "dry-run 必须打印计划"
    assert "dry-run" in out
    assert runner.calls == [], "dry-run 不得执行任何命令"
    # 证据骨架也应是 dry-run 结论，不得写 PASS。
    text = evidence.read_text(encoding="utf-8")
    assert "结论: UNRUN" in text
    assert all(field in text for field in fault.EVIDENCE_FIELDS)


@pytest.mark.parametrize(
    "scenario,extra,missing_flag",
    [
        ("kill-single", {}, "--pid"),
        ("network-partition", {}, "--peer-host"),
        ("pg-fault", {}, "--pg-service"),
        ("concurrent-recover", {}, "--control-revision"),
    ],
)
def test_required_scenario_params_are_validated(scenario, extra, missing_flag):
    err = io.StringIO()
    assert fault.main(_base_args(scenario=scenario, **extra), err=err) == fault.EXIT_USAGE
    assert missing_flag in err.getvalue()


def test_node_id_is_required_for_every_scenario():
    err = io.StringIO()
    assert fault.main(["--scenario", "kill-all"], err=err) == fault.EXIT_USAGE
    assert "--node-id" in err.getvalue()


@pytest.mark.parametrize(
    "argv,expected",
    [
        (_base_args(scenario="kill-single", pid=0), fault.EXIT_USAGE),
        (_base_args(scenario="crash-loop", loops=0), fault.EXIT_USAGE),
        (_base_args(scenario="crash-loop", loops=21), fault.EXIT_USAGE),
        (_base_args(scenario="network-partition", peer_host="h", peer_port=0), fault.EXIT_USAGE),
        (_base_args(scenario="network-partition", peer_host="h", peer_port=70000), fault.EXIT_USAGE),
        (_base_args(scenario="kill-all", timeout=0), fault.EXIT_USAGE),
        (_base_args(scenario="kill-all", token_env="BAD-NAME"), fault.EXIT_USAGE),
        (_base_args(scenario="kill-all", api_base="ftp://x"), fault.EXIT_USAGE),
        (_base_args(scenario="kill-all", phase="post"), fault.EXIT_USAGE),
        (_base_args(scenario="kill-single", pid=1, confirm=True), fault.EXIT_USAGE),
        (_base_args(scenario="kill-single", pid=1, execute=True), fault.EXIT_USAGE),
    ],
)
def test_parameter_validation(argv, expected):
    err = io.StringIO()
    assert fault.main(argv, err=err) == expected


def test_production_requires_allow_production():
    err = io.StringIO()
    code = fault.main(
        _base_args(scenario="kill-all", env="prod", execute=True, confirm=True), err=err
    )
    assert code == fault.EXIT_REFUSED
    assert "--allow-production" in err.getvalue()


def test_post_phase_allowed_for_reboot_scenarios():
    out = io.StringIO()
    assert fault.main(_base_args(scenario="host-reboot", phase="post"), out=out) == fault.EXIT_OK
    assert "post" in out.getvalue()


def test_network_partition_plan_blocks_and_recovers_same_peer():
    out = io.StringIO()
    code = fault.main(
        _base_args(scenario="network-partition", peer_host="10.9.8.7", peer_port=5432), out=out
    )
    assert code == fault.EXIT_OK
    text = out.getvalue()
    assert "netsh" in text and "remoteip=10.9.8.7" in text and "remoteport=5432" in text
    assert "action=block" in text and "name=DFC-fault-inject-block" in text

    recover_out = io.StringIO()
    code = fault.main(
        _base_args(
            scenario="network-partition", peer_host="10.9.8.7", peer_port=5432, phase="recover"
        ),
        out=recover_out,
    )
    assert code == fault.EXIT_OK
    recover_text = recover_out.getvalue()
    assert "delete" in recover_text and "name=DFC-fault-inject-block" in recover_text


def test_linux_network_partition_uses_iptables_and_exact_delete():
    base = [
        "--node-id",
        "n1",
        "--platform",
        "linux",
        "--scenario",
        "network-partition",
        "--peer-host",
        "10.0.0.9",
        "--peer-port",
        "4222",
    ]
    out = io.StringIO()
    assert fault.main(base, out=out) == fault.EXIT_OK
    lines = [line.strip() for line in out.getvalue().splitlines()]
    adds = [line for line in lines if "-I OUTPUT" in line]
    assert adds and "10.0.0.9" in adds[0] and "--dport 4222" in adds[0]

    recover_out = io.StringIO()
    assert fault.main(base + ["--phase", "recover"], out=recover_out) == fault.EXIT_OK
    recover_lines = [line.strip() for line in recover_out.getvalue().splitlines()]
    deletes = [line for line in recover_lines if "-D OUTPUT" in line]
    assert deletes and "10.0.0.9" in deletes[0] and "--dport 4222" in deletes[0]
    assert not any("iptables" in line and " -F" in line for line in recover_lines)


def test_ack_loss_runs_guarded_pytest_drill_not_the_script_directly():
    args = fault.build_parser().parse_args(
        _base_args(scenario="ack-loss", drill_python="python3")
    )
    params = fault.make_params(args)
    scenario = fault.build_scenario("ack-loss", params)
    steps = fault.plan_steps(scenario, "before")
    argvs = [step.argv for _, step in steps if isinstance(step, fault.Exec)]
    assert ("python3", "-m", "pytest", "tests/integration/test_jetstream_ack_loss.py", "-q") in argvs
    assert all(not (len(argv) == 2 and argv[1].endswith(".py")) for argv in argvs)


def test_execute_path_calls_runner_only_when_confirmed(monkeypatch, tmp_path):
    monkeypatch.setenv("DFC_TOKEN", "test-token")
    runner = FakeRunner()
    http = FakeHttp()
    out, err = io.StringIO(), io.StringIO()
    code = fault.main(
        _base_args(
            scenario="kill-single",
            pid=4321,
            execute=True,
            confirm=True,
            evidence_out=tmp_path / "e.txt",
        ),
        runner=runner,
        http=http,
        out=out,
        err=err,
        sleep=lambda seconds: None,
    )
    assert code in (fault.EXIT_OK, fault.EXIT_FAIL)
    assert runner.calls, "确认执行后应真正调用命令 runner"
    assert all("--confirm" not in call[0] for call in runner.calls)


def test_dry_run_writes_complete_evidence_skeleton(tmp_path):
    path = tmp_path / "task36-kill-single.txt"
    fault.main(
        _base_args(scenario="kill-single", pid=99, evidence_out=path),
        out=io.StringIO(),
    )
    text = path.read_text(encoding="utf-8")
    for field in fault.EVIDENCE_FIELDS:
        assert field in text
    assert "UNRUN" in text
    assert "PASS" not in text.split("结论:")[1].splitlines()[0]


# --------------------------------------------------------------------------- #
# 证据模板
# --------------------------------------------------------------------------- #
def test_all_evidence_templates_exist_with_required_fields():
    expected = {f"task36-{key}.txt" for key in EXPECTED_SCENARIOS}
    expected |= {"task37-node-offline.txt", "task38-node-isolation.txt"}
    present = {path.name for path in EVIDENCE.glob("task3[678]-*.txt")}
    assert expected <= present
    for name in sorted(expected):
        text = (EVIDENCE / name).read_text(encoding="utf-8")
        for field in EVIDENCE_FIELDS:
            assert field in text, f"{name} 缺少字段 {field}"
        assert "UNRUN" in text, f"{name} 的初始结论必须是 UNRUN"


# --------------------------------------------------------------------------- #
# node_offline_timing
# --------------------------------------------------------------------------- #
BASE = "2026-12-01T00:00:00Z"


def _alert(*, detected_seconds=185, state="lost", reason=offline.DEFAULT_REASON,
           resolution="heartbeat_recovered", with_heartbeat=True, timeout=180.0):
    data = {"node_id": "node-1", "state": state, "timeout_seconds": timeout}
    if with_heartbeat:
        data["last_heartbeat_at"] = BASE
    from datetime import datetime, timedelta, timezone

    detected = datetime(2026, 12, 1, tzinfo=timezone.utc) + timedelta(seconds=detected_seconds)
    alert = {
        "type": "node.offline",
        "node_id": "node-1",
        "reason": reason,
        "data": data,
        "raised_at": detected.isoformat().replace("+00:00", "Z"),
    }
    if resolution:
        alert["resolution_reason"] = resolution
    return alert


def test_offline_single_alert_at_185s_passes():
    assessment = offline.evaluate_alerts([_alert()], node_id="node-1")
    assert assessment.ok, assessment.message
    assert all(check.ok for check in assessment.checks)


def test_offline_alerts_for_other_nodes_are_ignored():
    other = _alert()
    other["node_id"] = "node-2"
    other["data"]["node_id"] = "node-2"
    assessment = offline.evaluate_alerts([other, _alert()], node_id="node-1")
    assert assessment.ok, assessment.message


@pytest.mark.parametrize(
    "alerts,failed_check",
    [
        ([], "alert_present"),
        ([_alert(), _alert(detected_seconds=186)], "alert_unique"),
        ([_alert(reason="心跳丢失")], "reason_matches"),
        ([_alert(with_heartbeat=False)], "detection_within_window"),
        ([_alert(detected_seconds=175)], "detection_within_window"),
        ([_alert(detected_seconds=195)], "detection_within_window"),
        ([_alert(resolution="monitoring_ended")], "heartbeat_recovered"),
        ([_alert(resolution=None)], "heartbeat_recovered"),
        ([_alert(timeout=60)], "timeout_snapshot"),
    ],
)
def test_offline_contract_violations_fail(alerts, failed_check):
    assessment = offline.evaluate_alerts(alerts, node_id="node-1")
    assert not assessment.ok
    failed = {check.name for check in assessment.checks if not check.ok}
    assert failed_check in failed, (failed, assessment.message)


def test_offline_recovery_check_can_be_skipped():
    assessment = offline.evaluate_alerts(
        [_alert(resolution=None)], node_id="node-1", require_recovery=False
    )
    assert assessment.ok, assessment.message


def test_offline_cli_accepts_wrapped_items(tmp_path):
    path = tmp_path / "alerts.json"
    path.write_text(json.dumps({"data": {"items": [_alert()]}}), encoding="utf-8")
    out = io.StringIO()
    code = offline.main(["--node-id", "node-1", "--alerts-json", str(path)], out=out)
    assert code == offline.EXIT_OK
    assert "PASS" in out.getvalue()


def test_offline_cli_exits_nonzero_on_duplicate(tmp_path):
    path = tmp_path / "alerts.json"
    path.write_text(json.dumps({"items": [_alert(), _alert(detected_seconds=190)]}), encoding="utf-8")
    out = io.StringIO()
    code = offline.main(["--node-id", "node-1", "--alerts-json", str(path)], out=out)
    assert code == offline.EXIT_FAIL
    assert "FAIL" in out.getvalue()


def test_offline_cli_rejects_short_duration():
    err = io.StringIO()
    code = offline.main(
        ["--node-id", "n1", "--peer-host", "10.0.0.1", "--duration", "60"], err=err
    )
    assert code == offline.EXIT_USAGE
    assert "--duration" in err.getvalue()


def test_offline_dry_run_prints_plan_without_network(monkeypatch):
    def _forbidden(*a, **k):  # pragma: no cover
        raise AssertionError("dry-run 不应联网")

    monkeypatch.setattr(offline.urllib.request, "urlopen", _forbidden)
    out = io.StringIO()
    code = offline.main(
        ["--node-id", "n1", "--platform", "linux", "--peer-host", "10.0.0.1", "--peer-port", "5432"],
        out=out,
    )
    assert code == offline.EXIT_OK
    text = out.getvalue()
    assert "iptables" in text and "-I OUTPUT" in text and "-D OUTPUT" in text
    assert "dry-run" in text


# --------------------------------------------------------------------------- #
# node_isolation_probe
# --------------------------------------------------------------------------- #
def _readiness(*, ready=True, node_status="active", isolation=None, drop_dependency=False):
    body = {
        "ready": ready,
        "roles": {
            "api": {"status": "active"},
            "sched": {"status": "active"},
            "resource": {"status": "active"},
            "node": {"status": node_status},
        },
        "dependencies": {},
    }
    if isolation is not None:
        body["dependencies"]["worker_isolation"] = isolation
    if drop_dependency:
        body["dependencies"].pop("worker_isolation", None)
    return body


CURRENT_UNKNOWN = {
    # 现行 readiness 投影：只有 state，不带自由 detail（可观测性 §5 / 接口契约 §9.17）。
    "state": "unknown",
}


def test_probe_current_unknown_is_contract_pass_but_not_isolation_proof():
    """现行 readiness（未知/信息项）符合投影合同，但结论必须写明隔离未验证。"""
    assessment = probe.assess(_readiness(isolation=CURRENT_UNKNOWN))
    assert assessment.ok, assessment.message
    assert assessment.isolation_verified is False
    assert "隔离未验证" in assessment.message
    assert "节点准入" in assessment.message


def test_probe_rejects_affirmative_self_reported_state():
    """自报 ok/isolated/verified 不是合同值：改枚举不能规避「未观测」。"""
    payload = _readiness(isolation={"state": "ok", "detail": "worker.service disabled"})
    assessment = probe.assess(payload)
    assert not assessment.ok
    assert "worker_isolation_registered" in {c.name for c in assessment.checks if not c.ok}


@pytest.mark.parametrize("state", ["isolated", "verified", "OK", "weird"])
def test_probe_rejects_states_outside_the_registered_set(state):
    payload = _readiness(isolation={"state": state})
    assessment = probe.assess(payload)
    assert not assessment.ok
    assert "worker_isolation_registered" in {c.name for c in assessment.checks if not c.ok}


@pytest.mark.parametrize(
    "payload,failed_check",
    [
        (_readiness(isolation={"state": "unknown", "detail": "x"}), "worker_isolation_projection_keys"),
        (_readiness(isolation=None), "worker_isolation_present"),
        (_readiness(isolation={"detail": "no state"}), "worker_isolation_present"),
        (_readiness(ready=False, isolation=CURRENT_UNKNOWN), "ready"),
        (_readiness(node_status="stale", isolation=CURRENT_UNKNOWN), "node_role_active"),
    ],
)
def test_probe_rejects_incomplete_or_contradictory_evidence(payload, failed_check):
    assessment = probe.assess(payload)
    assert not assessment.ok
    assert failed_check in {c.name for c in assessment.checks if not c.ok}


def test_probe_unwraps_503_data_envelope():
    payload = {"data": _readiness(ready=False, isolation=CURRENT_UNKNOWN)}
    assessment = probe.assess(payload)
    assert not assessment.ok
    assert any(c.name == "ready" and not c.ok for c in assessment.checks)


def test_probe_cli_from_file_unknown_is_contract_pass_with_unverified_note(tmp_path):
    path = tmp_path / "readiness.json"
    path.write_text(json.dumps(_readiness(isolation=CURRENT_UNKNOWN)), encoding="utf-8")
    out = io.StringIO()
    code = probe.main(["--from-file", str(path)], out=out)
    assert code == probe.EXIT_OK
    text = out.getvalue()
    assert "隔离未验证" in text and "NOT VERIFIED" in text


def test_probe_cli_from_file_self_report_returns_fail(tmp_path):
    path = tmp_path / "readiness.json"
    path.write_text(
        json.dumps(_readiness(isolation={"state": "ok", "detail": "worker process absent"})),
        encoding="utf-8",
    )
    assert probe.main(["--from-file", str(path)], out=io.StringIO()) == probe.EXIT_FAIL


def test_probe_print_criteria_documents_unknown_rule():
    out = io.StringIO()
    assert probe.main(["--print-criteria"], out=out) == probe.EXIT_OK
    text = out.getvalue()
    assert "unknown" in text and "roles.active" in text


def test_probe_requires_token_without_file(monkeypatch):
    monkeypatch.delenv("DFC_TOKEN", raising=False)
    err = io.StringIO()
    assert probe.main([], err=err) == probe.EXIT_USAGE
    assert "DFC_TOKEN" in err.getvalue()


# --------------------------------------------------------------------------- #
# 静态自检
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    "filename",
    ["fault_inject.py", "node_offline_timing.py", "node_isolation_probe.py"],
)
def test_scripts_parse_and_have_main(filename):
    source = (SCRIPTS / filename).read_text(encoding="utf-8")
    tree = ast.parse(source)
    functions = {node.name for node in tree.body if isinstance(node, ast.FunctionDef)}
    assert "main" in functions
    assert "TODO" not in source and "pass  # 占位" not in source


# --------------------------------------------------------------------------- #
# 真机证据守门：模板字段与关键观测数字
# --------------------------------------------------------------------------- #
_FILLED_EVIDENCE = {
    "task36-process-fault-injection.txt": (
        "126s",
        "8 类 UNRUN",
        "ttl_s=84",
        "dfc_role_lease",
    ),
    "task37-node-offline.txt": (
        "185s",
        "heartbeat_recovered",
        "node_health.state",
        "alert5218b6a54a4f",
    ),
    "task38-node-isolation-admission.txt": (
        "六表",
        "roles.node.state",
        "worker_isolation",
        "state='unknown'",
    ),
}


@pytest.mark.parametrize("filename,tokens", sorted(_FILLED_EVIDENCE.items()))
def test_filled_evidence_records_carry_the_reported_observations(filename, tokens):
    """真机证据必须逐项可核：模板字段齐全，且保留关键观测数字与原文锚点。

    这些文件是人工按真机结果填写的，测试只做「不许退化成空模板」的守门：
    字段没了、口径数字被改掉、或关键锚点被删，都必须失败。
    """
    path = EVIDENCE / filename
    assert path.exists(), f"{filename} 必须入库（真机证据随代码一起评审）"
    text = path.read_text(encoding="utf-8")
    for field in EVIDENCE_FIELDS:
        assert field in text, f"{filename} 缺模板字段 {field}"
    assert len(text) > 2000, f"{filename} 不应是空骨架"
    for token in tokens:
        assert token in text, f"{filename} 缺关键观测 {token!r}"
