"""B5 审计 D04：节点故障预算状态文件损坏后不得把「未知」当成「可以启动」。

审计原文（docs/impl/full-repository-audit-2026-12-06.md §15 D04）：`dfc_budget.py` 在
`load()` 判定状态文件损坏时把它隔离并回落到空状态；空状态的 `exhausted`/`attempts` 全为零，
`intent_enabled()` 又对没有意图记录的组件回落为「启用」，于是 `begin()`/`check()` 会把「状态
不可信」直接判成 `start`（退出码 0），自动启动门禁被重置。同模块的 `recover_gate()` 对
`corrupted` 是拒绝的（`reconcile_first` / `state_corrupted`），口径不一致。

这里只钉可观察行为：损坏状态下 check/begin 都返回 `corrupted` 决策并以独立退出码结束，
不落新状态、不建立恢复代次；两份（amd64 / arm64）实现必须一致。
"""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
AMD64 = REPO_ROOT / "deploy" / "node-source" / "linux-amd64" / "dfc_budget.py"
ARM64 = REPO_ROOT / "deploy" / "node-source" / "linux-arm64" / "dfc_budget.py"


def _load_module(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture()
def budget():
    return _load_module(AMD64, "b5_budget_amd64")


def _corrupt(root: Path, budget) -> Path:
    state_dir = root / budget.STATE_DIR
    state_dir.mkdir(parents=True, exist_ok=True)
    state_file = state_dir / budget.STATE_FILE
    state_file.write_text('{"version": 1, "components": {"nats": ', encoding="utf-8")
    return state_file


def test_check_refuses_a_corrupted_state(budget, tmp_path):
    root = tmp_path / "node"
    _corrupt(root, budget)

    result = budget.check(root, "nats")

    assert result["decision"] == "corrupted", "损坏状态被判成可以启动：自动门禁被重置"
    assert result["corrupted"] is True


def test_begin_does_not_register_an_attempt_on_a_corrupted_state(budget, tmp_path):
    root = tmp_path / "node"
    _corrupt(root, budget)

    result = budget.begin(root, "nats", source="crash_restart")

    assert result["decision"] == "corrupted", "损坏状态仍给出 start：先记账再启动的前提失效"
    state_file = root / budget.STATE_DIR / budget.STATE_FILE
    assert state_file.exists() is False, "损坏状态下仍然写了新状态文件（等于用空状态覆盖证据）"


def test_clear_refuses_to_mint_a_recovery_generation_on_a_corrupted_state(budget, tmp_path):
    root = tmp_path / "node"
    _corrupt(root, budget)

    with pytest.raises(budget.BudgetError) as excinfo:
        budget.clear(root, "nats", source="manual_operation")

    assert "状态文件不可信" in str(excinfo.value)


def test_cli_exit_code_separates_corrupted_from_startable(budget, tmp_path):
    root = tmp_path / "node"
    _corrupt(root, budget)
    assert budget._main(["--root", str(root), "check", "nats"]) == 6
    _corrupt(root, budget)
    assert budget._main(
        ["--root", str(root), "begin", "nats", "--source", "crash_restart"]
    ) == 6


def test_the_corrupted_state_file_is_quarantined(budget, tmp_path):
    root = tmp_path / "node"
    state_file = _corrupt(root, budget)

    budget.check(root, "nats")

    quarantined = [p.name for p in state_file.parent.iterdir()]
    assert any(budget.CORRUPT_SUFFIX in name for name in quarantined), quarantined


def test_servicectl_start_refuses_on_a_corrupted_state(tmp_path, monkeypatch):
    """同一漏洞的第二个消费者：`dfc-servicectl start` 不带原操作时只挡 disabled/exhausted。"""
    from dfc.cli import servicectl

    monkeypatch.delenv("DFC_OPERATION_ID", raising=False)
    monkeypatch.delenv("DFC_ACTOR_ID", raising=False)
    root = tmp_path / "node"
    (root / "py").mkdir(parents=True)
    (root / "py" / "dfc_budget.py").write_bytes(AMD64.read_bytes())
    _corrupt(root, _load_module(AMD64, "b5_budget_amd64_for_servicectl"))

    cfg = servicectl.Config(root=root, os_name="linux", arch="amd64")
    with pytest.raises(servicectl.Failure) as excinfo:
        servicectl.cmd_start(cfg, "nats")

    assert excinfo.value.code == servicectl.EXIT_FAILED
    assert "状态文件不可信" in str(excinfo.value)


def test_amd64_and_arm64_budget_scripts_are_identical():
    assert ARM64.is_file(), ARM64
    assert AMD64.read_bytes() == ARM64.read_bytes(), (
        "两份节点预算实现不一致：合同时只声明一份实现，修一处等于漏一处"
    )
