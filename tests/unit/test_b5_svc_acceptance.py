"""#16 / #12：「装好」判定的红用例（交接表 §5.3-16、§5.3-12）。

合同（不重新讨论规则，只按表原文判）：

1. ``EXIT_OK`` 只说明「本工具动作成功」（文件落位 + 归属记录 + 意图落账），**不代替**
   组件注册 / 启用 / 运行 / ready 的整体验收，所以输出里必须逐项给出还缺什么；
2. 部分成功要可区分：``装好判定：partial missing=...`` 与 ``complete`` 是两条不同的
   可 grep 行，不能靠人读「已安装到 …」猜；
3. 本工具看不到的控制面事实（首份被接收的报告/心跳、ready）只能是 ``None``＝unknown，
   **不得**因为「没报错」就判 PASS；
4. 意图记录失败（``py/dfc_budget.py`` 坏了 / 写盘失败）不得被吞成「跟成功一样」：
   要显式说明注册与启用意图没落账，且不判装好；
5. ``status --json`` 的键集与既有合同测试一致（新增判据只进人读视图，不改 JSON）。

这些用例全部在 ``tmp_path`` 假安装根里跑，不碰系统目录、不注册系统服务。
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

from dfc.cli import servicectl
from test_servicectl import (  # noqa: I001 - 复用既有夹具，不复制一份假制品树
    REPO_ROOT,
    _config,
    _hold_lock,
    _write_ownership,
    forbid_platform_commands,  # noqa: F401 - 复用既有夹具（pytest 按模块命名空间收集）
    posix_which,  # noqa: F401 - 同上
)


BUDGET_SOURCE = REPO_ROOT / "deploy" / "node-source" / "linux-amd64" / "dfc_budget.py"


def _install_budget_module(cfg, *, source: Path | None = None) -> None:
    """把随包下发的 dfc_budget.py 拷进安装根，让意图可以落账。"""
    target = cfg.root / "py" / servicectl.BUDGET_SOURCE
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source or BUDGET_SOURCE, target)


def _install(cfg, capsys) -> tuple[int, str]:
    code = servicectl.cmd_install(cfg)
    return code, capsys.readouterr().out


def _verdict_lines(out: str) -> list[str]:
    return [line.strip() for line in out.splitlines() if "装好判定" in line]


def test_tool_success_is_not_a_passing_acceptance(tmp_path, capsys, forbid_platform_commands):
    """退出码 0 只是工具动作成功：输出必须逐项列出还没满足的判定项。"""
    cfg = _config(tmp_path)
    _install_budget_module(cfg)

    code, out = _install(cfg, capsys)

    assert code == servicectl.EXIT_OK
    verdict = [line for line in _verdict_lines(out) if line.startswith("装好判定")]
    assert verdict == [
        "装好判定：partial missing=enabled,first_report,ready,registered,running"
    ], verdict
    assert "不等于装好" in out, "输出必须说明 0 不代替整体验收"
    assert "装好判定：complete" not in out


def test_acceptance_rows_are_per_component(tmp_path, capsys, forbid_platform_commands):
    """逐组件给出缺项：三个组件都要有自己的一行。"""
    cfg = _config(tmp_path)
    _install_budget_module(cfg)
    _, out = _install(cfg, capsys)

    rows = {
        line.split("：")[0].strip(): line.strip()
        for line in out.splitlines()
        if line.startswith("  ") and line.strip().split("：")[0] in servicectl.COMPONENTS
    }
    assert set(rows) == set(servicectl.COMPONENTS), rows
    for name in servicectl.COMPONENTS:
        assert "installed" not in rows[name], rows[name]


def test_running_evidence_only_satisfies_the_running_step(tmp_path, capsys, forbid_platform_commands):
    """运行锁被占只让 running 变真，不会顺带把报告/心跳与 ready 判通过。"""
    cfg = _config(tmp_path)
    _install_budget_module(cfg)
    _install(cfg, capsys)

    lock = _hold_lock(cfg.root, "nats")
    try:
        verdict = servicectl.component_acceptance(cfg.root, "nats", cfg.os_name)
    finally:
        lock.release()

    assert verdict["steps"]["running"] is True
    assert verdict["steps"]["first_report"] is None
    assert verdict["steps"]["ready"] is None
    assert "first_report" in verdict["missing"] and "ready" in verdict["missing"]
    assert verdict["complete"] is False


def test_control_plane_facts_stay_unknown_without_a_report(tmp_path):
    """没有控制面证据时，首份报告/心跳与 ready 只能是 unknown（None），不是 False 也不是 True。"""
    cfg = _config(tmp_path)
    _write_ownership(cfg.root)
    _install_budget_module(cfg)

    verdict = servicectl.component_acceptance(cfg.root, "worker", cfg.os_name)

    assert verdict["steps"]["first_report"] is None
    assert verdict["steps"]["ready"] is None
    assert set(verdict["missing"]) >= {"first_report", "ready"}


def test_broken_intent_module_is_reported_not_swallowed(tmp_path, capsys, forbid_platform_commands):
    """意图记录失败（随包预算模块坏了）要显式说明未落账，而不是静默当成功。

    §5.3-12/§5.3-21：install 现在自己把 ``dfc_budget.py`` 落进 ``<root>/py/``，所以要坏就坏在
    源包里——install 原样落位，意图照样落不了账，输出必须说出来。
    """
    cfg = _config(tmp_path)
    (cfg.artifact_dir.parent / servicectl.BUDGET_SOURCE).write_text(
        "raise RuntimeError('模拟：随包预算模块导入即失败')\n", encoding="utf-8"
    )

    code, out = _install(cfg, capsys)

    assert code == servicectl.EXIT_OK
    assert "意图未落账" in out
    assert "装好判定：partial" in out
    assert "registered" in out and "enabled" in out
    assert "装好判定：complete" not in out


def test_intent_recorded_moves_registered_off_the_missing_list(tmp_path, capsys, forbid_platform_commands):
    """意图真的落账后，install 写的 registered=false 仍然算缺——装好要 OS 侧注册。"""
    cfg = _config(tmp_path)
    _install_budget_module(cfg)
    _install(cfg, capsys)

    module_before = servicectl._load_budget_module(cfg.root)
    recorded = json.loads(module_before.state_path(cfg.root).read_text(encoding="utf-8"))
    assert recorded["components"]["nats"]["registered"] is False
    assert recorded["components"]["nats"]["enabled"] is False

    verdict = servicectl.component_acceptance(cfg.root, "nats", cfg.os_name)
    assert verdict["intent_recorded"] is True
    assert "registered" in verdict["missing"] and "enabled" in verdict["missing"]

    # 只有 OS 侧真的注册并启用之后，这两项才离开 missing
    module = servicectl._load_budget_module(cfg.root)
    module.set_intent(
        cfg.root, "nats", installed=True, registered=True, enabled=True,
        intent_revision="os-register/1",
    )
    after = servicectl.component_acceptance(cfg.root, "nats", cfg.os_name)
    assert "registered" not in after["missing"] and "enabled" not in after["missing"]


def test_status_payload_keys_are_unchanged(tmp_path, capsys, forbid_platform_commands):
    """判据只进人读视图：``status --json`` 的键集不能变（既有合同测试钉死）。"""
    cfg = _config(tmp_path)
    _install_budget_module(cfg)
    _install(cfg, capsys)

    payload = servicectl.build_status(cfg)
    assert set(payload) == {
        "tool",
        "version",
        "os",
        "root",
        "installed",
        "instance_id",
        "deployment",
        "components",
        "supervisor",
        "data_preserved",
        "intents",
    }


def test_status_human_view_shows_acceptance_and_the_recorded_intent(tmp_path, capsys, forbid_platform_commands):
    """人读视图要同时给出装好判定与真实意图（旧实现读错键，意图永远显示为未知）。"""
    cfg = _config(tmp_path)
    _install_budget_module(cfg)
    _install(cfg, capsys)

    text = servicectl.render_status_text(servicectl.build_status(cfg))

    assert "装好判定：partial missing=" in text
    assert "nats：缺 " in text
    assert "意图：未注册（只写了服务定义文件，OS 侧未注册、未启用）" in text
    assert "意图：未知" not in text


def test_not_installed_status_keeps_a_partial_verdict(tmp_path):
    """未安装也输出 partial 行：缺 installed 起算，不因为「没装」就省略判据。"""
    cfg = _config(tmp_path, with_artifacts=False)
    payload = servicectl.build_status(cfg)

    assert payload["installed"] is False
    text = servicectl.render_status_text(payload)
    assert "装好判定：partial missing=installed,registered,enabled,running,first_report,ready" in text


def test_start_verdict_line_is_scoped_to_the_component(tmp_path, capsys, forbid_platform_commands):
    """``start`` 的成功汇总只针对被启动的组件，不能顺手替另外两个背书。"""
    cfg = _config(tmp_path)
    _install_budget_module(cfg)
    _install(cfg, capsys)

    verdict = servicectl.install_acceptance(cfg)
    lines = servicectl.format_acceptance(verdict, names=("worker",))

    assert lines[0].startswith("装好判定：partial missing=")
    rows = [line.strip() for line in lines if line.strip().startswith("worker：")]
    assert rows == [
        "worker：缺 " + (",".join(verdict["components"]["worker"]["missing"]) or "-")
    ]
    assert not any("nats：" in line for line in lines)


def test_acceptance_steps_match_the_handover_table():
    """判定项必须与交接表 §5.3-12 的六项一一对应（改名/删项都会让这条变红）。"""
    assert servicectl.ACCEPTANCE_STEPS == (
        "installed",
        "registered",
        "enabled",
        "running",
        "first_report",
        "ready",
    )
