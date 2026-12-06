"""试算沙箱的隔离声明必须是**落实过的**，不是探针自报的（审计 B14，P1 条件 A）。

审计条目原文：`dfc/services/operator/sandbox.py:13-27,290-293,681-744` 明示 Windows
缺禁网/低身份保障，子进程却照样回执 `isolated: True`，探针只要「Job Object 建得起来 +
协议读得回来」就判 `available`，`dfc/services/operator/operator.py:2303-2306` 据此放行
试算。资源限额不等于强隔离。

修好后的口径（契约 §9.3.1「无法落实隔离时禁用此入口」）：

- `isolation_level()` 如实分级：`enforced`（契约要求的保护项全部由内核强制，POSIX +
  专用 uid/gid）/ `partial`（只有尽力而为的屏蔽 + 资源限额，Windows）/ `unavailable`。
- `sandbox.sandbox_available()` 是**入口闸门**：只有 `enforced`（或部署方显式声明
  `DFC_OP_SANDBOX_ALLOW_PARTIAL=1`）才放行试算/发布。Windows 默认拒绝，不再拿
  Job Object 探针冒充强隔离。
- `sandbox.engine_runnable()` 是**引擎可用性**：`partial` 下引擎仍能跑，但结果里的
  `degraded` 会把落实不了的项带出来（`platform_limitations()`），不允许静默降级。
- Windows 子进程回执必须说明自己是 `partial`，并附上「探针真的验过哪些屏蔽」的结果，
  而不是无条件写 `isolated: true`。

本机是 Windows：`nt` 上的用例直接跑真实子进程验证回执；POSIX 侧只断言分级口径。
"""

from __future__ import annotations

import json
import os
import subprocess
import sys

import pytest

from dfc.services.operator import sandbox

PARTIAL_ENV = "DFC_OP_SANDBOX_ALLOW_PARTIAL"
WINDOWS_ONLY = pytest.mark.skipif(os.name != "nt", reason="只有 Windows 走 Job Object 那条路")


@pytest.fixture(autouse=True)
def _fresh_availability(monkeypatch: pytest.MonkeyPatch):
    """每个用例都从干净的可用性缓存开始，跑完把环境与缓存一起还原。"""
    monkeypatch.delenv(PARTIAL_ENV, raising=False)
    sandbox.reset_availability_cache()
    try:
        yield
    finally:
        sandbox.reset_availability_cache()


def test_isolation_level_reports_declared_controls() -> None:
    """隔离分级必须能问出来，且与 `platform_limitations()` 的声明一致。"""
    level = sandbox.isolation_level()
    limitations = sandbox.platform_limitations()

    assert level in {"enforced", "partial", "unavailable"}
    if os.name == "posix":
        # POSIX 上「声明没有落实不了的项」与「分级为 enforced」必须同时成立
        assert (level == "enforced") == (limitations == ()), (level, limitations)
    else:
        assert level == "partial", level
        assert limitations, "Windows 必须声明降级项，不能报成 enforced"


@WINDOWS_ONLY
def test_contract_gate_refuses_partial_isolation_by_default() -> None:
    """Windows 默认必须拒绝试算入口：资源限额 + 尽力而为的屏蔽不是契约要求的那套隔离。"""
    assert sandbox.sandbox_available() is False

    detail = sandbox.unavailable_detail()
    assert detail, "拒绝时必须给客户可见说明"
    assert "禁网" in detail or "network namespace" in detail, detail
    assert "降权" in detail or "低权限" in detail, detail
    assert PARTIAL_ENV in detail, "说明里要写清显式放行的开关名，运维才知道怎么改"


@WINDOWS_ONLY
def test_explicit_opt_in_allows_partial_isolation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """部署方显式放行时才放试算：这是可审计的部署决定，不是静默降级。"""
    monkeypatch.setenv(PARTIAL_ENV, "1")
    sandbox.reset_availability_cache()

    assert sandbox.isolation_level() == "partial"
    assert sandbox.sandbox_available() is True


@WINDOWS_ONLY
def test_engine_stays_runnable_when_gate_refuses() -> None:
    """闸门拒绝不等于引擎坏掉：引擎可用性单独表达，试算结果靠 `degraded` 交代降级。"""
    assert sandbox.engine_runnable() is True
    assert sandbox.sandbox_available() is False


def test_unavailable_engine_is_not_runnable(monkeypatch: pytest.MonkeyPatch) -> None:
    """连降级都做不到（自检没过）时，引擎与入口闸门必须是同一个「不可用」。"""
    monkeypatch.setattr(sandbox, "_AVAILABILITY", ("unavailable", "isolation_identity"))
    assert sandbox.isolation_level() == "unavailable"
    assert sandbox.engine_runnable() is False
    assert sandbox.sandbox_available() is False
    assert sandbox.unavailable_detail() != ""


@WINDOWS_ONLY
def test_windows_receipt_declares_partial_and_verified_blocks() -> None:
    """子进程回执自己就必须说清「我是 partial」，并报告真的被挡住的那两个入口。

    审计指的就是这里：`:290-293` 无条件 `_report(True, "")`，父进程读到的
    「隔离成功」于是毫无信息量；探针也没验证过屏蔽是否生效。
    """
    done = subprocess.run(  # noqa: S603 - 参数固定，只跑本模块的脚本
        [sys.executable, "-I", "-S", "-c", sandbox._WIN_RUNNER],
        input=json.dumps({"mode": "probe"}).encode("utf-8"),
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        timeout=30,
        check=False,
    )
    head, _, _rest = (done.stdout or b"").partition(b"\n")
    receipt = json.loads(head.decode("utf-8", "replace") or "{}")

    assert receipt.get("isolated") is True, receipt
    assert receipt.get("level") == "partial", receipt
    blocked = receipt.get("blocked")
    assert isinstance(blocked, dict), receipt
    assert blocked.get("socket") is True, receipt
    assert blocked.get("spawn") is True, receipt


# --------------------------------------------------------------------------- #
# §5.3 第 7 行：partial 诊断开关**不得**绕过生产 fail-closed
# --------------------------------------------------------------------------- #
def _force_partial(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sandbox, "_AVAILABILITY", ("partial", ""))


def test_partial_switch_cannot_bypass_production_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """生产环境里即使设了放行开关，试算/发布闸门仍然必须关着。"""
    _force_partial(monkeypatch)
    monkeypatch.setenv("DFC_ENV", "production")
    monkeypatch.setenv(PARTIAL_ENV, "1")

    assert sandbox.isolation_level() == "partial"
    assert sandbox.sandbox_available() is False
    assert sandbox.trusted_isolation() is False
    detail = sandbox.unavailable_detail()
    assert detail, "生产拒绝时必须给客户可见说明"
    assert "production" in detail or "生产" in detail, detail
    # 引擎仍可跑（诊断口子留着），但入口闸门不许开
    assert sandbox.engine_runnable() is True


def test_unset_env_counts_as_production_for_partial_switch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """未声明 `DFC_ENV` 按 production（`dfc/config.py` 闭集口径），不能默认放行。"""
    _force_partial(monkeypatch)
    monkeypatch.delenv("DFC_ENV", raising=False)
    monkeypatch.setenv(PARTIAL_ENV, "1")

    assert sandbox.sandbox_available() is False


def test_partial_switch_works_in_test_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """dev/test 才允许用开关跑 partial（测试与诊断需要），且不算「可信隔离」。"""
    _force_partial(monkeypatch)
    monkeypatch.setenv("DFC_ENV", "test")
    monkeypatch.setenv(PARTIAL_ENV, "1")

    assert sandbox.sandbox_available() is True
    assert sandbox.trusted_isolation() is False
    assert sandbox.unavailable_detail() == ""


def test_enforced_isolation_passes_gate_in_production(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """完整隔离（enforced）在生产里不需要任何开关就是通的。"""
    monkeypatch.setattr(sandbox, "_AVAILABILITY", ("enforced", ""))
    monkeypatch.setenv("DFC_ENV", "production")
    monkeypatch.delenv(PARTIAL_ENV, raising=False)

    assert sandbox.trusted_isolation() is True
    assert sandbox.sandbox_available() is True
    assert sandbox.unavailable_detail() == ""
