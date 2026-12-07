"""SYS04 回归：演练等待中被取消/BaseException 时仍要跑 cleanup 并落终态。

审查原文（`docs/impl/full-repository-audit-2026-12-06.md:369`）：

    `dfc/services/system/drill.py:392,416-417` 清理依附循环末步及 except Exception；
    等待中取消的 CancelledError/BaseException 可绕过 cleanup/result。普通 RuntimeError
    有捕获，不扩大为所有异常均不清理；未做真实恢复取消。

口径：

1. cleanup 不能「依附」在循环末步——等待中被取消时循环永远走不到那一步，隔离库会
   残留；取消/中断路径必须显式补跑一次 cleanup。
2. 报告要落终态（`ok=False`、`interrupted=True`、`aborted_at`、各步行、`finished_at`），
   否则取消就像什么都没发生。
3. `CancelledError`/`BaseException` **不被吞**：补完 cleanup 后原样上抛，让
   asyncio 的取消语义继续生效。
4. 普通 `Exception` 的语义不变：只中止后续步骤、不向上抛（既有用例
   `tests/unit/test_drill_plan.py` 已钉住）。
"""
from __future__ import annotations

from rt_ports import PORTS

import asyncio
import json
from pathlib import Path

import pytest

from dfc.services.system import drill as drill_service


class _Boom(BaseException):
    """模拟 `KeyboardInterrupt` 一类的 BaseException。"""


def _plan(**kwargs: object):
    base = {
        "source_db": "dfc",
        "artifact": "/tmp/dfc.dump",
        "drill_db": "dfc_drill_20260101000000",
        "staging": "/tmp/staging",
        "operator": "tester",
        "endpoint": "127.0.0.1:5432",
    }
    base.update(kwargs)
    return drill_service.build_plan(**base)


def _handlers(calls: list[str], *, cancel_at: str | None = None, boom_at: str | None = None,
              fail_cleanup: bool = False):
    def make(name: str):
        def handler(step, plan):  # noqa: ANN001 - 假步骤
            calls.append(name)
            if name == cancel_at:
                raise asyncio.CancelledError()
            if name == boom_at:
                raise _Boom("ctrl-c")
            if fail_cleanup and name == drill_service.CLEANUP_STEP:
                raise RuntimeError("DROP DATABASE 失败")
            return {"step": name}

        return handler

    return {name: make(name) for name in drill_service.STEP_ORDER}


def _evidence(tmp_path: Path) -> dict:
    files = sorted(tmp_path.glob("drill-*.json"))
    assert files, "取消路径也必须落证据文件"
    return json.loads(files[-1].read_text(encoding="utf-8"))


def test_cancelled_during_wait_still_runs_cleanup(tmp_path: Path) -> None:
    """红：修前 `except Exception` 抓不住 CancelledError，cleanup 一步都不会跑。"""
    calls: list[str] = []
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(
            drill_service.execute(
                _plan(),
                drill_service.FunctionRunner(_handlers(calls, cancel_at="restore")),
                authorized=True,
                evidence_dir=tmp_path,
            )
        )
    assert "restore" in calls
    assert drill_service.CLEANUP_STEP in calls, "取消后必须补跑 cleanup，否则隔离库残留"
    assert calls.index(drill_service.CLEANUP_STEP) > calls.index("restore")
    # 取消之后不再跑别的步骤
    assert "migrate" not in calls and "smoke" not in calls


def test_cancelled_report_lands_terminal_state(tmp_path: Path) -> None:
    """取消也要落终态：证据文件里 ok=False / interrupted=True / 各步行齐全。"""
    calls: list[str] = []
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(
            drill_service.execute(
                _plan(),
                drill_service.FunctionRunner(_handlers(calls, cancel_at="restore")),
                authorized=True,
                evidence_dir=tmp_path,
            )
        )
    report = _evidence(tmp_path)
    assert report["executed"] is True
    assert report["ok"] is False
    assert report["interrupted"] is True
    assert report["aborted_at"] == "restore"
    assert report["finished_at"] is not None
    assert "中断" in report["conclusion"] or "取消" in report["conclusion"]
    steps = {row["step"]: row for row in report["steps"]}
    assert steps["restore"]["status"] == "failed"
    assert "取消" in str(steps["restore"]["error"])
    assert steps[drill_service.CLEANUP_STEP]["status"] == "ok"


def test_base_exception_from_step_still_runs_cleanup(tmp_path: Path) -> None:
    calls: list[str] = []
    with pytest.raises(_Boom):
        asyncio.run(
            drill_service.execute(
                _plan(),
                drill_service.FunctionRunner(_handlers(calls, boom_at="restore")),
                authorized=True,
                evidence_dir=tmp_path,
                write_evidence=False,
            )
        )
    assert drill_service.CLEANUP_STEP in calls


def test_cancelled_cleanup_does_not_mask_the_original_cancel(tmp_path: Path) -> None:
    """cleanup 自己被打断/失败时也要留行，但上抛的仍是原始取消。"""
    calls: list[str] = []

    def handler(step, plan):  # noqa: ANN001 - 假步骤
        calls.append(step.name)
        if step.name == "restore":
            raise asyncio.CancelledError()
        if step.name == drill_service.CLEANUP_STEP:
            raise RuntimeError("DROP DATABASE 失败")
        return {"step": step.name}

    handlers = {name: handler for name in drill_service.STEP_ORDER}
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(
            drill_service.execute(
                _plan(),
                drill_service.FunctionRunner(handlers),
                authorized=True,
                evidence_dir=tmp_path,
            )
        )
    report = _evidence(tmp_path)
    steps = {row["step"]: row for row in report["steps"]}
    assert steps[drill_service.CLEANUP_STEP]["status"] == "failed"
    assert "清理未完成" in report["conclusion"] or "DROP DATABASE 失败" in report["conclusion"]


def test_ordinary_failure_keeps_its_semantics(tmp_path: Path) -> None:
    """普通异常不向上抛、只中止后续步骤：既有口径不能被 SYS04 改动放大。"""
    calls: list[str] = []

    def handler(step, plan):  # noqa: ANN001
        calls.append(step.name)
        if step.name == "restore":
            raise RuntimeError("pg_restore 退出码 1")
        return {"step": step.name}

    handlers = {name: handler for name in drill_service.STEP_ORDER}
    report = asyncio.run(
        drill_service.execute(
            _plan(), drill_service.FunctionRunner(handlers),
            authorized=True, evidence_dir=tmp_path,
        )
    )
    assert report["ok"] is False
    assert report.get("interrupted") is not True
    assert report["aborted_at"] == "restore"
    assert drill_service.CLEANUP_STEP in calls
    assert "migrate" not in calls
