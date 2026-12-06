"""schema 版本不一致时的 CLI 行为：拒绝启动、退出码 2、错误可读。

设计依据：接口契约 :1610「每次启动检查 DFC schema……不一致默认/生产拒绝启动」——
设计只规定**拒绝启动**，没有规定退出码数字；退出码口径是 CLI 骨架自己的约定
（`dfc/cli/common.py:42 EXIT_CONFIG = 2`，`dfc/cli/preflight.py:93` 的
`StartupGateError` 实现成 `config.ConfigError` 子类，正是 `launch()` 里
「只打一行可读错误并返回 2，绝不抛 traceback」那条分支的入口）。

因此这里钉三件事：门禁错误是 `ConfigError`（退出码 2 的因果链）、消息可读（点明是
schema 摘要不一致、给出两侧摘要前缀、指向补救命令）、`launch()` 真的把它收敛成 2
且 stderr 只有一行人话。
"""

from __future__ import annotations

import argparse
import logging

import pytest

from dfc import config
from dfc.cli import common as cli_common
from dfc.cli import preflight as startup_gate
from dfc.store import schema as db_schema

DB_SUM = "a1b2c3d4e5f6a7b8c9d0"
CODE_SUM = "0123456789abcdef0123"


# --------------------------------------------------------------------------- #
# 1. 门禁本身：不一致 → 启动门禁错误，消息可读
# --------------------------------------------------------------------------- #
def test_manifest_checksum_mismatch_is_readable_and_blocks_startup() -> None:
    """接口契约 :1610：库内摘要与代码 manifest 不一致 → 拒绝启动（不自动重建）。"""

    with pytest.raises(startup_gate.StartupGateError) as exc:
        startup_gate.check_manifest_checksum(DB_SUM, expected=CODE_SUM)

    message = str(exc.value)
    assert "schema 摘要" in message
    assert "不一致" in message
    assert "拒绝启动" in message
    # 两侧摘要各给前 12 位，运维据此直接比对，不用再去翻日志。
    assert f"db={DB_SUM[:12]}" in message
    assert f"code={CODE_SUM[:12]}" in message
    # 一条人能读懂的说明：无栈、无多行、不出现机器错误码。
    assert "\n" not in message
    assert "Traceback" not in message
    assert "common." not in message


def test_manifest_checksum_missing_points_at_migrate_only() -> None:
    """接口契约 :1610：库内没有 manifest = 尚未初始化，拒绝启动并给出迁移命令。"""

    with pytest.raises(startup_gate.StartupGateError) as exc:
        startup_gate.check_manifest_checksum(None, expected=CODE_SUM)

    message = str(exc.value)
    assert "尚未初始化" in message
    assert "dfc-api --migrate-only" in message
    assert "\n" not in message


def test_manifest_checksum_match_returns_the_expected_sum() -> None:
    """正面对照：相等即通过（返回本次比对用的期望摘要）。"""

    assert startup_gate.check_manifest_checksum(CODE_SUM, expected=CODE_SUM) == CODE_SUM


def test_schema_verify_error_is_wrapped_into_startup_gate_error() -> None:
    """数据访问层的 schema 错误也必须变成「拒绝启动」门禁错误，而不是裸异常。"""

    def _verify(_dsn: str) -> None:
        raise db_schema.SchemaError("缺少表 dfc_node_process")

    with pytest.raises(startup_gate.StartupGateError) as exc:
        startup_gate.check_schema("postgresql://ignored/dfc_test", verify=_verify)

    message = str(exc.value)
    assert "schema 校验失败" in message
    assert "拒绝启动" in message
    assert "dfc_node_process" in message
    assert "\n" not in message


def test_schema_verify_crash_is_reported_with_its_type() -> None:
    """非 schema 的意外异常同样收敛成门禁错误，并带上异常类型便于定位。"""

    def _verify(_dsn: str) -> None:
        raise TimeoutError("connect timeout")

    with pytest.raises(startup_gate.StartupGateError) as exc:
        startup_gate.check_schema("postgresql://ignored/dfc_test", verify=_verify)

    message = str(exc.value)
    assert "TimeoutError" in message
    assert "拒绝启动" in message


# --------------------------------------------------------------------------- #
# 2. 退出码 2 的因果链
# --------------------------------------------------------------------------- #
def test_startup_gate_error_is_a_config_error_and_exit_code_is_two() -> None:
    """`launch()` 只对 `config.ConfigError` 打一行错误并返回 `EXIT_CONFIG`。"""

    assert issubclass(startup_gate.StartupGateError, config.ConfigError)
    assert cli_common.EXIT_CONFIG == 2
    assert isinstance(startup_gate.StartupGateError("x"), config.ConfigError)


def test_launch_returns_exit_config_on_schema_mismatch(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """端到端（进程内）：门禁发现 schema 不一致 → 退出码 2 + 一行可读错误 + 不跑业务。"""

    monkeypatch.setenv("DFC_ENV", "dev")
    monkeypatch.setattr(cli_common, "setup_logging", lambda *a, **k: None)
    monkeypatch.setattr(cli_common, "configure_event_loop", lambda: None)
    monkeypatch.setattr(cli_common, "install_signal_handlers", lambda shutdown: None)
    monkeypatch.setattr(cli_common, "resolve_dsn", lambda args: "postgresql://test/dfc_test")

    async def _never(_args: argparse.Namespace, _dsn: str, _shutdown: object) -> None:
        raise AssertionError("schema 不一致时不应进入 service_main")

    rc = cli_common.launch(
        service="dfc-api",
        build_parser=lambda: argparse.ArgumentParser(prog="dfc-api"),
        service_main=_never,
        argv=[],
        preflight=lambda _args: startup_gate.check_manifest_checksum(
            DB_SUM, expected=CODE_SUM
        ),
    )

    err = capsys.readouterr().err
    assert rc == cli_common.EXIT_CONFIG == 2
    assert "配置错误" in err
    assert "schema 摘要" in err
    assert "不一致" in err
    assert "Traceback" not in err
    assert len([line for line in err.splitlines() if line.strip()]) == 1


def test_launch_passes_through_when_schema_matches(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """正面对照：摘要一致 → 门禁放行，业务入口被调用且返回 0。"""

    monkeypatch.setenv("DFC_ENV", "dev")
    monkeypatch.setattr(cli_common, "setup_logging", lambda *a, **k: None)
    monkeypatch.setattr(cli_common, "configure_event_loop", lambda: None)
    monkeypatch.setattr(cli_common, "install_signal_handlers", lambda shutdown: None)
    monkeypatch.setattr(cli_common, "resolve_dsn", lambda args: "postgresql://test/dfc_test")

    seen: list[str] = []

    async def _main(_args: argparse.Namespace, dsn: str, _shutdown: object) -> None:
        seen.append(dsn)

    rc = cli_common.launch(
        service="dfc-api",
        build_parser=lambda: argparse.ArgumentParser(prog="dfc-api"),
        service_main=_main,
        argv=[],
        preflight=lambda _args: startup_gate.check_manifest_checksum(
            CODE_SUM, expected=CODE_SUM
        ),
    )

    assert rc == cli_common.EXIT_OK == 0
    assert seen == ["postgresql://test/dfc_test"]
    assert "配置错误" not in capsys.readouterr().err
    assert logging.getLogger("dfc.cli") is not None
