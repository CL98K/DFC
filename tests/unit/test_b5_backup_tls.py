"""备份/演练的外部工具连接必须保留 DSN 里的 TLS 设置（B5 / 审计 N01）。

审计结论：``dfc/cli/backup.py:406-417`` 的 `dsn_fields` 只取 host/port/user/dbname，
`pg_dump`（:908-922）与演练里的 `pg_restore`（:1365）都按这些字段拼连接串。于是 DSN 里的
`sslmode=verify-full` 与 `sslrootcert` 被静默丢掉，libpq 退回默认 `prefer`——先明文再尝试
TLS。线上「必须 TLS、必须校验证书」的约定在备份链上被降级成「尽量 TLS」，而且没有任何
日志或台账会显示这次降级。

本用例判的是：TLS 参数必须从 DSN 一路传到外部工具的环境变量（`PGSSLMODE` /
`PGSSLROOTCERT` …），且不能覆盖掉 DSN 自己声明的值。
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from dfc.cli import backup as cli

DSN = (
    "postgresql://dfc_backup:111111@10.20.30.40:6432/dfc_prod"
    "?sslmode=verify-full&sslrootcert=/etc/dfc/pki/root.crt&sslcert=/etc/dfc/pki/client.crt"
)

_TLS_ENV = {
    "PGSSLMODE": "verify-full",
    "PGSSLROOTCERT": "/etc/dfc/pki/root.crt",
    "PGSSLCERT": "/etc/dfc/pki/client.crt",
}


def test_dsn_fields_keeps_tls_parameters_and_still_drops_the_password() -> None:
    fields = cli.dsn_fields(DSN)
    assert fields["sslmode"] == "verify-full"
    assert fields["sslrootcert"] == "/etc/dfc/pki/root.crt"
    assert fields["sslcert"] == "/etc/dfc/pki/client.crt"
    assert "password" not in fields, "口令只走 PGPASSWORD，不许进字段表"


def test_tool_env_carries_tls_and_overrides_a_weaker_ambient_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PGSSLMODE", "prefer")  # 环境里的弱默认不许压过 DSN 的强要求
    env = cli._tool_env("111111", cli.dsn_fields(DSN))
    for name, value in _TLS_ENV.items():
        assert env[name] == value
    assert env["PGPASSWORD"] == "111111"


def test_run_backup_hands_the_tls_fields_to_the_tool_environment(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """`run_backup` 必须在连库之前就把 TLS 字段交给 `_tool_env`（用早退哨兵观测）。"""
    seen: list[dict[str, str]] = []

    def stop_after_env(password: str, fields: dict[str, str] | None = None) -> dict[str, str]:
        seen.append(dict(fields or {}))
        raise RuntimeError("stop-after-env")

    monkeypatch.setattr(cli, "_tool_env", stop_after_env)

    with pytest.raises(RuntimeError):
        asyncio.run(
            cli.run_backup(
                None,  # db 用不到：哨兵在第一次连库之前就抛
                kind="base",
                staging=tmp_path,
                pq_bin="/nonexistent-pg-bin",
                dsn=DSN,
                owner="owner-1",
                retention_days=7,
            )
        )

    assert seen, "run_backup 没有调用 _tool_env"
    assert seen[0]["sslmode"] == "verify-full"
    assert seen[0]["sslrootcert"] == "/etc/dfc/pki/root.crt"


def test_drill_restore_environment_keeps_tls(tmp_path: Path) -> None:
    runner = cli._LiveDrillRunner(
        dsn=DSN,
        fields=cli.dsn_fields(DSN),
        server_dsn=cli.swap_database(DSN, "postgres"),
        artifact=tmp_path / "x.dump",
        pq_bin=Path("/nonexistent-pg-bin"),
        drill_db="dfc_prod_drill_1",
    )
    for name, value in _TLS_ENV.items():
        assert runner.env[name] == value

    # 口令只准走 `PGPASSWORD` 这一条通道：其余键的值里不许再出现 DSN 口令。
    # `_tool_env` 按设计先复制 `os.environ` 再写 PG*，因此测试进程自带的配置变量
    # （`DFC_PGPW` / `DFC_TEST_DB` 等 `DFC_*`）会原样继承下来——它们是测试/运行配置，
    # 不是 libpq 参数，不会被 `pg_restore` 当成认证材料，故排除在扫描之外。
    password = cli.dsn_password(DSN)
    assert password, "本用例的 DSN 必须带口令，否则这条断言什么也没证明"
    assert runner.env["PGPASSWORD"] == password, "口令必须真的交给了工具"
    inherited_config = {name for name in runner.env if name.startswith("DFC_")}
    leaked = sorted(
        name
        for name, value in runner.env.items()
        if name not in inherited_config | {"PGPASSWORD"} and password in (value or "")
    )
    assert leaked == [], f"口令从 PGPASSWORD 之外泄漏到 {leaked}"
