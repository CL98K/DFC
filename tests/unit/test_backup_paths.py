"""`dfc/services/system/backup_paths.py` 的单测：同卷判定 + 显式旁路。

覆盖点（对应差异台账 §3.4 第 22 条）：
- 同卷且未旁路 → 抛闭集错误 `common.bad_config`；
- 跨卷 → 放行；
- 显式旁路（环境变量 / 调用参数）→ 放行并留下 warning；
- PGDATA 探不到 → 告警放行；
- Windows（盘符）与 POSIX（st_dev）两条判定分支各一条，stat 失败退回前缀判断。
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from dfc.services.system import backup_paths

LOGGER = "dfc.services.system.backup_paths"


def _fake_splitdrive_windows(path: str) -> tuple[str, str]:
    """按 `C:\\...` 形式切盘符；没有盘符就返回空串（模拟 Windows 语义）。"""
    return (path[:2], path[2:]) if path[1:2] == ":" else ("", path)


def _fake_splitdrive_posix(path: str) -> tuple[str, str]:
    return ("", path)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """两个开关都不从开发者机器上漏进来。"""
    monkeypatch.delenv(backup_paths.PGDATA_ENV, raising=False)
    monkeypatch.delenv(backup_paths.ALLOW_SAME_VOLUME_ENV, raising=False)


# --------------------------------------------------------------------------- #
# 1. 守卫的对外行为
# --------------------------------------------------------------------------- #
def test_same_volume_without_bypass_raises_bad_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    pg = tmp_path / "pgdata"
    catalog = tmp_path / "catalog"
    pg.mkdir()
    catalog.mkdir()
    monkeypatch.setenv(backup_paths.PGDATA_ENV, str(pg))
    caplog.set_level(logging.WARNING, logger=LOGGER)

    with pytest.raises(backup_paths.BackupPathError) as excinfo:
        backup_paths.ensure_catalog_not_on_pgdata(catalog)

    err = excinfo.value
    assert err.err == backup_paths.BAD_CONFIG_ERR == "common.bad_config"
    assert err.http_status == 500
    assert err.message, "错误消息不能为空（errors.py 的契约测试也会查这条）"
    # 错误消息是给客户看的：不能带本机绝对路径，路径只进日志
    assert str(catalog) not in err.message
    assert str(pg) not in err.message
    assert any(record.levelno == logging.ERROR for record in caplog.records)


def test_cross_volume_passes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(backup_paths, "same_volume", lambda a, b: False)
    report = backup_paths.catalog_volume_check(tmp_path / "catalog", pgdata=tmp_path / "pg")

    assert report["checked"] is True
    assert report["same_volume"] is False
    assert report["bypassed"] is False
    assert report["reason"] == "cross_volume"


def test_bypass_env_allows_and_warns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(backup_paths, "same_volume", lambda a, b: True)
    monkeypatch.setenv(backup_paths.ALLOW_SAME_VOLUME_ENV, "1")
    caplog.set_level(logging.WARNING, logger=LOGGER)

    report = backup_paths.catalog_volume_check(tmp_path / "catalog", pgdata=tmp_path / "pg")

    assert report["same_volume"] is True
    assert report["bypassed"] is True
    assert report["reason"] == "same_volume"
    assert any(record.levelno == logging.WARNING for record in caplog.records)


def test_bypass_explicit_flag_allows_without_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(backup_paths, "same_volume", lambda a, b: True)

    report = backup_paths.catalog_volume_check(
        tmp_path / "catalog", pgdata=tmp_path / "pg", allow_same_volume=True
    )

    assert report["bypassed"] is True


def test_explicit_false_wins_over_env_bypass(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """调用方显式收紧时必须能收紧：留了这个口子给自动化测试与只读演练。"""
    monkeypatch.setattr(backup_paths, "same_volume", lambda a, b: True)
    monkeypatch.setenv(backup_paths.ALLOW_SAME_VOLUME_ENV, "true")

    with pytest.raises(backup_paths.BackupPathError):
        backup_paths.ensure_catalog_not_on_pgdata(
            tmp_path / "catalog", pgdata=tmp_path / "pg", allow_same_volume=False
        )


def test_env_bypass_only_accepts_truthy_values(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(backup_paths, "same_volume", lambda a, b: True)
    monkeypatch.setenv(backup_paths.ALLOW_SAME_VOLUME_ENV, "0")

    with pytest.raises(backup_paths.BackupPathError):
        backup_paths.ensure_catalog_not_on_pgdata(tmp_path / "catalog", pgdata=tmp_path / "pg")


def test_pgdata_unknown_passes_with_warning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(backup_paths, "_show_data_directory_sync", lambda: None)
    caplog.set_level(logging.WARNING, logger=LOGGER)

    report = backup_paths.catalog_volume_check(tmp_path / "catalog")

    assert report["checked"] is False
    assert report["reason"] == "pgdata_unknown"
    assert report["same_volume"] is None
    assert report["bypassed"] is False
    assert any(record.levelno == logging.WARNING for record in caplog.records)


def test_unconfigured_root_is_not_an_error(tmp_path: Path) -> None:
    assert backup_paths.catalog_volume_check(None) == {
        "checked": False,
        "reason": "unconfigured",
        "same_volume": None,
        "bypassed": False,
    }
    assert backup_paths.catalog_volume_check("")["reason"] == "unconfigured"
    # 显式传 pgdata 且路径为空串同理：没有要判的东西，不告警也不拒绝
    assert backup_paths.ensure_catalog_not_on_pgdata(None) is None


def test_guard_uses_explicit_pgdata_argument(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(backup_paths, "same_volume", lambda a, b: False)
    monkeypatch.setenv(backup_paths.PGDATA_ENV, str(tmp_path / "from-env"))

    report = backup_paths.catalog_volume_check(
        tmp_path / "catalog", pgdata=tmp_path / "explicit"
    )

    assert report["pgdata"] == str(tmp_path / "explicit")


def test_async_check_uses_database_pool(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class _FakeDb:
        async def fetch_value(self, sql: str) -> str:
            assert sql == "SHOW data_directory"
            return "/srv/pgdata"

    monkeypatch.setattr(backup_paths, "same_volume", lambda a, b: True)
    with pytest.raises(backup_paths.BackupPathError):
        # 走 _FakeDb 拿到 PGDATA，同卷 → 拒绝
        import asyncio

        asyncio.run(
            backup_paths.catalog_volume_check_async(tmp_path / "catalog", db=_FakeDb())
        )


# --------------------------------------------------------------------------- #
# 2. same_volume 的两条平台分支
# --------------------------------------------------------------------------- #
def test_windows_drive_comparison(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(os.path, "splitdrive", _fake_splitdrive_windows)
    monkeypatch.setattr(os.path, "abspath", lambda p: os.fspath(p))

    assert backup_paths.same_volume(Path("C:/pg/data"), Path("C:/backup")) is True
    assert backup_paths.same_volume(Path("C:/pg/data"), Path("c:/backup")) is True
    assert backup_paths.same_volume(Path("C:/pg/data"), Path("D:/backup")) is False
    # UNC：\\\\host\\share 盘符位不同 → 不同卷
    assert backup_paths.same_volume(Path("//host/a"), Path("//host2/a")) is False


def test_posix_stat_dev_comparison(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(os.path, "splitdrive", _fake_splitdrive_posix)
    monkeypatch.setattr(os.path, "abspath", lambda p: os.fspath(p))
    devices = {"/data/pg": 42, "/data/backup": 42, "/mnt/other": 7}
    original_stat = Path.stat

    def _stat(self: Path, *, follow_symlinks: bool = True) -> SimpleNamespace:
        # 只替换测试关心的路径，其余（pytest 自己也在用 Path.stat）原样放行
        if str(self) in devices:
            return SimpleNamespace(st_dev=devices[str(self)])
        return original_stat(self, follow_symlinks=follow_symlinks)

    monkeypatch.setattr(Path, "stat", _stat)

    assert backup_paths.same_volume(Path("/data/pg"), Path("/data/backup")) is True
    assert backup_paths.same_volume(Path("/data/pg"), Path("/mnt/other")) is False


def test_commonpath_fallback_when_stat_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    """stat 失败时宁可判成同卷：探测失败不应变成静默放行。"""
    monkeypatch.setattr(os.path, "splitdrive", _fake_splitdrive_posix)
    monkeypatch.setattr(os.path, "abspath", lambda p: os.fspath(p))
    broken = {"/data/pg", "/data/backup", "/opt/backup"}
    original_stat = Path.stat

    def _stat(self: Path, *, follow_symlinks: bool = True) -> SimpleNamespace:
        if str(self) in broken:
            raise OSError("no such file")
        return original_stat(self, follow_symlinks=follow_symlinks)

    monkeypatch.setattr(Path, "stat", _stat)

    assert backup_paths.same_volume(Path("/data/pg"), Path("/data/backup")) is True
    assert backup_paths.same_volume(Path("/data/pg"), Path("/opt/backup")) is False


# --------------------------------------------------------------------------- #
# 3. PGDATA 解析
# --------------------------------------------------------------------------- #
def test_pgdata_dir_prefers_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(backup_paths.PGDATA_ENV, f"  {tmp_path / 'pg'}  ")
    assert backup_paths.pgdata_dir() == tmp_path / "pg"


def test_pgdata_dir_falls_back_to_show_data_directory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        backup_paths, "_show_data_directory_sync", lambda: "/var/lib/postgresql/data"
    )
    assert backup_paths.pgdata_dir() == Path("/var/lib/postgresql/data")


def test_pgdata_dir_returns_none_when_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(backup_paths, "_show_data_directory_sync", lambda: None)
    assert backup_paths.pgdata_dir() is None


def test_pgdata_dir_async_degrades_on_db_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio

    class _BrokenDb:
        async def fetch_value(self, sql: str) -> str:
            raise RuntimeError("pool closed")

    assert asyncio.run(backup_paths.pgdata_dir_async(_BrokenDb())) is None
    assert asyncio.run(backup_paths.pgdata_dir_async(None)) is None


# --------------------------------------------------------------------------- #
# 4. CLI 接入：run_backup / retention execute
# --------------------------------------------------------------------------- #
def test_run_backup_guards_before_any_ledger_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """守卫必须在 ledger.record_run 之前：配置不成立时不该留下悬着的 running 行。

    这里 dsn 故意给空串——如果守卫没在最前面拦住，`dsn_fields("")` 会先炸出别的
    异常，测试就会红。
    """
    import asyncio
    from types import SimpleNamespace

    from dfc.cli import backup as cli

    catalog = tmp_path / "catalog"
    catalog.mkdir()
    monkeypatch.setenv(backup_paths.PGDATA_ENV, str(catalog))
    monkeypatch.setattr(backup_paths, "same_volume", lambda a, b: True)

    with pytest.raises(backup_paths.BackupPathError):
        asyncio.run(
            cli.run_backup(
                None,  # db 用不到：守卫先于一切数据库操作
                kind="base",
                staging=tmp_path,
                pq_bin="pg_basebackup",
                dsn="",
                owner="owner-1",
                retention_days=7,
                catalog=SimpleNamespace(root=catalog),
            )
        )


def test_retention_execute_exits_config_on_same_volume(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from dfc.cli import backup as cli
    from dfc.services.system import backup_catalog

    root = tmp_path / "catalog"
    backup_catalog.open_catalog(root)
    monkeypatch.setenv(backup_paths.PGDATA_ENV, str(root))
    monkeypatch.delenv(backup_paths.ALLOW_SAME_VOLUME_ENV, raising=False)

    code = cli.main(
        [
            "retention",
            "execute",
            "PLAN-MISSING",
            "--approval-id",
            "A",
            "--executor",
            "e",
            "--reviewer",
            "r",
            "--catalog-dir",
            str(root),
        ]
    )

    assert code == 2, "同卷未旁路时按配置错误退出（EXIT_CONFIG=2）"
    captured = capsys.readouterr()
    assert "common.bad_config" in captured.err
    assert "PLAN-MISSING" not in captured.err, "守卫生效时不该走到读 plan 那一步"
