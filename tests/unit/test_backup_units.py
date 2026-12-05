"""`dfc-backup` 的纯函数单测：校验和、`pg_restore --list` 解析、pg 工具定位、DSN 拆分。

这些函数不碰数据库，所以这里**不**用 `migrated_dsn` 夹具：单测要能在没有 PostgreSQL 的
机器上跑绿，而真实 `pg_dump`/`pg_restore` 的端到端验证在
`tests/integration/test_backup.py` 里（缺工具时显式 skip）。

覆盖：
1. `sha256_file` 与 `hashlib` 对拍、分块大小不影响结果、空文件；
2. `parse_archive_list` 解析真实 `pg_restore --list` 的条目行（含带空格/带引号的对象名、
   多词标签 `TABLE DATA` / `TABLE ATTACH` / `FK CONSTRAINT`），跳过 `;` 注释行；
3. `count_table_entries` 只数 `TABLE`（不把 `TABLE DATA` 当表）、按 (schema, name) 去重；
4. `resolve_pq_bin` 找不到工具时抛 `BackupToolMissing` 并列出已尝试路径（不静默跳过）；
5. `dsn_fields` / `dsn_password` / `swap_database` / `_plain_conninfo`：口令不进
   `pg_restore -d` 的连接串。
"""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest

from dfc import config
from dfc.cli import backup as cli

# 真实 `pg_restore --list` 的片段（PostgreSQL 19，`pg_dump -Fc`）。
# 注意 `COMMENT` 行里的 `;`、带空格的对象名、以及多词标签。
SAMPLE_LIST = """;
; Archive created at 2026-11-24 18:47:40
;     dbname: dfc_backup
;     TOC Entries: 444
;     Format: CUSTOM
;
;
; Selected TOC Entries:
;
306; 1259 4050169 TABLE public dfc_backup_run postgres
307; 1259 4050197 TABLE public dfc_backup_drill postgres
5115; 0 0 TABLE ATTACH public dfc_bus_metric_sample_default postgres
5911; 0 4049111 TABLE DATA public dfc_alert postgres
28; 1259 4048170 TABLE public "Weird Name" postgres
100; 2606 4048200 FK CONSTRAINT public dfc_alert dfc_alert_flow_id_fkey postgres
31; 1259 16400 SEQUENCE public dfc_audit_id_seq postgres
"""


def test_sha256_file_matches_hashlib(tmp_path: Path) -> None:
    target = tmp_path / "artifact.dump"
    payload = b"\x00" * 1024 + "备份".encode() + b"tail"
    target.write_bytes(payload)
    expected = hashlib.sha256(payload).hexdigest()
    assert cli.sha256_file(target) == expected


def test_sha256_file_chunk_size_does_not_change_digest(tmp_path: Path) -> None:
    target = tmp_path / "artifact.dump"
    target.write_bytes(bytes(range(256)) * 40)
    digests = {cli.sha256_file(target, chunk=chunk) for chunk in (1, 7, 4096, 1024 * 1024)}
    assert len(digests) == 1


def test_sha256_file_empty_file(tmp_path: Path) -> None:
    target = tmp_path / "empty.dump"
    target.write_bytes(b"")
    assert cli.sha256_file(target) == hashlib.sha256(b"").hexdigest()


def test_parse_archive_list_extracts_entries() -> None:
    entries = cli.parse_archive_list(SAMPLE_LIST)
    names = [entry["name"] for entry in entries]
    assert names == [
        "dfc_backup_run",
        "dfc_backup_drill",
        "dfc_bus_metric_sample_default",
        "dfc_alert",
        "Weird Name",  # 引号被剥掉，名字里的空格保留
        "dfc_alert_flow_id_fkey",
        "dfc_audit_id_seq",
    ]
    tags = [entry["tag"] for entry in entries]
    assert tags == [
        "TABLE",
        "TABLE",
        "TABLE ATTACH",  # 多词标签整体识别，不会退化成 TABLE + 名字 "ATTACH"
        "TABLE DATA",
        "TABLE",
        "FK CONSTRAINT",
        "SEQUENCE",
    ]
    assert entries[0] == {
        "dump_id": 306,
        "catalog_id": 1259,
        "oid": 4050169,
        "tag": "TABLE",
        "schema": "public",
        "name": "dfc_backup_run",
        "owner": "postgres",
    }


def test_parse_archive_list_skips_comments_and_junk() -> None:
    text = ";\n; comment only\n\nnot a toc line\n12; 1259 1 TABLE public t postgres\n"
    assert [entry["name"] for entry in cli.parse_archive_list(text)] == ["t"]
    assert cli.parse_archive_list("") == []


def test_parse_archive_list_unescapes_double_quotes() -> None:
    text = '1; 1259 2 TABLE public "say ""hi""" postgres\n'
    entry = cli.parse_archive_list(text)[0]
    assert entry["name"] == 'say "hi"'


def test_count_table_entries_counts_only_tables() -> None:
    entries = cli.parse_archive_list(SAMPLE_LIST)
    # 3 张 TABLE（dfc_backup_run / dfc_backup_drill / "Weird Name"）；
    # TABLE DATA / TABLE ATTACH / FK CONSTRAINT / SEQUENCE 都不算
    assert cli.count_table_entries(entries) == 3


def test_count_table_entries_dedupes_by_schema_and_name() -> None:
    entries = [
        {"tag": "TABLE", "schema": "public", "name": "dfc_a"},
        {"tag": "TABLE", "schema": "public", "name": "dfc_a"},  # 同名重复只算一张
        {"tag": "TABLE", "schema": "other", "name": "dfc_a"},  # 不同 schema 是另一张
        {"tag": "TABLE DATA", "schema": "public", "name": "dfc_b"},
    ]
    assert cli.count_table_entries(entries) == 2


def test_resolve_pq_bin_reports_missing_tools(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv(cli.PQ_BIN_ENV, raising=False)
    monkeypatch.setattr(cli.shutil, "which", lambda _name: None)
    monkeypatch.setattr(cli, "PQ_BIN_FALLBACKS", ())
    with pytest.raises(cli.BackupToolMissing) as info:
        cli.resolve_pq_bin(str(tmp_path / "nope"))
    message = str(info.value)
    assert "pg_dump" in message and "pg_restore" in message
    assert str(tmp_path / "nope") in message  # 已尝试路径要说清楚，便于排障


def test_resolve_pq_bin_requires_both_tools(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """只有 pg_dump 没有 pg_restore 也必须报缺失：半套工具做不了恢复验证。"""
    (tmp_path / "pg_dump.exe").write_bytes(b"")
    monkeypatch.delenv(cli.PQ_BIN_ENV, raising=False)
    monkeypatch.setattr(cli.shutil, "which", lambda _name: None)
    monkeypatch.setattr(cli, "PQ_BIN_FALLBACKS", ())
    with pytest.raises(cli.BackupToolMissing):
        cli.resolve_pq_bin(str(tmp_path))


def test_resolve_pq_bin_prefers_explicit_directory(tmp_path: Path) -> None:
    (tmp_path / "pg_dump.exe").write_bytes(b"")
    (tmp_path / "pg_restore.exe").write_bytes(b"")
    assert cli.resolve_pq_bin(str(tmp_path)) == tmp_path


def test_resolve_pq_bin_uses_local_install_when_present() -> None:
    fallback = Path(cli.PQ_BIN_FALLBACKS[0])
    if not (fallback / "pg_dump.exe").is_file() or not (fallback / "pg_restore.exe").is_file():
        pytest.skip(f"本机没有 {fallback}，跳过工具探测的正向用例")
    resolved = cli.resolve_pq_bin(None)
    assert (resolved / "pg_dump.exe").is_file()
    assert (resolved / "pg_restore.exe").is_file()


def test_dsn_fields_never_carries_password() -> None:
    dsn = "postgresql://postgres:111111@127.0.0.1:5432/dfc_backup"
    fields = cli.dsn_fields(dsn)
    assert fields == {
        "host": "127.0.0.1",
        "port": "5432",
        "user": "postgres",
        "dbname": "dfc_backup",
    }
    assert "111111" not in repr(fields)


def test_dsn_fields_rejects_missing_dbname() -> None:
    with pytest.raises(config.ConfigError):
        cli.dsn_fields("host=127.0.0.1 port=5432 user=postgres")


def test_dsn_password_reads_dsn_or_env(monkeypatch: pytest.MonkeyPatch) -> None:
    assert cli.dsn_password("postgresql://postgres:111111@127.0.0.1:5432/dfc_backup") == "111111"
    monkeypatch.setenv("PGPASSWORD", "from-env")
    assert cli.dsn_password("postgresql://postgres@127.0.0.1:5432/dfc_backup") == "from-env"


def test_swap_database_keeps_other_fields() -> None:
    swapped = cli.swap_database("postgresql://postgres:111111@127.0.0.1:5433/dfc_backup", "postgres")
    assert "dbname='postgres'" in swapped
    assert "host='127.0.0.1'" in swapped
    assert "port='5433'" in swapped
    assert "user='postgres'" in swapped


def test_plain_conninfo_has_no_password() -> None:
    fields = cli.dsn_fields("postgresql://postgres:111111@127.0.0.1:5432/dfc_backup")
    conninfo = cli._plain_conninfo(fields, "dfc_backup_drill_1")
    assert conninfo == "postgresql://postgres@127.0.0.1:5432/dfc_backup_drill_1"
    assert "111111" not in conninfo


def test_tool_env_puts_password_in_environment_only() -> None:
    env = cli._tool_env("111111")
    assert env["PGPASSWORD"] == "111111"
    assert env.get("PGCONNECT_TIMEOUT")


def test_backup_failure_carries_code_and_detail() -> None:
    failure = cli.BackupFailure("pg_dump_failed", "rc=1 boom")
    assert failure.code == "pg_dump_failed"
    assert failure.detail == "rc=1 boom"
    assert "pg_dump_failed" in str(failure)