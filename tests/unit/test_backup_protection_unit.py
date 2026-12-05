"""完整保护对象集（K3）的单元断言：类别清单、文件收集、密钥材料副本、缺口计算。

**为什么单测。** `test_backup.py` / `test_backup_catalog.py` 里的往返需要真 PG + 真
`pg_dump`；而 K3 的失败模式（某类对象没配根目录、空目录被当成已覆盖、密钥副本指向
不可解密的文件、条目 kind 自造了 catalog 不认的枚举）都是**纯逻辑**，真库帮不上忙。
这里用假 db 直接钉住这些判定，且钉的是**判定本身**——不为了让用例变绿而放宽。

对应设计：`docs/design/部署与运维.md` §6.1「完整保护对象集」（PG 基库、payload/
包/FILE/配置、独立密钥版本），实现：`dfc/cli/backup.py` 的 `protection_plan`。
"""

from __future__ import annotations

import base64
import hashlib
from pathlib import Path
from typing import Any

import pytest

from dfc.cli import backup as cli_backup
from dfc.services import crypto
from dfc.services.system import backup_catalog

_FILE_ROOTS = {
    "payload": "DFC_BACKUP_PAYLOAD_DIR",
    "package": "DFC_BACKUP_PACKAGE_DIR",
    "file": "DFC_BACKUP_FILE_DIR",
    "config": "DFC_BACKUP_CONFIG_DIR",
}


class _FakeDb:
    """只实现 `fetch_all`：`protection_plan` 对 db 的唯一要求。"""

    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self.rows = list(rows or [])
        self.sqls: list[str] = []

    async def fetch_all(self, sql: str, params: Any = ()) -> list[dict[str, Any]]:
        self.sqls.append(sql)
        return list(self.rows)


def _clear_protection_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for env in ("DFC_BACKUP_PROTECTION", "DFC_SECRET_KEY", "DFC_SECRET_KEY_OLD"):
        monkeypatch.delenv(env, raising=False)
    for env in _FILE_ROOTS.values():
        monkeypatch.delenv(env, raising=False)


# -- 类别清单就是设计列的六类 ---------------------------------------------- #


def test_categories_are_the_six_designed_ones() -> None:
    keys = [cat.key for cat in cli_backup.PROTECTION_CATEGORIES]
    assert keys == ["pg_database", "payload", "package", "file", "config", "secret"], keys


def test_every_category_kind_is_accepted_by_catalog() -> None:
    """不许自造类别枚举：kind 必须落在 catalog 的白名单里，否则整代登记会抛。"""
    allowed = set(backup_catalog.ENTRY_KINDS)
    for cat in cli_backup.PROTECTION_CATEGORIES:
        assert cat.kind in allowed, f"{cat.key} 用了 catalog 不认的 kind={cat.kind!r}"


def test_file_categories_point_at_distinct_roots() -> None:
    roots = {cat.key: cat.root_env for cat in cli_backup.PROTECTION_CATEGORIES if cat.root_env}
    assert roots == _FILE_ROOTS, roots


# -- 开关：默认关闭，显式参数优先 ------------------------------------------ #


def test_protection_disabled_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(cli_backup.PROTECTION_ENV, raising=False)
    assert cli_backup.protection_enabled() is False


@pytest.mark.parametrize("value", ["1", "true", "YES", "on"])
def test_protection_env_truthy(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    monkeypatch.setenv(cli_backup.PROTECTION_ENV, value)
    assert cli_backup.protection_enabled() is True


def test_protection_explicit_argument_wins(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(cli_backup.PROTECTION_ENV, "1")
    assert cli_backup.protection_enabled(False) is False
    monkeypatch.setenv(cli_backup.PROTECTION_ENV, "0")
    assert cli_backup.protection_enabled(True) is True


# -- 文件类：复制 + 对副本取摘要 ------------------------------------------ #


def test_file_category_copies_and_hashes_the_copy(tmp_path: Path) -> None:
    root = tmp_path / "payload"
    (root / "chunks").mkdir(parents=True)
    body = b"payload-bytes"
    (root / "chunks" / "a.bin").write_bytes(body)
    staging = tmp_path / "staging"
    cat = next(c for c in cli_backup.PROTECTION_CATEGORIES if c.key == "payload")

    entries, status, detail = cli_backup._file_category_entries(
        cat, root, staging=staging, copy=True
    )

    assert status == "collected", detail
    assert [e["ref"] for e in entries] == ["payload/chunks/a.bin"]
    assert entries[0]["kind"] == "object"
    assert entries[0]["sha256"] == hashlib.sha256(body).hexdigest()
    assert (staging / "payload" / "chunks" / "a.bin").read_bytes() == body


def test_empty_root_is_empty_not_a_gap_but_missing_root_is_a_gap(tmp_path: Path) -> None:
    cat = next(c for c in cli_backup.PROTECTION_CATEGORIES if c.key == "file")
    empty = tmp_path / "files"
    empty.mkdir()

    entries, status, _ = cli_backup._file_category_entries(
        cat, empty, staging=None, copy=False
    )
    assert (entries, status) == ([], "empty")

    entries, status, detail = cli_backup._file_category_entries(
        cat, tmp_path / "missing", staging=None, copy=False
    )
    assert (entries, status) == ([], "error")
    assert "不存在" in detail


def test_copy_without_staging_is_refused(tmp_path: Path) -> None:
    cat = next(c for c in cli_backup.PROTECTION_CATEGORIES if c.key == "payload")
    root = tmp_path / "payload"
    root.mkdir()
    (root / "x.bin").write_bytes(b"x")

    with pytest.raises(cli_backup.BackupFailure) as excinfo:
        cli_backup._file_category_entries(cat, root, staging=None, copy=True)
    assert excinfo.value.code == "protection_staging_missing"


# -- 密钥材料类：无密钥环就是缺口 ---------------------------------------- #


@pytest.mark.asyncio
async def test_secret_without_keyring_is_a_gap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DFC_SECRET_KEY", raising=False)
    monkeypatch.delenv("DFC_SECRET_KEY_OLD", raising=False)
    db = _FakeDb([{"id": "ds-1", "cred_cipher": "v1:k1:nonce:ciphertext"}])

    entries, status, detail = await cli_backup._secret_category_entries(
        db, staging=None, copy=False
    )

    assert status == "error", detail
    assert "DFC_SECRET_KEY" in detail
    assert [e["ref"] for e in entries] == ["secret/ds-1.enc"]
    assert entries[0]["kind"] == "secret"
    assert entries[0]["datasource_id"] == "ds-1"
    assert entries[0]["key_version"] == "k1"


@pytest.mark.asyncio
async def test_secret_without_rows_is_empty() -> None:
    entries, status, _ = await cli_backup._secret_category_entries(
        _FakeDb([]), staging=None, copy=False
    )
    assert (entries, status) == ([], "empty")


@pytest.mark.asyncio
async def test_secret_copy_lands_ciphertext_file(tmp_path: Path) -> None:
    db = _FakeDb([{"id": "ds-2", "cred_cipher": "v1:k9:nonce:ct"}])
    blob = "v1:k9:nonce:ct\n".encode("utf-8")

    entries, status, _ = await cli_backup._secret_category_entries(
        db, staging=tmp_path, copy=True
    )

    target = tmp_path / "secret" / "ds-2.enc"
    assert target.read_bytes() == blob
    assert entries[0]["sha256"] == hashlib.sha256(blob).hexdigest()
    assert entries[0]["size_bytes"] == len(blob)
    assert status in {"partial", "error"}


# -- 计划：缺口怎么算 ---------------------------------------------------- #


@pytest.mark.asyncio
async def test_plan_reports_unconfigured_roots_as_gaps(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_protection_env(monkeypatch)
    monkeypatch.setenv("DFC_BACKUP_PAYLOAD_DIR", str(tmp_path / "payload"))
    (tmp_path / "payload").mkdir()
    (tmp_path / "payload" / "p.bin").write_bytes(b"p")

    report = await cli_backup.protection_plan(_FakeDb([]), copy=False)

    statuses = {c["category"]: c["status"] for c in report["categories"]}
    assert statuses["pg_database"] == "deferred"
    assert statuses["payload"] == "collected"
    assert statuses["package"] == "unconfigured"
    assert statuses["secret"] == "empty"
    # 没配根目录的类必须报缺口，不能静默当成已覆盖
    assert report["gaps"] == ["package", "file", "config"], report["gaps"]
    assert "DFC_BACKUP_PACKAGE_DIR" in report["gaps_text"]


@pytest.mark.asyncio
async def test_plan_dry_run_writes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_protection_env(monkeypatch)
    root = tmp_path / "payload"
    root.mkdir()
    (root / "p.bin").write_bytes(b"p")
    monkeypatch.setenv("DFC_BACKUP_PAYLOAD_DIR", str(root))

    report = await cli_backup.protection_plan(_FakeDb([]), copy=False)

    assert [e["ref"] for e in report["entries"]] == ["payload/p.bin"]
    assert list(tmp_path.glob("payload/p.bin")) == [root / "p.bin"]  # 只有源文件
    assert report["checked_at"]


@pytest.mark.asyncio
async def test_plan_with_all_roots_configured_has_no_gaps(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _clear_protection_env(monkeypatch)
    for key, env in _FILE_ROOTS.items():
        path = tmp_path / key
        path.mkdir()
        (path / "one.bin").write_bytes(key.encode())
        monkeypatch.setenv(env, str(path))

    report = await cli_backup.protection_plan(_FakeDb([]), copy=False)

    assert report["gaps"] == [], report["gaps_text"]
    assert {c["status"] for c in report["categories"]} == {"deferred", "collected", "empty"}


def test_render_protection_shows_each_category_and_gap(tmp_path: Path) -> None:
    report = {
        "categories": [
            {
                "category": "pg_database",
                "kind": "pg_dump",
                "label": "PostgreSQL 基库",
                "status": "deferred",
                "detail": "由 pg_dump 产物在本次备份里单独登记",
                "files": 0,
                "bytes": 0,
            },
            {
                "category": "package",
                "kind": "package",
                "label": "算子包",
                "status": "unconfigured",
                "detail": "未配置 DFC_BACKUP_PACKAGE_DIR",
                "files": 0,
                "bytes": 0,
            },
        ],
        "entries": [],
        "gaps": ["package"],
        "summary": {},
        "roots": {"package": str(tmp_path)},
        "gaps_text": "package(unconfigured): 未配置 DFC_BACKUP_PACKAGE_DIR",
        "checked_at": "2026-01-01 00:00:00",
    }

    text = cli_backup._render_protection(report)

    assert "package" in text and "未配置 DFC_BACKUP_PACKAGE_DIR" in text
    assert "缺口" in text
    assert str(tmp_path) in text


# -- 真 catalog 往返：这些条目必须被 manifest 收下，且密钥副本真能解 -------- #


@pytest.mark.asyncio
async def test_plan_entries_are_accepted_by_catalog_and_secret_decrypts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """K3 的产物要能过真实 `create_generation`/`verify_generation`，不是自说自话。

    `backup_catalog._normalize_entry` 拒绝未知 kind 与多余字段、`secret` 条目还要求
    `datasource_id`+`key_version` 且校验时按版本解密（backup_catalog.py:477-488）。
    这条用例把「计划产出的条目」直接喂给真 catalog，走一遍 sha256 回读 + 解密。
    """
    _clear_protection_env(monkeypatch)
    key = bytes(range(32))
    monkeypatch.setenv("DFC_SECRET_KEY", base64.b64encode(key).decode("utf-8"))
    from dfc import config

    keyring = config.load_keyring()
    assert keyring is not None
    blob = crypto.encrypt(keyring, "ds-rt", '{"user":"u","password":"p"}')

    root = tmp_path / "payload"
    root.mkdir()
    (root / "p.bin").write_bytes(b"payload-bytes")
    monkeypatch.setenv("DFC_BACKUP_PAYLOAD_DIR", str(root))

    staging = tmp_path / "staging"
    report = await cli_backup.protection_plan(
        _FakeDb([{"id": "ds-rt", "cred_cipher": blob}]), staging=staging, copy=True
    )
    # 密钥副本已登记且能解（partial 是诚实标注：密钥本体不导出）
    secret = next(c for c in report["categories"] if c["category"] == "secret")
    assert secret["status"] == "partial", secret["detail"]

    catalog = backup_catalog.open_catalog(tmp_path / "catalog")
    assert catalog is not None
    generation = catalog.create_generation(report["entries"])
    verified = catalog.verify_generation(
        generation["generation_id"], keyring=keyring, root=staging
    )

    assert verified["usable"], verified
    assert verified["entries_ok"] == verified["entries_total"] == len(report["entries"])
    assert (staging / "payload" / "p.bin").read_bytes() == b"payload-bytes"
