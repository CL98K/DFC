"""独立备份 catalog（设计 §6.1 五步链的「独立 catalog 原子登记」段）的集成测试。

覆盖：
1. 建代 → 回读校验 → 推进 HEAD：序号递增、manifest 不可变（0444 + O_EXCL 重写拒绝）；
2. 产物被篡改 / 文件缺失 / 密钥不对 ⇒ `usable=False`、状态 quarantine、**HEAD 不动**
   （任何缺失不得推进 usable —— §6.1 原文）；
3. manifest 被改写 ⇒ 回读校验失败（hash/验签），不静默修；
4. `expected_head` 过期 ⇒ `common.version_conflict`（409），不是静默覆盖；
5. 被引用（drill）或仍是 HEAD 的代不许 release，`message` 里列出持有者；
6. `run_backup` 未配置 catalog 时 `catalog` 为 None 且行为与旧版一致；
   配置后 catalog 证据随台账行返回，PG 镜像台账落 row 且 `usable=True`。

夹具 `api_db` 每例 TRUNCATE 全部业务表，所以每个用例自己造数据。
需要真实 `pg_dump` 的两例在缺工具时 skip（不假装跑过）。
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Awaitable, Callable

import pytest

import support
from dfc.cli import backup as cli
from dfc.config import SecretKeyring
from dfc.common.errors import ApiError
from dfc.common import timeutil
from dfc.services import crypto
from dfc.services.system import backup as ledger
from dfc.services.system import backup_catalog
from dfc.store.pg import Database

Scenario = Callable[[Database], Awaitable[None]]
ROOT = Path(__file__).resolve().parents[2]


# ---------------------------------------------------------------------------
# 夹具助手
# ---------------------------------------------------------------------------
def _run(api_db: str, scenario: Scenario) -> None:
    async def _main() -> None:
        db = Database(api_db, name="test-backup-catalog", min_size=1, max_size=3)
        await db.open()
        try:
            await scenario(db)
        finally:
            await db.close()

    support.run(_main)


def _require_tools() -> Path:
    try:
        return cli.resolve_pq_bin(None)
    except cli.BackupToolMissing as exc:  # pragma: no cover - 依赖本机工具链
        pytest.skip(f"本机没有 pg_dump/pg_restore，跳过真实工具链验证：{exc}")


def _make_artifact(staging: Path, name: str = "dump.bin", payload: bytes = b"pgdump-payload") -> dict[str, Any]:
    """造一个真实文件并返回 catalog 条目（sha256 / size 都按实际字节算）。"""
    staging.mkdir(parents=True, exist_ok=True)
    target = staging / name
    target.write_bytes(payload)
    import hashlib

    return {
        "kind": "pg_dump",
        "ref": name,
        "sha256": hashlib.sha256(payload).hexdigest(),
        "size_bytes": len(payload),
    }


def _catalog(tmp_path: Path) -> backup_catalog.Catalog:
    catalog = backup_catalog.open_catalog(tmp_path / "catalog")
    assert catalog is not None
    return catalog


def _keyring(active_id: str, byte: int) -> SecretKeyring:
    return SecretKeyring(active_id, bytes([byte]) * 32)


# ---------------------------------------------------------------------------
# 1) 建代 → 校验 → 推进 HEAD
# ---------------------------------------------------------------------------
def test_create_verify_promote_increments_sequence(tmp_path: Path) -> None:
    catalog = _catalog(tmp_path)
    staging = tmp_path / "staging"

    first = catalog.create_generation([_make_artifact(staging, "a.dump")])
    assert first["state"] == "quarantined" and first["usable"] is False
    verified = catalog.verify_generation(first["generation_id"], root=staging)
    assert verified["usable"] is True
    assert verified["state"] == "verified"
    assert verified["problems"] == []
    assert verified["entries_ok"] == verified["entries_total"] == 1
    head = catalog.promote(first["generation_id"])
    assert head["sequence"] == 1
    assert head["generation_id"] == first["generation_id"]

    second = catalog.create_generation([_make_artifact(staging, "b.dump", b"second")])
    assert catalog.verify_generation(second["generation_id"], root=staging)["usable"] is True
    head2 = catalog.promote(second["generation_id"])
    assert head2["sequence"] == 2
    assert head2["generation_id"] == second["generation_id"]
    # 序号只增不减，HEAD 是最近推进的那一代
    assert catalog.head()["generation_id"] == second["generation_id"]


def test_manifest_is_write_once_and_readonly(tmp_path: Path) -> None:
    catalog = _catalog(tmp_path)
    staging = tmp_path / "staging"
    first = catalog.create_generation([_make_artifact(staging)])
    path = Path(first["manifest_path"])
    assert path.is_file()
    # manifest 只写一次：同一路径再写必须被拒（不可变链的一部分）
    with pytest.raises(backup_catalog.CatalogManifestError) as caught:
        backup_catalog._write_once(path, b"{}\n", mode=backup_catalog.MANIFEST_MODE)
    assert "拒绝重写" in str(caught.value)
    # 权限是 0444（Windows 上 os.chmod 只映射只读位，这里只断言不是可写 mode）
    assert (os.stat(path).st_mode & 0o200) == 0


# ---------------------------------------------------------------------------
# 2) 篡改字节 / 缺文件 ⇒ usable=False 且 HEAD 不动
# ---------------------------------------------------------------------------
def test_tampered_bytes_block_promotion_and_keep_head(tmp_path: Path) -> None:
    catalog = _catalog(tmp_path)
    staging = tmp_path / "staging"

    good = catalog.create_generation([_make_artifact(staging, "good.dump")])
    catalog.verify_generation(good["generation_id"], root=staging)
    catalog.promote(good["generation_id"])

    entry = _make_artifact(staging, "bad.dump", b"original-bytes")
    bad = catalog.create_generation([entry])
    (staging / "bad.dump").write_bytes(b"tampered-bytes")
    verified = catalog.verify_generation(bad["generation_id"], root=staging)
    assert verified["usable"] is False
    assert verified["state"] == "quarantined"
    assert any("bad.dump" in problem for problem in verified["problems"])

    with pytest.raises(ApiError) as caught:
        catalog.promote(bad["generation_id"])
    assert caught.value.err == "common.not_ready"
    assert caught.value.http_status == 503
    # HEAD 仍是上一代可用恢复点
    assert catalog.head()["generation_id"] == good["generation_id"]


def test_missing_artifact_file_is_not_usable(tmp_path: Path) -> None:
    catalog = _catalog(tmp_path)
    staging = tmp_path / "staging"
    entry = _make_artifact(staging, "gone.dump")
    generation = catalog.create_generation([entry])
    (staging / "gone.dump").unlink()

    verified = catalog.verify_generation(generation["generation_id"], root=staging)
    assert verified["usable"] is False
    assert any("缺失" in problem for problem in verified["problems"])
    with pytest.raises(ApiError) as caught:
        catalog.promote(generation["generation_id"])
    assert caught.value.err == "common.not_ready"
    # 没有 HEAD 文件时 head() 返回 None（不拿最近一代猜）
    assert catalog.head() is None


def test_secret_entry_with_wrong_keyring_is_not_usable(tmp_path: Path) -> None:
    catalog = _catalog(tmp_path)
    staging = tmp_path / "staging"
    staging.mkdir(parents=True, exist_ok=True)

    right = _keyring("k-right", 7)
    wrong = _keyring("k-wrong", 9)
    blob = crypto.encrypt(right, "ds-1", "s3cr3t")
    (staging / "secret.txt").write_text(blob, encoding="utf-8")
    import hashlib

    entry = {
        "kind": "secret",
        "ref": "secret.txt",
        "sha256": hashlib.sha256(blob.encode("utf-8")).hexdigest(),
        "size_bytes": len(blob.encode("utf-8")),
        "datasource_id": "ds-1",
        "key_version": "k-right",
    }
    generation = catalog.create_generation([entry])

    ok = catalog.verify_generation(generation["generation_id"], root=staging, keyring=right)
    assert ok["usable"] is True

    denied = catalog.verify_generation(generation["generation_id"], root=staging, keyring=wrong)
    assert denied["usable"] is False
    assert any("解密" in problem for problem in denied["problems"])


# ---------------------------------------------------------------------------
# 3) manifest 被改写 ⇒ quarantine，不静默修
# ---------------------------------------------------------------------------
def test_tampered_manifest_reads_as_quarantine(tmp_path: Path) -> None:
    catalog = _catalog(tmp_path)
    staging = tmp_path / "staging"
    generation = catalog.create_generation([_make_artifact(staging)])
    path = Path(generation["manifest_path"])
    assert catalog.verify_generation(generation["generation_id"], root=staging)["usable"] is True

    os.chmod(path, 0o644)
    manifest = json.loads(path.read_text("utf-8"))
    manifest["entries_total"] = 99
    path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    verified = catalog.verify_generation(generation["generation_id"], root=staging)
    assert verified["usable"] is False
    assert verified["state"] == "quarantined"
    assert verified["problems"]
    with pytest.raises(ApiError) as caught:
        catalog.promote(generation["generation_id"])
    assert caught.value.err == "common.not_ready"


# ---------------------------------------------------------------------------
# 4) expected_head 过期 ⇒ 409 version_conflict
# ---------------------------------------------------------------------------
def test_promote_with_stale_expected_head_conflicts(tmp_path: Path) -> None:
    catalog = _catalog(tmp_path)
    staging = tmp_path / "staging"
    first = catalog.create_generation([_make_artifact(staging, "1.dump")])
    catalog.verify_generation(first["generation_id"], root=staging)
    catalog.promote(first["generation_id"])

    second = catalog.create_generation([_make_artifact(staging, "2.dump", b"two")])
    catalog.verify_generation(second["generation_id"], root=staging)
    catalog.promote(second["generation_id"], expected_head=first["generation_id"])

    third = catalog.create_generation([_make_artifact(staging, "3.dump", b"three")])
    catalog.verify_generation(third["generation_id"], root=staging)
    with pytest.raises(ApiError) as caught:
        # 传入上一代（已不是 HEAD）⇒ CAS 失败
        catalog.promote(third["generation_id"], expected_head=first["generation_id"])
    assert caught.value.err == "common.version_conflict"
    assert caught.value.http_status == 409
    assert caught.value.data["current_head"] == second["generation_id"]
    assert catalog.head()["generation_id"] == second["generation_id"]


# ---------------------------------------------------------------------------
# 5) release：被引用 / 是 HEAD 一律拒
# ---------------------------------------------------------------------------
def test_release_refuses_holders_and_current_head(tmp_path: Path) -> None:
    catalog = _catalog(tmp_path)
    staging = tmp_path / "staging"
    first = catalog.create_generation([_make_artifact(staging, "h1.dump")])
    catalog.verify_generation(first["generation_id"], root=staging)
    catalog.promote(first["generation_id"])
    catalog.add_ref(first["generation_id"], "drill", "drill-1")

    with pytest.raises(ApiError) as caught:
        catalog.release(first["generation_id"], reason="腾空间")
    assert caught.value.err == "common.version_conflict"
    assert caught.value.http_status == 409
    assert [item["holder_kind"] for item in caught.value.data["holders"]] == ["drill"]

    catalog.drop_ref(first["generation_id"], "drill", "drill-1")
    # 引用没了，但它仍是 HEAD ⇒ 仍然不许释放
    with pytest.raises(ApiError) as caught2:
        catalog.release(first["generation_id"], reason="腾空间")
    assert caught2.value.err == "common.version_conflict"
    assert "当前可用恢复点" in caught2.value.message

    # 推进到下一代后，旧代才可以释放
    second = catalog.create_generation([_make_artifact(staging, "h2.dump", b"two")])
    catalog.verify_generation(second["generation_id"], root=staging)
    catalog.promote(second["generation_id"])
    released = catalog.release(first["generation_id"], reason="腾空间")
    assert released["state"] == "released"
    assert released["usable"] is False
    # 已释放的代回读校验不改变可用性、也不动 HEAD
    again = catalog.verify_generation(first["generation_id"], root=staging)
    assert again["usable"] is False and again["state"] == "released"
    assert catalog.head()["generation_id"] == second["generation_id"]


def test_release_requires_reason(tmp_path: Path) -> None:
    catalog = _catalog(tmp_path)
    staging = tmp_path / "staging"
    generation = catalog.create_generation([_make_artifact(staging)])
    with pytest.raises(backup_catalog.CatalogError) as caught:
        catalog.release(generation["generation_id"], reason="")
    assert "reason" in str(caught.value)


# ---------------------------------------------------------------------------
# 6) run_backup 接线：未配置 ⇒ catalog 为 None；配置 ⇒ 证据 + PG 镜像
# ---------------------------------------------------------------------------
def test_run_backup_without_catalog_returns_none(api_db: str, tmp_path: Path) -> None:
    pq_bin = _require_tools()
    staging = tmp_path / "staging"
    rows: dict[str, Any] = {}

    async def _scenario(db: Database) -> None:
        rows["row"] = await cli.run_backup(
            db,
            kind="full",
            staging=staging,
            pq_bin=pq_bin,
            dsn=api_db,
            owner="test-catalog",
            retention_days=30,
        )

    _run(api_db, _scenario)
    row = rows["row"]
    assert row["state"] == "succeeded"
    # 默认不配置 catalog：逐字节与旧行为一致，证据为 None
    assert row["catalog"] is None


def test_run_backup_with_catalog_promotes_and_mirrors(api_db: str, tmp_path: Path) -> None:
    pq_bin = _require_tools()
    staging = tmp_path / "staging"
    catalog = _catalog(tmp_path)
    rows: dict[str, Any] = {}

    async def _scenario(db: Database) -> None:
        rows["row"] = await cli.run_backup(
            db,
            kind="full",
            staging=staging,
            pq_bin=pq_bin,
            dsn=api_db,
            owner="test-catalog",
            retention_days=30,
            catalog=catalog,
        )

    _run(api_db, _scenario)
    row = rows["row"]
    assert row["state"] == "succeeded"
    evidence = row["catalog"]
    assert evidence is not None
    assert set(evidence) == {
        "generation_id",
        "manifest_hash",
        "state",
        "usable",
        "checked_at",
        "entries_total",
        "entries_ok",
        "head_sequence",
    }
    assert evidence["usable"] is True and evidence["state"] == "verified"
    assert evidence["head_sequence"] == 1
    # 文件 catalog 的真值：HEAD 已推进到这一代
    assert catalog.head()["generation_id"] == evidence["generation_id"]

    async def _mirror(db: Database) -> None:
        mirror = await ledger.catalog_generation(db, evidence["generation_id"])
        assert mirror is not None
        assert mirror["usable"] is True
        assert mirror["state"] == "verified"
        assert int(mirror["head_sequence"]) == 1
        assert mirror["manifest_hash"] == evidence["manifest_hash"]
        # 真值在文件侧，镜像只是台账：这里只核字段一致，不把镜像当真相
        assert mirror["checked_at"] is not None

    _run(api_db, _mirror)