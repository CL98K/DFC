"""`dfc/services/system/wal_continuity.py` 与 `dfc/cli/backup.py` WAL 采集的单测。

覆盖点（task-137 / 设计 §6.1 备份链、§6.3 恢复）：
- LSN 文本与 64 位整数互转（含半段溢出、非十六进制、布尔、负数等拒收）；
- 区间方向：`checkpoint_lsn <= start_lsn`，反向视为证据被改写 → 拒；
- timeline 不一致 → 拒；`expected_timeline=None` 不做比对；
- 旧记录兼容：无 `wal`、缺 `start_lsn`/`checkpoint_lsn`、采集失败（`error`）→ 跳过而
  不是拒（跳过 ≠ 通过，结论里 `skipped=True`）；
- 采集侧：两条只读查询任一条失败都只写 `error`，绝不抛，不拖住备份；
- 恢复闸门：不连续一律 `BackupFailure("wal_discontinuous")`；
- catalog 侧：`extra.wal` 真的进了签名 manifest，且能原样读回来校验。

注意：这里不断言「真 WAL 归档/按 LSN 做时间点恢复」，那两件事本仓库未实现。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from pathlib import Path

import pytest

from dfc.cli import backup as cli
from dfc.services.system import backup_catalog, wal_continuity

GOOD = {
    "start_lsn": "1A/2B3C",
    "checkpoint_lsn": "1A/2A00",
    "timeline": 1,
    "collected_at": "2026-01-01T00:00:00Z",
    "in_recovery": False,
    "error": None,
}


# --------------------------------------------------------------------------- #
# LSN 编解码
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    "text, number",
    [
        ("0/0", 0),
        ("0/1", 1),
        ("1/0", 1 << 32),
        ("0/FFFFFFFF", (1 << 32) - 1),
        ("FFFFFFFF/FFFFFFFF", (1 << 64) - 1),
        ("1A/2B3C", (0x1A << 32) | 0x2B3C),
    ],
)
def test_lsn_roundtrip(text: str, number: int) -> None:
    assert wal_continuity.lsn_to_int(text) == number
    assert wal_continuity.int_to_lsn(number) == text


def test_lsn_to_int_accepts_integers_and_lowercase() -> None:
    assert wal_continuity.lsn_to_int(5) == 5
    assert wal_continuity.lsn_to_int("1a/2b3c") == (0x1A << 32) | 0x2B3C
    assert wal_continuity.lsn_to_int(" 1A/2B3C ") == (0x1A << 32) | 0x2B3C


@pytest.mark.parametrize(
    "bad",
    [
        "",
        "   ",
        "1",
        "1/",
        "/1",
        "1/2/3",
        "GG/1",
        "1/GG",
        "0x1/1",
        "1/100000000",  # 低半段超 32 位
        "-1/0",
        2**64,
        -1,
        True,
        None,
        1.5,
        b"1/2",
    ],
)
def test_lsn_to_int_rejects(bad: object) -> None:
    with pytest.raises(ValueError):
        wal_continuity.lsn_to_int(bad)


@pytest.mark.parametrize("bad", [-1, 2**64, True, "1/2", None, 1.5])
def test_int_to_lsn_rejects(bad: object) -> None:
    with pytest.raises(ValueError):
        wal_continuity.int_to_lsn(bad)


# --------------------------------------------------------------------------- #
# 区间校验
# --------------------------------------------------------------------------- #
def test_verify_interval_accepts_sound_evidence() -> None:
    result = wal_continuity.verify_interval(GOOD)
    assert result["ok"] is True
    assert result["skipped"] is False
    assert result["reason"] == "ok"
    assert result["start_lsn"] == "1A/2B3C"
    assert result["checkpoint_lsn"] == "1A/2A00"
    assert result["timeline"] == 1
    assert result["interval_empty"] is False
    assert result["wal_bytes"] == 0x13C


def test_verify_interval_marks_empty_interval_but_passes() -> None:
    """start == checkpoint 不是错误：备份正好落在 checkpoint 之后、尚无新 WAL。"""
    result = wal_continuity.verify_interval(
        {"start_lsn": "1A/2B3C", "checkpoint_lsn": "1A/2B3C", "timeline": 1}
    )
    assert result["ok"] is True
    assert result["interval_empty"] is True
    assert result["wal_bytes"] == 0


def test_verify_interval_rejects_reversed_interval() -> None:
    bad = dict(GOOD, start_lsn="1A/2A00", checkpoint_lsn="1A/2B3C")
    with pytest.raises(wal_continuity.WalDiscontinuity) as caught:
        wal_continuity.verify_interval(bad)
    assert caught.value.reason == "reversed_interval"
    assert "1A/2B3C" in caught.value.detail


def test_verify_interval_rejects_timeline_change() -> None:
    with pytest.raises(wal_continuity.WalDiscontinuity) as caught:
        wal_continuity.verify_interval(GOOD, expected_timeline=2)
    assert caught.value.reason == "timeline_changed"


def test_verify_interval_accepts_matching_timeline() -> None:
    assert wal_continuity.verify_interval(GOOD, expected_timeline=1)["timeline"] == 1


def test_verify_interval_skips_when_timeline_absent() -> None:
    record = {key: value for key, value in GOOD.items() if key != "timeline"}
    assert wal_continuity.verify_interval(record, expected_timeline=7)["ok"] is True


def test_verify_interval_rejects_malformed_timeline() -> None:
    with pytest.raises(wal_continuity.WalDiscontinuity) as caught:
        wal_continuity.verify_interval(dict(GOOD, timeline="one"))
    assert caught.value.reason == "invalid_timeline"


@pytest.mark.parametrize("bad", ["1A/2B3C", ["start_lsn", "checkpoint_lsn"], 42, object()])
def test_verify_interval_rejects_malformed_evidence(bad: object) -> None:
    with pytest.raises(wal_continuity.WalDiscontinuity) as caught:
        wal_continuity.verify_interval(bad)
    assert caught.value.reason == "malformed_evidence"


def test_verify_interval_rejects_unparsable_lsn() -> None:
    with pytest.raises(wal_continuity.WalDiscontinuity) as caught:
        wal_continuity.verify_interval({"start_lsn": "zz/1", "checkpoint_lsn": "1/1"})
    assert caught.value.reason == "invalid_lsn"


# --------------------------------------------------------------------------- #
# 旧记录兼容 / 采集失败：跳过而不是拒
# --------------------------------------------------------------------------- #
def test_verify_interval_skips_without_evidence() -> None:
    result = wal_continuity.verify_interval(None)
    assert result["skipped"] is True
    assert result["ok"] is True
    assert result["reason"] == "no_evidence"


@pytest.mark.parametrize(
    "record",
    [
        {"start_lsn": "1A/2B3C"},
        {"checkpoint_lsn": "1A/2A00"},
        {"start_lsn": None, "checkpoint_lsn": None},
        {"start_lsn": "", "checkpoint_lsn": ""},
    ],
)
def test_verify_interval_skips_incomplete_evidence(record: dict) -> None:
    result = wal_continuity.verify_interval(record)
    assert result["skipped"] is True
    assert result["reason"] == "incomplete"


def test_verify_interval_skips_when_collection_failed() -> None:
    record = dict(GOOD, start_lsn=None, checkpoint_lsn=None, error="权限不足")
    result = wal_continuity.verify_interval(record)
    assert result["skipped"] is True
    assert result["reason"] == "collection_failed"
    assert "权限不足" in result["detail"]


def test_evidence_from_manifest_shapes() -> None:
    assert wal_continuity.evidence_from_manifest({"extra": {"wal": GOOD}}) == GOOD
    assert wal_continuity.evidence_from_manifest({"entries": []}) is None
    assert wal_continuity.evidence_from_manifest({"extra": None}) is None
    assert wal_continuity.evidence_from_manifest({"extra": {"wal": "1A/2B3C"}}) is None
    assert wal_continuity.evidence_from_manifest(None) is None
    assert wal_continuity.evidence_from_manifest("manifest") is None


# --------------------------------------------------------------------------- #
# 采集：失败只记 error，不抛
# --------------------------------------------------------------------------- #
class _FakeHandle:
    """只实现 `fetch_one`：按 SQL 里的特征子串返回预置行或抛异常。"""

    def __init__(self, *, position=..., checkpoint=...) -> None:
        self._position = position
        self._checkpoint = checkpoint

    async def fetch_one(self, sql: str, params=None):  # noqa: ANN001 - 模仿 Database
        if "pg_control_checkpoint" in sql:
            if isinstance(self._checkpoint, Exception):
                raise self._checkpoint
            return self._checkpoint
        if isinstance(self._position, Exception):
            raise self._position
        return self._position


def _collect(handle) -> dict:
    return asyncio.run(cli.collect_wal_evidence(handle))


def test_collect_wal_evidence_success() -> None:
    handle = _FakeHandle(
        position={"lsn": "1A/2B3C", "in_recovery": False},
        checkpoint={"checkpoint_lsn": "1A/2A00", "timeline": 1},
    )
    evidence = _collect(handle)
    assert evidence["start_lsn"] == "1A/2B3C"
    assert evidence["checkpoint_lsn"] == "1A/2A00"
    assert evidence["timeline"] == 1
    assert evidence["in_recovery"] is False
    assert evidence["error"] is None
    assert isinstance(evidence["collected_at"], str) and evidence["collected_at"]
    assert wal_continuity.verify_interval(evidence)["ok"] is True


def test_collect_wal_evidence_normalizes_pg_padded_lsn() -> None:
    """PG 的 `pg_lsn::text` 会把低 32 位补足 8 位；采集端必须归一后再落库。"""
    handle = _FakeHandle(
        position={"lsn": "15/01B10580", "in_recovery": False},
        checkpoint={"checkpoint_lsn": "15/00173A8D", "timeline": 1},
    )
    evidence = _collect(handle)
    assert evidence["start_lsn"] == "15/1B10580"
    assert evidence["checkpoint_lsn"] == "15/173A8D"
    assert evidence["error"] is None
    verdict = wal_continuity.verify_interval(evidence)
    assert verdict["ok"] is True
    assert verdict["start_lsn"] == evidence["start_lsn"]
    assert "15/1B10580" in verdict["detail"]


def test_collect_wal_evidence_unparseable_lsn_records_error() -> None:
    handle = _FakeHandle(
        position={"lsn": "not-an-lsn", "in_recovery": False},
        checkpoint={"checkpoint_lsn": "0x10/2", "timeline": 1},
    )
    evidence = _collect(handle)
    assert evidence["start_lsn"] is None
    assert evidence["checkpoint_lsn"] is None
    assert "不可解析" in evidence["error"]
    assert wal_continuity.verify_interval(evidence)["skipped"] is True


def test_collect_wal_evidence_checkpoint_denied_keeps_start() -> None:
    handle = _FakeHandle(
        position={"lsn": "1A/2B3C", "in_recovery": True},
        checkpoint=PermissionError("must be superuser"),
    )
    evidence = _collect(handle)
    assert evidence["start_lsn"] == "1A/2B3C"
    assert evidence["checkpoint_lsn"] is None
    assert evidence["in_recovery"] is True
    assert "pg_control_checkpoint" in evidence["error"]
    # 采不全 ⇒ 只能跳过校验，不能因此判「不连续」把备份废掉。
    assert wal_continuity.verify_interval(evidence)["skipped"] is True


def test_collect_wal_evidence_total_failure_still_returns() -> None:
    handle = _FakeHandle(
        position=RuntimeError("连接断了"), checkpoint=RuntimeError("连接断了")
    )
    evidence = _collect(handle)
    assert evidence["start_lsn"] is None
    assert evidence["checkpoint_lsn"] is None
    assert evidence["error"] and "连接断了" in evidence["error"]
    assert "pg_current_wal_lsn" in evidence["error"]


def test_collect_wal_evidence_tolerates_odd_rows() -> None:
    evidence = _collect(_FakeHandle(position=object(), checkpoint={"timeline": "3"}))
    assert evidence["start_lsn"] is None
    assert evidence["timeline"] == 3
    assert "空值" in evidence["error"]


def test_collect_wal_evidence_row_with_nulls() -> None:
    handle = _FakeHandle(
        position={"lsn": None, "in_recovery": None},
        checkpoint={"checkpoint_lsn": None, "timeline": None},
    )
    evidence = _collect(handle)
    assert evidence["start_lsn"] is None
    assert evidence["timeline"] is None
    assert evidence["error"] and "空值" in evidence["error"]


# --------------------------------------------------------------------------- #
# 恢复闸门
# --------------------------------------------------------------------------- #
def test_verify_restore_wal_raises_backup_failure() -> None:
    bad = dict(GOOD, start_lsn="1A/2A00", checkpoint_lsn="1A/2B3C")
    with pytest.raises(cli.BackupFailure) as caught:
        cli.verify_restore_wal(bad)
    assert caught.value.code == "wal_discontinuous"
    assert "reversed_interval" in caught.value.detail


def test_verify_restore_wal_passes_and_passes_through_skip() -> None:
    assert cli.verify_restore_wal(GOOD)["skipped"] is False
    assert cli.verify_restore_wal(None)["skipped"] is True


def test_verify_restore_wal_rejects_other_timeline() -> None:
    with pytest.raises(cli.BackupFailure) as caught:
        cli.verify_restore_wal(GOOD, expected_timeline=9)
    assert caught.value.code == "wal_discontinuous"


# --------------------------------------------------------------------------- #
# catalog：wal 真的随 manifest 签名封存，并且能读回来
# --------------------------------------------------------------------------- #
def test_catalog_manifest_carries_wal_evidence(tmp_path: Path) -> None:
    staging = tmp_path / "staging"
    staging.mkdir()
    payload = b"pg_dump-bytes"
    (staging / "dfc.dump").write_bytes(payload)
    catalog = backup_catalog.open_catalog(tmp_path / "catalog")

    created = catalog.create_generation(
        [
            {
                "kind": "pg_dump",
                "ref": "dfc.dump",
                "sha256": hashlib.sha256(payload).hexdigest(),
                "size_bytes": len(payload),
            }
        ],
        extra={"wal": GOOD},
    )
    manifest = json.loads(Path(created["manifest_path"]).read_text(encoding="utf-8"))
    assert manifest["extra"]["wal"] == GOOD

    verified = catalog.verify_generation(created["generation_id"], root=staging)
    assert verified["usable"] is True

    stored = wal_continuity.evidence_from_manifest(manifest)
    assert stored == GOOD
    result = wal_continuity.verify_interval(stored)
    assert result["ok"] is True and result["skipped"] is False


def test_catalog_manifest_without_wal_is_readable(tmp_path: Path) -> None:
    """旧记录（没有 `extra`）照常可读，校验侧一律按「无证据」跳过。"""
    staging = tmp_path / "staging"
    staging.mkdir()
    payload = b"old-dump"
    (staging / "dfc.dump").write_bytes(payload)
    catalog = backup_catalog.open_catalog(tmp_path / "catalog")
    created = catalog.create_generation(
        [
            {
                "kind": "pg_dump",
                "ref": "dfc.dump",
                "sha256": hashlib.sha256(payload).hexdigest(),
                "size_bytes": len(payload),
            }
        ]
    )
    manifest = json.loads(Path(created["manifest_path"]).read_text(encoding="utf-8"))
    assert "extra" not in manifest
    assert wal_continuity.evidence_from_manifest(manifest) is None
    assert cli.verify_restore_wal(wal_continuity.evidence_from_manifest(manifest))["skipped"]
