"""审计 B19：解压后预算 + 后台校验异常不得遗留 validating。

审计原文（`docs/impl/full-repository-audit-2026-12-06.md:214`）：「JSONL 以压缩 byte_size
而非实际解压累计字节作预算，CSV 循环亦未累计总量；API to_thread 解析且回调只 discard，
异常可遗留 validating」，证据位置 `dfc/services/meta/file_input.py:1015-1069`。
"""

from __future__ import annotations

import asyncio
import gzip
import json
import pathlib

import pytest

from dfc.services.meta import file_input as fi


LIMIT = 4096


@pytest.fixture(autouse=True)
def _small_budget(monkeypatch):
    monkeypatch.setattr(fi, "MAX_VALIDATE_BYTES", LIMIT)


def _gzip(path: pathlib.Path, payload: bytes) -> pathlib.Path:
    target = path.with_suffix(path.suffix + ".gz")
    with gzip.open(target, "wb") as handle:
        handle.write(payload)
    return target


def test_csv_budget_counts_inflated_bytes(tmp_path):
    """压缩后很小、解压后远超限额的 CSV 必须被拒（原先按压缩字节判 → 放行）。"""
    # 高度重复的内容：解压后远超限额，压缩后很小（这才是「按压缩字节判预算」的漏点）。
    body = "id,name\n" + "1," + "a" * 60 + "\n" * 0
    payload = ("id,name\n" + ("1," + "a" * 60 + "\n") * 2000).encode("utf-8")
    assert len(payload) > LIMIT * 4, "夹具本身没超过限额，测不到东西"
    path = _gzip(tmp_path / "big.csv", payload)
    assert path.stat().st_size < LIMIT, f"压缩后 {path.stat().st_size} 不小于限额，测的是另一条分支"

    schema, message = fi._validate_file(
        path, "csv", "gzip", {}, path.stat().st_size
    )
    assert schema is None, "解压后超过预算的 CSV 不该通过校验"
    assert message and "解压后" in message, message


def test_csv_within_budget_still_passes(tmp_path):
    payload = b"id,name\n1,a\n2,b\n"
    path = _gzip(tmp_path / "ok.csv", payload)
    schema, message = fi._validate_file(path, "csv", "gzip", {}, path.stat().st_size)
    assert message is None, message
    assert [column["name"] for column in schema["columns"]] == ["id", "name"]


def test_jsonl_budget_samples_by_inflated_bytes(tmp_path):
    """压缩后很小、解压后超限的 JSONL 必须按解压字节截断并标 sampled。"""
    rows = 3000
    line = json.dumps({"id": 1, "name": "a" * 60}, ensure_ascii=False) + "\n"
    payload = (line * rows).encode("utf-8")
    assert len(payload) > LIMIT * 4, "夹具本身没超过限额"
    path = _gzip(tmp_path / "big.jsonl", payload)
    assert path.stat().st_size < LIMIT, f"压缩后 {path.stat().st_size} 不小于限额"

    schema, message = fi._validate_file(path, "jsonl", "gzip", {}, path.stat().st_size)
    assert message is None, message
    assert schema["sampled"] is True, "解压后超过预算却没标 sampled（说明按压缩字节判了预算）"
    assert schema["row_count"] < rows, f"读取没有被预算截住：{schema['row_count']} 行"


def test_jsonl_truncation_keeps_whole_lines(tmp_path):
    rows = 3000
    payload = ((json.dumps({"id": 1}) + "\n") * rows).encode("utf-8")
    path = _gzip(tmp_path / "lines.jsonl", payload)
    schema, message = fi._validate_file(path, "jsonl", "gzip", {}, path.stat().st_size)
    assert message is None, "截断落在半行上被当成坏 JSON 拒掉了"
    assert schema["sampled"] is True


class _Db:
    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple]] = []

    async def execute(self, sql: str, params: tuple = ()) -> int:
        self.calls.append((" ".join(str(sql).split()), params))
        return 1


@pytest.fixture()
def validating(monkeypatch, tmp_path):
    content = tmp_path / "content.bin"
    content.write_bytes(b"id\n1\n")

    async def _require(*_a, **_k):
        return {
            "id": "f1",
            "ds_id": "ds1",
            "filename": "a.csv",
            "format": "csv",
            "compression": "none",
            "parse_options": {},
            "byte_size": 5,
            "sha256": "a" * 64,
            "state": fi.STATE_VALIDATING,
            "rev": 1,
        }

    async def _record(*_a, **_k):
        return None

    monkeypatch.setattr(fi, "content_path", lambda input_id: content)
    monkeypatch.setattr(fi, "_require_input", _require)
    monkeypatch.setattr(fi.audit_service, "record_for", _record)
    return content


def test_background_parse_crash_marks_failed(monkeypatch, validating):
    """解析线程抛出未预期异常（磁盘读失败等）时，客户不能只看到一个永远 validating。"""
    monkeypatch.setattr(
        fi, "_validate_file", lambda *_a, **_k: (_ for _ in ()).throw(OSError(5, "I/O error"))
    )
    db = _Db()
    asyncio.run(fi._validate_in_background(db, user=None, ds_id="ds1", input_id="f1"))

    writes = [(sql, params) for sql, params in db.calls if sql.startswith("UPDATE")]
    assert writes, "后台校验异常后什么都没写，行会永远停在 validating"
    sql, params = writes[-1]
    assert params[0] == fi.STATE_FAILED, params[0]
    assert fi.STATE_VALIDATING in params, "写回必须 CAS 在 validating 上"
    assert "manifest_hash" not in sql, "异常路径不能提交清单"


def test_background_parse_crash_is_bounded_one_write(monkeypatch, validating):
    monkeypatch.setattr(
        fi,
        "_validate_file",
        lambda *_a, **_k: (_ for _ in ()).throw(RuntimeError("boom")),
    )
    db = _Db()
    asyncio.run(fi._validate_in_background(db, user=None, ds_id="ds1", input_id="f1"))
    assert len([1 for sql, _p in db.calls if sql.startswith("UPDATE")]) == 1
