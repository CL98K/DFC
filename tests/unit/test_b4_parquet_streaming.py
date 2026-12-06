"""O06 回归：parquet 读取必须流式分批，不能整文件读入内存。

审计条目（`docs/impl/full-repository-audit-2026-12-06.md` §13 O06）：
`dfc/runtime/connectors/file.py:326` 用 `pq.read_table(self.path)` 把整个文件读成一张表，
再 `to_batches(max_chunksize=2048)` 切片；`_read_rows(limit=1)`（probe/describe 走这条）
也照样先吃下整个文件——文件输入动辄几百 MB，probe 就能把 worker 打爆。

要求是「流式」：用 `pq.ParquetFile(path).iter_batches(batch_size=...)`，上游
`_read_rows` 达到 limit 就 break，生成器不再继续拉批。
"""

from __future__ import annotations

import sys
import types

import pytest

from dfc.runtime.connectors.file import FileConnector


class _Batch:
    def __init__(self, rows: list[dict]) -> None:
        self._rows = rows

    def to_pylist(self) -> list[dict]:
        return list(self._rows)


class _FakeParquetFile:
    """假 `pq.ParquetFile`：记录被拉取的批次数，`iter_batches` 是惰性生成器。"""

    instances: list["_FakeParquetFile"] = []
    batches: list[list[dict]] = [
        [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}],
        [{"id": 3, "name": "c"}],
    ]

    def __init__(self, path: str) -> None:
        self.path = path
        self.batch_size: int | None = None
        self.pulled = 0
        _FakeParquetFile.instances.append(self)

    def iter_batches(self, batch_size: int = 65536):  # noqa: ANN201 - 与 pyarrow 同形
        self.batch_size = batch_size
        for rows in _FakeParquetFile.batches:
            self.pulled += 1
            yield _Batch(rows)


def _install_fake_pyarrow(monkeypatch: pytest.MonkeyPatch) -> None:
    def _read_table(path: str):  # pragma: no cover - 被调用就是回归
        raise AssertionError("parquet 读取用了 pq.read_table：整文件读入内存（O06）")

    parquet = types.ModuleType("pyarrow.parquet")
    parquet.read_table = _read_table
    parquet.ParquetFile = _FakeParquetFile
    pyarrow = types.ModuleType("pyarrow")
    pyarrow.parquet = parquet
    monkeypatch.setitem(sys.modules, "pyarrow", pyarrow)
    monkeypatch.setitem(sys.modules, "pyarrow.parquet", parquet)


def _connector(tmp_path) -> FileConnector:
    path = tmp_path / "data.parquet"
    path.write_bytes(b"PAR1-not-really-parquet")
    connector = FileConnector()
    connector.connect({"storage_ref": str(path)}, "")
    return connector


def test_probe_streams_batches_instead_of_reading_whole_file(tmp_path, monkeypatch) -> None:
    _install_fake_pyarrow(monkeypatch)
    _FakeParquetFile.instances.clear()
    connector = _connector(tmp_path)

    result = connector.probe()

    assert result.ok is True
    assert _FakeParquetFile.instances, "没有用 pq.ParquetFile 打开文件"
    opened = _FakeParquetFile.instances[-1]
    assert opened.batch_size is not None and opened.batch_size > 0
    assert opened.pulled == 1, "probe 只要一行却拉取了多批：流式没有生效"


def test_read_rows_sees_all_batches_when_limit_allows(tmp_path, monkeypatch) -> None:
    _install_fake_pyarrow(monkeypatch)
    _FakeParquetFile.instances.clear()
    connector = _connector(tmp_path)

    rows = connector._read_rows(limit=10)

    assert rows == [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}, {"id": 3, "name": "c"}]
