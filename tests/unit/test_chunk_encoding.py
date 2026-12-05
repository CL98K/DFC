"""块摘要写入侧的编码版本（迁移 0075 / 架构 `数织云DFC架构设计.md:3505`）。

覆盖三件事：
① `dfc.runtime.step.store.record_chunk` 写库时 `dfc_exec_chunk.encoding_version`
   有值且等于期望版本（列名与占位符必须对齐，错位就等于写错列）；
② 读侧 `dfc.services.exec.chunks._encoding_version` 能取到块账里记下的版本；
③ 历史行该列为 NULL 时仍按「账本未记录版本」隔离，不因为新写入有版本就放宽读侧；
④ 读侧白名单只剩 MessagePack 当前版本（A09：pickle/JSON 旧版本不再「支持」，明确 409）。

纯函数级测试：不连数据库、不起子进程。`record_chunk` 用一个只记录 SQL 与参数的假库。
"""

from __future__ import annotations

import pytest

from dfc.common.errors import ApiError
from dfc.common.rowschema import RowSchema
from dfc.runtime.connectors.base import (
    ENCODING_VERSION,
    LEGACY_ENCODING_VERSION,
    payload_blob,
)
from dfc.runtime.step import store as step_store
from dfc.services.exec import chunks

#: 读侧解码必须绑定的冻结行 schema（§6.3.3：没有 schema 就不许猜列序/类型）
SCHEMA = RowSchema.from_fields(
    [
        {
            "field_id": "id",
            "name": "id",
            "nullable": True,
            "missing": False,
            "type": {"kind": "int64"},
        }
    ]
)


# --------------------------------------------------------------------------- #
# 假库：把 record_chunk 发出去的 SQL 与参数原样留下
# --------------------------------------------------------------------------- #
class _RecordingDb:
    """只实现 `execute` 的最小库对象（`is_remote_store` 缺省为假 → 走本地 SQL 分支）。"""

    def __init__(self) -> None:
        self.calls: list[tuple[str, tuple[object, ...]]] = []

    async def execute(self, sql: str, params: tuple[object, ...] = ()) -> None:
        self.calls.append((sql, tuple(params)))


def _columns_of(sql: str) -> list[str]:
    head = sql.split("INSERT INTO dfc_exec_chunk (", 1)[1]
    return [item.strip() for item in head.split(") VALUES", 1)[0].split(",") if item.strip()]


def _values_of(sql: str) -> list[str]:
    head = sql.split("VALUES (", 1)[1]
    body = head.split("\n        )\n", 1)[0]
    return [item.strip() for item in body.replace("\n", " ").split(",") if item.strip()]


def _row_values(sql: str, params: tuple[object, ...]) -> dict[str, object]:
    """按列名与占位符一一对位，得到「列 → 值」。占位符与列名错位会当场露出来。"""
    columns = _columns_of(sql)
    tokens = _values_of(sql)
    assert len(columns) == len(tokens), f"列数与值数不一致：{columns} vs {tokens}"
    values: dict[str, object] = {}
    index = 0
    for column, token in zip(columns, tokens):
        if token == "%s":
            assert index < len(params), f"占位符比参数多：{column}"
            values[column] = params[index]
            index += 1
        else:
            values[column] = token
    assert index == len(params), f"参数比占位符多：{len(params)} vs {index}"
    return values


async def _record(db: _RecordingDb, **overrides: object) -> dict[str, object]:
    args: dict[str, object] = {
        "execution_id": "exec-1",
        "step_id": "step-1",
        "chunk_id": "chunk-1",
        "kind": "data",
        "payload_sha256": "a" * 64,
        "rows": 3,
        "bytes_": 120,
        "attempt": 1,
        "epoch": 1,
        "trace_id": "trace-1",
        "partition_id": "p-1",
        "chunk_no": 0,
        "output_index": 0,
    }
    args.update(overrides)
    await step_store.record_chunk(db, **args)  # type: ignore[arg-type]
    assert len(db.calls) == 1
    sql, params = db.calls[0]
    return _row_values(sql, params)


# --------------------------------------------------------------------------- #
# ① 写入：该列有值，且等于期望版本
# --------------------------------------------------------------------------- #
def test_record_chunk_writes_encoding_version() -> None:
    """不传版本时落 `ENCODING_VERSION`，绝不能写空串（空 = 读侧按隔离处理）。"""
    import asyncio

    values = asyncio.run(_record(_RecordingDb()))
    assert "encoding_version" in values, "INSERT 的列清单里必须有 encoding_version"
    assert values["encoding_version"] == ENCODING_VERSION
    assert values["encoding_version"] != "", "空串会被读侧当成「未记录版本」"


def test_record_chunk_keeps_explicit_version() -> None:
    """调用方给了版本就按给的写（`utf8-json-v1` 是既有兼容版本，不许被改写成新版本）。"""
    import asyncio

    values = asyncio.run(_record(_RecordingDb(), encoding_version=LEGACY_ENCODING_VERSION))
    assert values["encoding_version"] == LEGACY_ENCODING_VERSION


def test_record_chunk_does_not_overwrite_recorded_version_on_replay() -> None:
    """重放同一块时只补历史 NULL，不把已经记下的版本改写掉。"""
    import asyncio

    db = _RecordingDb()
    asyncio.run(_record(db))
    sql, _ = db.calls[0]
    conflict = sql.split("DO UPDATE SET", 1)[1]
    assert "encoding_version = COALESCE(" in conflict
    assert "dfc_exec_chunk.encoding_version" in conflict


def test_runner_passes_chunk_encoding_version() -> None:
    """执行器写摘要时把块自己的版本透传下去（不是让 store 猜）。"""
    import inspect

    from dfc.runtime.step import runner

    source = inspect.getsource(runner.StepRunner._record_digest)
    assert "encoding_version=chunk.encoding_version" in source


# --------------------------------------------------------------------------- #
# ② 读侧：块账记下的版本能被取到
# --------------------------------------------------------------------------- #
def test_read_side_picks_recorded_version() -> None:
    """`_encoding_version` 取第一个非空候选：块账版本优先于计划版本。"""
    assert chunks._encoding_version(ENCODING_VERSION) == ENCODING_VERSION
    assert chunks._encoding_version(ENCODING_VERSION, LEGACY_ENCODING_VERSION) == ENCODING_VERSION
    assert chunks._encoding_version(None, LEGACY_ENCODING_VERSION) == LEGACY_ENCODING_VERSION
    assert chunks._encoding_version("  ", ENCODING_VERSION) == ENCODING_VERSION


# --------------------------------------------------------------------------- #
# ③ 历史 NULL 行：仍按「未记录版本」隔离
# --------------------------------------------------------------------------- #
def test_null_version_still_isolated() -> None:
    """历史行 `encoding_version IS NULL` → 版本为空 → 解码按隔离处理，不猜格式。"""
    assert chunks._encoding_version(None, "", None) == ""
    with pytest.raises(ApiError) as excinfo:
        chunks._decode(b"\x80\x05payload", "", "1", SCHEMA)
    assert excinfo.value.err == "execution.chunk_encoding_unsupported"
    assert "未记录编码版本" in excinfo.value.message


def test_supported_versions_are_messagepack_only() -> None:
    """A09：白名单只剩 MessagePack 当前版本，历史 pickle/JSON 版本不许再算「支持」。"""
    assert chunks.SUPPORTED_ENCODING_VERSIONS == (ENCODING_VERSION,)
    assert LEGACY_ENCODING_VERSION not in chunks.SUPPORTED_ENCODING_VERSIONS


def test_legacy_version_payload_is_rejected_with_409() -> None:
    """历史版本行 → 409 execution.chunk_encoding_unsupported，不试解它的字节。"""
    blob = payload_blob([{"id": 1}], SCHEMA)
    with pytest.raises(ApiError) as excinfo:
        chunks._decode(blob, LEGACY_ENCODING_VERSION, "7", SCHEMA)
    assert excinfo.value.err == "execution.chunk_encoding_unsupported"
    assert "不受支持" in excinfo.value.message


def test_corrupt_messagepack_payload_is_isolated_not_409() -> None:
    """当前版本但字节损坏 → 返回 `_DECODE_FAILED`（后续按内容取不到隔离），不误报成版本不支持。"""
    assert chunks._decode(b"\x92\xb3truncated", ENCODING_VERSION, "8", SCHEMA) is chunks._DECODE_FAILED


def test_payload_without_frozen_schema_is_isolated() -> None:
    """取不到冻结行 schema → 同样按「内容取不到」隔离，绝不猜列序去解。"""
    blob = payload_blob([{"id": 1}], SCHEMA)
    assert chunks._decode(blob, ENCODING_VERSION, "9", None) is chunks._DECODE_FAILED
