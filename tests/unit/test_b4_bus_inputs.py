"""B4：下游 step 从总线消费上游 DATA 块（R01）。

审查发现（`docs/impl/full-repository-audit-2026-12-06.md` §2 R01）：`_BusInputs.__init__`
没有 `row_schema` 字段，而 `_decode` 拿 `self.row_schema` 去解码载荷，`_open_bus_inputs`
也不赋值 —— 第一条 DATA 消息就在解码前 `AttributeError`，总线路径从来没有真正跑通。

这里的用例走**真实入口**（`StepRunner._open_bus_inputs()` → `next_chunk()`），用
`payload_blob` 造出与发布侧同源的载荷与 `HDR_*` 信封头，所以它既验证「能解码」，
也验证「解码出来的行与上游发布的行一致」。全部用隔离假总线，不连 broker、不连库；
每个用例只进一次事件循环（`support.run` 每次 `asyncio.run`，跨循环复用异步生成器
会在上一轮 shutdown 时被关掉）。
"""

from __future__ import annotations

from typing import Any, AsyncIterator

from dfc.common import rowschema
from dfc.runtime.connectors.base import (
    CHUNK_KIND_DATA,
    CHUNK_KIND_EOF,
    ENCODING_VERSION,
    payload_blob,
    payload_digest,
)
from dfc.runtime.step.plan import ChunkLimits, StepPlan, TransformPlan
from dfc.runtime.step.runner import (
    HDR_CHUNK_ID,
    HDR_ENCODING,
    HDR_KIND,
    HDR_ORDINAL,
    HDR_PARTITION,
    HDR_SHA256,
    StepRunner,
)
from support import run

_EXECUTION = "exec-b4-r01"
_UPSTREAM = "step-up"
_STEP = "step-down"


class _ScriptedBus:
    """按脚本回放消息的假总线（只实现被测路径用到的方法）。"""

    backend = "fake"

    def __init__(self, messages: list[tuple[int, bytes, dict[str, Any]]]) -> None:
        self._messages = list(messages)
        self.published: list[tuple[str, bytes, dict[str, Any]]] = []

    def consume(
        self,
        subject: str,
        group: str,
        from_seq: int | None = None,
        *,
        follow: bool = False,
        idle_timeout: float = 1.0,
        batch: int = 64,
    ) -> AsyncIterator[tuple[int, bytes, dict[str, Any]]]:
        async def _gen() -> AsyncIterator[tuple[int, bytes, dict[str, Any]]]:
            for item in self._messages:
                yield item

        return _gen()

    async def publish(self, subject: str, payload: bytes, *, headers: dict[str, Any] | None = None) -> int:
        self.published.append((subject, bytes(payload), dict(headers or {})))
        return len(self.published)

    async def eof(self, subject: str, group: str) -> bool:
        return True

    async def close(self) -> None:
        return None


class _StubDb:
    """`StepRunner` 构造与总线读取路径不碰库；给个空壳就够。"""


def _schema() -> rowschema.RowSchema:
    return rowschema.RowSchema.from_platform_schema(
        [{"name": "i", "type": "int"}, {"name": "s", "type": "string"}]
    )


def _data_message(seq: int, blob: bytes, *, ordinal: int = 0) -> tuple[int, bytes, dict[str, Any]]:
    return (
        seq,
        blob,
        {
            HDR_KIND: CHUNK_KIND_DATA,
            HDR_CHUNK_ID: f"up-{ordinal:06d}",
            HDR_ORDINAL: str(ordinal),
            HDR_ENCODING: ENCODING_VERSION,
            HDR_SHA256: payload_digest(blob),
            HDR_PARTITION: "__single__",
        },
    )


def _eof_message(seq: int) -> tuple[int, bytes, dict[str, Any]]:
    return (seq, b"", {HDR_KIND: CHUNK_KIND_EOF, HDR_CHUNK_ID: "up-eof", HDR_PARTITION: "__single__"})


def _plan(*, upstream: bool = True) -> StepPlan:
    """下游 transform step：入边字段声明来自冻结的算子链（= 上游出边 schema）。"""
    return StepPlan(
        execution_id=_EXECUTION,
        step_id=_STEP,
        transform=TransformPlan(
            execution_id=_EXECUTION,
            step_id=_STEP,
            input_schema={"fields": [{"name": "i", "type": "int"}, {"name": "s", "type": "string"}]},
        ),
        upstream={"step_id": _UPSTREAM} if upstream else None,
        use_bus=True,
    )


def _runner(bus: _ScriptedBus, *, upstream: bool = True) -> StepRunner:
    return StepRunner(_StubDb(), _plan(upstream=upstream), limits=ChunkLimits(), bus=bus)


def test_bus_inputs_decode_first_data_chunk() -> None:
    """总线入边必须能解码上游 DATA 块，且行内容与发布侧一致（R01 回归）。"""
    rows = [{"i": 1, "s": "a"}, {"i": 2, "s": "b"}]
    blob = payload_blob(rows, _schema())
    bus = _ScriptedBus([_data_message(1, blob), _eof_message(2)])

    async def scenario() -> None:
        inputs = await _runner(bus)._open_bus_inputs()
        assert inputs.row_schema is not None, "总线入边没有行 schema，载荷无法解码（R01）"
        chunk = await inputs.next_chunk()
        assert chunk is not None
        assert chunk.kind == CHUNK_KIND_DATA
        assert chunk.rows == rows
        assert chunk.ordinal == 0
        assert chunk.partition_id == "__single__"

    run(scenario)


def test_bus_inputs_sees_eof_after_data() -> None:
    """DATA 之后必须能读到 EOF，而不是在解码上先炸掉。"""
    blob = payload_blob([{"i": 7, "s": "x"}], _schema())
    bus = _ScriptedBus([_data_message(1, blob), _eof_message(2)])

    async def scenario() -> None:
        inputs = await _runner(bus)._open_bus_inputs()
        first = await inputs.next_chunk()
        second = await inputs.next_chunk()
        assert first is not None and first.kind == CHUNK_KIND_DATA
        assert second is not None and second.kind == CHUNK_KIND_EOF

    run(scenario)


def test_bus_inputs_without_upstream_has_no_rows() -> None:
    """没有上游入边（纯 sink step）时立刻没有块可读，且不需要行 schema。"""
    bus = _ScriptedBus([])

    async def scenario() -> None:
        inputs = await _runner(bus, upstream=False)._open_bus_inputs()
        assert await inputs.next_chunk() is None

    run(scenario)
