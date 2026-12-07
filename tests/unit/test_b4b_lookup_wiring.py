"""B4：维表解析器的运行期接线（lead m03487）。

分工（C.2.4.3 / R19）：`LookupOp` 不做 IO，解析器由资源层
（`dfc/services/resource/lookup.py`，b3 已交付）给，签名是
`MaterializedLookupResolver.lookup(base, table, key)` 与
`build_resolver(db, version_id, *, base, table, key_column)`；本文件用桩把「接线与失败口径」钉住：

* 没有 provider、`base` 没冻结、资源没索引、解析器返回 `None` / 非行集 —— 全部
  **明确失败**（`LookupUnavailable` 带 `lookup_*` kind），不退化成空维表；
* 父进程 `serve_lookup_call` 与子进程 `BlockingLookupBridge` 的帧往返（子进程不连
  PG，见 §3.6.3，所以一次 lookup 必须走 IPC）；
* 走 `compile_chain(..., lookup=router)` 时算子真的拿到补列值。
"""

from __future__ import annotations

import asyncio
from collections import deque
from typing import Any

import pytest

from dfc.runtime.operators.chain import compile_chain
from dfc.runtime.operators.types import Schema
from dfc.runtime.step.plan import StepPlan, TransformPlan
from dfc.runtime.worker import ipc, lookup
from rt_ports import PORTS


def _pin(
    version: str = "rv-1",
    resource: str = "rs-1",
    *,
    base: str = "dim_customer",
    table: str = "customer",
) -> dict[str, str]:
    """一条精确四键冻结绑定（设计 `数织云DFC架构设计.md:320`）。"""
    return {"version_id": version, "resource_id": resource, "base": base, "table": table}

_LOOKUP_SPEC: dict[str, Any] = {
    "op": "lookup",
    "base": "dim_customer",
    "table": "customer",
    "key": "customer_id",
    "column": "region",
    "to": "region",
    "type": "string",
}

_FIELDS = [
    {"name": "customer_id", "type": "int"},
    {"name": "amount", "type": "int"},
]


class _Provider:
    """桩解析器：`lookup(version_id, base, table, key) -> [row]`（与 b3 三参口径对齐）。"""

    def __init__(self, rows: Any = None, *, error: Exception | None = None) -> None:
        self.rows = rows if rows is not None else [{"region": "east"}]
        self.error = error
        self.calls: list[tuple[str, str, str, Any]] = []

    def lookup(self, version_id: str, base: str, table: str, key: Any) -> Any:
        self.calls.append((version_id, base, table, key))
        if self.error is not None:
            raise self.error
        return self.rows


def _plan() -> StepPlan:
    return StepPlan(
        execution_id="e1",
        step_id="s1",
        trace_id="t1",
        worker="w1",
        transform=TransformPlan(execution_id="e1", step_id="s1", operators=[dict(_LOOKUP_SPEC)]),
    )


def _router(rows: Any = None, *, pins: dict[str, Any] | None = None) -> lookup.LookupRouter:
    return lookup.LookupRouter(
        _Provider(rows), pins if pins is not None else {"dim_customer": _pin()}
    )


class _Pipe:
    """最小管道：子进程侧 `send_bytes` 交给「父进程」处理，应答进队列等 `recv_bytes`。"""

    def __init__(self, router: lookup.LookupRouter | None) -> None:
        self.router = router
        self.queue: deque[bytes] = deque()
        self.calls = 0

    def send_bytes(self, raw: bytes) -> None:
        frame = ipc.decode_frame(raw)
        if frame["type"] != ipc.FRAME_LOOKUP_CALL:
            raise AssertionError(f"桥只应发 lookup_call，实际 {frame['type']}")
        self.calls += 1
        reply = asyncio.run(lookup.serve_lookup_call(self.router, frame.get("data") or {}))
        self.queue.append(ipc.encode_frame(reply))

    def recv_bytes(self) -> bytes:
        if not self.queue:
            raise EOFError("父进程已关闭")
        return self.queue.popleft()


# ---------------------------------------------------------------------------
# 父进程侧：拿不到解析器 / 没冻结 / 没索引，都要明确失败
# ---------------------------------------------------------------------------
def test_router_without_provider_fails_explicitly() -> None:
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        lookup.build_router(_plan(), provider=None)
    assert excinfo.value.kind == lookup.KIND_RESOLVER_ABSENT
    assert "provider" in excinfo.value.message


def test_unknown_base_is_unfrozen_not_empty_table() -> None:
    router = lookup.LookupRouter(_Provider(), pins={})
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        router("dim_other", "customer", 1)
    assert excinfo.value.kind == lookup.KIND_UNFROZEN
    assert "没有冻结到资源版本" in excinfo.value.message


def test_router_passes_the_frozen_version_and_returns_rows() -> None:
    provider = _Provider([{"region": "east"}, {"region": "north"}])
    router = lookup.LookupRouter(provider, {"dim_customer": _pin("rv-9", "rs-9")})
    assert router("dim_customer", "customer", 1) == [{"region": "east"}, {"region": "north"}]
    assert provider.calls == [("rv-9", "dim_customer", "customer", 1)]
    assert router.calls == 1


def test_provider_none_result_is_a_protocol_error() -> None:
    router = lookup.LookupRouter(_Provider(rows=None), {"dim_customer": _pin()})
    # rows=None 会被桩当成「默认行」；这里显式让 provider 返回 None
    router.provider = _Provider()
    router.provider.rows = None
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        router("dim_customer", "customer", 1)
    assert excinfo.value.kind == lookup.KIND_PROTOCOL


def test_provider_index_marker_is_reported_as_index_absent() -> None:
    router = lookup.LookupRouter(
        _Provider(error=RuntimeError("resource rv-1 table customer: index_absent")),
        {"dim_customer": _pin()},
    )
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        router("dim_customer", "customer", 1)
    assert excinfo.value.kind == lookup.KIND_INDEX_ABSENT


def test_resolver_factory_returns_the_resource_layer_builder() -> None:
    """b3 已交付：工厂拿到的就是 `dfc/services/resource/lookup.py::build_resolver`。"""
    from dfc.services.resource import lookup as resource_lookup

    # ports 把它挂成 `_Lookup` 的成员，取到的是 bound method；按底层函数比身份。
    assert lookup.resolver_factory(PORTS).__func__ is resource_lookup.build_resolver


def test_resource_layer_reason_is_translated_to_our_kind() -> None:
    """资源层的 `LookupUnavailable(reason)` 是单参、与本模块同类不同参，必须翻译。"""

    class _Reason(Exception):  # 形状同 b3 的类：只有 `reason`
        def __init__(self, reason: str) -> None:
            super().__init__(reason)
            self.reason = reason

    def factory(db: Any, version: str, *, resource_id: str = "", **_: Any) -> Any:
        raise _Reason("这个冻结版本没有冻结任何 lookup 索引（物化时未声明 index_specs）")

    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        asyncio.run(
            lookup.open_provider(
                None, [_pin()], ports=PORTS, factory=factory
            )
        )
    assert excinfo.value.kind == lookup.KIND_INDEX_ABSENT
    assert "rv-1" in excinfo.value.message


def test_open_provider_treats_missing_version_row_as_unfrozen() -> None:
    """`build_resolver` 返回 None 的含义是「版本行不存在」，不是「有版本但没索引」。"""
    def factory(db: Any, version: str, *, resource_id: str = "", **_: Any) -> Any:
        return None

    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        asyncio.run(
            lookup.open_provider(
                None, [_pin()], ports=PORTS, factory=factory
            )
        )
    assert excinfo.value.kind == lookup.KIND_UNFROZEN
    assert "查不到" in excinfo.value.message


def test_binding_without_resource_id_is_refused_before_any_io() -> None:
    """只给版本号的绑定必须当场拒绝：资源层要求「资源号 + 版本号」一起查。"""
    built: list[str] = []

    def factory(db: Any, version: str, *, resource_id: str = "", **_: Any) -> Any:
        built.append(version)
        return object()

    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        asyncio.run(lookup.open_provider(None, ["rv-1"], ports=PORTS, factory=factory))
    assert excinfo.value.kind == lookup.KIND_UNFROZEN
    assert "resource_id" in excinfo.value.message
    assert built == []  # 拒绝发生在打开解析器之前，不留半开的产物句柄


def test_open_provider_dispatches_by_version() -> None:
    built: list[str] = []

    def factory(db: Any, version: str, *, resource_id: str = "", **_: Any) -> Any:
        built.append(version)
        return type(
            "R", (), {"lookup": lambda self, base, table, key: [{"v": version}]}
        )()

    provider = asyncio.run(
        lookup.open_provider(
            None,
            [
                _pin("rv-1", "rs-1"),
                _pin("rv-2", "rs-2"),
            ],
            ports=PORTS,
            factory=factory,
        )
    )
    assert sorted(built) == ["rv-1", "rv-2"]  # 并发打开，顺序不保证
    assert provider.lookup("rv-2", "dim_customer", "customer", 1) == [{"v": "rv-2"}]
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        provider.lookup("rv-3", "dim_customer", "customer", 1)
    assert excinfo.value.kind == lookup.KIND_UNFROZEN


# ---------------------------------------------------------------------------
# 子进程侧桥：一次 lookup = 一次 IPC 往返
# ---------------------------------------------------------------------------
def test_bridge_roundtrip_returns_rows_from_parent() -> None:
    pipe = _Pipe(_router([{"region": "east"}]))
    bridge = lookup.BlockingLookupBridge(pipe, step_id="s1")
    assert bridge("dim_customer", "customer", 1) == [{"region": "east"}]
    assert pipe.calls == 1


def test_bridge_surfaces_parent_refusal_kind() -> None:
    pipe = _Pipe(lookup.LookupRouter(_Provider(), pins={}))
    bridge = lookup.BlockingLookupBridge(pipe, step_id="s1")
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        bridge("dim_customer", "customer", 1)
    assert excinfo.value.kind == lookup.KIND_UNFROZEN


def test_bridge_without_router_reports_absent() -> None:
    bridge = lookup.BlockingLookupBridge(_Pipe(None), step_id="s1")
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        bridge("dim_customer", "customer", 1)
    assert excinfo.value.kind == lookup.KIND_RESOLVER_ABSENT


def test_bridge_reports_broken_pipe() -> None:
    class _Dead:
        def send_bytes(self, raw: bytes) -> None:
            raise OSError("管道已关闭")

        def recv_bytes(self) -> bytes:  # pragma: no cover - 不会被调用
            raise AssertionError("不应读")

    bridge = lookup.BlockingLookupBridge(_Dead(), step_id="s1")
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        bridge("dim_customer", "customer", 1)
    assert excinfo.value.kind == lookup.KIND_BRIDGE_BROKEN


# ---------------------------------------------------------------------------
# 端到端：算子链真的拿到补列值
# ---------------------------------------------------------------------------
def test_lookup_op_gets_columns_through_the_router() -> None:
    schema = Schema.from_json([dict(item) for item in _FIELDS])
    chain = compile_chain([dict(_LOOKUP_SPEC)], schema, lookup=_router([{"region": "east"}]))
    out, out_schema = chain.run([{"customer_id": 1, "amount": 10}]), chain.output_schema
    assert out == [{"customer_id": 1, "amount": 10, "region": "east"}]
    assert "region" in [field.name for field in out_schema.fields]


def test_open_provider_awaits_an_async_builder() -> None:
    """b3 的 `build_resolver` 是 `async def`：`open_provider` 必须 await 它。"""

    async def factory(db: Any, version: str, *, resource_id: str = "", **_: Any) -> Any:
        return type("R", (), {"lookup": lambda self, base, table, key: [{"v": version}]})()

    provider = asyncio.run(
        lookup.open_provider(
            None,
            [_pin("rv-9", "rs-9")],
            ports=PORTS,
            factory=factory,
        )
    )
    assert provider.lookup("rv-9", "dim_customer", "customer", 1) == [{"v": "rv-9"}]
