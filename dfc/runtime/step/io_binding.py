# -*- coding: utf-8 -*-
"""冻结 I/O 接线表的运行期取用入口（架构 §4.2.1）。

构建期把每个声明了 `spec.structure` + `spec.mapping` 的节点收敛成
`io_contract.io_wiring` 里的条目（`dfc/runtime/io_adapter.py::io_wiring`）。
执行期连接器/步骤层只按 `node_id` 取出那一条冻结声明，再交给
`adapt_input` / `adapt_output`：

* 不回读模型行（模型可能已经改了，运行期必须只认冻结副本）；
* 也不重新猜映射 —— 条目缺失就是缺失，明确报错而不是退化成「原样传」。

这一层与 `io_adapter` 的分工：`io_adapter` 负责「给定声明怎么适配」，
这里负责「去哪拿声明、拿不到怎么办」。
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from dfc.runtime.io_adapter import adapt_input, adapt_output

WIRING_KEY = "io_wiring"


class IoBindingError(Exception):
    """取冻结接线表失败（合同缺失/形状不对/节点没声明 I/O）。"""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


def _wiring_items(contract: Any) -> list[Mapping[str, Any]]:
    if not isinstance(contract, Mapping):
        raise IoBindingError("io_binding_invalid", f"io_contract 必须是对象，实际 {type(contract).__name__}")
    raw = contract.get(WIRING_KEY)
    if raw is None:
        return []
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        raise IoBindingError("io_binding_invalid", f"{WIRING_KEY} 必须是数组，实际 {type(raw).__name__}")
    items: list[Mapping[str, Any]] = []
    for entry in raw:
        if not isinstance(entry, Mapping):
            raise IoBindingError("io_binding_invalid", f"{WIRING_KEY} 的元素必须是对象")
        node_id = entry.get("node_id")
        if not isinstance(node_id, str) or not node_id:
            raise IoBindingError("io_binding_invalid", f"{WIRING_KEY} 的元素缺少 node_id")
        items.append(entry)
    return items


def bindings_by_node(contract: Any) -> dict[str, Mapping[str, Any]]:
    """`node_id → 冻结接线条目`；重复 node_id 视为合同坏了（后者不得覆盖前者）。"""
    result: dict[str, Mapping[str, Any]] = {}
    for entry in _wiring_items(contract):
        node_id = str(entry["node_id"])
        if node_id in result:
            raise IoBindingError("io_binding_invalid", f"节点 {node_id} 在 {WIRING_KEY} 里出现了多次")
        result[node_id] = entry
    return result


def has_binding(contract: Any, node_id: str) -> bool:
    return node_id in bindings_by_node(contract)


def binding_for(contract: Any, node_id: str) -> Mapping[str, Any]:
    """取某节点的冻结 I/O 声明。没有声明就是 `io_binding_missing`，不返回 None 让调用方猜。"""
    found = bindings_by_node(contract).get(node_id)
    if found is None:
        raise IoBindingError(
            "io_binding_missing",
            f"冻结包里节点 {node_id} 没有 I/O 声明（structure/mapping）："
            "运行期不能自己猜映射，请回到建模侧补声明并重新发布",
        )
    return found


def rows_in(binding: Mapping[str, Any], value: Any) -> list[dict[str, Any]]:
    """外部值 → 内部二维行（按冻结声明，`one` 一行、`many` 逐元素成行并保序）。"""
    return adapt_input(binding.get("structure"), binding.get("mapping"), value)


def value_out(binding: Mapping[str, Any], rows: Sequence[Mapping[str, Any]]) -> Any:
    """内部二维行 → 外部值（`one` 必须恰好一行；`many` 按冻结 record_path 组装）。"""
    return adapt_output(binding.get("structure"), binding.get("mapping"), rows)
