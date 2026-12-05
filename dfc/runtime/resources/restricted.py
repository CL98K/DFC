"""资源快照的受限反序列化（设计 §9.49「禁止对象执行与通用 pickle.loads 整表恢复」）。

资源快照的**持久格式**仍是 `dfc-resource-pickle5-v1`（pickle protocol 5 的
`list[dict]`，见 `dfc/runtime/resources/codec.py`），设计不要求换格式，要求的是
**读取侧**满足三条：

1. 只接受「行字典的列表」这一种形状，别的形状直接拒绝；
2. 不得执行任意可调用对象——`GLOBAL` 只放行少数不可变标量类型，其余一律拒绝；
3. memo / 栈 / 单值 / 总规模都有界，坏字节或恶意字节只会在有限步数内失败。

为什么不直接 `pickle.loads`：通用 `loads` 会为快照里出现的任意 `GLOBAL` 调用
`__reduce__` / 构造器，等于把「读一份资源」变成「执行快照作者给的代码」。资源
payload 来自刷新链路，属于内部材料，但内部材料也可能被写坏或被人替换，读取侧
按设计不能假定它可信。

放行的标量类型按「资源行里真会出现、且构造没有副作用」取最小集合：
`decimal.Decimal`、`datetime.date/datetime/time/timedelta`、`uuid.UUID`。
出现别的类型是**明确的失败**（`UnsupportedScalar`），不做静默转换。
"""

from __future__ import annotations

import datetime
import decimal
import io
import os
import pickle
import pickletools
import uuid
from typing import Any

#: 单份快照字节上限（默认 512MiB）。超过直接拒绝，不进入反序列化。
MAX_PAYLOAD_BYTES_ENV = "DFC_RESOURCE_PICKLE_MAX_BYTES"
DEFAULT_MAX_PAYLOAD_BYTES = 512 * 1024 * 1024

#: 单个字符串/字节值的上限（列值级），超过视为坏字节。
MAX_SCALAR_BYTES = 64 * 1024 * 1024
#: 解码后结构里的节点总数上限（行 × 列 × 容器），防「小字节大展开」。
MAX_NODES = 20_000_000
#: 允许的 GLOBAL 类：模块 → 类名集合。
_ALLOWED_GLOBALS: dict[str, frozenset[str]] = {
    "decimal": frozenset({"Decimal"}),
    "datetime": frozenset({"date", "datetime", "time", "timedelta", "timezone"}),
    "uuid": frozenset({"UUID"}),
}
#: 直接拒绝的 opcode：持久化引用、扩展注册、旧式实例构造。
_FORBIDDEN_OPS = frozenset(
    {
        pickle.PERSID,
        pickle.BINPERSID,
        pickle.EXT1,
        pickle.EXT2,
        pickle.EXT4,
        pickle.INST,
        pickle.OBJ,
        pickle.NEWOBJ,
        pickle.NEWOBJ_EX,
    }
)


class RestrictedPickleError(ValueError):
    """快照字节不被受限读取器接受。"""


class UnsupportedScalar(RestrictedPickleError):
    """快照里出现了未放行的标量类型。"""

    def __init__(self, module: str, name: str) -> None:
        super().__init__(
            f"资源快照里出现了未放行的类型 {module}.{name}；读取侧只接受行字典里的"
            "标量（str/int/float/bool/None/bytes/Decimal/日期时间/UUID），"
            "不放行任意可调用对象的反序列化"
        )
        self.module = module
        self.name = name


def _max_payload_bytes() -> int:
    raw = (os.environ.get(MAX_PAYLOAD_BYTES_ENV) or "").strip()
    if not raw:
        return DEFAULT_MAX_PAYLOAD_BYTES
    try:
        value = int(raw)
    except ValueError:
        return DEFAULT_MAX_PAYLOAD_BYTES
    if value <= 0:
        return DEFAULT_MAX_PAYLOAD_BYTES
    return value


class _RestrictedUnpickler(pickle.Unpickler):
    """只放行不可变标量类型的 `Unpickler`。"""

    def find_class(self, module: str, name: str) -> Any:  # noqa: D401 - 覆写点
        allowed = _ALLOWED_GLOBALS.get(module)
        if allowed is None or name not in allowed:
            raise UnsupportedScalar(module, name)
        return super().find_class(module, name)

    def persistent_load(self, pid: Any) -> Any:  # pragma: no cover - 前置 opcode 已拒
        raise RestrictedPickleError("资源快照不允许持久化引用（PERSID/BINPERSID）")


def _scan_opcodes(payload: bytes) -> None:
    """预扫描：拒绝危险 opcode，并给解码工作量一个上界。"""
    budget = max(50_000, len(payload))
    used = 0
    try:
        for opcode, _arg, _pos in pickletools.genops(payload):
            used += 1
            if used > budget:
                raise RestrictedPickleError(
                    f"资源快照 opcode 数超过上限（>{budget}），拒绝继续反序列化"
                )
            if opcode in _FORBIDDEN_OPS:
                raise RestrictedPickleError(
                    f"资源快照含不允许的 opcode {opcode.name}"
                )
    except RestrictedPickleError:
        raise
    except Exception as exc:  # noqa: BLE001 - pickletools 的报错类型不统一
        raise RestrictedPickleError(f"资源快照字节无法解析：{exc}") from exc


def _check_value(value: Any, nodes: list[int]) -> None:
    """后置校验：单值大小与节点总数有界。`nodes` 是单元素计数器（避免全局可变状态）。"""
    nodes[0] += 1
    if nodes[0] > MAX_NODES:
        raise RestrictedPickleError(f"资源快照展开后节点数超过上限（>{MAX_NODES}）")
    if isinstance(value, (str, bytes, bytearray)):
        if len(value) > MAX_SCALAR_BYTES:
            raise RestrictedPickleError(
                f"资源快照单个值超过上限（>{MAX_SCALAR_BYTES} 字节）"
            )
        return
    if isinstance(value, dict):
        for key, item in value.items():
            _check_value(key, nodes)
            _check_value(item, nodes)
        return
    if isinstance(value, (list, tuple)):
        for item in value:
            _check_value(item, nodes)
        return
    if value is None or isinstance(
        value,
        (bool, int, float, decimal.Decimal, datetime.date, datetime.time, datetime.timedelta, uuid.UUID),
    ):
        return
    raise UnsupportedScalar(type(value).__module__, type(value).__qualname__)


def loads_row(payload: bytes) -> dict[str, Any]:
    """受限读取单行：物化产物里按 `(offset, length)` 切片读一行时用。"""
    if not payload:
        raise RestrictedPickleError("行字节为空")
    if len(payload) > _max_payload_bytes():
        raise RestrictedPickleError("单行字节超过快照上限")
    _scan_opcodes(payload)
    try:
        value = _RestrictedUnpickler(io.BytesIO(payload)).load()
    except RestrictedPickleError:
        raise
    except Exception as exc:  # noqa: BLE001
        raise RestrictedPickleError(f"行字节无法反序列化：{exc}") from exc
    if not isinstance(value, dict):
        raise RestrictedPickleError(f"行应为对象，实际是 {type(value).__name__}")
    _check_value(value, [0])
    return value


def loads_rows(payload: bytes) -> list[dict[str, Any]]:
    """受限读取：字节 → `list[dict]`；任何越界或越权形状都抛 `RestrictedPickleError`。"""
    if not payload:
        raise RestrictedPickleError("快照 payload 为空")
    limit = _max_payload_bytes()
    if len(payload) > limit:
        raise RestrictedPickleError(
            f"资源快照 {len(payload)} 字节超过上限 {limit}（{MAX_PAYLOAD_BYTES_ENV}）"
        )
    _scan_opcodes(payload)
    try:
        value = _RestrictedUnpickler(io.BytesIO(payload)).load()
    except RestrictedPickleError:
        raise
    except Exception as exc:  # noqa: BLE001 - pickle 异常类型杂，统一折成受限读取失败
        raise RestrictedPickleError(f"资源快照字节无法反序列化：{exc}") from exc
    if not isinstance(value, list):
        raise RestrictedPickleError(f"快照应为行列表，实际是 {type(value).__name__}")
    nodes = [0]
    rows: list[dict[str, Any]] = []
    for index, row in enumerate(value):
        if not isinstance(row, dict):
            raise RestrictedPickleError(f"第 {index} 行不是对象，实际是 {type(row).__name__}")
        _check_value(row, nodes)
        rows.append(row)
    return rows
