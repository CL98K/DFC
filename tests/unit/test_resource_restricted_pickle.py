"""资源快照受限**流式**读取（设计 `:242`/`:248`/`:256`，§9.49）。

覆盖三层：

1. **放行面**：行字典里只允许内建标量（`None/bool/int/float/str/bytes`）；
   `Decimal`/日期时间/UUID 等一律在 opcode 层拒绝（§3-53 按架构 `:242` 收紧后，
   时间与小数在写入侧经 `dfc.common.codec.encode_value` 转规范字符串），
   任意带 `__reduce__` 的对象同样拒绝，且没有任何代码被执行。
2. **形状**：根必须是行列表、行必须是对象、键必须是字符串、嵌套深度有界。
3. **预算语义**：限制只作用于**当前解析窗口**（批内节点数、memo 条目、单值字节、
   栈深度），**不对整份资源累计封顶**；跨批引用是坏字节；容量类失败抛
   `ResourceWorksetError`，与内容损坏（`RestrictedPickleError`）分开。
"""

from __future__ import annotations

import datetime
import decimal
import io
import pickle
import uuid
from pathlib import Path
from typing import Any

import pytest

from dfc.runtime.resources import codec
from dfc.runtime.resources.restricted import (
    SCALAR_BYTES_ENV,
    WINDOW_MEMO_ENV,
    WINDOW_NODES_ENV,
    ResourceWorksetError,
    RestrictedPickleError,
    UnsupportedScalar,
    iter_rows,
    loads_row,
    loads_rows,
)

#: 本仓库的临时目录约定：一律落项目根 `TEMP/`，不写系统 temp。
_ROOT = Path(__file__).resolve().parents[2]


def _temp_dir(name: str) -> Path:
    path = _ROOT / "TEMP" / "unit-restricted" / name
    path.mkdir(parents=True, exist_ok=True)
    return path


def _rows() -> list[dict[str, Any]]:
    return [
        {"id": "1", "name": "甲", "score": 1.5},
        {"id": "2", "name": None, "score": 0},
    ]


# --------------------------------------------------------------------------- #
# 1. 放行面
# --------------------------------------------------------------------------- #
def test_roundtrip_accepts_own_bytes() -> None:
    rows = _rows()
    payload = codec.encode(rows)
    assert codec.decode(payload) == rows
    assert list(iter_rows(payload)) == rows
    assert loads_row(pickle.dumps(rows[0], protocol=codec.PICKLE_PROTOCOL)) == rows[0]


def test_iter_rows_accepts_path_and_file_object() -> None:
    rows = _rows()
    payload = codec.encode(rows)
    path = _temp_dir("path-source") / "payload.bin"
    path.write_bytes(payload)
    assert list(iter_rows(path)) == rows
    assert list(iter_rows(str(path))) == rows
    with open(path, "rb") as handle:
        assert list(iter_rows(handle)) == rows
    # 字节视图与 bytearray 也算字节源
    assert list(iter_rows(bytearray(payload))) == rows
    assert list(iter_rows(memoryview(payload))) == rows


@pytest.mark.parametrize(
    "value",
    [
        b"\x00\xff",
        "文本",
        2**70,
        -2**70,
        1.5,
        True,
        None,
    ],
)
def test_whitelisted_scalars_pass(value: Any) -> None:
    """内建标量原样往返：它们只用 `BINBYTES`/`BINUNICODE`/`BININT` 等纯值 opcode。"""
    payload = pickle.dumps([{"v": value}], protocol=codec.PICKLE_PROTOCOL)
    assert codec.decode(payload) == [{"v": value}]
    assert loads_row(pickle.dumps({"v": value}, protocol=codec.PICKLE_PROTOCOL)) == {"v": value}


@pytest.mark.parametrize(
    "value",
    [
        decimal.Decimal("1.25"),
        datetime.date(2026, 12, 5),
        datetime.datetime(2026, 12, 5, 8, 30),
        datetime.datetime(2026, 12, 5, 8, 30, tzinfo=datetime.timezone.utc),
        datetime.time(8, 30, 1, 250),
        datetime.timedelta(seconds=90),
    ],
)
def test_legacy_non_builtin_scalars_are_rejected_at_opcode(value: Any) -> None:
    """小数/时间类型编码为 `STACK_GLOBAL`+`REDUCE`，读取器在 opcode 层就拒绝。

    写入侧 `dfc/common/codec.py:72 encode_value` 已把 Decimal/时间/UUID 转成字符串，
    所以项目自产快照里不会出现这些 opcode（取舍见 §3-53）。
    """
    payload = pickle.dumps([{"v": value}], protocol=codec.PICKLE_PROTOCOL)
    with pytest.raises(RestrictedPickleError) as caught:
        loads_rows(payload)
    message = str(caught.value)
    assert "STACK_GLOBAL" in message or "GLOBAL" in message or "REDUCE" in message


def test_uuid_is_rejected_with_its_type_name() -> None:
    """`uuid.UUID` 的编码是 `STACK_GLOBAL uuid UUID` + `NEWOBJ` + `BUILD`。

    设计 `:242` 与验收 `C-RESOURCE-CODEC`（`docs/design/测试与验收.md:75`）拒 BUILD/
    NEWOBJ；收窄后连 `STACK_GLOBAL` 本身也不在白名单里，因此在分派阶段即失败。
    PG `uuid` 同样归 `unknown`（架构 `:5019`），取值必须在写入侧转字符串。
    """
    value = uuid.UUID("2b1f3f5c-0f6f-4c73-9f2f-6f1c0d9a1b23")
    payload = pickle.dumps([{"v": value}], protocol=codec.PICKLE_PROTOCOL)
    with pytest.raises(RestrictedPickleError) as caught:
        loads_rows(payload)
    assert "STACK_GLOBAL" in str(caught.value) or "GLOBAL" in str(caught.value)


def test_newobj_opcode_is_denied_even_for_whitelisted_class() -> None:
    """即使字节里直接写 `GLOBAL datetime datetime` + `NEWOBJ`，也必须按 opcode 拒绝。

    收窄后 `STACK_GLOBAL` 先被拦下，报文指向的是它而不是 `NEWOBJ`。
    """
    payload = (
        pickle.PROTO + b"\x05"
        + pickle.SHORT_BINUNICODE + b"\x08datetime"
        + pickle.SHORT_BINUNICODE + b"\x08datetime"
        + pickle.STACK_GLOBAL
        + pickle.EMPTY_TUPLE
        + pickle.NEWOBJ
        + pickle.STOP
    )
    with pytest.raises(RestrictedPickleError) as caught:
        loads_rows(pickle.EMPTY_LIST + pickle.MARK + payload + pickle.APPENDS)
    message = str(caught.value)
    assert "STACK_GLOBAL" in message or "NEWOBJ" in message


def test_build_opcode_is_denied() -> None:
    """`BUILD` 不在白名单：任何 state 注入都直接拒（§3-53 采用这一侧）。"""
    payload = (
        pickle.PROTO + b"\x05"
        + pickle.EMPTY_DICT
        + pickle.BUILD
        + pickle.STOP
    )
    with pytest.raises(RestrictedPickleError) as caught:
        loads_row(payload)
    assert "BUILD" in str(caught.value)


def test_object_construction_payload_is_rejected() -> None:
    """带 `__reduce__` 的字节必须被拒绝，且**没有**任何代码被执行。"""
    marker = _temp_dir("pwned") / "pwned.txt"
    if marker.exists():
        marker.unlink()

    class Evil:
        def __reduce__(self) -> Any:  # noqa: D401 - 构造恶意 payload
            return (open, (str(marker), "w"))

    payload = pickle.dumps([{"v": Evil()}], protocol=codec.PICKLE_PROTOCOL)
    with pytest.raises(codec.CodecError):
        codec.decode(payload)
    assert not marker.exists()


def test_set_opcode_is_denied_before_construction() -> None:
    """`set` 用自己的 opcode 编码，因此在构造任何对象之前就被拒绝。"""
    payload = pickle.dumps([{"v": {1, 2}}], protocol=codec.PICKLE_PROTOCOL)
    with pytest.raises(codec.CodecError) as caught:
        codec.decode(payload)
    assert "EMPTY_SET" in str(caught.value)


class Opaque:
    """模块级类：pickle 无法序列化函数内定义的局部类。"""


def test_unsupported_scalar_type_is_reported() -> None:
    """`UnsupportedScalar` 是「形状/取值层」的失败口径，直接由 `_measure` 报出。"""
    from dfc.runtime.resources.restricted import _measure

    with pytest.raises(UnsupportedScalar) as caught:
        _measure(Opaque(), scalar_limit=256, max_depth=8)
    assert (caught.value.module, caught.value.name) == (__name__, "Opaque")

    # 落盘字节里同类型的对象会先撞上 `STACK_GLOBAL` opcode，同样不执行任何代码
    payload = pickle.dumps([{"v": Opaque()}], protocol=codec.PICKLE_PROTOCOL)
    with pytest.raises(RestrictedPickleError):
        loads_rows(payload)


# --------------------------------------------------------------------------- #
# 2. 形状
# --------------------------------------------------------------------------- #
def test_wrong_shape_rejected() -> None:
    payload = pickle.dumps({"not": "a list"}, protocol=codec.PICKLE_PROTOCOL)
    with pytest.raises(codec.CodecError):
        codec.decode(payload)
    payload = pickle.dumps(["not-a-dict"], protocol=codec.PICKLE_PROTOCOL)
    with pytest.raises(codec.CodecError):
        codec.decode(payload)
    # 单行入口不接受整表字节
    with pytest.raises(RestrictedPickleError):
        loads_row(codec.encode(_rows()))


def test_non_string_key_rejected() -> None:
    payload = pickle.dumps([{1: "x"}], protocol=codec.PICKLE_PROTOCOL)
    with pytest.raises(RestrictedPickleError) as caught:
        loads_rows(payload)
    assert "键必须是字符串" in str(caught.value)


def test_depth_limit_rejected() -> None:
    value: Any = "leaf"
    for _ in range(8):
        value = [value]
    payload = pickle.dumps([{"v": value}], protocol=codec.PICKLE_PROTOCOL)
    with pytest.raises(RestrictedPickleError) as caught:
        loads_rows(payload, max_depth=4)
    assert "嵌套深度" in str(caught.value)
    # 浅的同一份形状在默认上限内照常通过
    assert loads_rows(pickle.dumps([{"v": ["leaf"]}], protocol=codec.PICKLE_PROTOCOL))


def test_truncated_and_trailing_bytes_rejected() -> None:
    payload = codec.encode(_rows())
    with pytest.raises(RestrictedPickleError) as truncated:
        loads_rows(payload[:-1])
    assert "STOP 之前结束" in str(truncated.value)
    with pytest.raises(RestrictedPickleError) as trailing:
        loads_rows(payload + b"\x00")
    assert "尾随字节" in str(trailing.value)


def test_empty_payload_rejected() -> None:
    with pytest.raises(codec.CodecError):
        codec.decode(b"")
    with pytest.raises(RestrictedPickleError):
        loads_row(b"")


# --------------------------------------------------------------------------- #
# 3. 预算只限当前窗口
# --------------------------------------------------------------------------- #
def test_batch_rows_are_bounded_but_payload_total_is_not() -> None:
    """超过窗口的**批**失败（即便整份资源不超过累计口径也不放行该批）；见下一个用例
    保证「累计超窗口、每批不超」的成功路径。"""
    rows = [{"a": index, "b": f"v{index}"} for index in range(3000)]
    payload = codec.encode(rows)  # codec 每 1000 行一批 → 3 批
    window = 40  # 一批 1000 行的节点数远超 40
    with pytest.raises(ResourceWorksetError):
        loads_rows(payload, window_nodes=window)


def test_batches_reset_the_window() -> None:
    """每批都在窗口内、但累计节点数**超过**窗口的载荷必须成功。"""
    rows = [{"a": index} for index in range(30)]  # 30 行 × 3 节点 = 90 节点
    batch_rows = 3
    builder = codec.SnapshotBuilder(batch_rows=batch_rows)
    for row in rows:
        builder.add([row])
    snapshot = builder.finish(inline=True)
    got = list(iter_rows(snapshot.payload, window_nodes=12))
    assert got == rows  # 单批 3 行 × 3 节点 = 9 ≤ 12，累计 90 > 12 仍通过


def test_batch_over_window_fails_as_workset_not_corruption() -> None:
    rows = [{"a": index, "b": index} for index in range(3)]
    builder = codec.SnapshotBuilder(batch_rows=3)
    builder.add(rows)
    snapshot = builder.finish(inline=True)
    with pytest.raises(ResourceWorksetError) as caught:
        loads_rows(snapshot.payload, window_nodes=4)
    message = str(caught.value)
    assert "解析窗口" in message
    assert "不可解码" not in message
    assert "重新发布" not in message
    assert not isinstance(caught.value, RestrictedPickleError)


def test_memo_window_is_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(WINDOW_MEMO_ENV, "4")
    payload = pickle.dumps([{"a": 1, "b": 2, "c": 3, "d": 4}], protocol=codec.PICKLE_PROTOCOL)
    with pytest.raises(ResourceWorksetError) as caught:
        loads_rows(payload)
    assert "memo" in str(caught.value)


def test_single_value_scalar_limit_boundary(monkeypatch: pytest.MonkeyPatch) -> None:
    limit = 64
    monkeypatch.setenv(SCALAR_BYTES_ENV, str(limit))
    ok = pickle.dumps([{"v": "a" * limit}], protocol=codec.PICKLE_PROTOCOL)
    assert list(iter_rows(ok)) == [{"v": "a" * limit}]
    too_big = pickle.dumps([{"v": "a" * (limit + 1)}], protocol=codec.PICKLE_PROTOCOL)
    with pytest.raises(ResourceWorksetError) as caught:
        list(iter_rows(too_big))
    assert "单值工作集" in str(caught.value)


def test_cross_batch_reference_is_rejected() -> None:
    """批末清 memo：第二批发 `BINGET 0` 指向第一批的对象必须判坏字节。"""
    payload = (
        pickle.PROTO + b"\x05" + pickle.EMPTY_LIST
        + pickle.MARK + pickle.dumps({"a": 1}, protocol=codec.PICKLE_PROTOCOL)[:-1] + pickle.APPENDS
        + pickle.MARK + pickle.BINGET + b"\x00" + pickle.APPENDS
        + pickle.STOP
    )
    with pytest.raises(RestrictedPickleError) as caught:
        loads_rows(payload)
    assert "跨批" in str(caught.value)


def test_env_overrides_are_read_per_call(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(WINDOW_NODES_ENV, "1")
    payload = pickle.dumps([{"a": 1}], protocol=codec.PICKLE_PROTOCOL)
    with pytest.raises(ResourceWorksetError):
        loads_rows(payload)
    monkeypatch.delenv(WINDOW_NODES_ENV)
    assert loads_rows(payload) == [{"a": 1}]


def test_iter_rows_is_incremental() -> None:
    """行一交付就能用：取第一行不需要先读完 2000 行。"""
    rows = [{"a": index} for index in range(2000)]
    payload = codec.encode(rows)
    stream = iter_rows(payload)
    assert next(stream) == rows[0]
    stream.close()


def test_bytesio_source_is_not_closed() -> None:
    """调用方给的文件对象不可被读取器关掉（句柄归还调用方）。"""
    handle = io.BytesIO(codec.encode(_rows()))
    assert list(iter_rows(handle)) == _rows()
    assert not handle.closed
