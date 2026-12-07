"""资源快照的受限**流式**反序列化（设计 §9.49 与 `:242`/`:248`/`:256`）。

资源快照的**持久格式**仍是 `dfc-resource-pickle5-v1`（pickle protocol 5 的
`list[dict]`，见 `dfc/runtime/resources/codec.py`）。设计不要求换格式，要求的是
**读取侧**满足这些约束：

1. 只接受「行字典的列表」这一种形状，别的形状直接拒绝；
2. **顺序解析、逐批交付**：不得通用 `pickle.loads` 整表恢复，也不得先构造整份
   `list[dict]`（架构 `:242`）；
3. 不得执行任意可调用对象——`GLOBAL`/`STACK_GLOBAL`、`REDUCE`、`NEWOBJ/NEWOBJ_EX`、
   `BUILD`、`OBJ`/`INST`、扩展注册、persistent ID 与带外缓冲**全部拒收**，读取器里
   没有任何构造子调用路径（架构 `:234`、验收 `C-RESOURCE-CODEC`）；
4. 预算只限**当前解析窗口**：栈、memo、单值、批内行数与节点数都有界，**不对整份资源
   累计封顶**（架构 `:248`：不得以资源总字节/行数/累计缓存容量拒绝，也不得把
   transport 的 8MiB/100000 行上限套到这里）；
5. 失败分成两级（架构 `:256`）：**已证实的内容损坏**抛 `RestrictedPickleError`；
   **工作集/分配/当前实现能力不足**抛 `ResourceWorksetError`——后者不是内容损坏，
   不能建议重新发布同一份资源。

流式做法：`pickle._Unpickler`（纯 Python 实现）的 `load()` 是一个 opcode 循环，
我们继承它、覆写 `load_appends`/`load_append`，把每批行**交出去**而不是 `extend`
到顶层 list，并在批末 `memo.clear()`；循环由 `iter_batches()` 自己驱动，所以行一旦
成批就可以立即被消费方处理，峰值内存只与「当前批次」有关。`dfc/runtime/resources/
codec.py` 的写入侧本来就是 `PROTO EMPTY_LIST (MARK rows APPENDS)* STOP` 且批末清
memo（批内自包含、无跨批引用），这正是流式读取要求的形状。

行里的值只允许**内建标量**（`None/bool/int/float/str/bytes`）及其组成的
`list`/`dict`/`tuple`。`Decimal` 与日期时间按设计 §C.4 的值 codec 在**写入侧**就转成
规范字符串（`dfc/common/codec.py:encode_value`：Decimal→精确十进制文本、日期时间→
规范文本），所以快照里不该出现原生对象；一旦出现（旧生产者或手工字节）就是明确的
失败，不做静默转换，也不为它开 `GLOBAL`/`REDUCE` 例外（架构 `:234` 要求「写入仅含
schema 规范化后的内建数据值」）。取舍与旧数据兼容边界见
`docs/impl/文档与实现差异.md` §3-53。
"""

from __future__ import annotations

import io
import os
import pickle
import pickletools
from collections import deque
from typing import Any, BinaryIO, Callable, Iterator, Sequence

#: 当前解析窗口内累计节点数上限（行 × 列 × 容器）。**按批**计，不是整份资源累计。
WINDOW_NODES_ENV = "DFC_RESOURCE_PICKLE_WINDOW_NODES"
WINDOW_NODES = 2_000_000

#: 单个字符串/字节值的上限（单值工作集，不是资源总字节门禁）。
SCALAR_BYTES_ENV = "DFC_RESOURCE_PICKLE_SCALAR_BYTES"
SCALAR_LIMIT_BYTES = 64 * 1024 * 1024

#: 当前解析窗口内 memo 条目数上限。
WINDOW_MEMO_ENV = "DFC_RESOURCE_PICKLE_WINDOW_MEMO"
WINDOW_MEMO = 2_000_000

#: 行内嵌套深度上限（行值按 schema 是标量或有限结构的容器）。
MAX_DEPTH = 64

#: 单批行数上限：读取侧自己的边界，不靠生产者的批次约定（审计 §2 R08）。
#:
#: 生产者按 `codec.BATCH_ROWS`（1000 行）切批，这里留 4 倍余量以免因批次策略微调
#: 误拒；关键是**在把整批搬成 list 之前**就判上限，否则恶意载荷可以先用一个巨大的
#: APPENDS 把内存撑起来，再被节点数检查判超限——那就是「先分配后计量」。
MAX_BATCH_ROWS = 4000

#: 从路径/文件对象读取时的缓冲区大小。
READ_CHUNK = 1024 * 1024

#: 允许出现的 opcode 字节（正白名单；不在表里的一律拒）。
#: 表里**没有** GLOBAL/STACK_GLOBAL/REDUCE/NEWOBJ/BUILD：读取侧不构造任何对象。
#: 注意 `pickle.*` 的 opcode 常量是「一字节 bytes」，分派表用的是 int，这里统一取 `[0]`。
_ALLOWED_OPS: frozenset[int] = frozenset(
    code[0]
    for code in (
        pickle.PROTO,
        pickle.FRAME,
        pickle.STOP,
        pickle.MARK,
        pickle.EMPTY_LIST,
        pickle.APPENDS,
        pickle.APPEND,
        pickle.EMPTY_DICT,
        pickle.DICT,
        pickle.SETITEMS,
        pickle.SETITEM,
        pickle.EMPTY_TUPLE,
        pickle.TUPLE,
        pickle.TUPLE1,
        pickle.TUPLE2,
        pickle.TUPLE3,
        pickle.BINPUT,
        pickle.LONG_BINPUT,
        pickle.BINGET,
        pickle.LONG_BINGET,
        pickle.MEMOIZE,
        pickle.BINUNICODE,
        pickle.SHORT_BINUNICODE,
        pickle.BINUNICODE8,
        pickle.BINBYTES,
        pickle.SHORT_BINBYTES,
        pickle.BINBYTES8,
        pickle.BYTEARRAY8,
        pickle.NONE,
        pickle.NEWTRUE,
        pickle.NEWFALSE,
        pickle.BININT,
        pickle.BININT1,
        pickle.BININT2,
        pickle.LONG1,
        pickle.LONG4,
        pickle.BINFLOAT,
    )
)


class RestrictedPickleError(ValueError):
    """快照字节**已证实**不被受限读取器接受（内容损坏/形状越权/含被禁 opcode）。"""


class UnsupportedScalar(RestrictedPickleError):
    """快照里出现了未放行的标量类型（或不放行的构造子调用）。"""

    def __init__(self, module: Any, name: Any) -> None:
        super().__init__(
            f"资源快照里出现了未放行的类型 {module}.{name}；读取侧只接受行字典里的"
            "标量（str/int/float/bool/None/bytes/Decimal/日期时间），"
            "不放行任意可调用对象的反序列化"
        )
        self.module = module
        self.name = name


class ResourceWorksetError(RuntimeError):
    """当前解析窗口/工作集超出实现能力——**不是**内容损坏，也不该建议重新发布。

    架构 `:256`：工作集、磁盘、分配或当前实现能力不足属于另一级失败。该异常不继承
    `RestrictedPickleError`，调用方据此把「能力不足」与「内容损坏」分开报。
    """


# --------------------------------------------------------------------------- #
# 预算：每次调用读一遍模块常量，便于测试与运维调参
# --------------------------------------------------------------------------- #
def _env_int(name: str, default: int) -> int:
    raw = (os.environ.get(name) or "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        return default
    return value if value > 0 else default


def _limits(
    *,
    window_nodes: int | None = None,
    scalar_limit: int | None = None,
    window_memo: int | None = None,
    max_depth: int | None = None,
) -> tuple[int, int, int, int]:
    nodes = window_nodes if window_nodes is not None else _env_int(WINDOW_NODES_ENV, WINDOW_NODES)
    scalar = scalar_limit if scalar_limit is not None else _env_int(SCALAR_BYTES_ENV, SCALAR_LIMIT_BYTES)
    memo = window_memo if window_memo is not None else _env_int(WINDOW_MEMO_ENV, WINDOW_MEMO)
    depth = max_depth if max_depth is not None else MAX_DEPTH
    return max(1, nodes), max(1, scalar), max(1, memo), max(1, depth)


# --------------------------------------------------------------------------- #
# opcode 白名单
# --------------------------------------------------------------------------- #
#: `pickletools.opcodes` 的 `code` 是一字符 `str`，分派是按 int，这里统一换成 int。
_OPCODE_NAMES: dict[int, str] = {ord(op.code): op.name for op in pickletools.opcodes}


def _deny(name: str) -> Callable[[Any], None]:
    def _raise(_unpickler: Any) -> None:
        raise RestrictedPickleError(f"资源快照含不允许的 opcode {name}")

    return _raise


class _Dispatch(dict):
    """正白名单分派表：表里没有的 opcode 一律按「不允许」拒绝。"""

    def __missing__(self, code: int) -> Callable[[Any], None]:  # type: ignore[override]
        name = _OPCODE_NAMES.get(code, f"0x{code:02x}")
        return _deny(name)


def _build_dispatch(cls: type) -> _Dispatch:
    """按 `cls` 的**方法解析结果**建分派表，白名单 opcode 才能走到本类的覆写。

    `pickle._Unpickler.dispatch` 里的值是类创建时就绑定的**函数对象**，直接在子类里
    覆写同名方法**不会**改变这张表——照抄基类表就等于让 `load_appends` 走进 `pickle`
    的原实现（那样行会落进根列表、批交付完全失效）。所以这里按函数名回查 `cls`，
    让覆写生效。
    """
    table = _Dispatch()
    for code, func in pickle._Unpickler.dispatch.items():
        name = _OPCODE_NAMES.get(code, f"0x{code:02x}")
        if code not in _ALLOWED_OPS:
            table[code] = _deny(name)
            continue
        handler = getattr(cls, getattr(func, "__name__", ""), None)
        if not callable(handler):  # pragma: no cover - 结构变了就直接说清楚
            table[code] = _deny(name)
            continue
        table[code] = handler
    return table


# --------------------------------------------------------------------------- #
# 单值/单行的工作集度量
# --------------------------------------------------------------------------- #
def _measure(value: Any, *, scalar_limit: int, max_depth: int, depth: int = 0) -> int:
    """数一个值展开后的节点数，同时核单值上限与嵌套深度。

    单值超限/深度超限分别抛 `ResourceWorksetError`（能力）与 `RestrictedPickleError`
    （形状越权）；未放行类型抛 `UnsupportedScalar`。
    """
    if depth > max_depth:
        raise RestrictedPickleError(
            f"行值嵌套深度超过 {max_depth} 层（行值应是标量或有限结构，深度是硬形状约束）"
        )
    if isinstance(value, str):
        if len(value) > scalar_limit:
            raise ResourceWorksetError(
                f"单个字符串值 {len(value)} 字节超过单值工作集上限 {scalar_limit}"
                f"（{SCALAR_BYTES_ENV}；设计只限单值工作集，不限资源总字节）"
            )
        return 1
    if isinstance(value, (bytes, bytearray, memoryview)):
        if len(value) > scalar_limit:
            raise ResourceWorksetError(
                f"单个字节值 {len(value)} 字节超过单值工作集上限 {scalar_limit}"
                f"（{SCALAR_BYTES_ENV}；设计只限单值工作集，不限资源总字节）"
            )
        return 1
    if isinstance(value, dict):
        total = 1
        for key, item in value.items():
            if not isinstance(key, str):
                raise RestrictedPickleError(
                    f"行字典的键必须是字符串，实际是 {type(key).__name__}"
                )
            total += _measure(key, scalar_limit=scalar_limit, max_depth=max_depth, depth=depth)
            total += _measure(
                item, scalar_limit=scalar_limit, max_depth=max_depth, depth=depth + 1
            )
        return total
    if isinstance(value, (list, tuple)):
        total = 1
        for item in value:
            total += _measure(
                item, scalar_limit=scalar_limit, max_depth=max_depth, depth=depth + 1
            )
        return total
    if value is None or isinstance(value, (bool, int, float)):
        return 1
    raise UnsupportedScalar(type(value).__module__, type(value).__qualname__)


# --------------------------------------------------------------------------- #
# 流式 Unpickler
# --------------------------------------------------------------------------- #
class _StreamingUnpickler(pickle._Unpickler):
    """逐批交付行、批末清 memo 的受限 `Unpickler`。"""

    def __init__(
        self,
        file: BinaryIO,
        *,
        window_nodes: int,
        scalar_limit: int,
        window_memo: int,
        max_depth: int,
    ) -> None:
        super().__init__(file, encoding="utf-8", errors="strict")
        self._window_nodes = window_nodes
        self._scalar_limit = scalar_limit
        self._window_memo = window_memo
        self._max_depth = max_depth
        self._pending: deque[list[dict[str, Any]]] = deque()
        self.rows = 0
        self.root: Any = None
        # 正白名单分派表：非白名单 opcode 在这里被换成「拒绝」的实现
        self.dispatch = _build_dispatch(type(self))  # type: ignore[assignment]

    # -- 放行面 ---------------------------------------------------------- #
    def find_class(self, module: str, name: str) -> Any:  # noqa: D401 - 覆写点
        """`GLOBAL`/`STACK_GLOBAL` 已被分派表拒收；这里再兜一层，永不导入任何名字。"""
        raise UnsupportedScalar(module, name)

    def persistent_load(self, pid: Any) -> Any:  # pragma: no cover - 前置 opcode 已拒
        raise RestrictedPickleError("资源快照不允许持久化引用（PERSID/BINPERSID）")

    def load_reduce(self) -> None:
        """`REDUCE` 一律拒绝：它意味着「调用一个可调用对象」，属执行面（§3-53）。

        规范化标量的日期/十进制在写入侧已转字符串，不需要也不允许在读取侧重建原生
        对象；若把 `REDUCE` 加回 `_ALLOWED_OPS`，这里必须是唯一入口且只能放行不可变
        标量构造子。
        """
        raise RestrictedPickleError(
            "资源快照含不允许的 opcode REDUCE（调用构造子属于执行面，见 §3-53）"
        )

    def load_newobj(self) -> None:
        """`NEWOBJ` 一律拒绝（白名单类型的标量只用 `REDUCE` 编码，见文件头第 3 条）。

        设计 `:234` 与验收 `C-RESOURCE-CODEC` 把 `NEWOBJ/NEWOBJ_EX` 列进拒绝清单：放行
        任一 `__new__` 就是放行执行面。本方法只作为**显式拒绝**存在（若把 `NEWOBJ`
        加回 `_ALLOWED_OPS`，这里必须是唯一入口，且只能放行不可变标量构造子）。
        """
        raise RestrictedPickleError(
            "资源快照含不允许的 opcode NEWOBJ（按类构造属于对象执行面，见 §3-53）"
        )

    # -- memo 读取（唯一会「越界引用」的入口） ---------------------------- #
    def _memo_get(self, index: int) -> Any:
        try:
            return self.memo[index]
        except KeyError as exc:
            raise RestrictedPickleError(
                "资源快照引用了本批 memo 之外的对象"
                f"（索引 {index}；批末清理 memo，跨批引用属于坏字节）"
            ) from exc

    def load_binget(self) -> None:
        self.append(self._memo_get(self.read(1)[0]))

    def load_long_binget(self) -> None:
        self.append(self._memo_get(int.from_bytes(self.read(4), "little")))

    # -- 批交付 ---------------------------------------------------------- #
    # Python 的 `pickle` 用同一对 opcode（EMPTY_LIST + MARK…APPENDS，或
    # EMPTY_LIST + item + APPEND）来编码**任意**列表，包括行值里的嵌套列表。所以不能
    # 见到 APPENDS 就当行批次：只有当它在**根列表**上生效（`pop_mark()` 之后栈里只剩
    # 根列表，即 `len(self.stack) == 1`）时才是「一批行」，嵌套列表仍按 pickle 语义
    # 就地拼装到它的容器上。用错会立刻导致字节流错位（把数据字节当 opcode 读）。
    def load_append(self) -> None:
        item = self.stack.pop()
        if len(self.stack) == 1:
            self._absorb([item])
        elif self.stack:
            self.stack[-1].append(item)
        else:
            raise RestrictedPickleError("资源快照的 APPEND 没有容器")

    def load_appends(self) -> None:
        # 先量后配：`pop_mark()` 会把整批行搬进一个新 list，那是与批次同阶的第二份
        # 内存。批次多大之前只由生产者约定，读取侧没有上限（审计 §2 R08）。这里在
        # 建这份 list **之前**先按栈深判上限；只对「根列表下的整批行」生效——栈底是
        # 根列表、且待回收的项全是行字典时才是行批次，行值里的嵌套列表不算。
        # `pickle` 在 MARK..APPENDS 期间把当前栈压在 `metastack` 里、栈上只留待回收
        # 项，所以「这批是不是根列表的整批行」= `metastack` 只有一层（行批次本身），
        # 且栈上待回收的项全是行字典。行值里的嵌套列表会有更深的 `metastack`，不算。
        pending = self.stack
        if (
            len(self.metastack) == 1
            and len(pending) > MAX_BATCH_ROWS
            and all(type(item) is dict for item in pending[: MAX_BATCH_ROWS + 1])
        ):
            raise ResourceWorksetError(
                f"单个批次的行数超过 {MAX_BATCH_ROWS}：读取侧只接受与生产者批次同阶的批，"
                "不把整份资源当成一批"
            )
        items = self.pop_mark()
        if len(self.stack) == 1:
            self._absorb(items)
        elif self.stack:
            self.stack[-1].extend(items)
        else:
            raise RestrictedPickleError("资源快照的 APPENDS 没有容器")

    def _absorb(self, items: Any) -> None:
        if type(items) is not list:
            raise RestrictedPickleError(
                f"快照根列表出现了非行数组的批次（{type(items).__name__}），只接受行字典的列表"
            )
        nodes = 0
        for row in items:
            if type(row) is not dict:
                raise RestrictedPickleError(
                    f"第 {self.rows + 1} 行不是对象，实际是 {type(row).__name__}"
                )
            nodes += _measure(
                row, scalar_limit=self._scalar_limit, max_depth=self._max_depth
            )
            self.rows += 1
            if nodes > self._window_nodes:
                raise ResourceWorksetError(
                    f"当前解析窗口累计节点数超过 {self._window_nodes}"
                    f"（到第 {self.rows} 行为止；{WINDOW_NODES_ENV}）"
                    "：设计只限当前窗口，不对整份资源累计封顶"
                )
        if len(self.memo) > self._window_memo:
            raise ResourceWorksetError(
                f"当前解析窗口的 memo 条目 {len(self.memo)} 超过 {self._window_memo}"
                f"（{WINDOW_MEMO_ENV}）"
            )
        # 批末清 memo：下一批里的 BINGET 只能指向本批对象，跨批引用会被判为坏字节
        self.memo.clear()
        if items:
            self._pending.append(items)

    # -- 驱动 opcode 循环 ------------------------------------------------- #
    def _prime(self) -> None:
        """复刻 `pickle._Unpickler.load()` 的开头（CPython 3.8+ 结构稳定）。"""
        try:
            unframer = pickle._Unframer  # type: ignore[attr-defined]
        except AttributeError as exc:  # pragma: no cover - 结构变了就直接说清楚
            raise RuntimeError(
                "当前 Python 的 pickle 内部结构不支持流式受限读取（缺 _Unframer）"
            ) from exc
        self._unframer = unframer(self._file_read, self._file_readline)
        self.read = self._unframer.read
        self.readinto = self._unframer.readinto
        self.readline = self._unframer.readline
        self.metastack = []
        self.stack = []
        self.append = self.stack.append
        self.proto = 0

    def iter_batches(self) -> Iterator[list[dict[str, Any]]]:
        """逐个交付批次；本生成器结束时 `self.root` 是根对象。"""
        self._prime()
        read = self.read
        while True:
            key = read(1)
            if not key:
                raise RestrictedPickleError("资源快照在 STOP 之前结束（字节被截断）")
            opcode = key[0]
            if opcode == pickle.STOP[0]:
                break
            try:
                self.dispatch[opcode](self)
            except KeyError as exc:
                raise RestrictedPickleError(
                    "资源快照出现跨批对象引用（批末清理 memo 之后的 BINGET）"
                ) from exc
            while self._pending:
                yield self._pending.popleft()
        while self._pending:
            yield self._pending.popleft()
        if not self.stack:
            raise RestrictedPickleError("资源快照没有根对象")
        self.root = self.stack[-1]


# --------------------------------------------------------------------------- #
# 源：字节 / 路径 / 可读文件对象
# --------------------------------------------------------------------------- #
def _open_source(source: Any) -> tuple[BinaryIO, bool]:
    if isinstance(source, (bytes, bytearray, memoryview)):
        return io.BytesIO(bytes(source)), True
    if isinstance(source, (str, os.PathLike)):
        path = os.fspath(source)
        try:
            return open(path, "rb", buffering=READ_CHUNK), True
        except OSError as exc:
            raise RestrictedPickleError(f"资源快照文件无法打开：{exc.strerror or exc}") from exc
    read = getattr(source, "read", None)
    if callable(read):
        return source, False
    raise RestrictedPickleError(f"不支持的快照来源类型 {type(source).__name__}")


def _make(
    source: Any,
    *,
    window_nodes: int | None,
    scalar_limit: int | None,
    window_memo: int | None,
    max_depth: int | None,
) -> tuple[_StreamingUnpickler, BinaryIO, bool]:
    file, close = _open_source(source)
    nodes, scalar, memo, depth = _limits(
        window_nodes=window_nodes,
        scalar_limit=scalar_limit,
        window_memo=window_memo,
        max_depth=max_depth,
    )
    unpickler = _StreamingUnpickler(
        file,
        window_nodes=nodes,
        scalar_limit=scalar,
        window_memo=memo,
        max_depth=depth,
    )
    return unpickler, file, close


def _guard(exc: BaseException) -> BaseException:
    """把 pickle 内部异常折成两级之一；容量类原样上抛。"""
    if isinstance(exc, (RestrictedPickleError, ResourceWorksetError)):
        return exc
    if isinstance(exc, MemoryError):
        return ResourceWorksetError("当前解析窗口分配失败（内存不足）")
    return RestrictedPickleError(f"资源快照字节无法反序列化：{exc}")


# --------------------------------------------------------------------------- #
# 对外入口
# --------------------------------------------------------------------------- #
def iter_rows(
    source: Any,
    *,
    window_nodes: int | None = None,
    scalar_limit: int | None = None,
    window_memo: int | None = None,
    max_depth: int | None = None,
) -> Iterator[dict[str, Any]]:
    """逐行交付快照：`source` 可以是字节、快照文件路径或已打开的可读文件对象。

    峰值内存只与「当前批次」有关：行一交付就可以被消费方编码/落盘，读取侧从不持有
    整份 `list[dict]`。整份资源的字节数与行数**不是**拒绝理由（架构 `:248`）。
    """
    unpickler, file, close = _make(
        source,
        window_nodes=window_nodes,
        scalar_limit=scalar_limit,
        window_memo=window_memo,
        max_depth=max_depth,
    )
    try:
        for batch in unpickler.iter_batches():
            for row in batch:
                yield row
        root = unpickler.root
        if not isinstance(root, list):
            raise RestrictedPickleError(
                f"快照应为行列表，实际是 {type(root).__name__}"
            )
        if root:
            raise RestrictedPickleError("快照根列表里出现了未按批交付的行（形状不合约定）")
        trailing = file.read(1)
        if trailing:
            raise RestrictedPickleError("资源快照 STOP 之后还有尾随字节（拒绝忽略）")
    except (GeneratorExit, KeyboardInterrupt, SystemExit):
        # 消费方提前关闭/进程中断不是「字节有问题」，不要折成读取失败
        raise
    except BaseException as exc:  # noqa: BLE001 - 统一折成两级失败
        raise _guard(exc) from (None if isinstance(exc, (RestrictedPickleError, ResourceWorksetError)) else exc)
    finally:
        if close:
            file.close()


def iter_batches(
    source: Any,
    *,
    window_nodes: int | None = None,
    scalar_limit: int | None = None,
    window_memo: int | None = None,
    max_depth: int | None = None,
) -> Iterator[list[dict[str, Any]]]:
    """逐**批**交付快照行（`iter_rows` 的批边界版本）。

    物化侧需要「当前批」这个边界来做活动工作集判限：批末清零、批首重新计量。这里把
    `_StreamingUnpickler.iter_batches()` 的批次原样交付，收尾核验与 `iter_rows` 完全一致
    （根列表必须为空、STOP 之后不得有尾随字节），失败分类也一致（内容损坏 vs 工作集）。
    """
    unpickler, file, close = _make(
        source,
        window_nodes=window_nodes,
        scalar_limit=scalar_limit,
        window_memo=window_memo,
        max_depth=max_depth,
    )
    try:
        for batch in unpickler.iter_batches():
            yield batch
        root = unpickler.root
        if not isinstance(root, list):
            raise RestrictedPickleError(f"快照应为行列表，实际是 {type(root).__name__}")
        if root:
            raise RestrictedPickleError("快照根列表里出现了未按批交付的行（形状不合约定）")
        trailing = file.read(1)
        if trailing:
            raise RestrictedPickleError("资源快照 STOP 之后还有尾随字节（拒绝忽略）")
    except (GeneratorExit, KeyboardInterrupt, SystemExit):
        raise
    except BaseException as exc:  # noqa: BLE001 - 统一折成两级失败
        raise _guard(exc) from (None if isinstance(exc, (RestrictedPickleError, ResourceWorksetError)) else exc)
    finally:
        if close:
            file.close()


def loads_rows(payload: Any, **limits: Any) -> list[dict[str, Any]]:
    """受限读取整表（兼容入口）：内部仍是流式，只是把行收进 list 交给调用方。

    新代码应优先用 `iter_rows`：本函数的存在只为「调用方确实要整表」的旧路径。
    """
    if isinstance(payload, (bytes, bytearray, memoryview)) and not payload:
        raise RestrictedPickleError("快照 payload 为空")
    return list(iter_rows(payload, **limits))


def loads_row(payload: bytes, **limits: Any) -> dict[str, Any]:
    """受限读取单行：物化产物里按 `(offset, length)` 切片读一行时用。"""
    if not payload:
        raise RestrictedPickleError("行字节为空")
    unpickler, _file, _close = _make(
        payload,
        window_nodes=limits.get("window_nodes"),
        scalar_limit=limits.get("scalar_limit"),
        window_memo=limits.get("window_memo"),
        max_depth=limits.get("max_depth"),
    )
    try:
        batches = list(unpickler.iter_batches())
        if batches:
            raise RestrictedPickleError("单行字节里出现了行数组（形状不合约定）")
        root = unpickler.root
        if type(root) is not dict:
            raise RestrictedPickleError(f"行应为对象，实际是 {type(root).__name__}")
        nodes, scalar, _memo, depth = _limits(
            window_nodes=limits.get("window_nodes"),
            scalar_limit=limits.get("scalar_limit"),
            window_memo=limits.get("window_memo"),
            max_depth=limits.get("max_depth"),
        )
        counted = _measure(root, scalar_limit=scalar, max_depth=depth)
        if counted > nodes:
            raise ResourceWorksetError(
                f"单行展开节点数 {counted} 超过当前解析窗口 {nodes}（{WINDOW_NODES_ENV}）"
            )
        return root
    except BaseException as exc:  # noqa: BLE001
        raise _guard(exc) from (None if isinstance(exc, (RestrictedPickleError, ResourceWorksetError)) else exc)
