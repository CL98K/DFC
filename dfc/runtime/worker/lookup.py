"""维表解析器的运行期接线：`lookup` 算子的 `(base, table, key) -> [row]` 从哪来。

分工（C.2.4.3 / R19）：

* `dfc/runtime/operators/builtin.py::LookupOp` 只做行内补列，**不做 IO**；
* 解析器由资源层提供（`dfc/services/resource/lookup.py`：`MaterializedLookupResolver`
  以及 `build_resolver(db, resource_version_id, *, base, table, key_column, directory)`），
  本模块只负责「拿到它、对准冻结的资源版本、并把它的失败翻译成本模块的 kind」；
* 拿不到解析器、`base` 没冻结到版本、资源没有索引时，**一律明确失败**
  （`LookupUnavailable`），绝不退化成「空维表 / 未命中」——空表会让 `strategy=one`
  静默补 NULL，事后无法与「真没命中」区分。

为什么子进程也要走这条路：子进程不连 PG（§3.6.3），所以 PG 侧的解析器只能在父进程造；
子进程拿到的是 `BlockingLookupBridge`——把一次 lookup 变成一次 `FRAME_LOOKUP_CALL`
并阻塞等 `FRAME_LOOKUP_RESULT`。`LookupOp.run` 是同步函数，所以桥也必须是同步的。
"""

from __future__ import annotations

import asyncio
import inspect
import logging
from typing import Any, Callable, Iterable, Mapping, Sequence

from dfc.runtime.worker import ipc

log = logging.getLogger("dfc.runtime.worker.lookup")

#: `base` 没有冻结到具体资源版本（不能拿「随便哪个版本」去查）
KIND_UNFROZEN = "lookup_unfrozen"
#: 资源层还没交付解析器实现
KIND_RESOLVER_ABSENT = "lookup_resolver_absent"
#: 资源快照里没有这张表的索引（materialize 明确声明「没有索引」）
KIND_INDEX_ABSENT = "lookup_index_absent"
#: 解析器自己抛错（含资源被撤权、版本已回收）
KIND_RESOLVER_FAILED = "lookup_resolver_failed"
#: 子进程与父进程之间的一次 lookup 未获应答
KIND_BRIDGE_BROKEN = "lookup_bridge_broken"
#: 解析器返回值不是行集（协议错，不能当未命中）
KIND_PROTOCOL = "lookup_protocol_invalid"

#: 解析器回「这张表没有索引」时可能用的标记（资源层两种表达都认）
_NO_INDEX_MARKERS = (
    "index_absent",
    "no_index",
    "indexes_missing",
    "lookup_index_absent",
    # 资源层（`dfc/services/resource/lookup.py`）的文案是中文：
    # 「没有可用于 lookup 的唯一索引」「没有冻结任何 lookup 索引」「多个冻结索引」。
    "索引",
)


class LookupUnavailable(RuntimeError):
    """维表解析不可用：带 `kind` 供 step 失败原因使用，`message` 给人看。"""

    def __init__(self, kind: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind
        self.message = message


def _text(value: Any) -> str:
    return str(value or "").strip()


def base_key(base: Any) -> str:
    """把 `base` 规整成查表用的键（算子里的 `base` 是画布资源节点的标识）。"""
    return _text(base)


def _pin_version(value: Any) -> str:
    """从一条冻结绑定里取出**版本号**（`{"version_id","resource_id"}` / `[v, r]` / `"v"`）。

    路由器只要版本号；「必须与资源号一起查」由 `version_binding` 在 `open_provider` 里
    强制。两处职责不同：如果这里也要求 `resource_id`，一份只带版本号的旧计划会在**构造**
    路由器时就炸，把「未冻结」这个真正的口径掩盖成参数错误。
    """
    if isinstance(value, Mapping):
        return _text(value.get("version_id") or value.get("version"))
    if isinstance(value, (tuple, list)) and len(value) == 2:
        return _text(value[0])
    return _text(value)


def _pin_table(value: Any) -> str:
    """绑定里冻结的 `table` 名（没有就返回空串：那一路不在这里核）。"""
    return _text(value.get("table")) if isinstance(value, Mapping) else ""


def _pin_base(value: Any) -> str:
    """绑定里冻结的 `base` 名（没有就返回空串）。"""
    return _text(value.get("base")) if isinstance(value, Mapping) else ""


class LookupRouter:
    """把算子给的 `(base, table, key)` 变成「冻结版本 + 真实索引」的一次查询。

    `pins` 是 `base -> resource_version_id` 的冻结映射；没有 pin 的 `base` 直接失败，
    不按资源名去「现查最新版本」——那会让同一个已发布 flow 在不同时间读到不同维表。
    """

    def __init__(
        self,
        provider: Any,
        pins: Mapping[str, Any] | None = None,
        *,
        resolve_base: Callable[[str], str | None] | None = None,
    ) -> None:
        self.provider = provider
        self.pins = {base_key(k): _pin_version(v) for k, v in dict(pins or {}).items()}
        #: `base -> 冻结的 table 名`：换表必须重新发布，不能拿同一个版本去查别的表。
        self.tables = {base_key(k): _pin_table(v) for k, v in dict(pins or {}).items()}
        self._resolve_base = resolve_base
        self.calls = 0

    # ---- 冻结版本 -------------------------------------------------------
    def version_of(self, base: Any) -> str:
        key = base_key(base)
        if not key:
            raise LookupUnavailable(KIND_UNFROZEN, "lookup.base 为空：无法确定维表资源版本")
        pinned = self.pins.get(key) or ""
        if not pinned and self._resolve_base is not None:
            pinned = _text(self._resolve_base(key))
        if not pinned:
            raise LookupUnavailable(
                KIND_UNFROZEN,
                f"lookup.base={key} 没有冻结到资源版本：维表必须随执行冻结（不给「最新版本」兜底）。"
                "请回建模侧把资源节点钉到精确版本并重新发布。",
            )
        return pinned

    # ---- 查询 -----------------------------------------------------------
    def __call__(self, base: Any, table: Any, key: Any) -> list[dict[str, Any]]:
        version_id = self.version_of(base)
        name = _text(table)
        if not name:
            raise LookupUnavailable(KIND_UNFROZEN, f"lookup.base={base_key(base)} 的 table 为空")
        expected = _text(self.tables.get(base_key(base)) or "")
        if expected and expected != name:
            # 同一个冻结版本只能喂它冻结时那张表：换表意味着换了维表，得重新发布。
            raise LookupUnavailable(
                KIND_RESOLVER_FAILED,
                f"lookup.base={base_key(base)} 冻结的 table 是 {expected!r}，本次要查 {name!r}："
                "换表必须重新发布（不回退读活表）",
            )
        lookup = getattr(self.provider, "lookup", None)
        if lookup is None:
            raise LookupUnavailable(
                KIND_RESOLVER_ABSENT,
                f"解析器 {type(self.provider).__name__} 没有 lookup(base, table, key) 方法",
            )
        self.calls += 1
        try:
            rows = lookup(version_id, base, name, key)
        except LookupUnavailable:
            raise
        except Exception as exc:  # noqa: BLE001 - 资源层的任何异常都要变成明确失败
            kind = KIND_RESOLVER_FAILED
            text = str(exc).lower()
            if any(marker in text for marker in _NO_INDEX_MARKERS):
                kind = KIND_INDEX_ABSENT
            raise LookupUnavailable(
                kind,
                f"维表 {base_key(base)}.{name} 查询失败（key={key!r}）：{type(exc).__name__}: {exc}",
            ) from exc
        if rows is None:
            raise LookupUnavailable(
                KIND_PROTOCOL,
                f"维表 {base_key(base)}.{name} 的解析器返回 None：行集才能表达「未命中」（[] 表示未命中，None 是协议错）",
            )
        if isinstance(rows, Mapping):
            return [dict(rows)]
        if isinstance(rows, (str, bytes, bytearray)) or not isinstance(rows, Sequence):
            raise LookupUnavailable(
                KIND_PROTOCOL,
                f"维表 {base_key(base)}.{name} 的解析器返回 {type(rows).__name__}：必须是行集",
            )
        return [dict(row) if isinstance(row, Mapping) else row for row in rows]


# ---------------------------------------------------------------------------
# 资源层解析器：交付前一律明确失败
# ---------------------------------------------------------------------------
def _translate(exc: BaseException, *, version: str) -> LookupUnavailable:
    """把资源层的 `LookupUnavailable(reason)` 翻成本模块的 `(kind, message)`。

    两个类同名但构造参数不同（资源层是单参 `reason`），**不能混用**；这里按原因文本区分
    「没有可用索引」与「产物/身份不可用」两类——前者是建模侧没声明 index_specs，后者是
    物化材料坏了或被撤了，运维处置手段不同。
    """
    reason = _text(getattr(exc, "reason", "")) or str(exc)
    lowered = reason.lower()
    if any(marker in lowered or marker in reason for marker in _NO_INDEX_MARKERS):
        kind = KIND_INDEX_ABSENT
    else:
        kind = KIND_RESOLVER_FAILED
    return LookupUnavailable(
        kind, f"资源版本 {version} 的维表解析器不可用：{reason}（不回退读活表）"
    )


def resolver_factory() -> Callable[..., Any]:
    """拿资源层的 `build_resolver(db, resource_version_id, *, ...)`；没交付就明确失败。"""
    try:
        from dfc.services.resource import lookup as resource_lookup  # 延迟导入：依赖方向
    except ImportError as exc:
        raise LookupUnavailable(
            KIND_RESOLVER_ABSENT,
            "资源层维表解析器还未交付（dfc/services/resource/lookup.py："
            "MaterializedLookupResolver / build_resolver）：按 C.2.4.3 在这里明确失败，"
            "不以空维表继续",
        ) from exc
    factory = getattr(resource_lookup, "build_resolver", None)
    if factory is None:
        raise LookupUnavailable(
            KIND_RESOLVER_ABSENT,
            "dfc/services/resource/lookup.py 没有 build_resolver(db, resource_version_id)",
        )
    return factory


def version_binding(value: Any, *, where: str = "lookup_pins") -> tuple[str, str]:
    """把一条冻结绑定规整成 `(resource_version_id, resource_id)`。

    资源层的 `build_resolver(db, version_id, *, resource_id=…)` **要求两者一起给**：
    只按版本号查会把「被改指到别人资源」的版本读成自己的维表。所以这里不接受
    「只有版本号」的旧形态——那不是省事，是把版本与资源脱钩。

    支持两种写法：

    * `{"dim": {"version_id": "ver-1", "resource_id": "res-1"}}`（推荐）；
    * `{"dim": ("ver-1", "res-1")}` / `{"dim": ["ver-1", "res-1"]}`（紧凑写法）。
    """
    if isinstance(value, Mapping):
        version = _text(value.get("version_id") or value.get("version"))
        resource = _text(value.get("resource_id") or value.get("resource"))
    elif isinstance(value, (tuple, list)) and len(value) == 2:
        version, resource = _text(value[0]), _text(value[1])
    else:
        version, resource = _text(value), ""
    if not version:
        raise LookupUnavailable(
            KIND_UNFROZEN, f"{where} 里的冻结绑定缺少 version_id：无法确定维表版本"
        )
    if not resource:
        raise LookupUnavailable(
            KIND_UNFROZEN,
            f"{where} 里版本 {version} 的冻结绑定缺少 resource_id：资源层解析器要求"
            "「资源号 + 版本号」一起查（防止被改指的版本读到别的表），只给版本号不构造",
        )
    return version, resource


async def open_provider(
    db: Any,
    versions: Iterable[Any],
    *,
    factory: Callable[..., Any] | None = None,
) -> Any:
    """按冻结绑定并发构造解析器，合成一个按版本号分派的 provider。

    一个 step 里可能用到多张维表（不同资源版本），所以 provider 是个小路由；
    构造失败（缺索引、产物缺失、身份不符）会抛 `LookupUnavailable`，不会留一个
    「有时空」的对象。多个版本**并发**打开：它们各自是一份独立产物，串行只会让首行
    之前多等几个磁盘往返。
    """
    build = factory or resolver_factory()
    wanted: dict[str, tuple[str, str, str]] = {}
    for item in versions:
        version, resource = version_binding(item)
        wanted.setdefault(version, (resource, _pin_base(item), _pin_table(item)))
    if not wanted:
        return VersionedProvider({})

    async def _one(version: str, resource: str, base: str, table: str) -> tuple[str, Any]:
        kwargs: dict[str, Any] = {}
        if base:
            kwargs["base"] = base
        if table:
            kwargs["table"] = table
        try:
            # 资源层签名：`build_resolver(db, version_id, *, resource_id, base, table, ...)`
            # `base`/`table` 是冻结身份：给了就由资源层核「这个版本属于哪张维表」。
            resolver = build(db, version, resource_id=resource, **kwargs)
            if inspect.isawaitable(resolver):
                resolver = await resolver
        except LookupUnavailable:
            raise
        except BaseException as exc:  # noqa: BLE001 - 资源层的任何失败都要变成明确失败
            raise _translate(exc, version=version) from exc
        if resolver is None:
            raise LookupUnavailable(
                KIND_UNFROZEN,
                f"资源版本 {version}（资源 {resource}）在 dfc_resource_version 里查不到"
                "（未冻结或已被删除）：不能当空维表继续",
            )
        return version, resolver

    pairs = await asyncio.gather(
        *(
            _one(version, resource, base, table)
            for version, (resource, base, table) in wanted.items()
        )
    )
    return VersionedProvider(dict(pairs))


class VersionedProvider:
    """`lookup(version_id, table, key)` → 转发给该版本自己的解析器。"""

    def __init__(self, resolvers: Mapping[str, Any]) -> None:
        self.resolvers = dict(resolvers)

    def lookup(
        self, version_id: str, base: Any, table: str, key: Any
    ) -> list[dict[str, Any]]:
        resolver = self.resolvers.get(_text(version_id))
        if resolver is None:
            raise LookupUnavailable(
                KIND_UNFROZEN, f"资源版本 {version_id} 没有构造过解析器（不在冻结清单里）"
            )
        # 资源层的 `MaterializedLookupResolver.lookup(base, table, key)` 自己会核「这个版本
        # 属于哪张维表」：把 base 一并传下去，多版本共用进程时不会把 A 基表的行喂给 B。
        rows = resolver.lookup(base, table, key)
        if rows is None:
            raise LookupUnavailable(
                KIND_INDEX_ABSENT, f"资源版本 {version_id} 的 {table} 没有索引（不按行偏移冒充索引）"
            )
        return list(rows)


def build_router(
    plan: Any,
    *,
    provider: Any = None,
    pins: Mapping[str, Any] | None = None,
    factory: Callable[..., Any] | None = None,
) -> LookupRouter:
    """父进程侧的一个接点：有 provider 就用，没有就明确失败（不返回空表路由器）。"""
    if provider is None:
        # 没有 db 也没有 provider 时，唯一正确的行为是「说清楚缺什么」。
        raise LookupUnavailable(
            KIND_RESOLVER_ABSENT,
            f"step {getattr(plan, 'step_id', '')!r} 需要维表解析器，但没有 provider（"
            "请用 open_provider(db, versions) 构造，或先交付 dfc/services/resource/lookup.py）",
        )
    raw = pins if pins is not None else getattr(plan, "lookup_pins", None) or {}
    return LookupRouter(provider, raw)


# ---------------------------------------------------------------------------
# 子进程侧：一次 lookup = 一次 IPC 往返（同步阻塞）
# ---------------------------------------------------------------------------
class BlockingLookupBridge:
    """把同步 `lookup(...)` 变成一次 `FRAME_LOOKUP_CALL` 往返。

    为什么要自己收发帧而不复用 `RemoteStore.store_call`：那是 `async`，而
    `LookupOp.run` 是同步函数，从协程里 `await` 不了它。这里直接阻塞读管道，
    期间把碰到的其他帧交给 `dispatch`（store 结果、stop 等）处理，不丢帧。
    """

    def __init__(
        self,
        conn: Any,
        *,
        step_id: str = "",
        dispatch: Callable[[dict[str, Any]], None] | None = None,
        seq: Any = None,
    ) -> None:
        self.conn = conn
        self.step_id = step_id
        self._dispatch = dispatch
        self._seq = seq
        self._broken = ""

    def _next_id(self) -> str:
        if self._seq is None:
            self._seq = iter(range(1, 1_000_000))
        return f"{self.step_id or 'step'}-lookup-{next(self._seq)}"

    def __call__(self, base: Any, table: Any, key: Any) -> list[dict[str, Any]]:
        if self._broken:
            raise LookupUnavailable(KIND_BRIDGE_BROKEN, f"父进程链路已断开，维表查询无法确认：{self._broken}")
        call_id = self._next_id()
        frame = ipc.make_frame(
            ipc.FRAME_LOOKUP_CALL,
            {"call_id": call_id, "base": base_key(base), "table": _text(table), "key": key},
            id_=self.step_id,
        )
        try:
            ipc.send_frame(self.conn, frame)
        except (OSError, ValueError) as exc:
            self._broken = f"{type(exc).__name__}: {exc}"
            raise LookupUnavailable(KIND_BRIDGE_BROKEN, f"向父进程发送维表查询失败：{exc}") from exc
        while True:
            reply = ipc.recv_frame(self.conn)
            if reply is None:
                self._broken = "父进程提前关闭管道"
                raise LookupUnavailable(KIND_BRIDGE_BROKEN, "父进程提前关闭管道，维表查询未确认")
            kind = reply.get("type")
            data = reply.get("data") or {}
            if kind == ipc.FRAME_LOOKUP_RESULT and _text(data.get("call_id")) == call_id:
                if not data.get("ok"):
                    raise LookupUnavailable(
                        _text(data.get("kind")) or KIND_RESOLVER_FAILED,
                        _text(data.get("error")) or "父进程拒绝维表查询",
                    )
                rows = data.get("rows")
                if not isinstance(rows, Sequence) or isinstance(rows, (str, bytes, bytearray)):
                    raise LookupUnavailable(
                        KIND_PROTOCOL, f"父进程回的 rows 不是行集：{type(rows).__name__}"
                    )
                return [dict(row) if isinstance(row, Mapping) else row for row in rows]
            # 别的帧（store 结果、stop、progress）交给上层处理，不吞掉
            if self._dispatch is not None:
                self._dispatch(reply)
            else:
                log.debug("桥接期间忽略帧 %s", kind)


def lookup_result(
    call_id: str,
    *,
    rows: Any = None,
    kind: str = "",
    error: str = "",
    step_id: str = "",
) -> dict[str, Any]:
    """父进程回给桥的结果帧（`ok:false` 时带 `kind`，子进程据此选择失败原因）。"""
    ok = not kind
    data: dict[str, Any] = {"call_id": call_id, "ok": ok}
    if ok:
        data["rows"] = list(rows or [])
    else:
        data["kind"] = kind
        data["error"] = error
    return ipc.make_frame(ipc.FRAME_LOOKUP_RESULT, data, id_=step_id)


async def serve_lookup_call(router: LookupRouter | None, data: Mapping[str, Any]) -> dict[str, Any]:
    """父进程侧：执行一次子进程的维表查询并给出结果帧。"""
    call_id = _text(data.get("call_id"))
    step_id = _text(data.get("id"))
    if router is None:
        return lookup_result(
            call_id,
            kind=KIND_RESOLVER_ABSENT,
            error="本 step 没有可用的维表解析器（资源层未接线或未冻结资源版本）",
            step_id=step_id,
        )
    try:
        rows = router(data.get("base"), data.get("table"), data.get("key"))
    except LookupUnavailable as exc:
        return lookup_result(call_id, kind=exc.kind, error=exc.message, step_id=step_id)
    except Exception as exc:  # noqa: BLE001 - 父进程不能把异常吞成空表
        log.warning("维表查询异常", exc_info=True)
        return lookup_result(
            call_id, kind=KIND_RESOLVER_FAILED, error=f"{type(exc).__name__}: {exc}", step_id=step_id
        )
    return lookup_result(call_id, rows=rows, step_id=step_id)
