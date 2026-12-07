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

from dfc.runtime import ports as runtime_ports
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
    """从一条已经过 `lookup_pin` 校验的绑定里取**版本号**（路由器只按版本号分派）。

    「必须与资源号/基表/表名一起给」由 `lookup_pin` 在 `open_provider` 与
    `LookupRouter.__init__` 里强制；这里不再做形状兼容。
    """
    return _text(value["version_id"]) if isinstance(value, Mapping) else _text(value)


def _pin_table(value: Any) -> str:
    """绑定里冻结的 `table` 名（已校验的绑定必有）。"""
    return _text(value.get("table")) if isinstance(value, Mapping) else ""


def _pin_base(value: Any) -> str:
    """绑定里冻结的 `base` 名（已校验的绑定必有）。"""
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
        # 每条 pin 都先过 `lookup_pin`：即使调用方绕过计划文件直接构造 router，缺 version/
        # resource/base/table 的旧形态也在构造时明确失败，不会拖到查表时误报「未命中」。
        entries = {base_key(k): lookup_pin(v) for k, v in dict(pins or {}).items()}
        self.pins = {key: pin["version_id"] for key, pin in entries.items()}
        #: `base -> 冻结的 table 名`：换表必须重新发布，不能拿同一个版本去查别的表。
        self.tables = {key: pin["table"] for key, pin in entries.items()}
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


def resolver_factory(ports: runtime_ports.RuntimePorts) -> Callable[..., Any]:
    """拿资源层的 `build_resolver(db, resource_version_id, *, ...)`；没交付就明确失败。

    构建器由 `ports.lookup.builder` 提供（装配点在 `dfc.runtime.assembly`）：执行层不
    import 资源层，也就不存在「延迟导入」这种把依赖方向再藏回去的写法。
    """
    factory = ports.lookup.builder
    if factory is None:
        raise LookupUnavailable(
            KIND_RESOLVER_ABSENT,
            "dfc/services/resource/lookup.py 没有 build_resolver(db, resource_version_id)",
        )
    return factory


#: 一条冻结 lookup 绑定的精确四键（形状见 `docs/design/数织云DFC架构设计.md:320`）。
_PIN_KEYS: tuple[str, ...] = ("version_id", "resource_id", "base", "table")


def lookup_pin(value: Any, *, where: str = "lookup_pins") -> dict[str, str]:
    """把一条冻结绑定规整成精确四键 `{version_id, resource_id, base, table}`。

    设计裁决（`docs/design/数织云DFC架构设计.md:320`「lookup生产接线裁决（2026-12-07）」）：
    前两键标识不可变资源，`base`/`table` 是本次目标 worker 经验证的物化位置与表绑定。
    **不兼容仅版本号、别名或其他旧绑定形态**：只给版本号会把版本与资源/基表脱钩，
    只给版本+资源号则等于让运行期自己猜要查哪张表——两者都必须在打开材料之前拒绝。

    缺项/别名/二元组统一抛 `lookup_unfrozen`（不是 `lookup_index_absent`）：这是
    「编排侧没把绑定冻结全」，不是「索引不存在」，运维处置手段不同。
    """
    if not isinstance(value, Mapping):
        raise LookupUnavailable(
            KIND_UNFROZEN,
            f"{where} 里的冻结绑定必须是精确四键 {list(_PIN_KEYS)} 的对象，实际是 "
            f"{type(value).__name__}：只给版本号/二元组/别名的旧形态不兼容（换绑定必须重新发布）",
        )
    given = {str(name) for name in value}
    missing = [name for name in _PIN_KEYS if name not in value]
    extra = sorted(given - set(_PIN_KEYS))
    if missing or extra:
        raise LookupUnavailable(
            KIND_UNFROZEN,
            f"{where} 里的冻结绑定必须是精确四键 {list(_PIN_KEYS)}：实际键 "
            f"{sorted(given)}，缺 {missing}，多 {extra}；`version`/`resource` 别名与"
            "「只给版本号」都不再兼容（换绑定必须重新发布）",
        )
    pin = {name: _text(value.get(name)) for name in _PIN_KEYS}
    blank = [name for name, text in pin.items() if not text]
    if blank:
        raise LookupUnavailable(
            KIND_UNFROZEN, f"{where} 里的冻结绑定四键有空值 {blank}：不能让 worker 猜物化位置或表名"
        )
    return pin


def version_binding(value: Any, *, where: str = "lookup_pins") -> tuple[str, str]:
    """把一条冻结绑定规整成 `(resource_version_id, resource_id)`（四键里的前两项）。

    资源层的 `build_resolver(db, version_id, *, resource_id=…)` **要求两者一起给**：
    只按版本号查会把「被改指到别人资源」的版本读成自己的维表。形状校验全在
    `lookup_pin` 里（精确四键，见上）；这里只取其前两项给旧调用方。
    """
    pin = lookup_pin(value, where=where)
    return pin["version_id"], pin["resource_id"]



async def open_provider(
    db: Any,
    versions: Iterable[Any],
    *,
    ports: runtime_ports.RuntimePorts,
    factory: Callable[..., Any] | None = None,
) -> Any:
    """按冻结绑定并发构造解析器，合成一个按版本号分派的 provider。

    一个 step 里可能用到多张维表（不同资源版本），所以 provider 是个小路由；
    构造失败（缺索引、产物缺失、身份不符）会抛 `LookupUnavailable`，不会留一个
    「有时空」的对象。多个版本**并发**打开：它们各自是一份独立产物，串行只会让首行
    之前多等几个磁盘往返。
    """
    build = factory or resolver_factory(ports)
    wanted: dict[str, tuple[str, str, str]] = {}
    for item in versions:
        pin = lookup_pin(item)
        wanted.setdefault(
            pin["version_id"], (pin["resource_id"], pin["base"], pin["table"])
        )
    if not wanted:
        return VersionedProvider({})

    async def _one(version: str, resource: str, base: str, table: str) -> tuple[str, Any]:
        try:
            # 资源层签名：`build_resolver(db, version_id, *, resource_id, base, table, ...)`
            # 四键全部下传：`resource_id` 防「被改指到别人资源」，`base`/`table` 让资源层核
            # 「这个版本属于哪张维表」——不能只拿版本号去打开材料。
            resolver = build(db, version, resource_id=resource, base=base, table=table)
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


# ---------------------------------------------------------------------------
# 执行内动态虚拟表：并联入口（不改上面四键语义，不放宽 version_binding）
# ---------------------------------------------------------------------------
#: 发布型 pins 里没有这个 base 时，动态表才会接手（pins 优先，绝不串槽）。
KIND_DYNAMIC = "lookup_dynamic_unavailable"


class DynamicLookupRouter:
    """把「同一 execution 的动态维表」并到发布型 router 旁边，**不改**后者。

    分工（设计 §4.3.2 第 6 步 / §8 D1）：

    * ``base`` 在 ``pinned`` 里（``LookupRouter.pins`` 有该 base）→ **只**走发布 router，
      动态表一律不接（同一 base 两种身份并存时以发布 pins 为准，不串槽）；
    * ``base`` 不在 pins 里且本 execution 有同名动态表节点 → 走
      ``DynamicTableMaterializer``；它自己核验已 ready、快照、索引，失败抛
      ``DynamicTableUnavailable``，翻译成 ``KIND_DYNAMIC``（不变成「未命中空表」）；
    * 两边都没有 → 原样交给发布 router，由它报 ``KIND_UNFROZEN``。

    ``snapshot_id`` 在构造时钉住：同一次调用与后续重投都用同一个快照，动态表句柄
    快照不符即明确失败（不换快照）。
    """

    def __init__(
        self,
        router: "LookupRouter | None",
        dynamic: Any,
        *,
        snapshot_id: str | None = None,
        dynamic_tables: Mapping[str, str] | None = None,
    ) -> None:
        self.router = router
        self.dynamic = dynamic
        self.snapshot_id = str(snapshot_id) if snapshot_id else None
        #: ``base -> 期望的动态表名``（可选；不填则表名由 materializer 自证）。
        self.dynamic_tables = {
            base_key(k): _text(v) for k, v in dict(dynamic_tables or {}).items()
        }
        self.calls = 0
        self.dynamic_calls = 0
        self.published_calls = 0

    # ---- 分流 -----------------------------------------------------------
    def pinned(self, base: Any) -> bool:
        return bool(self.router is not None and base_key(base) in self.router.pins)

    def __call__(self, base: Any, table: Any, key: Any) -> list[dict]:
        self.calls += 1
        name = _text(table)
        if self.pinned(base) or (
            self.router is not None
            and self.router._resolve_base is not None
            and self.router.version_of(base)
        ):
            self.published_calls += 1
            return self.router(base, table, key)
        known = self.dynamic_tables.get(base_key(base))
        if known and name and known != name:
            raise LookupUnavailable(
                KIND_RESOLVER_FAILED,
                f"动态 base={base_key(base)} 的表名是 {known!r}，本次要查 {name!r}：换表必须重新钉",
            )
        try:
            rows = self._dynamic_call(base, table, key)
        except LookupUnavailable:
            raise
        except Exception as exc:  # 动态表不可用：翻译成明确的 kind，不退化成空表
            kind = getattr(exc, "kind", "") or KIND_DYNAMIC
            raise LookupUnavailable(kind, f"{type(exc).__name__}: {exc}") from exc
        if rows or (self.router is None and not self._has_dynamic(base)):
            self.dynamic_calls += 1
            return rows
        # 动态表不存在：交回发布 router（它会给出「未冻结」的明确原因）。
        self.published_calls += 1
        return self.router(base, table, key)

    def _has_dynamic(self, base: Any) -> bool:
        try:
            self.dynamic.handle(str(base or ""))
        except Exception:
            return False
        return True

    def _dynamic_call(self, base: Any, table: Any, key: Any) -> list[dict]:
        self.dynamic.handle(str(base or ""))  # 半成品/释放/残留 → 明确的动态 kind
        self.dynamic_calls += 1
        return self.dynamic.lookup(
            base,
            table,
            key,
            snapshot_id=self.snapshot_id,
        )

    # ---- 与发布侧同形的辅助入口 -----------------------------------------
    def version_of(self, base: Any) -> str:
        """动态表的身份不是资源版本：这里只回 ``dynamic:<execution>``，不回 version_id。"""
        if self.pinned(base):
            return self.router.version_of(base)
        handle = self.dynamic.handle(str(base or ""))
        return f"dynamic:{handle.execution_id}"


def build_dynamic_router(
    plan: Any,
    dynamic: Any,
    *,
    provider: Any = None,
    pins: Mapping[str, Any] | None = None,
    snapshot_id: str | None = None,
    dynamic_tables: Mapping[str, str] | None = None,
    require_published: bool = True,
) -> DynamicLookupRouter:
    """父进程接点：``require_published`` 为真时仍要求发布 provider（保持现状语义）。

    传 ``require_published=False`` 才允许「只有动态表」的执行（例如纯 vtable 上游的
    execution）：这与 ``LOOKUP_RESOLVER_WIRED`` 无关，后者仍保持关闭。
    """
    router = None
    if require_published or provider is not None:
        router = build_router(
            plan,
            provider=provider,
            pins=pins if pins is not None else getattr(plan, "lookup_pins", None) or {},
        )
    return DynamicLookupRouter(
        router,
        dynamic,
        snapshot_id=snapshot_id,
        dynamic_tables=dynamic_tables,
    )
