"""C 类非确定函数 4 个（架构设计 C.1.2 `:4830-4833`）。

表原文：

- `:4830` `$now()` → `S`；单值，无 `U`/`None` 正常分支。「无参；UTC ISO 8601
  毫秒时间串；时钟异常不封装。」
- `:4831` `$millis()` → `I`；单值，无 `U`/`None` 正常分支。「无参；当前 epoch
  毫秒；时钟异常不封装。」
- `:4832` `$random()` → `N`；单值，无 `U`/`None` 正常分支。「无参；随机值
  [0,1)，不可复现。」
- `:4833` `$shuffle(value: A/iterable)` → `A<V>`，保持输入长度；或 `U`。
  「复制后随机重排；不可迭代输入（含 `None`/`U`）→ `U`。」

「时钟异常不封装」照做：时钟抛异常就往外传，不转成 `U`。

## 可重放口径（本模块在表之外自定，表没有规定）

设计 `:813-819`（§4.16 可复现性）明确 C 类的**运行结果不可复现**，只要求清单标注
非确定性；本模块不推翻这条，只加一层工程约束：**一次求值内的非确定调用共享同一
份快照**。一个 `EvalContext` 对应一次 `Expression.eval`，所以：

- `$now()` 与 `$millis()` 同源同值，恒有 `$now() == $fromMillis($millis())`；
- `$random()` 一次求值只取一次样，同一表达式里写两次 `$random()` 得到同一个数；
- `$shuffle` 对同一输入给出同一排列。

这样「同一行、同一表达式、跑两遍」得到同一结果（审计链可比对），而**跨求值**仍然
认墙上时钟与前向随机流 —— 与设计 §4.16 的「C 类不可复现」不矛盾。

快照挂在 `ctx` 的私有属性上（`EvalContext` 是普通 dataclass，可 `setattr`）。时钟与
随机源可外部注入，便于复跑证据：

- `ctx.clock`：对象带 `now_ms()`，或直接给 int（epoch 毫秒）；
- `ctx.rng`：对象带 `random()` 与 `shuffle(list)`（返回新列表，或像标准库
  `random.Random` 那样就地重排后返回 `None`，两种约定都支持）。

`ctx is None`（直接 `call_function(name, args)` 调用）时每次调用新建快照，即真的读
当前时间、真随机 —— 表里「不可复现」的那一面。

跨求值的默认随机种子由 **行内容摘要** 派生（`hashlib.blake2b(json.dumps(row,
sort_keys=True))`）：同一行重跑得到同一 `$random()`/`$shuffle` 结果，内容不同的行
互不相同。要做**跨行去相关**的随机分配（例如随机分桶），注入 `ctx.rng` 或给每个行
额外加一个唯一字段。
"""

from __future__ import annotations

import datetime as dt
import hashlib
import hmac
import json
import random
import time
from typing import Any

from . import FunctionSpec, error_type, register, undefined

_UTC = dt.timezone.utc

#: 执行上下文版本与派生算法（设计 `:712`/`:716`）。名字要与合同逐字一致：它们会出现在
#: 冻结执行元数据里，改字就等于改合同版本。
EVAL_CONTEXT_VERSION = "dfc-eval-context-v1"
RNG_ALGORITHM = "hmac-sha256-counter-v1"

#: `$random` / `$shuffle` 的派生子流域名（`:716`）。
_DOMAIN_RANDOM = "random"
_DOMAIN_SHUFFLE = "shuffle"

#: 快照在 `ctx` 上的属性名（其余模块不读，纯私有）。
_ATTR = "_exprfuncs_nondet"

#: 缓存未命中的哨兵（`None` 是合法的缓存值，不能用它判命中）。
_MISS = object()


class _DefaultClock:
    """默认可替换时钟：`now_ms()` 返回 epoch 毫秒（与 DCG `_Clock` 同形）。"""

    def now_ms(self) -> int:
        return int(time.time() * 1000)


class _DefaultRandom:
    """默认随机源（与 DCG `_RandomSource` 同形）：`shuffle` 复制后重排。"""

    def __init__(self, seed: Any = None) -> None:
        self._random = random.Random(seed)

    def random(self) -> float:
        return self._random.random()

    def shuffle(self, items: list[Any]) -> list[Any]:
        out = list(items)
        self._random.shuffle(out)
        return out


def _identity_text(identity: Any) -> str:
    """身份数组的 JCS UTF-8 形状（`:714`）：紧凑分隔符、无空格，键序无关（这里是数组）。"""
    return json.dumps(list(identity), ensure_ascii=False, separators=(",", ":"), default=str)


def _value_codec(value: Any) -> str:
    """冻结值 codec 的稳定文本（`$shuffle` 的 `argument_digest` 取它的 SHA-256）。"""
    text = _canonical(value)
    return text if text is not None else repr(value)


class _HmacCounterRandom:
    """`hmac-sha256-counter-v1` 派生随机源（设计 `:716`）。

    `K = HMAC-SHA256(bytes.fromhex(seed_hex), eval_identity_bytes)`，子流第 i 块是
    `HMAC-SHA256(K, JCS_UTF8([domain, argument_digest, str(i)]))`。每条子流（domain +
    参数摘要）各自计数：`$random` 取一次样、`$shuffle` 只吃自己的块，两者互不消费对方
    序列（合同要求「不与 `$random` 共享计数」）。

    不用 `random.Random(seed)`：Python 的 Mersenne Twister 输出在跨版本/跨平台上是
    实现细节，而可复现要求「逐值相同」，只能钉死算式。
    """

    def __init__(self, seed_hex: str, identity: Any) -> None:
        try:
            seed = bytes.fromhex(str(seed_hex))
        except ValueError as exc:  # 不是十六进制 → 配置错，不是数据问题
            raise error_type()("spec_invalid", f"执行 seed_hex 不是合法十六进制：{exc}") from exc
        if not seed:
            raise error_type()("spec_invalid", "执行 seed_hex 不能为空")
        self.seed_hex = str(seed_hex)
        self._key = hmac.new(seed, _identity_text(identity).encode("utf-8"), hashlib.sha256).digest()
        self._counters: dict[tuple[str, str], int] = {}

    def _next_block(self, domain: str, argument_digest: str) -> bytes:
        key = (domain, argument_digest)
        index = self._counters.get(key, 0)
        self._counters[key] = index + 1
        message = json.dumps(
            [domain, argument_digest, str(index)], ensure_ascii=False, separators=(",", ":")
        )
        return hmac.new(self._key, message.encode("utf-8"), hashlib.sha256).digest()

    def random(self) -> float:
        """第 0 块大端前 64 位的高 53 位 / 2^53（`:716`），结果在 `[0, 1)`。"""
        block = self._next_block(_DOMAIN_RANDOM, "")
        return (int.from_bytes(block, "big") >> (256 - 53)) / float(1 << 53)

    def shuffle(self, items: list[Any]) -> list[Any]:
        """逆向 Fisher-Yates；每步用下一块 256-bit 整数并对长度做拒绝采样（`:716`）。"""
        out = list(items)
        digest = hashlib.sha256(_value_codec(list(items)).encode("utf-8")).hexdigest()
        for size in range(len(out), 1, -1):
            chosen = self._uniform_index(digest, size)
            out[size - 1], out[chosen] = out[chosen], out[size - 1]
        return out

    def _uniform_index(self, digest: str, size: int) -> int:
        """`[0, size)` 上的无偏取值：`x >= 2^256 - (2^256 mod size)` 就重取。"""
        limit = (1 << 256) - ((1 << 256) % size)
        while True:
            drawn = int.from_bytes(self._next_block(_DOMAIN_SHUFFLE, digest), "big")
            if drawn < limit:
                return drawn % size


class _Snapshot:
    """一次求值内的非确定值快照。"""

    def __init__(
        self,
        *,
        seed: Any = 0,
        clock: Any = None,
        rng: Any = None,
        seed_hex: str | None = None,
        identity: Any = None,
    ) -> None:
        self.seed = seed
        self.seed_hex = seed_hex
        self.identity = identity
        self.clock = _DefaultClock() if clock is None else clock
        if rng is not None:
            self.rng = rng
        elif seed_hex is not None:
            # 冻结执行上下文：逐值可复现（重试/接管复用同一 seed 与身份）。
            self.rng = _HmacCounterRandom(seed_hex, identity)
        else:
            # 没有冻结上下文 = 非重放默认（独立表达式调试接口），不得当成生产回落。
            self.rng = _DefaultRandom(seed)
        self._now: int | None = None
        self._random: float | None = None
        self._shuffles: dict[str, list[Any]] = {}

    def now_ms(self) -> int:
        """第一次调用取一次时钟，之后复用（`$now`/`$millis` 同值）。"""
        if self._now is None:
            clock = self.clock
            if hasattr(clock, "now_ms"):
                self._now = int(clock.now_ms())
            else:
                self._now = int(clock)
        return self._now

    def random_value(self) -> float:
        """一次求值只取一次样：同一表达式里两次 `$random()` 相等。"""
        if self._random is None:
            self._random = float(self.rng.random())
        return self._random

    def shuffled(self, key: str, items: list[Any]) -> list[Any]:
        """按输入内容缓存排列：同一次求值里 `$shuffle` 对同一输入幂等。"""
        cached = self._shuffles.get(key, _MISS)
        if cached is not _MISS:
            return list(cached)  # type: ignore[arg-type]
        working = list(items)
        # 两套约定都要吃：DCG 式 `shuffle(list) -> 新列表`，标准库
        # `random.Random.shuffle(list) -> None`（就地重排）。
        result = self.rng.shuffle(working)
        out = working if result is None else list(result)
        self._shuffles[key] = list(out)
        return out


def _canonical(value: Any) -> str | None:
    """稳定文本形式：用于派生种子与做缓存键；失败返回 `None`。"""
    try:
        return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str)
    except (TypeError, ValueError):
        return None


def _seed_of(ctx: Any) -> int:
    """**非重放默认**的种子：行内容摘要（仅独立表达式调试用）。

    生产 execution 必须走 `ctx.seed_hex`（冻结上下文，`:712`）；本函数只在没有执行
    上下文时兜底，且 `entropy_source()` 会如实回报 `fallback`——不冒充可复现。
    """
    row = getattr(ctx, "row", None)
    text = _canonical(row) if isinstance(row, dict) else None
    if not text:
        return 0
    return int.from_bytes(hashlib.blake2b(text.encode("utf-8"), digest_size=8).digest(), "big")


def _identity_of(ctx: Any) -> list[Any] | None:
    """把 `ctx.eval_identity`（前 7 段）与 `ctx.call_path` 拼成完整身份数组（`:714`）。"""
    raw = getattr(ctx, "eval_identity", None)
    if raw is None:
        return None
    parts = list(raw)
    if len(parts) >= 8:  # 调用方已经给全了 8 段：只让当前 call_path 覆盖第 8 段
        parts = parts[:7]
    call_path = getattr(ctx, "call_path", ()) or ()
    return parts + [[str(item) for item in call_path]]


def _snapshot(ctx: Any) -> _Snapshot:
    """取（或惰性挂上）本次求值的快照。`ctx is None` 时每次新建（真时钟 + 真随机）。"""
    if ctx is None:
        return _Snapshot()
    snapshot = getattr(ctx, _ATTR, None)
    if isinstance(snapshot, _Snapshot):
        return snapshot
    seed_hex = getattr(ctx, "seed_hex", None)
    identity = _identity_of(ctx)
    if seed_hex is not None and identity is None:
        # 有执行 seed 却建不出稳定身份：合同 `:714`「无法建立稳定身份就不能执行可复现
        # 路径」。退回行内容种子等于把串味当复现，宁可明确失败。
        raise error_type()(
            "spec_invalid",
            "可复现求值缺少求值身份（step_id/operator_instance_id/input_edge_id/"
            "chunk_id/row_ordinal/field_id）：不能退回行内容种子（dfc-eval-context-v1 §:714）",
        )
    snapshot = _Snapshot(
        seed=_seed_of(ctx),
        clock=getattr(ctx, "clock", None),
        rng=getattr(ctx, "rng", None),
        seed_hex=seed_hex,
        identity=identity,
    )
    try:
        setattr(ctx, _ATTR, snapshot)
    except (AttributeError, TypeError):  # 只读 ctx：退化为本次调用自用快照
        pass
    return snapshot


def entropy_source(ctx: Any) -> str:
    """本次求值的熵来源：`"frozen"`（执行冻结 seed）或 `"fallback"`（非重放默认）。

    运维/证据要能一眼分辨「这次 `$random` 是不是可复现的」——审计 R19/O09 的教训是
    「看起来接了上下文」与「真的接了」在日志里长得一样。
    """
    if ctx is None:
        return "fallback"
    return "frozen" if _snapshot(ctx).seed_hex is not None else "fallback"


def _now(args: list[Any], ctx: Any) -> Any:
    """`$now()`：UTC ISO 8601 毫秒时间串。"""
    moment = dt.datetime.fromtimestamp(_snapshot(ctx).now_ms() / 1000, tz=_UTC)
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _millis(args: list[Any], ctx: Any) -> Any:
    """`$millis()`：当前 epoch 毫秒。"""
    return _snapshot(ctx).now_ms()


def _random(args: list[Any], ctx: Any) -> Any:
    """`$random()`：`[0, 1)`。"""
    return _snapshot(ctx).random_value()


def _shuffle(args: list[Any], ctx: Any) -> Any:
    """`$shuffle(value)`：复制后随机重排；不可迭代（含 `None`/`U`）→ `U`。"""
    sentinel = undefined()
    value = args[0]
    if value is sentinel or value is None:
        return sentinel
    try:
        items = list(value)
    except TypeError:
        return sentinel
    key = _canonical(items)
    if key is None:
        key = repr(items)
    return _snapshot(ctx).shuffled(key, items)


register(
    FunctionSpec(
        "$now",
        0,
        0,
        _now,
        "propagate",
        "$now()：UTC ISO 8601 毫秒时间串；时钟异常不封装（:4830）",
        deterministic=False,
    )
)

register(
    FunctionSpec(
        "$millis",
        0,
        0,
        _millis,
        "propagate",
        "$millis()：当前 epoch 毫秒；与同次求值的 $now() 同源（:4831）",
        deterministic=False,
    )
)

register(
    FunctionSpec(
        "$random",
        0,
        0,
        _random,
        "propagate",
        "$random()：随机值 [0,1)；同次求值内只取一次样（:4832）",
        deterministic=False,
    )
)

register(
    FunctionSpec(
        "$shuffle",
        1,
        1,
        _shuffle,
        "propagate",
        "$shuffle(value)：复制后随机重排，保持长度；不可迭代/None/U → U（:4833）",
        deterministic=False,
    )
)
