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
import json
import random
import time
from typing import Any

from . import FunctionSpec, register, undefined

_UTC = dt.timezone.utc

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


class _Snapshot:
    """一次求值内的非确定值快照。"""

    def __init__(self, *, seed: Any = 0, clock: Any = None, rng: Any = None) -> None:
        self.seed = seed
        self.clock = _DefaultClock() if clock is None else clock
        self.rng = _DefaultRandom(seed) if rng is None else rng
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
    """跨求值默认种子：行内容摘要（同一行重跑同结果，不同行不同）。"""
    row = getattr(ctx, "row", None)
    text = _canonical(row) if isinstance(row, dict) else None
    if not text:
        return 0
    return int.from_bytes(hashlib.blake2b(text.encode("utf-8"), digest_size=8).digest(), "big")


def _snapshot(ctx: Any) -> _Snapshot:
    """取（或惰性挂上）本次求值的快照。`ctx is None` 时每次新建。"""
    if ctx is None:
        return _Snapshot()
    snapshot = getattr(ctx, _ATTR, None)
    if isinstance(snapshot, _Snapshot):
        return snapshot
    snapshot = _Snapshot(
        seed=_seed_of(ctx),
        clock=getattr(ctx, "clock", None),
        rng=getattr(ctx, "rng", None),
    )
    try:
        setattr(ctx, _ATTR, snapshot)
    except (AttributeError, TypeError):  # 只读 ctx：退化为本次调用自用快照
        pass
    return snapshot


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
