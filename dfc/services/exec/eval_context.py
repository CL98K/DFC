# -*- coding: utf-8 -*-
"""执行求值上下文的受理侧冻结（`dfc-eval-context-v1`）。

权威合同：`docs/design/数织云DFC架构设计.md:712`

    正式 execution 首次受理事务把 `{version:1, clock_ms, seed_hex,
    rng_algorithm:"hmac-sha256-counter-v1"}` 作为冻结执行元数据与执行身份**原子持久化**；
    `clock_ms` 是数据库受理时刻 UTC epoch 毫秒整数，`seed_hex` 是 CSPRNG 32 字节的
    小写十六进制；经冻结计划注入所有 step/算子/表达式，worker 重启/接管/自动重试均
    复用，**不从墙钟或行内容重新生成**；新 execution 默认新上下文；旧执行缺上下文
    不能补造。

为什么单独成模块：受理侧有两处 INSERT（`dfc/services/exec/execution.py::_create_execution`
供重试/补数/重算复用，`dfc/services/release/release.py::request_run` 供手动与定时触发），
派工侧有 `dfc/runtime/worker/placement.py::build_plan`，运行期有
`dfc/runtime/operators/expr.py::EvalExecution`。四处必须用**同一个**版本串、算法名与
段落顺序，否则「冻结了但没人认」或者「认得了但字段对不上」。

运行期怎么用（`dfc/runtime/operators/exprfuncs/nondeterministic.py`）：

    K = HMAC-SHA256(bytes.fromhex(seed_hex), JCS_UTF8(eval_identity))
    $random  = HMAC-SHA256(K, JCS_UTF8(["random", "", "0"])) 的高 53 位 / 2^53
    $shuffle = 逆向 Fisher-Yates，块来自 ["shuffle", digest(输入数组), str(i)]

所以 `seed_hex` 与 `eval_identity` 一动，序列就完全不同；二者同值则**逐位可重放**。
"""

from __future__ import annotations

import os
import secrets
from datetime import datetime
from typing import Any

from dfc.common import timeutil

#: 上下文结构的版本（设计 `:712` 的 `version:1`）
EVAL_CONTEXT_VERSION = 1
#: 求值身份第 0 段（设计 `:714` 的域分隔串）
EVAL_CONTEXT_TAG = "dfc-eval-context-v1"
#: 随机算法名（设计 `:712`；运行期 `EvalExecution.from_frozen` 逐字校验）
RNG_ALGORITHM = "hmac-sha256-counter-v1"
#: seed 字节数（CSPRNG）
SEED_BYTES = 32
#: 求值身份段数：`[tag, step_id, operator_instance_id, input_edge_id, chunk_id,
#: row_ordinal, field_id, call_path]`（设计 `:714`，与 `expr.py::EvalExecution` 一致）
IDENTITY_SLOTS = 8

#: 历史执行（本列上线前受理）允许以 fallback 运行的显式开关。
#: 默认关闭：缺上下文一律拒绝派工，避免「静默不可重放」被执行当成可复现。
ALLOW_LEGACY_ENV = "DFC_ALLOW_LEGACY_EVAL_CONTEXT"

_CONTEXT_KEYS = ("version", "clock_ms", "seed_hex", "rng_algorithm", "eval_identity")


class EvalContextError(Exception):
    """受理/派工侧的求值上下文拒绝（`kind` 直接进 `PlacementError`/`ApiError` 口径）。"""

    def __init__(self, kind: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind
        self.message = message


def legacy_allowed() -> bool:
    """运维是否显式放行「历史执行缺上下文」（默认不放行）。"""
    raw = str(os.environ.get(ALLOW_LEGACY_ENV) or "").strip().lower()
    return raw in ("1", "true", "yes", "on")


def _identity_template(*, execution_id: str, run_id: str) -> list[Any]:
    """受理时刻的身份模板：execution/run 已定，逐 step 与行序在派工/求值时补齐。

    第 1 段放 execution_id（重试/补数/重算都是**新** execution_id，天然独立），
    第 2/3/4 段（operator/edge/chunk）留给派工与运行期填，第 5/6 段（row_ordinal/
    field_id）留给表达式求值，末段是闭包调用路径。
    """
    slots: list[Any] = [EVAL_CONTEXT_TAG, execution_id, "", "", "", "", "", []]
    del run_id  # 运行标识不参与身份（设计 :714 只到 chunk_id 一级），仅随上下文留档
    return slots


def new_eval_context(
    *,
    execution_id: str,
    run_id: str,
    now: datetime | None = None,
) -> dict[str, Any]:
    """受理时**一次性**生成上下文；此后只读，不得重算。"""
    moment = now if now is not None else timeutil.utcnow()
    context: dict[str, Any] = {
        "version": EVAL_CONTEXT_VERSION,
        "clock_ms": int(round(moment.timestamp() * 1000)),
        "seed_hex": secrets.token_bytes(SEED_BYTES).hex(),
        "rng_algorithm": RNG_ALGORITHM,
        "eval_identity": _identity_template(execution_id=execution_id, run_id=run_id),
    }
    # 留档用：不是身份段，但排查时必须能对上「哪个 run 冻结的」
    context["execution_id"] = str(execution_id)
    context["run_id"] = str(run_id)
    return context


def is_complete(context: Any) -> bool:
    """结构校验：受理写入前与派工读取后都按同一口径判。"""
    if not isinstance(context, dict):
        return False
    if not all(key in context for key in _CONTEXT_KEYS):
        return False
    if context.get("version") != EVAL_CONTEXT_VERSION:
        return False
    if context.get("rng_algorithm") != RNG_ALGORITHM:
        return False
    seed = context.get("seed_hex")
    if not isinstance(seed, str) or len(seed) != SEED_BYTES * 2 or seed.lower() != seed:
        return False
    try:
        bytes.fromhex(seed)
    except ValueError:
        return False
    clock_ms = context.get("clock_ms")
    if not isinstance(clock_ms, int) or isinstance(clock_ms, bool) or clock_ms <= 0:
        return False
    identity = context.get("eval_identity")
    return isinstance(identity, list) and len(identity) == IDENTITY_SLOTS


def dispatch_context(execution: dict[str, Any] | None, *, execution_id: str) -> dict[str, Any] | None:
    """派工侧读取：完整就返回上下文；缺失时按「历史执行开关」决定拒绝还是放行。

    * 有值但不完整 → 一律 `eval_context_invalid`（拒绝比猜更安全：补造会让「可重放」
      成为谎话）；
    * 无值且未显式放行 → `eval_context_missing`（lead 明确要求：新受理执行缺它必须
      拒绝派工，禁静默 fallback）；
    * 无值且显式放行（`ALLOW_LEGACY_ENV=1`）→ 返回 `None`，运行期据此标
      `source="fallback"` 并在执行日志里记「不可重放」。
    """
    raw = (execution or {}).get("eval_context")
    if raw is None:
        if legacy_allowed():
            return None
        raise EvalContextError(
            "eval_context_missing",
            f"执行 {execution_id} 没有冻结的求值上下文（eval_context）："
            "受理时必须按 dfc-eval-context-v1（设计 :712）原子写入；"
            "历史执行如需以不可重放方式继续，须显式设置 DFC_ALLOW_LEGACY_EVAL_CONTEXT=1",
        )
    if not is_complete(raw):
        raise EvalContextError(
            "eval_context_invalid",
            f"执行 {execution_id} 的求值上下文不完整：{raw!r}；"
            "缺字段或版本/算法不符时不得补造（设计 :712）",
        )
    return dict(raw)


def for_step(context: dict[str, Any] | None, *, step_id: str) -> dict[str, Any] | None:
    """把执行级上下文收窄到某个 step（只填身份第 1 段与 `step_id`，seed 不动）。"""
    if context is None:
        return None
    narrowed = dict(context)
    identity = list(context.get("eval_identity") or ())
    if len(identity) == IDENTITY_SLOTS:
        identity[1] = str(step_id)
    narrowed["eval_identity"] = identity
    narrowed["step_id"] = str(step_id)
    return narrowed
