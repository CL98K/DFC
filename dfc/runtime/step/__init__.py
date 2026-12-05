"""step 子进程（`dfc/runtime/step/`）。

导入面按 §2.4 收窄：execution loop 只能依赖 `runtime → connectors/transport/
resources/operators/common`，这里额外只用了 `store`（写运行表，见 store.py 的说明）。
"""

from __future__ import annotations

from dfc.runtime.step.plan import (
    SOURCE_PLAN_FORMAT,
    ChunkLimits,
    SinkPlan,
    SourcePlan,
    StepPlan,
    TransformPlan,
    load_limits,
)
from dfc.runtime.step.resource_input import StepInputs, open_step_inputs
from dfc.runtime.step.runner import (
    MAX_RETRIES,
    STEP_CANCELLED,
    STEP_FAILED,
    STEP_SUCCEEDED,
    StepRunResult,
    StepRunner,
    call_with_retry,
    resplit,
)
# 子模块与同名函数不能共存于同一属性：这里把 `selfcheck` 这个属性留给**子模块**
# （`dfc.runtime.step.selfcheck.selfcheck()` 和 `python -m dfc.runtime.step.selfcheck`
# 都靠它），函数另起别名 `run_selfcheck`，避免包属性被子模块覆盖成函数。
from dfc.runtime.step import selfcheck
from dfc.runtime.step.selfcheck import main as selfcheck_main

run_selfcheck = selfcheck.selfcheck

__all__ = [
    "MAX_RETRIES",
    "SOURCE_PLAN_FORMAT",
    "STEP_CANCELLED",
    "STEP_FAILED",
    "STEP_SUCCEEDED",
    "ChunkLimits",
    "SinkPlan",
    "SourcePlan",
    "StepInputs",
    "StepPlan",
    "StepRunResult",
    "StepRunner",
    "TransformPlan",
    "call_with_retry",
    "load_limits",
    "open_step_inputs",
    "resplit",
    "run_selfcheck",
    "selfcheck",
    "selfcheck_main",
]