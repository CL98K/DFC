# -*- coding: utf-8 -*-
"""DCG 编译 + durable build intent（§4.13 三指纹 / §4.14 构建五步）。

为什么单独成包：编译只发生在「冻结期」（发布时），运行期只认冻结产物
（§2.4 依赖方向）。把编译放在这里，step 子进程就不必导入建模库，也不会
在块循环里边跑边改算子链——那样同一个执行前后两块的行为会不一致。
"""

from __future__ import annotations

from dfc.build import compiler, intent
from dfc.build.compiler import (
    CHUNK_CONTRACT,
    GENERATOR_VERSION,
    SNAPSHOT_FORMAT,
    CompileError,
    Compiled,
    DraftEdge,
    DraftNode,
    Snapshot,
    compile_model,
    compile_snapshot,
    default_env,
    fingerprint_env,
    fingerprint_package,
    fingerprint_source,
    load_snapshot,
    package_id,
    parse_snapshot,
)
from dfc.build.intent import (
    DEFAULT_LEASE_SECONDS,
    INTENT_FORMAT,
    STATE_FAILED,
    STATE_PENDING,
    STATE_RUNNING,
    STATE_SUCCEEDED,
    STATES,
    TERMINAL_STATES,
    BuildIntent,
    BuildOutcome,
    Claim,
    IntentError,
    claim,
    find,
    finish,
    heartbeat,
    intent_id,
    load,
    run_build,
)

__all__ = [
    "CHUNK_CONTRACT",
    "DEFAULT_LEASE_SECONDS",
    "GENERATOR_VERSION",
    "INTENT_FORMAT",
    "SNAPSHOT_FORMAT",
    "STATES",
    "STATE_FAILED",
    "STATE_PENDING",
    "STATE_RUNNING",
    "STATE_SUCCEEDED",
    "TERMINAL_STATES",
    "BuildIntent",
    "BuildOutcome",
    "Claim",
    "CompileError",
    "Compiled",
    "DraftEdge",
    "DraftNode",
    "IntentError",
    "Snapshot",
    "claim",
    "compile_model",
    "compile_snapshot",
    "compiler",
    "default_env",
    "find",
    "fingerprint_env",
    "fingerprint_package",
    "fingerprint_source",
    "finish",
    "heartbeat",
    "intent",
    "intent_id",
    "load",
    "load_snapshot",
    "package_id",
    "parse_snapshot",
    "run_build",
]
