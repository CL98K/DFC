# -*- coding: utf-8 -*-
"""O09 闭环：执行受理时必须**原子冻结**求值上下文，派工侧只读它，缺了就拒绝派工。

审计条目（`docs/impl/full-repository-audit-2026-12-06.md` §13 O09）与权威合同
`docs/design/数织云DFC架构设计.md:712`（`dfc-eval-context-v1`）：

    `{version:1, clock_ms, seed_hex, rng_algorithm:"hmac-sha256-counter-v1"}`
    在正式 execution 首次受理事务里与执行身份**原子持久化**，经冻结计划注入所有
    step/算子/表达式；worker 重启/接管/自动重试复用，**不得**从墙钟或行内容重新
    生成；新 execution 默认新上下文。

修复前的事实：`dfc_execution` 没有这一列，受理侧（`_create_execution` /
`release.request_run`）也不写 → `plan.eval_context` 恒为 `None`，运行期一律退化成
`source="fallback"`（不可重放），即设计 `:712` 完全没落地。运行期的 HMAC 派生本身
已有单测（`tests/unit/test_b4_operator_eval_context.py`），这里补的是「值从哪来」。

真库验证（`DFC_ENV=test DFC_PGPW=111111 DFC_TEST_DB=dfc_test9_b4b`）：要证明的正是
「同事务写入 + 列约束 + 跨进程可见」，替身证明不了。
"""

from __future__ import annotations

from rt_ports import PORTS

import re

import pytest
from psycopg.types.json import Jsonb

import support
from dfc.common import timeutil
from dfc.runtime.worker import placement
from dfc.services.exec import execution as exec_service
from dfc.store.pg import Database

#: 平台全局身份：受理/重试用例不做空间成员关系铺陈（那部分已有自己的用例）
SUPER_USER = {"account": "b4-eval-context", "role": "super"}

#: 32 字节 CSPRNG 的小写十六进制（`docs/design/数织云DFC架构设计.md:712`）
SEED_PATTERN = re.compile(r"^[0-9a-f]{64}$")

#: 求值身份 8 段：`["dfc-eval-context-v1", step, operator, edge, chunk, row_ordinal, field, call_path]`
IDENTITY_SLOTS = 8


def _run(body):
    async def wrapper():
        db = Database(support.test_dsn(), name="dfc-o09-eval-context", min_size=1, max_size=4)
        await db.open()
        try:
            return await body(db)
        finally:
            await db.close()

    return support.run(lambda: wrapper())


async def _seed_execution(db: Database, execution_id: str, *, eval_context=Ellipsis) -> None:
    """一条可重试的父执行（`failed` + `recovery_state=checking` 才允许重试）。"""
    columns = [
        "id",
        "flow_id",
        "release",
        "workspace_id",
        "run_id",
        "status",
        "trigger_kind",
        "trace_id",
        "started_at",
        "flow_owner",
    ]
    values: list[object] = [
        execution_id,
        "flw_o09",
        "rel_o09",
        support.TEST_WORKSPACE_ID,
        f"run_{execution_id}",
        "failed",
        "manual",
        f"trace_{execution_id}",
        timeutil.utcnow(),
        "",
    ]
    if eval_context is not Ellipsis:
        columns.append("eval_context")
        values.append(None if eval_context is None else Jsonb(eval_context))
    placeholders = ",".join("%s" for _ in columns)
    await db.execute(
        f"INSERT INTO dfc_execution ({', '.join(columns)}) VALUES ({placeholders})",
        tuple(values),
    )


async def _eval_context_of(db: Database, execution_id: str) -> dict | None:
    return await db.fetch_one(
        "SELECT eval_context FROM dfc_execution WHERE id = %s", (execution_id,)
    )


def test_retry_execution_freezes_eval_context(api_db: str) -> None:
    """重试受理（也是「新 execution」）必须在同一事务里落下 `eval_context`。"""

    async def body(db: Database):
        await _seed_execution(db, "exe_o09_parent")
        result = await exec_service.retry_execution(db, SUPER_USER, "exe_o09_parent")
        new_id = result["execution"]["id"]
        return new_id, await _eval_context_of(db, new_id)

    new_id, row = _run(body)

    assert row is not None, f"执行 {new_id} 不存在"
    context = row["eval_context"]
    assert isinstance(context, dict), f"受理没有冻结求值上下文（eval_context={context!r}）"
    assert context.get("version") == 1, f"上下文版本必须是 1，实际 {context.get('version')!r}"
    assert SEED_PATTERN.match(str(context.get("seed_hex") or "")), (
        f"seed_hex 必须是 32 字节 CSPRNG 的小写十六进制，实际 {context.get('seed_hex')!r}"
    )
    assert context.get("rng_algorithm") == "hmac-sha256-counter-v1", (
        f"rng_algorithm 必须与设计 :712 一致，实际 {context.get('rng_algorithm')!r}"
    )
    clock_ms = context.get("clock_ms")
    assert isinstance(clock_ms, int) and clock_ms > 0, f"clock_ms 必须是受理时刻毫秒，实际 {clock_ms!r}"
    identity = context.get("eval_identity")
    assert isinstance(identity, list) and len(identity) == IDENTITY_SLOTS, (
        f"eval_identity 必须是 {IDENTITY_SLOTS} 段数组，实际 {identity!r}"
    )
    assert identity[0] == "dfc-eval-context-v1", f"身份第 0 段必须是版本串，实际 {identity[0]!r}"


def test_two_executions_never_share_a_seed(api_db: str) -> None:
    """同一父执行重试两次 = 两个新 execution → 两条上下文必须独立（新 seed）。"""

    async def body(db: Database):
        await _seed_execution(db, "exe_o09_parent2")
        first = await exec_service.retry_execution(db, SUPER_USER, "exe_o09_parent2")
        # 重试出的执行是 queued，先置回 failed 才能再重试一次
        await db.execute(
            "UPDATE dfc_execution SET status = 'failed' WHERE id = %s",
            (first["execution"]["id"],),
        )
        second = await exec_service.retry_execution(db, SUPER_USER, first["execution"]["id"])
        return (
            first["execution"]["id"],
            await _eval_context_of(db, first["execution"]["id"]),
            second["execution"]["id"],
            await _eval_context_of(db, second["execution"]["id"]),
        )

    first_id, first_row, second_id, second_row = _run(body)

    first_seed = (first_row or {}).get("eval_context", {}).get("seed_hex")
    second_seed = (second_row or {}).get("eval_context", {}).get("seed_hex")
    assert first_seed, f"执行 {first_id} 没有冻结 seed"
    assert second_seed, f"执行 {second_id} 没有冻结 seed"
    assert first_seed != second_seed, "两次受理复用了同一个 seed（序列可被跨执行预测）"
    first_identity = (first_row or {}).get("eval_context", {}).get("eval_identity")
    second_identity = (second_row or {}).get("eval_context", {}).get("eval_identity")
    assert first_identity != second_identity, f"两次受理复用了同一个求值身份：{first_identity!r}"


def test_dispatch_reads_the_frozen_context_and_refuses_when_missing(api_db: str) -> None:
    """派工侧必须读到执行行上的上下文；没有就明确拒绝，而不是静默 fallback。"""

    async def body(db: Database):
        await _seed_execution(db, "exe_o09_frozen", eval_context={
            "version": 1,
            "clock_ms": 1700000000123,
            "seed_hex": "00" * 32,
            "rng_algorithm": "hmac-sha256-counter-v1",
            "eval_identity": ["dfc-eval-context-v1", "", "", "", "", "", "", []],
        })
        await _seed_execution(db, "exe_o09_legacy", eval_context=None)
        return (
            await placement._execution_row(db, "exe_o09_frozen"),
            await placement._execution_row(db, "exe_o09_legacy"),
        )

    frozen, legacy = _run(body)

    context = frozen.get("eval_context")
    assert isinstance(context, dict), f"派工读取执行行时没有带 eval_context：{frozen!r}"
    assert context["seed_hex"] == "00" * 32
    assert legacy.get("eval_context") is None, f"历史执行不该凭空长出上下文：{legacy!r}"


def test_build_plan_refuses_an_execution_without_eval_context(monkeypatch: pytest.MonkeyPatch) -> None:
    """新受理执行缺上下文 → 拒绝派工，错误码必须明确（禁静默 fallback）。"""

    async def fake_execution_row(db, execution_id):
        return {"id": execution_id, "run_id": "run_x", "eval_context": None}

    monkeypatch.delenv("DFC_ALLOW_LEGACY_EVAL_CONTEXT", raising=False)
    monkeypatch.setattr(placement, "_execution_row", fake_execution_row)

    with pytest.raises(placement.PlacementError) as excinfo:
        support.run(
            lambda: placement.build_plan(
                None, execution_id="exe_o09_missing", step_id="s1", node_id="n1", ports=PORTS
            )
        )

    assert excinfo.value.kind == "eval_context_missing", (
        f"缺求值上下文必须以 eval_context_missing 拒绝，实际 {excinfo.value.kind}"
    )


def test_legacy_fallback_needs_an_explicit_switch(monkeypatch: pytest.MonkeyPatch) -> None:
    """历史执行只允许在运维显式开关下走 fallback（且运行期会标记不可重放）。"""

    async def fake_execution_row(db, execution_id):
        return {"id": execution_id, "run_id": "run_x", "eval_context": None}

    monkeypatch.setenv("DFC_ALLOW_LEGACY_EVAL_CONTEXT", "1")
    monkeypatch.setattr(placement, "_execution_row", fake_execution_row)

    try:
        support.run(
            lambda: placement.build_plan(
                None, execution_id="exe_o09_legacy2", step_id="s1", node_id="n1", ports=PORTS
            )
        )
    except placement.PlacementError as exc:
        assert exc.kind != "eval_context_missing", (
            "显式开关下不该再以 eval_context_missing 拒绝历史执行"
        )
    except Exception:  # noqa: BLE001 - 走到更后面的失败即证明闸门已放行
        pass
