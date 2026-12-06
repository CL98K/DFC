"""R17 回归：候选为空的必需 step 不能让整装「少一个成员也算成功」。

审计条目（`docs/impl/full-repository-audit-2026-12-06.md` §12 R17）：
`dfc/runtime/worker/stage_policy.py:570` 的 `steps = tuple(item for item in stage.steps if item.candidates)`
把「候选为空」的必需 step 直接过滤掉，于是求解器只给剩下的 step 求布局，
`admitted=True`——stage 里那个 step 一个节点都没分到，却照样被判「可以开跑」。
`solve_stage` 自己的 docstring 第 2 条写得很清楚：「证据不完整（配额未初始化/候选为空）
→ `candidate_not_ready`」，代码与契约不一致。
"""

from __future__ import annotations

from dfc.runtime.worker import stage_policy as sp

NOW = 1_000.0


def _node(node_id: str, quota: int) -> sp.NodeFacts:
    return sp.NodeFacts(
        node_id=node_id,
        quota=quota,
        status="online",
        quota_revision=1,
        materials_ready=True,
        recovery_blocked=False,
        reservations=(),
    )


def _options() -> sp.SolveOptions:
    return sp.SolveOptions(now=NOW)


def _stage(*steps: sp.StepFacts) -> sp.StageFacts:
    return sp.StageFacts(
        execution_id="exec-1",
        stage_id="stage-1",
        steps=steps,
        edges=(),
        admission_seq=1,
        ready_at=None,
        colocate_deadline=None,
        dependency_ready=True,
        protected=False,
    )


def test_required_step_without_candidates_blocks_the_whole_stage() -> None:
    stage = _stage(
        sp.StepFacts(step_id="a", candidates=("n1",)),
        sp.StepFacts(step_id="b", candidates=()),
    )

    decision = sp.solve_stage(stage, [_node("n1", 4)], options=_options())

    assert decision.admitted is False, "候选为空的 step 被过滤掉后仍判 admitted：必需 step 没被布局"
    assert decision.reason == sp.REASON_CANDIDATE_NOT_READY
    assert decision.assignment is None


def test_all_steps_without_candidates_still_report_candidate_not_ready() -> None:
    stage = _stage(sp.StepFacts(step_id="a", candidates=()))

    decision = sp.solve_stage(stage, [_node("n1", 4)], options=_options())

    assert decision.admitted is False
    assert decision.reason == sp.REASON_CANDIDATE_NOT_READY
