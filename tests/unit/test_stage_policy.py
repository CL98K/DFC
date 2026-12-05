"""`stage_fifo_fit_v1` 策略求解的纯函数测试（设计 §6.2.5.1）。

全部不碰数据库：`solve_stage` 只吃快照、只吐确定性结论或等待原因，所以这些用例
可以在任何机器上复现「同一输入同一输出」。覆盖：

① 确定性（同一输入多次/换输入顺序结果一致，平局按 ID 而不是主机名/响应）；
② 4096 次移动预算耗尽 → 明确 `search_deferred`，且预算耗尽不毁掉已证明的完整布局；
③ `capacity_infeasible` / `candidate_not_ready` / `slots_busy` / `colocate_wait` 四码互不混用；
④ `continuous`（含 preparing）/`unknown` 不被抢占；
⑤ 负容量/负预留钳到 0；
⑥ 同一预留身份在多处出现只扣一次（并集去重）；
⑦ 保护 owner 自己可以继续用「其它」完整布局，也仍被真实 available 约束。
"""

from __future__ import annotations

import pytest

from dfc.runtime.worker import stage_policy as sp

NOW = 1_000.0


# --------------------------------------------------------------------------- #
# 快照构造
# --------------------------------------------------------------------------- #
def _node(
    node_id: str,
    quota: int,
    *,
    status: str = "online",
    quota_revision: int = 1,
    materials_ready: bool = True,
    recovery_blocked: bool = False,
    reservations: tuple[sp.Reservation, ...] = (),
) -> sp.NodeFacts:
    return sp.NodeFacts(
        node_id=node_id,
        quota=quota,
        status=status,
        quota_revision=quota_revision,
        materials_ready=materials_ready,
        recovery_blocked=recovery_blocked,
        reservations=reservations,
    )


def _res(reservation_id: str, node_id: str, slots: int, kind: str = "finite") -> sp.Reservation:
    return sp.Reservation(reservation_id=reservation_id, node_id=node_id, slots=slots, kind=kind)


def _step(step_id: str, *candidates: str) -> sp.StepFacts:
    return sp.StepFacts(step_id=step_id, candidates=tuple(candidates))


def _stage(
    *steps: sp.StepFacts,
    edges: tuple[tuple[str, str, int], ...] = (),
    admission_seq: int | None = 1,
    ready_at: float | None = None,
    colocate_deadline: float | None = None,
    dependency_ready: bool = True,
    execution_id: str = "exec-1",
    stage_id: str = "stage-1",
    protected: bool = False,
) -> sp.StageFacts:
    return sp.StageFacts(
        execution_id=execution_id,
        stage_id=stage_id,
        steps=tuple(steps),
        edges=edges,
        admission_seq=admission_seq,
        ready_at=ready_at,
        colocate_deadline=colocate_deadline,
        dependency_ready=dependency_ready,
        protected=protected,
    )


def _options(**kwargs) -> sp.SolveOptions:
    kwargs.setdefault("now", NOW)
    return sp.SolveOptions(**kwargs)


# --------------------------------------------------------------------------- #
# ① 确定性
# --------------------------------------------------------------------------- #
def test_same_input_solves_to_same_layout() -> None:
    stage = _stage(
        _step("s1", "n2", "n1"),
        _step("s2", "n1", "n2"),
        _step("s3", "n2", "n3"),
        edges=(("s1", "s2", 5),),
    )
    nodes = [_node("n1", 4), _node("n2", 4), _node("n3", 4)]

    first = sp.solve_stage(stage, nodes, options=_options())
    assert first.reason == sp.REASON_READY and first.admitted
    results = {
        tuple(sorted(sp.solve_stage(stage, nodes, options=_options()).as_map().items()))
        for _ in range(5)
    }
    assert results == {tuple(sorted(first.as_map().items()))}, "同一输入多次求解必须完全一致"

    # 输入顺序（节点顺序、候选顺序）不允许改变结论：只按稳定 ID 排序。
    reordered_stage = _stage(
        _step("s3", "n3", "n2"),
        _step("s1", "n1", "n2"),
        _step("s2", "n2", "n1"),
        edges=(("s1", "s2", 5),),
    )
    reordered_nodes = [_node("n3", 4), _node("n1", 4), _node("n2", 4)]
    again = sp.solve_stage(reordered_stage, reordered_nodes, options=_options())
    assert again.as_map() == first.as_map()

    # 持久化后的 assignment 也是有序的（不泄漏 dict 插入顺序）。
    assert list(first.as_map().items()) == sorted(first.as_map().items())


# --------------------------------------------------------------------------- #
# ② 4096 次移动预算
# --------------------------------------------------------------------------- #
def test_move_budget_exhaustion_reports_search_deferred() -> None:
    assert sp.MAX_MOVE_CHECKS == 4096, "设计固定 4096 次移动检查上限"

    # 70 个 step × 60 个候选节点 = 4200 个「单 step 移动」，超过 4096 上限；没有边权时
    # 首轮不存在严格改善，预算便在「候选还没穷尽」时耗尽——正是设计 :1199-1200 的场景。
    node_ids = [f"n{index:02d}" for index in range(60)]
    nodes = [_node(node_id, 2) for node_id in node_ids]
    stage = _stage(*[_step(f"s{index:02d}", *node_ids) for index in range(70)])

    starved = sp.solve_stage(stage, nodes, options=_options(defer_on_budget=True))
    assert starved.reason == sp.REASON_SEARCH_DEFERRED
    assert starved.phase == sp.PHASE_WAITING
    assert starved.move_checks == sp.MAX_MOVE_CHECKS and starved.budget_exhausted
    assert starved.assignment is None and not starved.admitted, "deferred 不得暴露任何布局"
    assert sp.REASON_SEARCH_DEFERRED in sp.REASONS

    # 同一个「预算耗尽」状态在默认口径下仍然保住已证明的完整布局（设计 :1200）：
    # 预算耗尽不等于无解，也不得退回等待。
    kept = sp.solve_stage(stage, nodes, options=_options())
    assert kept.reason == sp.REASON_READY and kept.admitted
    assert kept.budget_exhausted and kept.move_checks == sp.MAX_MOVE_CHECKS
    assert len(kept.as_map()) == 70

    # 另一条路径：预算内的严格改善仍然照常生效（边权让两个 step 想挪到一起）。
    improving = _stage(
        _step("a1", "n1", "n2"), _step("a2", "n1", "n2"), edges=(("a1", "a2", 5),)
    )
    converged = sp.solve_stage(
        improving,
        [_node("n1", 1), _node("n2", 2)],
        options=_options(max_move_checks=sp.MAX_MOVE_CHECKS, defer_on_budget=True),
    )
    assert converged.reason == sp.REASON_READY and converged.admitted
    assert converged.move_checks < sp.MAX_MOVE_CHECKS and not converged.budget_exhausted
    assert set(converged.as_map().values()) == {"n2"}, "改善把整 stage 收到同一个节点"


# --------------------------------------------------------------------------- #
# ③ 四种原因各自一个码
# --------------------------------------------------------------------------- #
def test_distinct_defer_reasons() -> None:
    def reason_of(stage: sp.StageFacts, nodes: list[sp.NodeFacts]) -> sp.StageDecision:
        return sp.solve_stage(stage, nodes, options=_options())

    # 结构无容量：3 个 step 只有 1 个候选节点、quota=2。
    structural = reason_of(
        _stage(*[_step(f"s{i}", "n1") for i in range(3)]), [_node("n1", 2)]
    )
    assert structural.reason == sp.REASON_CAPACITY_INFEASIBLE
    assert not structural.admitted

    # 材料未就绪（eligible 不足）：配额够，但节点材料证据不满足。
    materials = reason_of(
        _stage(*[_step(f"s{i}", "n1") for i in range(2)]),
        [_node("n1", 5, materials_ready=False)],
    )
    assert materials.reason == sp.REASON_CANDIDATE_NOT_READY

    # 占槽忙：结构够、eligible 够，只是当前空槽不够。整装窗口已经过去（deadline 已过），
    # 所以这里不再等整装，直接落到 available 的结论上。
    busy = reason_of(
        _stage(*[_step(f"s{i}", "n1") for i in range(3)], colocate_deadline=NOW - 1),
        [_node("n1", 3, reservations=(_res("r-busy", "n1", 1),))],
    )
    assert busy.reason == sp.REASON_SLOTS_BUSY

    # 整装等待：结构上能整装，只是此刻没有共同节点空得出整个 stage。
    colocate = reason_of(
        _stage(_step("s1", "n1", "n2"), _step("s2", "n1", "n2")),
        [
            _node("n1", 5, reservations=(_res("r-a", "n1", 4),)),
            _node("n2", 5, reservations=(_res("r-b", "n2", 4),)),
        ],
    )
    assert colocate.reason == sp.REASON_COLOCATE_WAIT
    assert colocate.colocate_deadline == pytest.approx(NOW + sp.COLOCATE_WAIT_SECONDS)
    assert not colocate.admitted, "整装等待不占真实槽位、也不签发"

    four = {
        structural.reason,
        materials.reason,
        busy.reason,
        colocate.reason,
    }
    assert len(four) == 4, f"四类原因必须是四个不同的码：{sorted(four)}"
    assert four <= set(sp.REASONS)

    # 重试不后移 deadline：同一 stage 带着已记录 deadline 再求解，deadline 不变。
    retry = sp.solve_stage(
        _stage(
            _step("s1", "n1", "n2"),
            _step("s2", "n1", "n2"),
            colocate_deadline=colocate.colocate_deadline,
        ),
        [
            _node("n1", 5, reservations=(_res("r-a", "n1", 4),)),
            _node("n2", 5, reservations=(_res("r-b", "n2", 4),)),
        ],
        options=_options(now=NOW + 30),
    )
    assert retry.reason == sp.REASON_COLOCATE_WAIT
    assert retry.colocate_deadline == colocate.colocate_deadline

    # deadline 过后：先试整装（不可能），再允许跨机拆分——不是「无解」。
    after = sp.solve_stage(
        _stage(
            _step("s1", "n1", "n2"),
            _step("s2", "n1", "n2"),
            colocate_deadline=colocate.colocate_deadline,
        ),
        [
            _node("n1", 5, reservations=(_res("r-a", "n1", 4),)),
            _node("n2", 5, reservations=(_res("r-b", "n2", 4),)),
        ],
        options=_options(now=NOW + sp.COLOCATE_WAIT_SECONDS + 1),
    )
    assert after.reason == sp.REASON_READY and after.admitted
    assert set(after.as_map().values()) == {"n1", "n2"}


# --------------------------------------------------------------------------- #
# ④ 长驻/未知预留不被抢占
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", ["continuous", "preparing", "unknown"])
def test_long_lived_reservations_are_not_preempted(kind: str) -> None:
    """长驻任务占着的槽永远等不到，只能等它自己结束：策略既不抢占，也不假装有槽。"""
    # (a) 结构上还能整装、但唯一候选节点被长驻任务占满 → 先在整装窗口里等，不签发。
    nodes = [_node("n1", 2, reservations=(_res("r-live", "n1", 2, kind),))]
    stage = _stage(_step("s1", "n1"), _step("s2", "n1"))

    waiting = sp.solve_stage(stage, nodes, options=_options())
    assert not waiting.admitted, "长驻预留绝对不能被抢占"
    assert waiting.reason == sp.REASON_COLOCATE_WAIT
    assert waiting.assignment is None

    # 整装窗口过去以后，原因收敛到 long_lived_occupied：这是「等不到」而不是「暂时忙」。
    expired = sp.solve_stage(
        _stage(
            _step("s1", "n1"),
            _step("s2", "n1"),
            colocate_deadline=NOW - 1,
        ),
        nodes,
        options=_options(),
    )
    assert not expired.admitted
    assert expired.reason == sp.REASON_LONG_LIVED_OCCUPIED
    assert expired.reason != sp.REASON_SLOTS_BUSY, "长驻阻塞与普通占槽忙必须是不同的码"

    # (b) 结构上无法整装（各 step 只认不同节点）时没有整装窗口，直接给出长驻归因。
    split = sp.solve_stage(
        _stage(_step("s1", "n1"), _step("s2", "n2")),
        [
            _node("n1", 1, reservations=(_res("r-live-a", "n1", 1, kind),)),
            _node("n2", 1, reservations=(_res("r-live-b", "n2", 1, kind),)),
        ],
        options=_options(),
    )
    assert not split.admitted
    assert split.reason == sp.REASON_LONG_LIVED_OCCUPIED

    # 对照：同样的形状，占槽的若是普通有限任务，原因必须是 slots_busy。
    finite = sp.solve_stage(
        _stage(_step("s1", "n1"), _step("s2", "n2")),
        [
            _node("n1", 1, reservations=(_res("r-run-a", "n1", 1),)),
            _node("n2", 1, reservations=(_res("r-run-b", "n2", 1),)),
        ],
        options=_options(),
    )
    assert not finite.admitted and finite.reason == sp.REASON_SLOTS_BUSY


def test_owner_protection_is_not_a_reservation() -> None:
    """保护 owner 的 target 只压制后来者，不是 reservation：另一 stage 仍可用剩余真实槽。"""
    owner = sp.ProtectionOwner(
        execution_id="exec-owner",
        stage_id="stage-owner",
        admission_seq=1,
        revision=1,
        created_at=NOW - 600,
        target_slots=(("n1", 2),),
        input_fingerprint="fp",
    )
    later = _stage(
        _step("t1", "n1", "n2"),
        execution_id="exec-later",
        stage_id="stage-later",
        admission_seq=2,
    )
    nodes = [_node("n1", 2), _node("n2", 2)]

    # n1 被 target 压住，但 n2 仍有真实空槽 → 后来者可以在 n2 上启动（可绕行）。
    decision = sp.solve_stage(later, nodes, options=_options(protection_owner=owner))
    assert decision.admitted and set(decision.as_map().values()) == {"n2"}

    # 只认 n1 的后来者：被 target 挡住，且原因必须是 slots_busy（不是长驻阻塞）。
    blocked = sp.solve_stage(
        _stage(
            _step("t1", "n1"),
            execution_id="exec-later",
            stage_id="stage-later",
            admission_seq=2,
        ),
        nodes,
        options=_options(protection_owner=owner),
    )
    assert not blocked.admitted
    assert blocked.reason == sp.REASON_SLOTS_BUSY


# --------------------------------------------------------------------------- #
# ⑤ 负容量钳 0
# --------------------------------------------------------------------------- #
def test_negative_capacity_is_clamped_to_zero() -> None:
    # 配额是负数：按 0 处理，报结构无容量，而不是负容量「算得出」负数布局。
    decision = sp.solve_stage(_stage(_step("s1", "n1")), [_node("n1", -5)], options=_options())
    assert decision.reason == sp.REASON_CAPACITY_INFEASIBLE
    assert not decision.admitted

    # 负预留不能变成「负占用」凭空加容量：quota=1、-4 的预留仍是 0 占用。
    nodes = [_node("n1", 1, reservations=(_res("r-neg", "n1", -4),))]
    assert sp.dedupe_reservations(nodes) == {"n1": 0}
    ready = sp.solve_stage(_stage(_step("s1", "n1")), nodes, options=_options())
    assert ready.reason == sp.REASON_READY and ready.as_map() == {"s1": "n1"}

    # 可积累容量同样钳 0：负配额节点攒不出任何目标槽位。
    assert sp.accumulable_target_slots(_stage(_step("s1", "n1")), [_node("n1", -1)]) is None


# --------------------------------------------------------------------------- #
# ⑥ 预留并集去重
# --------------------------------------------------------------------------- #
def test_reservation_union_is_deduped_by_identity() -> None:
    # 同一 unknown 预留被两处引用（不同节点读取时都会看到它）→ 只扣一次。
    shared = (
        _res("r-shared", "n1", 3, "continuous"),
        _res("r-shared", "n1", 3, "continuous"),
    )
    nodes = [_node("n1", 4, reservations=shared), _node("n2", 2)]
    assert sp.dedupe_reservations(nodes, kinds=("continuous",)) == {"n1": 3}

    # 整装窗口按设计早已过期，这里只看 available 的并集账。
    stage = _stage(
        _step("s1", "n1", "n2"),
        _step("s2", "n1", "n2"),
        _step("s3", "n1", "n2"),
        colocate_deadline=NOW - 1,
    )
    decision = sp.solve_stage(stage, nodes, options=_options())
    # 去重后 available = n1:1 + n2:2 = 3，刚好放得下；若重复计两次就只剩 1 槽。
    assert decision.reason == sp.REASON_READY and decision.admitted
    assert len(decision.as_map()) == 3
    assert decision.as_map() == {"s1": "n1", "s2": "n2", "s3": "n2"}


# --------------------------------------------------------------------------- #
# ⑦ owner 自己可用其它完整布局
# --------------------------------------------------------------------------- #
def test_protection_owner_may_use_any_current_complete_layout() -> None:
    owner = sp.ProtectionOwner(
        execution_id="exec-1",
        stage_id="stage-1",
        admission_seq=1,
        revision=3,
        created_at=NOW - 600,
        target_slots=(("n1", 2),),  # 原目标在 n1，但 n1 现在被长驻任务占满
        input_fingerprint="fp",
    )
    nodes = [
        _node("n1", 2, reservations=(_res("r-cont", "n1", 2, "continuous"),)),
        _node("n2", 2),
    ]
    stage = _stage(_step("s1", "n1", "n2"), _step("s2", "n1", "n2"))

    decision = sp.solve_stage(stage, nodes, options=_options(protection_owner=owner))
    assert decision.reason == sp.REASON_READY and decision.admitted
    assert set(decision.as_map().values()) == {"n2"}, "owner 不被自己的 target 绑死"
    assert decision.target_slots == (("n2", 2),), "新布局要刷新 target，而不是沿用旧目标"


# --------------------------------------------------------------------------- #
# 额外：保护 owner 的选择口径（单 owner、年龄 + deadline 两个门禁）
# --------------------------------------------------------------------------- #
def test_protection_owner_selection_is_oldest_and_respects_colocate_deadline() -> None:
    # 老任务保护只认「可积累容量」：这里占槽的是会结束的普通有限任务，不是长驻预留。
    nodes = [
        _node("n1", 4, reservations=(_res("r-run-a", "n1", 4),)),
        _node("n2", 4, reservations=(_res("r-run-b", "n2", 4),)),
    ]

    def stage_of(
        seq: int,
        execution_id: str,
        ready_at: float,
        deadline: float | None,
        *,
        steps: int,
    ) -> sp.StageFacts:
        return _stage(
            *[_step(f"{execution_id}-s{index}", "n1", "n2") for index in range(steps)],
            admission_seq=seq,
            ready_at=ready_at,
            colocate_deadline=deadline,
            execution_id=execution_id,
            stage_id="stage-1",
        )

    # 年龄够了、但整装 deadline 还没到 → 不得成为 owner（设计 :1202 两个门禁分别核验）。
    guarded = stage_of(2, "exec-b", NOW - 61, NOW + 5, steps=3)
    assert (
        sp.select_protection_owner([guarded], nodes, options=_options()) is None
    ), "结构上能整装时，deadline 未到不得成为保护 owner"

    # 年龄不够（55s）也不行，与 deadline 无关。
    young = stage_of(1, "exec-young", NOW - 55, None, steps=3)
    assert sp.select_protection_owner([young], nodes, options=_options()) is None

    # 两个都合格时按 admission_seq 取最老者，不按 ready_at（exec-b 排得更久但入队更晚）。
    old_a = stage_of(1, "exec-a", NOW - 61, NOW - 1, steps=3)
    newer_b = stage_of(5, "exec-b", NOW - 120, NOW - 30, steps=3)
    picked = sp.select_protection_owner([newer_b, old_a], nodes, options=_options())
    assert picked is not None and picked.execution_id == "exec-a", "按队列顺序取最老者"
    assert picked.admission_seq == 1 and picked.revision == 1
    assert dict(picked.target_slots) == {"n1": 3}, "target 来自可积累容量上的完整最大流"

    # 既有 owner 仍有效 → 不替换（后来的更老任务也不行），续租沿用同一 revision。
    retained = sp.select_protection_owner([old_a], nodes, options=_options(), current=picked)
    assert retained is not None and retained.execution_id == picked.execution_id
    assert retained.revision == picked.revision, "续租沿用同一 revision，不新建保护"

    # owner 失效（依赖不再满足）→ 本轮重选为空，保护必须被撤销而不是留着挡别人。
    broken = _stage(
        *[_step(f"a-s{index}", "n1", "n2") for index in range(3)],
        admission_seq=1,
        ready_at=NOW - 61,
        colocate_deadline=NOW - 1,
        dependency_ready=False,
        execution_id="exec-a",
        stage_id="stage-1",
    )
    assert sp.select_protection_owner([broken], nodes, options=_options(), current=picked) is None
