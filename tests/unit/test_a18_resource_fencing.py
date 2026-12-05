"""A18/P2：在线资源更新的输入证据 fencing（设计 §3.2.5 第 5/6 步、§9.10.3）。

这里只钉「证据层」——纯文件系统，不需要 PG：

1. `dispatch.write_plan` 必须把父进程**实际看到的绑定**盖章进计划
   （`input_resource_set_id` / `input_manifest_sha256` / `input_identity`）；
2. `open_step_inputs` 必须逐项比对清单的归属与这三项令牌，任何不符都在**打开任何
   产物之前**失败封闭，而不是拿着一份属于旧集/旧尝试的清单去算；
3. 老计划（三令牌皆空）保持向后兼容，不做猜测。

清单按 `attempt/epoch` 定名且 first-writer-wins，所以「文件名对得上」根本判不出
「内容属于哪一版」——这正是 task-84 要补的洞。真实 PG 上的切换/派发集成此处
**UNRUN**（见 docs/impl/文档与实现差异.md §9.39）。
"""

from __future__ import annotations

import json
import os

import pytest

from dfc.common.errors import ApiError
from dfc.runtime.resources import execution_inputs
from dfc.runtime.step.plan import TRANSFORM_INPUT_IDENTITY, StepPlan, TransformPlan
from dfc.runtime.step.resource_input import open_step_inputs

SET_A = "set-a"
DIGEST_A = "a" * 64
DIGEST_B = "b" * 64


def _staged(execution_id: str, step_id: str, *, attempt: int = 1, epoch: int = 1) -> StepPlan:
    """带一段 transform 的计划：`plan_from_dict` 要求至少有一段可做的事。"""
    return StepPlan(
        execution_id=execution_id,
        step_id=step_id,
        attempt=attempt,
        epoch=epoch,
        transform=TransformPlan(
            execution_id=execution_id, step_id=step_id, attempt=attempt, epoch=epoch
        ),
    )


def _manifest(
    execution_id: str = "exec-a18",
    step_id: str = "step-a",
    *,
    attempt: int = 1,
    epoch: int = 1,
    set_id: str = SET_A,
    digest: str = DIGEST_A,
    entries: tuple[execution_inputs.StepInputEntry, ...] = (),
    ok: bool = True,
    reason: str = "",
) -> execution_inputs.StepInputManifest:
    return execution_inputs.StepInputManifest(
        execution_id=execution_id,
        step_id=step_id,
        attempt=attempt,
        epoch=epoch,
        resource_set_id=set_id,
        manifest_sha256=digest,
        entries=entries,
        ok=ok,
        reason=reason,
    )


def _entry(binding_id: str, *, sha256: str = "c" * 64, path: str = "") -> execution_inputs.StepInputEntry:
    return execution_inputs.StepInputEntry(
        binding_id=binding_id,
        resource_id=f"res-{binding_id}",
        version_id=f"ver-{binding_id}",
        sha256=sha256,
        row_count=1,
        columns=("id",),
        size_bytes=8,
        artifact_bytes=64,
        path=path,
    )


def _write(
    man: execution_inputs.StepInputManifest,
    tmp_path,
    *,
    at_execution: str = "exec-a18",
    at_step: str = "step-a",
    at_attempt: int = 1,
    at_epoch: int = 1,
) -> str:
    """把清单写到**计划要找的那条路径**上（内容可以故意写错归属，模拟旧尝试遗留）。"""
    path = execution_inputs.manifest_path(
        execution_id=at_execution,
        step_id=at_step,
        attempt=at_attempt,
        epoch=at_epoch,
        directory=str(tmp_path),
    )
    man.write(path=path, overwrite=True)
    return path


# --------------------------------------------------------------------------- #
# 1) 父进程盖令牌：`write_plan` 只看已落盘的清单
# --------------------------------------------------------------------------- #
def test_write_plan_stamps_binding_tokens(tmp_path, monkeypatch) -> None:
    from dfc.runtime.worker import dispatch

    directory = str(tmp_path / "mmap")
    os.makedirs(directory, exist_ok=True)
    monkeypatch.setenv(execution_inputs.materialize_module.ENV_DIR, directory)

    plan = _staged("exec-a18", "step-a")
    assert plan.input_resource_set_id == ""
    assert plan.input_manifest_sha256 == ""
    assert plan.input_identity == ""

    _manifest().write(
        path=execution_inputs.manifest_path(
            execution_id="exec-a18", step_id="step-a", attempt=1, epoch=1, directory=directory
        )
    )
    path = str(tmp_path / "plan.json")
    dispatch.write_plan(path, plan)

    assert plan.expect_inputs is True
    assert plan.input_resource_set_id == SET_A
    assert plan.input_manifest_sha256 == DIGEST_A
    assert plan.input_identity == f"{TRANSFORM_INPUT_IDENTITY}:{DIGEST_A}"

    # 读回来（子进程真正看到的）必须一致
    loaded = dispatch.load_plan(path)
    assert loaded.input_resource_set_id == SET_A
    assert loaded.input_manifest_sha256 == DIGEST_A
    assert loaded.input_identity == f"{TRANSFORM_INPUT_IDENTITY}:{DIGEST_A}"

    # 反例：没有清单的步骤不能被「猜」一个绑定出来
    other = _staged("exec-a18", "step-none")
    other_path = str(tmp_path / "plan-none.json")
    dispatch.write_plan(other_path, other)
    assert other.input_resource_set_id == ""
    assert other.input_manifest_sha256 == ""
    assert other.input_identity == ""
    assert dispatch.load_plan(other_path).input_identity == ""


def test_plan_tokens_roundtrip_and_legacy_json() -> None:
    from dfc.runtime.worker import dispatch

    plan = _staged("exec-a18", "step-a")
    plan.input_resource_set_id = SET_A
    plan.input_manifest_sha256 = DIGEST_A
    plan.input_identity = f"{TRANSFORM_INPUT_IDENTITY}:{DIGEST_A}"
    restored = dispatch.plan_from_dict(dispatch.plan_to_json(plan))
    assert restored.input_resource_set_id == SET_A
    assert restored.input_manifest_sha256 == DIGEST_A
    assert restored.input_identity == plan.input_identity

    # 旧计划 JSON（没有这三个键）照旧能反序列化，令牌落在空串上
    legacy = dispatch.plan_to_json(plan)
    for key in ("input_resource_set_id", "input_manifest_sha256", "input_identity"):
        legacy.pop(key)
    old = dispatch.plan_from_dict(json.loads(json.dumps(legacy)))
    assert old.input_resource_set_id == ""
    assert old.input_manifest_sha256 == ""
    assert old.input_identity == ""


# --------------------------------------------------------------------------- #
# 2) 子进程比令牌：不符即 fail closed，且**先于**打开产物
# --------------------------------------------------------------------------- #
def test_foreign_attempt_manifest_is_rejected(tmp_path) -> None:
    """清单来自同一执行/步骤的另一次尝试（旧 epoch 遗留物）——必须拒绝。"""
    plan = _staged("exec-a18", "step-a", attempt=1, epoch=1)
    _write(_manifest(attempt=2, epoch=1), tmp_path)  # 写给 a2，计划要 a1
    with pytest.raises(ApiError) as exc:
        open_step_inputs(plan, directory=str(tmp_path))
    assert "绑定证据" in str(exc.value)
    assert "清单归属" in str(exc.value)


def test_foreign_step_manifest_is_rejected(tmp_path) -> None:
    plan = _staged("exec-a18", "step-a")
    _write(_manifest(step_id="step-b"), tmp_path)
    with pytest.raises(ApiError) as exc:
        open_step_inputs(plan, directory=str(tmp_path))
    assert "清单归属" in str(exc.value)


def test_resource_set_mismatch_is_rejected_before_opening_artifacts(tmp_path) -> None:
    """计划绑定 A 集，清单指向 B 集：连产物都不许开（条目 path 是故意不存在的）。"""
    plan = _staged("exec-a18", "step-a")
    plan.input_resource_set_id = "set-b"
    plan.input_manifest_sha256 = DIGEST_A
    plan.input_identity = f"{TRANSFORM_INPUT_IDENTITY}:{DIGEST_A}"
    _write(
        _manifest(entries=(_entry("in_orders", path=str(tmp_path / "does-not-exist.mmap")),)),
        tmp_path,
    )
    with pytest.raises(ApiError) as exc:
        open_step_inputs(plan, directory=str(tmp_path))
    message = str(exc.value)
    assert "计划绑定资源集 set-b" in message
    # 没有走到产物那一层（那里的文案是「资源版本内容缺失」）
    assert "内容缺失" not in message


def test_manifest_sha_mismatch_is_rejected(tmp_path) -> None:
    plan = _staged("exec-a18", "step-a")
    plan.input_resource_set_id = SET_A
    plan.input_manifest_sha256 = DIGEST_B
    _write(_manifest(), tmp_path)
    with pytest.raises(ApiError) as exc:
        open_step_inputs(plan, directory=str(tmp_path))
    assert DIGEST_B in str(exc.value)


def test_input_identity_mismatch_is_rejected(tmp_path) -> None:
    plan = _staged("exec-a18", "step-a")
    plan.input_identity = f"{TRANSFORM_INPUT_IDENTITY}:{DIGEST_B}"
    _write(_manifest(), tmp_path)
    with pytest.raises(ApiError) as exc:
        open_step_inputs(plan, directory=str(tmp_path))
    assert "输入身份" in str(exc.value)


def test_duplicate_binding_is_rejected(tmp_path) -> None:
    plan = _staged("exec-a18", "step-a")
    _write(_manifest(entries=(_entry("in_orders"), _entry("in_orders"))), tmp_path)
    with pytest.raises(ApiError) as exc:
        open_step_inputs(plan, directory=str(tmp_path))
    assert "重复" in str(exc.value)


def test_bad_digest_entry_is_rejected(tmp_path) -> None:
    plan = _staged("exec-a18", "step-a")
    _write(_manifest(entries=(_entry("in_orders", sha256="short"),)), tmp_path)
    with pytest.raises(ApiError) as exc:
        open_step_inputs(plan, directory=str(tmp_path))
    assert "64 位小写十六进制" in str(exc.value)


def test_missing_set_summary_is_rejected(tmp_path) -> None:
    """声明了资源集却没有清单摘要 ⇒ 证据链断，拒绝（不能当空集放过）。"""
    plan = _staged("exec-a18", "step-a")
    man = execution_inputs.StepInputManifest(
        execution_id="exec-a18", step_id="step-a", attempt=1, epoch=1,
        resource_set_id=SET_A, manifest_sha256="",
    )
    man.write(
        path=execution_inputs.manifest_path(
            execution_id="exec-a18", step_id="step-a", attempt=1, epoch=1, directory=str(tmp_path)
        )
    )
    with pytest.raises(ApiError) as exc:
        open_step_inputs(plan, directory=str(tmp_path))
    assert "清单摘要" in str(exc.value)


# --------------------------------------------------------------------------- #
# 3) 正的用例：令牌与清单一致时照常打开；老计划保持兼容
# --------------------------------------------------------------------------- #
def test_matching_tokens_open_the_manifest(tmp_path) -> None:
    plan = _staged("exec-a18", "step-a")
    plan.input_resource_set_id = SET_A
    plan.input_manifest_sha256 = DIGEST_A
    plan.input_identity = f"{TRANSFORM_INPUT_IDENTITY}:{DIGEST_A}"
    _write(_manifest(), tmp_path)
    inputs = open_step_inputs(plan, directory=str(tmp_path))
    try:
        assert inputs.found is True
        assert inputs.resource_set_id == SET_A
        assert inputs.manifest_sha256 == DIGEST_A
        assert len(inputs) == 0
    finally:
        inputs.close()


def test_legacy_plan_without_tokens_still_opens(tmp_path) -> None:
    """老父进程（没有令牌）不能因为新检查而挂掉：只做归属/自证两层。"""
    plan = _staged("exec-a18", "step-a")
    _write(_manifest(), tmp_path)
    inputs = open_step_inputs(plan, directory=str(tmp_path))
    try:
        assert inputs.found is True
        assert inputs.resource_set_id == SET_A
    finally:
        inputs.close()


def test_poison_manifest_still_fails(tmp_path) -> None:
    """毒清单（父进程准备失败）必须在证据检查之前就失败，文案保留原因。"""
    plan = _staged("exec-a18", "step-a")
    _write(_manifest(ok=False, reason="准备失败", set_id="", digest=""), tmp_path)
    with pytest.raises(ApiError) as exc:
        open_step_inputs(plan, directory=str(tmp_path))
    assert "准备失败" in str(exc.value)
