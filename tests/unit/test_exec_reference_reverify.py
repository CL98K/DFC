"""执行侧引用复验必须按消费动作判权（契约 `接口契约.md:1582`、A13）。

设计要点：`dfc/services/exec/execution.py:_assert_references_usable` 是新建执行前对
跨空间引用的复验入口。它必须把 `target_module="flow"` / `target_action="use"` 交给
`reference_guard.assert_references_usable`——留空时守卫会退化成「目标空间的 active
成员」判定，A13 要求的「按目标模块/成员/动作」就落空（受控依赖的 409 fencing 也会
被绕过）。
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from dfc.services.exec import execution as execution_service
from dfc.services.workspace import guard as reference_guard


class _GuardSpy:
    """替身：记录守卫收到的关键字参数。"""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    async def __call__(
        self, conn: Any, user: Any, workspace_id: Any, usages: Any, **kwargs: Any
    ) -> None:
        self.calls.append(
            {
                "workspace_id": workspace_id,
                "usages": usages,
                "kwargs": kwargs,
            }
        )


@pytest.mark.asyncio
async def test_reference_reverify_passes_flow_use_action(monkeypatch: pytest.MonkeyPatch) -> None:
    snapshot = {"nodes": [{"step_id": "s1", "model_ref": "m1@v3"}]}
    captured: dict[str, Any] = {}

    async def _fetch_one(conn: Any, sql: str, params: tuple[Any, ...]) -> dict[str, Any]:
        captured["sql"] = sql
        captured["params"] = params
        return {"workspace_id": "ws1", "snapshot_json": json.dumps(snapshot)}

    spy = _GuardSpy()
    monkeypatch.setattr(execution_service, "_fetch_one", _fetch_one)
    monkeypatch.setattr(reference_guard, "assert_references_usable", spy)

    await execution_service._assert_references_usable(
        None,
        {"flow_id": "f1", "release": "r1"},
        {"user_id": "u1"},
        step_ids=["s1"],
    )

    assert len(spy.calls) == 1
    call = spy.calls[0]
    assert call["workspace_id"] == "ws1"
    # 快照被按 step_ids 过滤后交给守卫：只保留选中 step 的边（(kind, id) 形状）。
    assert call["usages"] == [("model", "m1")]
    # 判权动作必须是 flow/use，不能留空退化成成员判定。
    assert call["kwargs"]["target_module"] == "flow"
    assert call["kwargs"]["target_action"] == "use"
    assert captured["params"] == ("f1", "r1")
