"""task-17：`dispatch.lookup_pins_of` 只认精确四键（设计裁决：不兼容旧绑定形态）。

计划文件层的形状由 `plan_from_dict` 以 `PlanError` 拒；运行期（worker）这一层把坏形状
翻成 `lookup_unfrozen`，因为 `supervisor._lookup_router_for` 只认 `LookupUnavailable`。
两条口径都不允许「缺键/别名静默降级成空维表」。
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from dfc.runtime.step.plan import StepPlan
from dfc.runtime.worker import dispatch, lookup
from rt_ports import PORTS

_PIN = {"version_id": "ver-1", "resource_id": "res-1", "base": "dim", "table": "customer"}


def _plan(**overrides: Any) -> StepPlan:
    values: dict[str, Any] = {
        "execution_id": "e1",
        "step_id": "s1",
        "trace_id": "t1",
        "worker": "w1",
    }
    values.update(overrides)
    return StepPlan(**values)


def test_four_key_pins_are_passed_through() -> None:
    assert dispatch.lookup_pins_of(_plan(lookup_pins={"dim": dict(_PIN)})) == {"dim": _PIN}


def test_missing_pins_mean_this_step_has_no_lookup() -> None:
    assert dispatch.lookup_pins_of(_plan()) == {}


def test_resource_pins_alias_is_no_longer_read() -> None:
    """旧字段名 `resource_pins` 不回退：计划里没有 `lookup_pins` 就是「未冻结」。"""
    plan = _plan()
    plan.resource_pins = {"dim": dict(_PIN)}  # type: ignore[attr-defined]
    assert dispatch.lookup_pins_of(plan) == {}
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        asyncio.run(dispatch.open_lookup_router(None, plan, ports=PORTS))
    assert excinfo.value.kind == lookup.KIND_UNFROZEN
    assert "lookup_pins" in excinfo.value.message


@pytest.mark.parametrize(
    ("raw", "fragment"),
    [
        ({"dim": "ver-1"}, "resource_id"),  # 只给版本号
        ({"dim": ["ver-1", "res-1"]}, "resource_id"),  # 二元组
        (
            {
                "dim": {
                    "version": "ver-1",
                    "resource": "res-1",
                    "base": "dim",
                    "table": "customer",
                }
            },
            "别名",
        ),
        (
            {"dim": {"version_id": "ver-1", "resource_id": "res-1", "base": "dim"}},
            "table",
        ),
        (
            {"dim": {"resource_id": "res-1", "base": "dim", "table": "customer"}},
            "version_id",
        ),
        ({"dim": {**_PIN, "extra": "x"}}, "extra"),
        ({"": dict(_PIN)}, "base"),
        ({"other": dict(_PIN)}, "不一致"),
        (["dim"], "list"),  # 整个 lookup_pins 不是对象
    ],
)
def test_bad_pin_shapes_are_unfrozen_not_silently_empty(raw: Any, fragment: str) -> None:
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        dispatch.lookup_pins_of(_plan(lookup_pins=raw))
    assert excinfo.value.kind == lookup.KIND_UNFROZEN
    assert fragment in excinfo.value.message


def test_open_lookup_router_refuses_before_opening_any_material() -> None:
    """坏绑定在调用资源层之前就失败，不留半开的解析器句柄。"""
    opened: list[str] = []

    def factory(db: Any, version: str, **_: Any) -> Any:  # pragma: no cover - 不应被调用
        opened.append(version)
        return object()

    plan = _plan(lookup_pins={"dim": "ver-1"})  # type: ignore[dict-item]
    with pytest.raises(lookup.LookupUnavailable):
        asyncio.run(dispatch.open_lookup_router(None, plan, ports=PORTS))
    assert opened == []
