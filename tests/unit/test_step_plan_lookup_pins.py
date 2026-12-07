"""task-17：`StepPlan.lookup_pins` 四键在计划文件全链保留（设计 `数织云DFC架构设计.md:320`）。

链路：字段 → `plan_to_json` → `write_plan` 落盘 → `load_plan` 重载 → `plan_from_dict`
→ `open_lookup_router` 派发。运行期只读计划里的四键，不按 base 去查 current/latest，
也不兼容「只给版本号」「`version`/`resource` 别名」等旧绑定形态。
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

from dfc.runtime.step import plan as plan_mod
from dfc.runtime.worker import dispatch, lookup
from rt_ports import PORTS

_PIN = {"version_id": "ver-1", "resource_id": "res-1", "base": "dim", "table": "customer"}


def _plan(**overrides: Any) -> plan_mod.StepPlan:
    values: dict[str, Any] = {
        "execution_id": "e1",
        "step_id": "s1",
        "trace_id": "t1",
        "worker": "w1",
    }
    values.update(overrides)
    if not any(values.get(stage) for stage in ("source", "transform", "sink")):
        # 计划文件不许三段全空，给个最小 transform，让 `plan_from_dict` 走到 lookup_pins。
        values["transform"] = plan_mod.TransformPlan(
            execution_id="e1", step_id="s1", operators=[{"op": "identity"}]
        )
    return plan_mod.StepPlan(**values)


def test_lookup_pins_default_to_empty_so_old_plans_load_unchanged() -> None:
    assert _plan().lookup_pins == {}
    assert "lookup_pins" not in dispatch.plan_to_json(_plan())


def test_four_key_pins_survive_serialization_roundtrip() -> None:
    plan = _plan(lookup_pins={"dim": dict(_PIN)})
    payload = dispatch.plan_to_json(plan)
    assert payload["lookup_pins"] == {"dim": _PIN}
    assert dispatch.plan_from_dict(payload).lookup_pins == {"dim": _PIN}


def test_plan_file_reload_keeps_the_four_keys(tmp_path: Any) -> None:
    plan = _plan(lookup_pins={"dim": dict(_PIN)})
    path = tmp_path / "plan.json"
    dispatch.write_plan(path, plan)

    raw = json.loads(path.read_text(encoding="utf-8"))
    assert raw["lookup_pins"] == {"dim": _PIN}
    assert dispatch.load_plan(path).lookup_pins == {"dim": _PIN}


def test_reloaded_plan_dispatches_with_the_original_four_keys(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """落盘 → 重载 → 派发打开材料时，交给资源层的仍是计划里的四键。"""
    plan = _plan(lookup_pins={"dim": dict(_PIN)})
    path = tmp_path / "plan.json"
    dispatch.write_plan(path, plan)
    loaded = dispatch.load_plan(path)

    seen: list[tuple[str, str, str, str]] = []

    def factory(
        db: Any,
        version: str,
        *,
        resource_id: str = "",
        base: str = "",
        table: str = "",
        **_: Any,
    ) -> Any:
        seen.append((version, resource_id, base, table))
        return type(
            "R", (), {"lookup": lambda self, base_, table_, key: [{"region": "east"}]}
        )()

    monkeypatch.setattr(lookup, "resolver_factory", lambda ports: factory)
    router = asyncio.run(dispatch.open_lookup_router(None, loaded, ports=PORTS))
    assert seen == [("ver-1", "res-1", "dim", "customer")]
    assert router("dim", "customer", 1) == [{"region": "east"}]
    with pytest.raises(lookup.LookupUnavailable):
        router("dim", "orders", 1)  # 换表必须重新发布，不回退读活表


def test_plan_to_json_refuses_a_legacy_pin_before_it_reaches_disk() -> None:
    plan = _plan(lookup_pins={"dim": "ver-1"})  # type: ignore[dict-item]
    with pytest.raises(dispatch.PlanError) as excinfo:
        dispatch.plan_to_json(plan)
    assert excinfo.value.kind == "bad_plan"
    assert "四键" in excinfo.value.message


@pytest.mark.parametrize(
    ("raw", "fragment"),
    [
        ({"dim": "ver-1"}, "resource_id"),  # 只给版本号：旧形态
        ({"dim": ("ver-1", "res-1")}, "resource_id"),  # 二元组：旧形态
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
    ],
)
def test_plan_from_dict_refuses_anything_but_exact_four_keys(
    raw: Any, fragment: str
) -> None:
    payload = dispatch.plan_to_json(_plan())
    payload["lookup_pins"] = raw
    with pytest.raises(dispatch.PlanError) as excinfo:
        dispatch.plan_from_dict(payload)
    assert excinfo.value.kind == "bad_plan"
    assert fragment in excinfo.value.message
