"""task-17：worker 侧 `lookup_pin` / `version_binding` 只认精确四键。

设计裁决（`docs/design/数织云DFC架构设计.md:320`）：每绑定精确
`{version_id, resource_id, base, table}`，不兼容仅版本号、别名或其他旧绑定形态；
缺项明确拒绝，不能当空表/无匹配继续。
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

from dfc.runtime.worker import lookup
from rt_ports import PORTS

_PIN = {"version_id": "ver-1", "resource_id": "res-1", "base": "dim", "table": "customer"}


def test_lookup_pin_accepts_the_exact_four_keys() -> None:
    assert lookup.lookup_pin(dict(_PIN)) == _PIN


def test_lookup_pin_strips_whitespace() -> None:
    pin = lookup.lookup_pin(
        {
            "version_id": " ver-1 ",
            "resource_id": " res-1 ",
            "base": " dim ",
            "table": " customer ",
        }
    )
    assert pin == _PIN


def test_version_binding_returns_version_and_resource() -> None:
    assert lookup.version_binding(dict(_PIN)) == ("ver-1", "res-1")


@pytest.mark.parametrize(
    "value",
    ["ver-1", ("ver-1", "res-1"), ["ver-1", "res-1"], 7, None],
)
def test_legacy_shapes_are_refused(value: Any) -> None:
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        lookup.lookup_pin(value)
    assert excinfo.value.kind == lookup.KIND_UNFROZEN
    assert "四键" in excinfo.value.message


@pytest.mark.parametrize("drop", ["version_id", "resource_id", "base", "table"])
def test_missing_key_is_unfrozen(drop: str) -> None:
    pin = {name: text for name, text in _PIN.items() if name != drop}
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        lookup.version_binding(pin)
    assert excinfo.value.kind == lookup.KIND_UNFROZEN
    assert drop in excinfo.value.message


def test_blank_value_is_unfrozen() -> None:
    pin = {**_PIN, "table": "  "}
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        lookup.version_binding(pin)
    assert excinfo.value.kind == lookup.KIND_UNFROZEN
    assert "table" in excinfo.value.message


def test_alias_keys_are_refused() -> None:
    pin = {
        "version": "ver-1",
        "resource": "res-1",
        "base": "dim",
        "table": "customer",
    }
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        lookup.version_binding(pin)
    assert excinfo.value.kind == lookup.KIND_UNFROZEN
    assert "别名" in excinfo.value.message


def test_open_provider_hands_the_whole_pin_to_the_resource_layer() -> None:
    seen: list[dict[str, Any]] = []

    def factory(
        db: Any,
        version: str,
        *,
        resource_id: str = "",
        base: str = "",
        table: str = "",
        **extra: Any,
    ) -> Any:
        seen.append(
            {
                "version": version,
                "resource_id": resource_id,
                "base": base,
                "table": table,
                "extra": extra,
            }
        )
        return type("R", (), {"lookup": lambda self, base_, table_, key: []})()

    provider = asyncio.run(
        lookup.open_provider(None, [dict(_PIN)], ports=PORTS, factory=factory)
    )
    assert seen == [
        {
            "version": "ver-1",
            "resource_id": "res-1",
            "base": "dim",
            "table": "customer",
            "extra": {},
        }
    ]
    assert provider.lookup("ver-1", "dim", "customer", 1) == []


def test_router_refuses_a_legacy_pin_at_construction() -> None:
    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        lookup.LookupRouter(object(), {"dim": "ver-1"})
    assert excinfo.value.kind == lookup.KIND_UNFROZEN
    assert "resource_id" in excinfo.value.message


def test_build_router_refuses_a_legacy_pin_from_the_plan() -> None:
    class _PlanStub:
        step_id = "s1"
        lookup_pins = {"dim": "ver-1"}

    with pytest.raises(lookup.LookupUnavailable) as excinfo:
        lookup.build_router(_PlanStub(), provider=object())
    assert excinfo.value.kind == lookup.KIND_UNFROZEN
