"""§5.3 第 23 条：`dependencies.worker_isolation` 的投影闭集与探针判据。

契约（`docs/design/可观测性.md:112-114`、`docs/design/接口契约.md:1955`、§5.3 第 23 条）：

* 首版 `state` 闭集**只允许 `unknown`**，不新增 ok/isolated/verified；
* 它是服务主机信息投影，只出现在 `dependencies`，不参与 `ready` / `blocked_reasons`，
  所以 `unknown` 不会把 `/readiness` 打成 503；
* 不返回自由 `detail`（避免把「控制面看到了什么」写成一坨不可核对的散文）；
* 自报字符串不能变成隔离证据：闭集之外的任何值都投影回 `unknown`；
* `unknown/missing/partial/unavailable` 均非 PASS，探针必须判 FAIL。
"""

from __future__ import annotations

import asyncio
import importlib.util
import sys
from pathlib import Path
from typing import Any

import pytest

from dfc.services.node import identity


_REPO_ROOT = Path(__file__).resolve().parents[2]


def _load_probe() -> Any:
    path = _REPO_ROOT / "deploy" / "scripts" / "node_isolation_probe.py"
    spec = importlib.util.spec_from_file_location("b5_node_isolation_probe", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    # dataclass 的字符串注解解析要能在 sys.modules 里找到本模块。
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def probe() -> Any:
    return _load_probe()


# --------------------------- 投影闭集 ---------------------------


@pytest.mark.parametrize(
    "state",
    [
        None,
        "",
        "  ",
        "unknown",
        "UNKNOWN",
        " unknown ",
        # 自报状态（探针判据里的 PASS 词）不能变成控制面结论
        "ok",
        "isolated",
        "verified",
        "pass",
        "true",
        # 契约第 23 条点名的非 PASS 状态
        "missing",
        "partial",
        "unavailable",
        "error",
        "failed",
        "not_isolated",
        # 非字符串输入
        1,
        True,
        {"state": "ok"},
        ["ok"],
    ],
)
def test_projection_only_allows_the_registered_closed_set(state: object) -> None:
    assert identity.worker_isolation_projection(state) == {"state": "unknown"}


def test_projection_carries_no_free_detail() -> None:
    """契约：不返回自由 detail；键集只有 state，调用方无法从中读出散文结论。"""

    payload = identity.worker_isolation_projection("ok")
    assert set(payload) == {"state"}
    assert identity.WORKER_ISOLATION_STATES == frozenset({"unknown"})


def test_projection_non_pass_set_names_the_contract_states() -> None:
    """`unknown/missing/partial/unavailable` 必须被显式登记成非 PASS。"""

    assert {"unknown", "missing", "partial", "unavailable"} <= identity.WORKER_ISOLATION_NON_PASS
    # 非 PASS 集合与「肯定式」状态互斥：unknown 本身就在非 PASS 里（契约点名）。
    assert not (identity.WORKER_ISOLATION_NON_PASS & {"ok", "isolated", "verified"})
    assert identity.WORKER_ISOLATION_STATES <= identity.WORKER_ISOLATION_NON_PASS


# --------------------------- readiness 投影 ---------------------------


class _FakeHandle:
    async def ping(self) -> bool:
        return True


def _stub_readiness(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _schema(handle: object) -> dict[str, Any]:
        return {"name": "schema", "ok": True, "state": "ok", "detail": "manifest"}

    async def _bus(handle: object) -> dict[str, Any]:
        return {"name": "bus_backend", "ok": True, "state": "ok", "detail": "inproc"}

    async def _roles(handle: object, *, alive: bool) -> list[dict[str, Any]]:
        return [
            {"role": "api", "instance_id": "api@h:1", "state": "active"},
            {"role": "node", "instance_id": "node@h:2", "state": "active"},
        ]

    async def _backup(handle: object, *, alive: bool) -> dict[str, Any]:
        return {"state": "ok", "detail": "台账新鲜"}

    monkeypatch.setattr(identity, "_check_schema", _schema)
    monkeypatch.setattr(identity, "_check_bus", _bus)
    monkeypatch.setattr(identity, "_role_rows", _roles)
    monkeypatch.setattr(identity, "_backup_dependency", _backup)


def test_readiness_projects_worker_isolation_without_blocking(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`worker_isolation=unknown` 不参与 ready/blocked_reasons ⇒ 不会把就绪打成 503。"""

    _stub_readiness(monkeypatch)
    payload = asyncio.run(identity.readiness(_FakeHandle(), keyring_present=True))

    assert payload["ready"] is True
    assert payload["blocked_reasons"] == []
    assert payload["dependencies"]["worker_isolation"] == {"state": "unknown"}
    assert "worker_isolation" not in [check["name"] for check in payload["checks"]]


def test_readiness_worker_isolation_is_not_a_pass_signal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """控制面对 worker 隔离没有任何 PASS：投影永远落在非 PASS 集合里。"""

    _stub_readiness(monkeypatch)
    payload = asyncio.run(identity.readiness(_FakeHandle(), keyring_present=True))
    state = payload["dependencies"]["worker_isolation"]["state"]
    assert state in identity.WORKER_ISOLATION_NON_PASS


# --------------------------- 探针判据 ---------------------------


def _readiness(*, isolation: dict[str, Any] | None) -> dict[str, Any]:
    dependencies: dict[str, Any] = {"postgresql": {"state": "ok"}}
    if isolation is not None:
        dependencies["worker_isolation"] = isolation
    return {
        "ready": True,
        "roles": [{"role": "node", "state": "active"}],
        "dependencies": dependencies,
        "blocked_reasons": [],
    }


@pytest.mark.parametrize("state", ["unknown", "missing", "partial", "unavailable"])
def test_probe_rejects_contract_non_pass_states(probe: Any, state: str) -> None:
    assessment = probe.assess(_readiness(isolation={"state": state, "detail": "自报证据"}))
    assert assessment.ok is False
    assert [check.name for check in assessment.checks if not check.ok] == [
        "worker_isolation_known"
    ]
    assert "隔离" in assessment.message


def test_probe_still_rejects_states_outside_any_closed_set(probe: Any) -> None:
    assessment = probe.assess(_readiness(isolation={"state": "weird", "detail": "x"}))
    assert assessment.ok is False
    assert "worker_isolation_known" in [c.name for c in assessment.checks if not c.ok]


def test_probe_requires_detail_for_affirmative_state(probe: Any) -> None:
    assessment = probe.assess(_readiness(isolation={"state": "ok", "detail": ""}))
    assert assessment.ok is False
    assert [c.name for c in assessment.checks if not c.ok] == ["worker_isolation_detail"]

    passed = probe.assess(
        _readiness(isolation={"state": "ok", "detail": "worker.service disabled; pid absent"})
    )
    assert passed.ok is True


def test_probe_criteria_and_non_pass_set_name_the_contract_states(probe: Any) -> None:
    """判据与代码一致：契约点名的非 PASS 状态要写进闭集与文案。"""

    assert {"unknown", "missing", "partial", "unavailable"} <= probe.FAIL_STATES
    for state in ("unknown", "missing", "partial", "unavailable"):
        assert state in probe.CRITERIA, state
