"""service_log（第 17 个模块）的单元契约（契约 §9.7 / §9.17.1）。

2026-12 设计更新后的语义：展示名「系统状态」，平台固定政策为 `read`；仅 `identity`
仍是保留模块。管理员可给 normal/自定义角色显式开启 service_log，角色矩阵布尔为 true
即放行；AUDITOR 仍只认 `audit`。`/ops/logs*` 声明为 `service_log` 模块。
"""

from __future__ import annotations

import pytest

from dfc.services.auth import perm


def _gate(monkeypatch: pytest.MonkeyPatch, role_modules: dict[str, frozenset[str]]) -> None:
    """内存态 gate：直接注入一次 reload 的结果，不连库。"""
    built = perm.PermissionGate()
    built._role_modules = role_modules
    built._members = {}
    built._revision = 7
    built._loaded = True
    monkeypatch.setattr(perm, "_GATE", built)


def test_service_log_is_the_seventeenth_platform_module() -> None:
    assert len(perm.MODULE_IDS) == 17
    assert perm.MODULE_IDS[-1] == "service_log"
    module = perm.MODULE_INDEX["service_log"]
    assert module.module_type == "platform"
    assert module.label == "系统状态"
    assert perm.is_platform("service_log") is True
    assert perm.is_business("service_log") is False
    # 平台模块没有空间动作词表。
    assert "service_log" not in perm.SPACE_ACTIONS
    assert perm.modules_payload()[-1] == {
        "id": "service_log",
        "label": "系统状态",
        "type": "platform",
    }


def test_service_log_policy_is_read_and_identity_alone_is_reserved() -> None:
    assert perm.PLATFORM_POLICY["service_log"] == "read"
    # 只有 identity 仍是保留模块（写 true 整批 403、复制不继承）。
    assert perm.RESERVED_MODULES == frozenset({"identity"})
    # 「仅 SUPER」的平台模块恰好是保留模块集合，不多不少。
    assert {
        module_id for module_id, policy in perm.PLATFORM_POLICY.items() if policy == "super"
    } == set(perm.RESERVED_MODULES)


def test_can_platform_service_log_follows_role_bit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # `normal` 的角色矩阵 17 位全开（含 service_log），`auditor_like` 只有该位。
    _gate(
        monkeypatch,
        {
            "normal": frozenset(perm.MODULE_IDS),
            "no_svc": frozenset(set(perm.MODULE_IDS) - {"service_log"}),
            "auditor_like": frozenset({"service_log"}),
        },
    )
    normal = {"id": "u1", "role": "normal"}
    assert perm.can_platform(normal, "service_log") is True
    assert perm.can_platform({"id": "u2", "role": "auditor_like"}, "service_log") is True
    assert perm.can_platform({"id": "u3", "role": "no_svc"}, "service_log") is False
    assert perm.can_platform({"id": "u4", "role": "auditor"}, "service_log") is False
    assert perm.can_platform({"id": "u5", "role": "super"}, "service_log") is True
    assert perm.can_platform(None, "service_log") is False
    # 业务模块 / 未知模块不走平台判定。
    assert perm.can_platform(normal, "datasource") is False
    assert perm.can_platform(normal, "nope") is False


def test_auditor_stays_audit_only(monkeypatch: pytest.MonkeyPatch) -> None:
    # 即便库里的角色矩阵把 auditor 的 service_log 写成 true，语义仍只认 audit。
    _gate(monkeypatch, {"auditor": frozenset({"audit", "service_log"})})
    auditor = {"id": "u9", "role": "auditor"}
    assert perm.can_platform(auditor, "audit") is True
    assert perm.can_platform(auditor, "service_log") is False


def test_can_module_level_service_log(monkeypatch: pytest.MonkeyPatch) -> None:
    _gate(
        monkeypatch,
        {
            "normal": frozenset(perm.MODULE_IDS),
            "no_svc": frozenset(set(perm.MODULE_IDS) - {"service_log"}),
        },
    )
    assert perm.can({"id": "u1", "role": "normal"}, "service_log") is True
    assert perm.can({"id": "u2", "role": "no_svc"}, "service_log") is False
    assert perm.can({"id": "u9", "role": "super"}, "service_log") is True
    assert perm.can(None, "service_log") is False


def test_normalise_modules_carries_service_log() -> None:
    table = perm.normalise_modules({"service_log": True})
    assert set(table) == set(perm.MODULE_IDS)
    assert len(table) == 17
    assert table["service_log"] is True
    assert perm.normalise_modules(None)["service_log"] is False


def test_ops_log_handlers_declare_service_log_module() -> None:
    from dfc.web.handlers.ext import ops

    assert ops.OPS_LOG_PERM == ("service_log", "")
    for handler in (ops.OpsLogsHandler, ops.OpsLogDetailHandler):
        assert handler.required_perms == {"GET": ("service_log", "")}
    # 告警按 alert 平台模块判定（§9.15），就绪探针仍是 settings（§9.16）。
    assert ops.OPS_ALERT_PERM == ("alert", "")
    assert ops.OpsAlertsHandler.required_perms == {"GET": ("alert", "")}
    assert ops.ReadinessHandler.required_perms == {"GET": ("settings", "")}
