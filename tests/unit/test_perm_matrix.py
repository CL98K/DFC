"""统一模块权限的单元测试（契约 §9.9.1、架构 §9.6 / §9.7）。

只测纯函数与内存态 gate，不连库：直接把角色布尔与成员动作注入 `PermissionGate`
的私有快照（等价于一次 reload 的结果）。
"""

from __future__ import annotations

import pytest

from dfc.common.errors import ApiError, http_status_of
from dfc.services.auth import perm

BUSINESS = [
    "datasource",
    "model",
    "operator",
    "lineage",
    "resource",
    "flow",
    "execution_log",
    "runtime_monitor",
]
PLATFORM = [
    "overview",
    "bus",
    "node",
    "alert",
    "workspace",
    "identity",
    "audit",
    "settings",
    "service_log",
]


# --------------------------------------------------------------------------- #
# 目录完整性
# --------------------------------------------------------------------------- #
def test_modules_are_17_in_contract_order() -> None:
    assert [item.module_id for item in perm.MODULES] == BUSINESS + PLATFORM
    assert perm.MODULE_IDS == tuple(BUSINESS + PLATFORM)
    assert list(perm.BUSINESS_MODULES) == BUSINESS
    assert list(perm.PLATFORM_MODULES) == PLATFORM
    for item in perm.MODULES:
        assert item.label and "锁定" not in item.label
        assert item.module_type in ("business", "platform")
        assert item.description
        assert perm.MODULE_INDEX[item.module_id] is item
    assert perm.is_platform("audit") is True
    assert perm.is_business("datasource") is True
    assert perm.is_platform("datasource") is False


def test_space_actions_vocabulary_matches_contract() -> None:
    # 契约 §9.9.1 的动作词表：只有 8 个业务模块有空间动作，顺序即展示顺序。
    assert set(perm.SPACE_ACTIONS) == set(BUSINESS)
    assert perm.SPACE_ACTIONS["datasource"] == (
        "read",
        "create",
        "update",
        "delete",
        "probe",
        "category.manage",
    )
    assert "offline" in perm.SPACE_ACTIONS["operator"]
    assert perm.SPACE_ACTIONS["lineage"] == ("read", "export", "correct")
    assert perm.SPACE_ACTIONS["execution_log"] == ("read", "export")
    assert perm.SPACE_ACTIONS["runtime_monitor"] == ("read", "control", "recovery")
    for module_id, actions in perm.SPACE_ACTIONS.items():
        assert len(set(actions)) == len(actions)
        assert perm.ACTIONS_BY_MODULE[module_id] == frozenset(actions)
    assert set(perm.ACTIONS_BY_MODULE) == set(BUSINESS)


def test_platform_policy_super_only_reserved_modules() -> None:
    assert set(perm.PLATFORM_POLICY) == set(PLATFORM)
    assert perm.PLATFORM_POLICY["identity"] == "super"
    # 2026-12 设计更新：service_log 的展示名为「系统状态」，政策降为 read。
    assert perm.PLATFORM_POLICY["service_log"] == "read"
    assert {module for module, policy in perm.PLATFORM_POLICY.items() if policy == "super"} == {
        "identity",
    }
    assert set(perm.PLATFORM_POLICY.values()) <= {"read", "super"}


def test_payload_snapshots() -> None:
    payload = perm.modules_payload()
    assert [item["id"] for item in payload] == BUSINESS + PLATFORM
    for item in payload:
        assert set(item) == {"id", "label", "type"}
    assert perm.platform_policies() == perm.PLATFORM_POLICY
    assert perm.platform_policies() is not perm.PLATFORM_POLICY
    catalogue = perm.space_action_catalogue()
    assert [action for action in catalogue["operator"]] == list(perm.SPACE_ACTIONS["operator"])


# --------------------------------------------------------------------------- #
# 配置校验
# --------------------------------------------------------------------------- #
def test_validate_module_actions_normalises_in_vocabulary_order() -> None:
    raw = {"operator": ["use", "read"], "datasource": []}
    assert perm.validate_module_actions(raw) == {"operator": ["read", "use"]}
    assert perm.validate_module_actions({}) == {}


@pytest.mark.parametrize(
    "raw",
    [
        [],  # 不是对象
        {"nope": ["read"]},  # 未知模块
        {"audit": ["read"]},  # 平台模块不接受空间动作
        {"datasource": "read"},  # 值不是数组
        {"datasource": [1]},  # 动作不是字符串
        {"datasource": ["nope"]},  # 未知动作
        {"datasource": ["read", "read"]},  # 重复值
    ],
)
def test_validate_module_actions_rejects_bad_param(raw) -> None:
    with pytest.raises(ApiError) as blocked:
        perm.validate_module_actions(raw)
    assert blocked.value.err == "common.bad_param"
    assert http_status_of(blocked.value.err) == 400


def test_normalise_modules_fills_all_17_booleans() -> None:
    filled = perm.normalise_modules({"datasource": True})
    assert filled == {module_id: module_id == "datasource" for module_id in perm.MODULE_IDS}
    assert perm.normalise_modules(None) == dict.fromkeys(perm.MODULE_IDS, False)


@pytest.mark.parametrize("raw", [{"nope": True}, {"datasource": "yes"}, [], "x"])
def test_normalise_modules_rejects_bad_param(raw) -> None:
    with pytest.raises(ApiError) as blocked:
        perm.normalise_modules(raw)
    assert blocked.value.err == "common.bad_param"


def test_assert_role_editable_blocks_builtins() -> None:
    for role_key in ("super", "auditor"):
        with pytest.raises(ApiError) as blocked:
            perm.assert_role_editable(role_key)
        assert blocked.value.err == "perm.role_builtin_locked"
    perm.assert_role_editable("normal")
    perm.assert_role_editable("custom_role")


# --------------------------------------------------------------------------- #
# 判定：平台模块 / 空间动作
# --------------------------------------------------------------------------- #
@pytest.fixture()
def gate(monkeypatch: pytest.MonkeyPatch) -> perm.PermissionGate:
    """内存 gate：`normal` 有 datasource/operator 位，`analyst` 只有 datasource 位。"""
    built = perm.PermissionGate()
    built._role_modules = {
        "normal": frozenset({"datasource", "operator"}),
        "analyst": frozenset({"datasource"}),
    }
    built._members = {
        ("u1", "ws1"): {
            "datasource": frozenset({"read"}),
            "operator": frozenset({"read", "use"}),
        },
        ("u1", "ws2"): {"datasource": frozenset({"read", "probe"})},
    }
    built._revision = 7
    built._loaded = True
    monkeypatch.setattr(perm, "_GATE", built)
    return built


def test_can_platform_uses_role_bits_and_fixed_policy(gate: perm.PermissionGate) -> None:
    normal = {"id": "u1", "role": "normal"}
    assert perm.can_platform(normal, "node") is False
    assert perm.can_platform({"id": "u9", "role": "audit_viewer"}, "audit") is False
    assert perm.can_platform({"id": "u9", "role": "auditor"}, "audit") is True
    assert perm.can_platform({"id": "u9", "role": "auditor"}, "node") is False
    # identity 仅 SUPER：即便角色位被写成 true 也不放行。
    gate._role_modules["normal"] = frozenset({"datasource", "operator", "identity"})
    assert perm.can_platform(normal, "identity") is False
    assert perm.can_platform({"role": "super"}, "identity") is True
    # 业务模块不走 can_platform；未知模块恒 False。
    assert perm.can_platform(normal, "datasource") is False
    assert perm.can_platform(normal, "nope") is False
    assert perm.can_platform(None, "audit") is False


def test_space_actions_needs_role_bit_membership_and_config(gate: perm.PermissionGate) -> None:
    normal = {"id": "u1", "role": "normal"}
    assert perm.space_actions(normal, "ws1", "datasource") == frozenset({"read"})
    assert perm.space_actions(normal, "ws1", "operator") == frozenset({"read", "use"})
    # 角色位有、但该空间没配这个模块 → 空
    assert perm.space_actions(normal, "ws2", "operator") == frozenset()
    # 非成员空间 → 空
    assert perm.space_actions(normal, "ws3", "datasource") == frozenset()
    # 角色位缺 → 空（analyst 没有 operator 位）
    assert perm.space_actions({"id": "u1", "role": "analyst"}, "ws1", "operator") == frozenset()
    # 业务模块之外 → 空
    assert perm.space_actions(normal, "ws1", "audit") == frozenset()
    assert perm.space_actions(None, "ws1", "datasource") == frozenset()


def test_space_actions_super_gets_everything_auditor_nothing(gate: perm.PermissionGate) -> None:
    for module_id, actions in perm.SPACE_ACTIONS.items():
        assert perm.space_actions({"role": "super"}, "ws_x", module_id) == frozenset(actions)
    # 审计用户是 audit-only：任何业务空间动作都不授权。
    for module_id in perm.SPACE_ACTIONS:
        assert perm.space_actions({"role": "auditor"}, "ws1", module_id) == frozenset()


def test_can_space_and_assert_space(gate: perm.PermissionGate) -> None:
    normal = {"id": "u1", "role": "normal"}
    assert perm.can_space(normal, "ws1", "datasource", "read") is True
    assert perm.can_space(normal, "ws1", "datasource", "probe") is False
    assert perm.can_space(normal, "ws2", "datasource", "probe") is True
    assert perm.can_space(normal, "ws1", "datasource", "nope") is False
    assert perm.can_space(normal, "ws1", "nope", "read") is False
    perm.assert_space(normal, "ws1", "operator", "use")
    with pytest.raises(ApiError) as blocked:
        perm.assert_space(normal, "ws1", "operator", "delete")
    assert blocked.value.err == "auth.forbidden"
    assert http_status_of(blocked.value.err) == 403
    assert "算子库" in str(blocked.value)
    assert blocked.value.data == {"module_id": "operator", "action": "delete", "workspace_id": "ws1"}


# --------------------------------------------------------------------------- #
# 旧名兼容（模块级门禁）
# --------------------------------------------------------------------------- #
def test_legacy_can_is_module_level(gate: perm.PermissionGate) -> None:
    normal = {"id": "u1", "role": "normal"}
    # 业务模块：只判角色位，动作与 intent 不参与（服务层 assert_space 才看动作）。
    assert perm.can(normal, "datasource", "datasource.read", "read") is True
    assert perm.can(normal, "datasource", "datasource.probe", "maintenance") is True
    assert perm.can(normal, "flow", "flow.read", "read") is False
    # 平台模块：按固定政策 + intent（非 super 只能读）。
    assert perm.can(normal, "node", "node.read", "read") is False
    assert perm.can({"role": "normal"}, "trusted", "x", "read") is False
    assert perm.can({"role": "auditor"}, "audit", "audit.read_export", "read") is True
    assert perm.can({"role": "auditor"}, "node", "node.read", "read") is False
    assert perm.can({"role": "super"}, "node", "node.operate", "maintenance") is True
    assert perm.can(None, "datasource", "datasource.read", "read") is False


def test_legacy_group_names_resolve_to_modules() -> None:
    assert perm.resolve_module("runtime", "execution.recovery") == "runtime_monitor"
    assert perm.resolve_module("runtime", "execution.read") == "execution_log"
    assert perm.resolve_module("datasource", "datasource.probe") == "datasource"
    assert perm.resolve_module("nope", "x") is None
    assert perm.resolve_module("identity", "identity.manage") == "identity"


def test_legacy_assert_can_message_uses_label(gate: perm.PermissionGate) -> None:
    with pytest.raises(ApiError) as blocked:
        perm.assert_can({"role": "analyst"}, "operator", "operator.read", "read")
    assert blocked.value.err == "auth.forbidden"
    message = str(blocked.value)
    assert "算子库" in message
    assert "operator" not in message


# --------------------------------------------------------------------------- #
# 缓存失效
# --------------------------------------------------------------------------- #
def test_gate_reset_drops_cache_and_revision(gate: perm.PermissionGate) -> None:
    assert gate.revision == 7
    gate.reset()
    assert gate.revision == -1
    assert gate.modules_of("normal") == frozenset()
    assert gate.member_actions("u1", "ws1") is None
    assert gate._loaded is False
    assert perm.gate() is gate  # 同一个进程内实例


def test_gate_member_actions_are_keyed_by_user_and_workspace(gate: perm.PermissionGate) -> None:
    assert gate.member_actions("u1", "ws1") == {
        "datasource": frozenset({"read"}),
        "operator": frozenset({"read", "use"}),
    }
    assert gate.member_actions("u1", "ws9") is None
    assert gate.member_actions(None, "ws1") is None


def test_member_actions_fails_closed_on_dirty_rows() -> None:
    assert perm._member_actions(None) == {}
    assert perm._member_actions("not json") == {}
    assert perm._member_actions({"nope": ["read"], "datasource": ["read", "nope"]}) == {
        "datasource": frozenset({"read"})
    }
