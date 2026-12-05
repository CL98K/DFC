"""S-23：`GET /settings/catalog` 每项的 `permission` 按当前账号推导，不再恒为 `maintenance`。

设计口径：`docs/design/接口契约.md:1492`（catalog 逐项标 `permission`）、
`:1560`（"设置写和运维仅 SUPER"）、`:465`（"settings 写入……仅 SUPER"）。
因此可编辑的在线键对 SUPER 是 `settings.write`，对其它账号只能是 `settings.read`；
`maintenance`（模块开启 + 维护意图）会把这些键误报成"自定义角色也能改"。

这里直接查私有构造函数而不是打 HTTP：`_catalog_item` 只读静态清单，不需要库，
判定链 `perm.can(user, "settings", "write", intent="write")` 对 super / 非 super 都是
短路返回，不会触碰权限门（`dfc/services/auth/perm.py:376-382`）。
"""

from __future__ import annotations

from dfc.services import setting as setting_service

SUPER = {"id": "u-super-0000000000000000", "role": "super"}
AUDITOR = {"id": "u-auditor-000000000000000", "role": "auditor"}


def test_editable_key_permission_follows_account() -> None:
    assert setting_service.SETTING_WRITE_PERMISSION == "settings.write"
    assert setting_service.SETTING_READ_PERMISSION == "settings.read"
    for key in setting_service.CATALOG_KEYS:
        item = setting_service._catalog_item(key, user=SUPER)
        assert item["permission"] == setting_service.SETTING_WRITE_PERMISSION, key
        # auditor 也是平台模块的读账号：能读目录，但写仍锁定 SUPER
        assert (
            setting_service._catalog_item(key, user=AUDITOR)["permission"]
            == setting_service.SETTING_READ_PERMISSION
        ), key
        # 内部调用（不传 user）按只读处理，避免无账号上下文时误报可写
        assert (
            setting_service._catalog_item(key)["permission"]
            == setting_service.SETTING_READ_PERMISSION
        ), key
        # 值域收窄不能把 maintenance 留下来
        assert item["permission"] != "maintenance", key


def test_deploy_items_keep_their_own_permission() -> None:
    """部署项不因这次改动变值：仍要改环境变量后重启，不是 settings 写动作。"""
    items = setting_service._deploy_catalog()
    assert items, "部署目录不应为空"
    for item in items:
        assert item["permission"] == "deploy", item["key"]
        assert item["editable"] is False, item["key"]
    # 结构字段没被动手（前端按这套字段渲染）
    assert {"key", "category", "scope", "permission", "editable"} <= set(items[0])
