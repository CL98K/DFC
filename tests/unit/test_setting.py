"""设置登记表的纯单元测试（不连 PG）：25 键闭集、类型、区间、枚举与目录项形状。

这些断言故意**不读数据库**：登记表是代码里的契约常量，跑得快、失败点直接指向
`dfc/services/setting.py`，与 `tests/integration/test_settings_api.py` 的 HTTP 行为
测试互补（那边验证落库与权限，这边验证注册表本身）。
"""

from __future__ import annotations

import pytest

from dfc.common.errors import ApiError
from dfc.services import setting


#: 契约 §9.8（`接口契约.md:1379-1380`）新增的 8 个在线键
NEW_KEYS = {
    "node_sample_interval_sec",
    "node_sample_stale_sec",
    "bus_sample_interval_sec",
    "log_level",
    "gc_interval_sec",
    "gc_batch_rows",
    "gc_batch_pause_ms",
    "resource_min_versions",
}


def test_business_keys_is_exactly_twenty_five() -> None:
    assert len(setting.BUSINESS_KEYS) == 25
    assert len(set(setting.BUSINESS_KEYS)) == 25, "键名不得重复"
    # 25 = 原有 17 + 8 项运行参数
    original = [key for key in setting.BUSINESS_KEYS if key not in NEW_KEYS]
    assert len(original) == 17
    assert set(NEW_KEYS) <= set(setting.BUSINESS_KEYS)


def test_registries_cover_the_same_key_set() -> None:
    typed = set(setting.INT_KEYS) | set(setting.BOOL_KEYS) | set(setting.ENUM_KEYS)
    assert typed == set(setting.BUSINESS_KEYS)
    assert not set(setting.INT_KEYS) & set(setting.BOOL_KEYS)
    assert not set(setting.ENUM_KEYS) & set(setting.INT_KEYS)
    assert set(setting.INT_RANGES) == set(setting.INT_KEYS)
    for registry in (setting.FULL_DEFAULTS, setting.KEY_LABELS, setting.CATALOG_META):
        assert set(registry) == set(setting.BUSINESS_KEYS)
    assert list(setting.CATALOG_KEYS) == list(setting.BUSINESS_KEYS)


def test_new_integer_ranges_match_contract() -> None:
    assert setting.INT_RANGES["node_sample_interval_sec"] == (10, 3600)
    assert setting.INT_RANGES["node_sample_stale_sec"] == (30, 10_800)
    assert setting.INT_RANGES["bus_sample_interval_sec"] == (1, 60)
    assert setting.INT_RANGES["gc_interval_sec"] == (60, 86_400)
    assert setting.INT_RANGES["gc_batch_rows"] == (1, 5_000)
    assert setting.INT_RANGES["gc_batch_pause_ms"] == (0, 10_000)
    assert setting.INT_RANGES["resource_min_versions"] == (1, 10_000)


def test_log_level_is_an_enum_text_key() -> None:
    assert setting.ENUM_KEYS == ("log_level",)
    assert setting.ENUM_CHOICES["log_level"] == ("DEBUG", "INFO", "WARNING", "ERROR")
    assert setting.KEY_TYPES["log_level"] == "enum"
    assert setting.FULL_DEFAULTS["log_level"] == "INFO"
    assert setting._row_value("log_level", "INFO") == "INFO"
    # 库内文本必须已经是规范值；非法库值是数据损坏，不是用户输入
    assert setting._enum_from_text("log_level", "WARNING") == "WARNING"
    with pytest.raises(RuntimeError):
        setting._enum_from_text("log_level", "TRACE")


@pytest.mark.parametrize("value", ["debug", " Debug ", "INFO", "warning", "ERROR"])
def test_as_enum_normalises_and_accepts(value: str) -> None:
    assert setting._as_enum("log_level", value) == value.strip().upper()


@pytest.mark.parametrize("value", ["TRACE", "", "  ", "INFO2", 1, 1.0, True, False, None, [], {}])
def test_as_enum_rejects_anything_else(value: object) -> None:
    with pytest.raises(ApiError) as caught:
        setting._as_enum("log_level", value)
    assert caught.value.err == "common.bad_param"
    assert caught.value.http_status == 400


def test_catalog_item_shapes() -> None:
    level = setting._catalog_item("log_level")
    assert level["key"] == "log_level"
    assert level["type"] == "enum"
    assert level["default"] == "INFO"
    assert level["min"] is None and level["max"] is None
    assert level["options"] == ["DEBUG", "INFO", "WARNING", "ERROR"]
    assert level["enum"] == level["options"]
    assert level["label"] == level["name"] == setting.KEY_LABELS["log_level"]
    assert level["editable"] is True
    assert level["scope"] == "global"
    assert level["storage"] == "dfc_setting"
    assert level["effect"] == level["effective_when"] and level["effect"]

    sample = setting._catalog_item("node_sample_interval_sec")
    assert sample["type"] == "int"
    assert (sample["min"], sample["max"]) == (10, 3600)
    assert sample["options"] is None and sample["enum"] is None
    assert sample["default"] == 60

    confirm = setting._catalog_item("require_manual_confirm")
    assert confirm["type"] == "bool"
    assert confirm["default"] is True
    assert confirm["min"] is None and confirm["max"] is None


def test_catalog_covers_meta_for_every_key() -> None:
    for key in setting.BUSINESS_KEYS:
        category, unit, effect, description = setting.CATALOG_META[key]
        assert category and unit and effect and description, key
        # effect 必须能区分「在线直接生效」与「需重启/只读安全状态」两类
        assert effect in {
            "在线直接生效",
            "下一轮清理生效",
            "下一采样轮生效",
            "各进程观察修订后生效",
            "下一 GC 轮生效",
            "随该 GC 轮固定",
        }, (key, effect)
        assert setting.KEY_LABELS[key]