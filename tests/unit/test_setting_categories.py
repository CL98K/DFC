"""设置目录的业务分组：执行分块/血缘/发布三组必须分开。

口径来源（用户提出，task-199）：块行数上限、块字节上限(MB)、块最大时延(ms) 属于「数据块」；
血缘链长度上限属于「血缘」；发布需人工确认、灰度块数属于「发布」。

分类是**只读元数据**（`dfc/services/setting.py::CATALOG_META` 第一列），接口契约只要求逐项带
`category`（§9.16）、并未枚举取值，因此分组名属实现侧 UI 约定：本用例只钉住「谁在哪一组」，
不钉死文案，也不改动任何键的 type/default/min/max/effective_when/permission。

同时校验前端 `web/src/views/prod/Settings.vue` 的 `CATEGORY_ORDER` 与后端分组名同步——两处一旦
漂移，目录里出现的分组会被前端按发现顺序追加到末尾，用户看到的分组顺序就与后端声明不一致。
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from dfc.services import setting as setting_service

REPO_ROOT = Path(__file__).resolve().parents[2]
SETTINGS_VUE = REPO_ROOT / "web" / "src" / "views" / "prod" / "Settings.vue"

#: 「数据块」组：单块的行数/体积/时延上限
DATA_BLOCK_KEYS = ("block_rows", "block_bytes_mb", "block_max_latency_ms")
#: 「血缘」组：链深度
LINEAGE_KEYS = ("max_chain",)
#: 「发布」组：灰度与人工确认
RELEASE_KEYS = ("grayscale_blocks", "require_manual_confirm")


def _category(key: str) -> str:
    return setting_service.CATALOG_META[key][0]


def test_data_block_group_holds_block_limits() -> None:
    for key in DATA_BLOCK_KEYS:
        assert _category(key) == "数据块", (key, _category(key))


def test_lineage_group_holds_chain_depth() -> None:
    for key in LINEAGE_KEYS:
        assert _category(key) == "血缘", (key, _category(key))


def test_release_group_holds_grayscale_and_confirm() -> None:
    for key in RELEASE_KEYS:
        assert _category(key) == "发布", (key, _category(key))


def test_old_merged_category_is_gone() -> None:
    """拆分后不应再出现合并组，否则分组等于没拆。"""
    categories = {value[0] for value in setting_service.CATALOG_META.values()}
    assert "块与链" not in categories, sorted(categories)


def test_every_catalog_key_still_has_four_metadata_columns() -> None:
    """分组只是第一列；单位/生效方式/说明不许被这次改动碰掉。"""
    for key in setting_service.BUSINESS_KEYS:
        category, unit, effect, description = setting_service.CATALOG_META[key]
        assert category and unit and effect and description, key


def test_frontend_category_order_matches_backend_groups() -> None:
    source = SETTINGS_VUE.read_text(encoding="utf-8")
    match = re.search(r"CATEGORY_ORDER = \[([^\]]+)\]", source)
    assert match, "Settings.vue 里找不到 CATEGORY_ORDER"
    order = [
        value.strip().strip("'\"")
        for value in match.group(1).split(",")
        if value.strip()
    ]
    assert order, order
    # 后端实际出现的分组必须都在前端顺序表里（否则会被追加到末尾，顺序与后端声明不符）
    backend_groups = {value[0] for value in setting_service.CATALOG_META.values()}
    assert backend_groups <= set(order), sorted(backend_groups - set(order))
    # 拆分出的三组要排在原「块与链」的位置之前，保证首屏就是数据块/血缘/发布
    assert order[:3] == ["数据块", "血缘", "发布"], order
