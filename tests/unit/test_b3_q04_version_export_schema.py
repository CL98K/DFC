"""B3/Q04：字典**版本**行导出的列定义必须整份一致，禁止 name/id 混用。

审计 Q04 原话：版本导出「name/id 混用、用当前 draft」。版本表只冻结列标识
（`columns`）与 `schema_digest`，不冻结整套 schema；旧实现对每个列标识各自去当前
草稿里找同标识字段，找到就用草稿的显示名/类型，找不到就用标识——草稿在发布后改过
名或删过字段时，同一份文件里就会出现「新名」与「旧标识」混排，客户无从判断哪个是
发布时那一版。

本用例锁死的口径：
- 草稿的 `schema_digest` 与版本冻结值一致 → 整份用草稿的显示名/类型（此时二者就是
  同一份 schema，用草稿不是「用当前 draft」而是「同一份口径的两个副本」）；
- 不一致或版本没有冻结摘要（0046 之前的历史版本）→ **整份**退回按标识出列，
  不改列序、不臆造名、不逐列挑挑拣拣。
"""

from __future__ import annotations

import pytest

from dfc.services.resource import dictionary, tabular

PUBLISHED = {
    "fields": [
        {"field_id": "sku", "name": "SKU", "type": "string"},
        {"field_id": "title", "name": "标题", "type": "string"},
        {"field_id": "qty", "name": "数量", "type": "integer"},
    ]
}


class _DraftDb:
    """只回答草稿行查询的假库；`_draft_state` 走 `fetch_one`。"""

    def __init__(self, schema):
        self.schema = schema
        self.queries: list[str] = []

    async def fetch_one(self, sql, params=()):  # noqa: ANN001 - 与 Database 同形
        self.queries.append(sql)
        if dictionary.DRAFT_TABLE in sql:
            return {
                "resource_id": str(params[0]),
                "schema_json": self.schema,
                "unique_key_json": ["sku"],
                "draft_revision": 7,
            }
        return None

    async def fetch_all(self, sql, params=()):  # noqa: ANN001
        self.queries.append(sql)
        return []


def _frozen_digest() -> str:
    return dictionary.schema_digest(PUBLISHED, ["sku"])


@pytest.mark.asyncio
async def test_unchanged_draft_keeps_published_display_names():
    """草稿仍是发布时那一份 → 按版本列序用显示名，列序以版本为准。"""
    db = _DraftDb(PUBLISHED)
    schema = await dictionary._version_export_schema(  # noqa: SLF001 - 锁内部口径
        db, "res_q04", ["title", "sku"], frozen_digest=_frozen_digest()
    )
    names = [item["name"] for item in schema["fields"]]
    assert names == ["标题", "SKU"]
    assert [item["field_id"] for item in schema["fields"]] == ["title", "sku"]


@pytest.mark.asyncio
async def test_renamed_and_deleted_fields_fall_back_to_identifiers_as_a_whole():
    """草稿改名+删字段 → 整份退回标识；不允许「新名」与「旧标识」混排。"""
    drifted = {
        "fields": [
            {"field_id": "sku", "name": "SKU", "type": "string"},
            {"field_id": "title", "name": "标题改", "type": "string"},
        ]
    }
    db = _DraftDb(drifted)
    schema = await dictionary._version_export_schema(  # noqa: SLF001
        db, "res_q04", ["sku", "title", "qty"], frozen_digest=_frozen_digest()
    )
    assert [item["name"] for item in schema["fields"]] == ["sku", "title", "qty"]
    assert {item["type"] for item in schema["fields"]} == {"string"}


@pytest.mark.asyncio
async def test_missing_frozen_digest_is_treated_as_unknown_not_as_draft():
    """0046 之前的历史版本没有冻结摘要 → 同样整份退回标识（无证据就不猜）。"""
    db = _DraftDb(PUBLISHED)
    schema = await dictionary._version_export_schema(  # noqa: SLF001
        db, "res_q04", ["sku", "title"], frozen_digest=None
    )
    assert [item["name"] for item in schema["fields"]] == ["sku", "title"]


def test_csv_header_uses_the_same_names_as_the_schema():
    """导出正文的列序与表头必须来自同一份 schema，行仍按 field_id 取值。"""
    drifted = {"fields": [{"field_id": "sku", "name": "SKU改", "type": "string"}]}
    schema = {"fields": [{"field_id": "sku", "name": "sku", "type": "string"}]}
    text = tabular.build_csv(schema, [{"sku": "A001"}]).decode("utf-8-sig")
    assert text.splitlines()[0] == "sku"
    assert "A001" in text
    assert drifted["fields"][0]["name"] not in text
