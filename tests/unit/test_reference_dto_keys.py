"""引用响应 DTO 白名单（契约 `:1612` / `:1613`）：内部记账列不出站。

契约逐字给出两个键集：

* `:1612` 列表项 = `reference_id` / `source_workspace_id` / `source_asset_kind` /
  `source_asset_id` / `source_version_id` / `revision` / `state`（7 键）；
* `:1613` `POST` 201/200 回执 = 上述 7 键 + `target_workspace_id`（8 键）。

`admission`（准入来源）与 `source_contract_hash`（源合约摘要）是**内部记账**：
建引用时照旧写入并在复验/审计里使用，但响应体里一个都不能出现——它们既是客户
判断「能不能用」所不需要的，也是源资产的指纹。

所以这里断言的是「键集**恰好**相等」而不是「至少包含」：库里将来加列、或有人
顺手把内部列塞回 `_payload`，都会在这里红。全部用例用替身 `FakeDb` 构造行与
版本，不连库。
"""

from __future__ import annotations

import pytest

from dfc.services.workspace import contract as contract_service
from dfc.services.workspace import reference

pytestmark = pytest.mark.asyncio

TARGET = "ws_consumer"
SOURCE = "ws_source"
ASSET = "mdl_ref_a"
VERSION_ID = "v1"
#: super 走「内置管理员」这条准入分支，替身就不必模拟源空间成员关系。
USER = {"id": "u_super", "role": "super"}

#: 模型版本行：`_version_contract` 只取 `CONTRACT_FIELDS["model"]` 这几列。
MODEL_VERSION = {
    "status": "published",
    "package_ref": "pkg:m@1",
    "fp_source": "a" * 64,
    "fp_package": "b" * 64,
    "fp_env": "c" * 64,
    "snapshot_id": "snap_1",
}


def _reference_row(**overrides) -> dict:
    """一条完整的 `dfc_workspace_reference` 行（含两个内部记账列）。"""
    row = {
        "id": "wref_1",
        "target_workspace_id": TARGET,
        "source_workspace_id": SOURCE,
        "source_asset_kind": "model",
        "source_asset_id": ASSET,
        "source_version_id": VERSION_ID,
        "admission": "super",
        "source_contract_hash": contract_service.contract_hash(
            "model", ASSET, VERSION_ID, MODEL_VERSION
        ),
        "state": "active",
        "revision": 1,
    }
    row.update(overrides)
    return row


class FakeDb:
    """只回答建引用/列表会发的查询；其它 SQL 直接失败（防实现偷偷多查东西）。"""

    def __init__(self, *, items=(), existing=None) -> None:
        self.items = [dict(row) for row in items]
        self.existing = dict(existing) if existing else None
        self.inserted: dict | None = None
        self.queries: list[str] = []

    async def fetch_one(self, sql, args=()):
        self.queries.append(sql)
        if "FROM dfc_workspace WHERE id = %s" in sql:
            return {
                "id": str(args[0]),
                "name": str(args[0]),
                "direction": "model",
                "status": "active",
                "revision": 1,
            }
        if "FROM dfc_model WHERE" in sql:
            if str(args[0]) != ASSET:
                return None
            return {"workspace_id": SOURCE, "category_id": "cat_1", "status": "published"}
        if "FROM dfc_model_version" in sql:
            return dict(MODEL_VERSION)
        if "FROM dfc_asset_classification" in sql:
            return {"shared": False}
        if "count(*)" in sql:
            return {"count": len(self.items)}
        if "FROM dfc_workspace_reference" in sql:
            return dict(self.existing) if self.existing else None
        if "INSERT INTO dfc_workspace_reference" in sql:
            row = _reference_row(
                id=str(args[0]),
                target_workspace_id=str(args[1]),
                source_workspace_id=str(args[2]),
                source_asset_kind=str(args[3]),
                source_asset_id=str(args[4]),
                source_version_id=str(args[5]),
                admission=str(args[6]),
                source_contract_hash=str(args[7]),
                state=str(args[8]),
                revision=1,
            )
            self.inserted = row
            self.existing = dict(row)
            return dict(row)
        raise AssertionError(f"未预期的查询：{sql}")

    async def fetch_all(self, sql, args=()):
        self.queries.append(sql)
        assert "FROM dfc_workspace_reference" in sql, f"未预期的查询：{sql}"
        assert "ORDER BY created_at DESC" in sql, f"列表必须走稳定排序：{sql}"
        return [dict(row) for row in self.items]


@pytest.fixture
def wired(monkeypatch):
    """把跨空间可见性、动作判权和审计换成替身，只留 DTO 这条路径是真的。"""
    calls: dict[str, list] = {"audit": []}

    async def _visible(db, user, workspace_id):
        return {"id": TARGET, "direction": "model", "status": "active", "revision": 1}

    async def _audit(**kwargs):
        calls["audit"].append(kwargs)

    monkeypatch.setattr(reference.scope, "visible_workspace_row", _visible)
    monkeypatch.setattr(reference.perm, "assert_space", lambda *a, **k: None)
    monkeypatch.setattr(reference.audit_service, "record_for", _audit)
    return calls


async def test_created_body_is_exactly_the_post_whitelist(wired):
    db = FakeDb()
    status, body = await reference.create_reference(
        db,
        USER,
        TARGET,
        {
            "source_workspace_id": SOURCE,
            "source_asset_kind": "model",
            "source_asset_id": ASSET,
            "source_version_id": VERSION_ID,
            "target_module": "model",
        },
    )

    assert status == 201
    assert tuple(body) == reference.REFERENCE_CREATED_FIELDS
    assert set(body) == {
        "reference_id",
        "target_workspace_id",
        "source_workspace_id",
        "source_asset_kind",
        "source_asset_id",
        "source_version_id",
        "revision",
        "state",
    }
    assert body["target_workspace_id"] == TARGET
    assert body["source_workspace_id"] == SOURCE
    assert body["revision"] == 1 and body["state"] == "active"
    # 类型也钉住：契约 `:1613` 给的是整数 revision 与字符串 id/state
    assert isinstance(body["revision"], int) and not isinstance(body["revision"], bool)
    assert isinstance(body["state"], str)
    assert all(
        isinstance(body[name], str)
        for name in (
            "reference_id",
            "target_workspace_id",
            "source_workspace_id",
            "source_asset_kind",
            "source_asset_id",
            "source_version_id",
        )
    )
    # 内部记账一个都不能出站
    assert "admission" not in body and "source_contract_hash" not in body


async def test_created_body_leaks_no_internal_column_from_the_row(wired):
    """白名单是正向构造：行里多出来的列（含未来的列）不会顺着 `dict(row)` 漏出去。"""
    db = FakeDb()
    row = _reference_row(note="内部备注", created_by="u_super")
    assert reference._payload(row, with_target=True) == reference._payload(
        _reference_row(), with_target=True
    )


async def test_admission_and_hash_stay_persisted_and_audited(wired):
    """不出站 ≠ 不记账：写入列与审计文案照旧带着准入来源与合约摘要。"""
    db = FakeDb()
    await reference.create_reference(
        db,
        USER,
        TARGET,
        {
            "source_workspace_id": SOURCE,
            "source_asset_kind": "model",
            "source_asset_id": ASSET,
            "source_version_id": VERSION_ID,
            "target_module": "model",
        },
    )

    assert db.inserted is not None
    assert db.inserted["admission"] == "super"
    assert db.inserted["source_contract_hash"] == contract_service.contract_hash(
        "model", ASSET, VERSION_ID, MODEL_VERSION
    )
    assert len(wired["audit"]) == 1
    assert "准入 super" in str(wired["audit"][0]["target"])


async def test_replayed_post_returns_the_same_whitelisted_body(wired):
    """幂等重放（200 + 既有行）与首次 201 的响应体逐键一致。"""
    db = FakeDb()
    body_in = {
        "source_workspace_id": SOURCE,
        "source_asset_kind": "model",
        "source_asset_id": ASSET,
        "source_version_id": VERSION_ID,
        "target_module": "model",
    }
    first_status, first = await reference.create_reference(db, USER, TARGET, body_in)
    replay_status, replay = await reference.create_reference(db, USER, TARGET, body_in)

    assert (first_status, replay_status) == (201, 200)
    assert replay == first
    assert tuple(replay) == reference.REFERENCE_CREATED_FIELDS
    # 重放不新开行：只发过一次 INSERT
    assert sum("INSERT INTO dfc_workspace_reference" in sql for sql in db.queries) == 1


async def test_listed_item_is_exactly_the_seven_contract_keys(wired):
    db = FakeDb(items=[_reference_row(), _reference_row(id="wref_2", revision=2)])
    page = await reference.list_references(db, USER, TARGET)

    assert tuple(page) == ("items", "total", "page", "size")
    assert page["total"] == 2
    assert len(page["items"]) == 2
    for item in page["items"]:
        assert tuple(item) == reference.REFERENCE_PUBLIC_FIELDS
        assert set(item) == {
            "reference_id",
            "source_workspace_id",
            "source_asset_kind",
            "source_asset_id",
            "source_version_id",
            "revision",
            "state",
        }
        # 列表项没有目标空间 id（它由 URL 决定），也没有内部记账列
        assert "target_workspace_id" not in item
        assert "admission" not in item and "source_contract_hash" not in item


async def test_whitelists_are_the_contract_sets_verbatim():
    """把两套键集钉在契约字面量上：放宽/收紧都必须同步改这里和契约。"""
    assert reference.REFERENCE_PUBLIC_FIELDS == (
        "reference_id",
        "source_workspace_id",
        "source_asset_kind",
        "source_asset_id",
        "source_version_id",
        "revision",
        "state",
    )
    assert reference.REFERENCE_CREATED_FIELDS == (
        "reference_id",
        "target_workspace_id",
        "source_workspace_id",
        "source_asset_kind",
        "source_asset_id",
        "source_version_id",
        "revision",
        "state",
    )
