"""A13/P1：跨空间引用的**冻结期**复验按目标空间权限判定（纯单测，不连库）。

设计依据（改动前已摘录）：
* 架构 `docs/design/数织云DFC架构设计.md:178`（§2.6）：「后续 build/publish/execute
  不再检查源分类共享或要求调用人加入源空间；仍验证目标模块/成员/动作、引用自身状态
  及源未删除。」
* 契约 `docs/design/接口契约.md:1594`（首次准入：源成员 read/use 或分类共享，执行点在
  `workspace/reference.py::create_reference`）/ `:1596`（后续「不再重验源共享开关或
  源成员；仍重验调用者目标模块/成员/动作、引用 active、源资产未删除、版本存在且契约
  兼容」）。
* 可观测性 `:248`、测试与验收 `:404` W-DURABLE-SHARED-REFERENCE / `:303`
  W-CROSS-DIRECTION-REFERENCE 同一口径。

这些用例守的就是 A13 的那条 P1：**目标空间的成员用不了自己空间里的已发布资产**。
所以关键断言是「一次复验里不出现任何源身份查询」——`FakeDb` 只认引用行、源空间
存活、资产存活、版本行四种查询，任何回落到 `dfc_workspace_member` / 源模块动作的
旧语义都会直接抛 AssertionError。
"""

from __future__ import annotations

import pytest

from dfc.common.errors import ApiError
from dfc.services.workspace import contract as contract_service
from dfc.services.workspace import guard

TARGET = "ws_target"
SOURCE = "ws_source"
USER = {"id": "u_member", "role": "engineer"}

OPERATOR_VERSION = {
    "status": "published",
    "form": "rows",
    "rows_effect": "none",
    "code_sha256": "0" * 64,
    "input_schema": {"fields": []},
    "params_json": {"call_spec": None},
}
MODEL_VERSION = {
    "status": "published",
    "package_ref": "pkg:m@1",
    "fp_source": "a" * 64,
    "fp_package": "b" * 64,
    "fp_env": "c" * 64,
    "snapshot_id": "snap_1",
}
VERSIONS = {"operator": OPERATOR_VERSION, "model": MODEL_VERSION}

_ACTIVE = {"id": SOURCE, "status": "active"}


def reference_row(
    kind: str = "operator",
    asset_id: str = "op_demo",
    version_id: str = "3",
    *,
    state: str = "active",
    contract_hash: str | None = None,
    source: str = SOURCE,
    versions: dict | None = None,
) -> dict:
    """一条 `dfc_workspace_reference` 行：引用已固化源身份、精确版本与合约摘要。"""
    if contract_hash is None:
        contract_hash = contract_service.contract_hash(
            kind, asset_id, version_id, (versions or VERSIONS)[kind]
        )
    return {
        "id": "ref_1",
        "source_workspace_id": source,
        "source_asset_kind": kind,
        "source_asset_id": asset_id,
        "source_version_id": version_id,
        "source_contract_hash": contract_hash,
        "state": state,
        "revision": 1,
    }


class FakeDb:
    """只实现引用复验会发的四种查询；其它 SQL 一律失败（防旧语义回流）。"""

    def __init__(
        self,
        references=(),
        *,
        workspace: dict | None = _ACTIVE,
        asset_alive: bool = True,
        versions: dict[str, dict] | None = None,
    ) -> None:
        self.references = [dict(row) for row in references]
        # None 表示源空间已删除；行里有 `status` 也不参与判定（归档不撤销引用）
        self.workspace = workspace
        self.asset_alive = asset_alive
        self.versions = {kind: dict(row) for kind, row in (versions or VERSIONS).items()}
        self.queries: list[str] = []
        self.ref_args: list[tuple] = []

    async def fetch_all(self, sql, args=()):
        assert sql == guard._REFERENCE_SQL, f"冻结期只能查引用行，不能回查源身份：{sql}"
        self.queries.append(sql)
        self.ref_args.append(tuple(args))
        return [
            dict(row)
            for row in self.references
            if row["source_asset_kind"] == args[1] and row["source_asset_id"] == args[2]
        ]

    async def fetch_one(self, sql, args=()):
        self.queries.append(sql)
        if sql == guard._SOURCE_WORKSPACE_SQL:
            return dict(self.workspace) if self.workspace else None
        for kind in ("operator", "model", "flow", "resource"):
            if f"dfc_{kind}_version" in sql or f"dfc_{kind}_release" in sql:
                return dict(self.versions[kind])
        assert "deleted_at IS NULL" in sql, f"未预期的查询：{sql}"
        if not self.asset_alive:
            return None
        # 资产存活查询选的是主键列（`dfc_operator` 用 `op`），返回非空即算存活
        return {str(args[0]): args[0]}

    @property
    def tables(self) -> str:
        return " | ".join(self.queries)


def denied(*_args, **_kwargs):
    raise ApiError("auth.forbidden", "当前账号在该业务空间没有「流程」的「执行」动作权限")


async def _ok_member(*_args, **_kwargs):
    return None


async def _call(db: FakeDb, usages, **kwargs):
    return await guard.assert_references_usable(db, USER, TARGET, usages, **kwargs)


# --------------------------------------------------------------------------- #
# A13 正题：判据是目标空间，不是源空间身份
# --------------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_target_space_member_uses_published_operator_without_source_membership(monkeypatch):
    """P1 回归：目标空间 active 成员即可消费引用，不要求他是源空间成员或对源模块 read。"""
    db = FakeDb([reference_row()])
    calls: list[tuple[str, bool]] = []

    async def fake_assert_member(_db, _user, workspace_id, *, write=False):
        calls.append((str(workspace_id), bool(write)))

    monkeypatch.setattr(guard.scope, "assert_member", fake_assert_member)

    await _call(db, [("operator", "op_demo")])

    assert calls == [(TARGET, False)], "只判目标空间成员身份"
    assert "dfc_workspace_member" not in db.tables
    assert "ws_source" not in " ".join(db.ref_args and [str(a) for a in db.ref_args] or [])


@pytest.mark.asyncio
async def test_declared_target_module_and_action_drive_the_check(monkeypatch):
    db = FakeDb([reference_row()])
    calls: list[tuple] = []

    monkeypatch.setattr(
        guard.perm,
        "assert_space",
        lambda user, ws, module, action: calls.append((user["id"], ws, module, action)),
    )

    async def no_member(*_a, **_k):
        raise AssertionError("声明了消费模块就不该退化成纯成员判定")

    monkeypatch.setattr(guard.scope, "assert_member", no_member)

    await _call(db, [("operator", "op_demo")], target_module="model", target_action="publish")
    assert calls == [("u_member", TARGET, "model", "publish")]


@pytest.mark.asyncio
async def test_missing_target_action_is_403_and_never_probes_source(monkeypatch):
    """权限先判：403 时连源空间存活都不查，避免向无权者泄露源空间状态。"""
    db = FakeDb([reference_row()])
    monkeypatch.setattr(guard.perm, "assert_space", denied)

    with pytest.raises(ApiError) as caught:
        await _call(db, [("operator", "op_demo")], target_module="flow", target_action="use")

    assert caught.value.err == "auth.forbidden"
    assert caught.value.http_status == 403
    assert "flow" in caught.value.message and "use" in caught.value.message
    assert caught.value.data == {"module_id": "flow", "action": "use", "workspace_id": TARGET}
    assert db.queries == [guard._REFERENCE_SQL], db.tables
    assert db.ref_args == [(TARGET, "operator", "op_demo")]


@pytest.mark.asyncio
async def test_only_the_assets_used_by_this_freeze_are_checked(monkeypatch):
    """判定按本次冻结用到的 (kind, asset_id)：无关的历史引用不参与，也不阻塞发布。"""
    db = FakeDb([reference_row(), reference_row(asset_id="op_other", state="revoked")])
    monkeypatch.setattr(guard.scope, "assert_member", _ok_member)

    await _call(db, [("operator", "op_demo")])  # 另一条已撤销的 op_other 不在 usage 里
    assert [args[2] for args in db.ref_args] == ["op_demo"]


@pytest.mark.asyncio
async def test_empty_usage_or_missing_reference_is_a_noop(monkeypatch):
    """本空间资产（没有引用行）不产生任何权限或存活检查。"""

    async def no_member(*_a, **_k):
        raise AssertionError("没有引用时不该判目标空间成员")

    monkeypatch.setattr(guard.scope, "assert_member", no_member)

    async def no_space(*_a, **_k):
        raise AssertionError("没有引用时不该判目标空间动作")

    monkeypatch.setattr(guard.perm, "assert_space", no_space)
    empty = FakeDb([])
    await _call(empty, [])
    await _call(empty, None)
    await _call(empty, [("operator", "op_local")])
    assert empty.queries == [guard._REFERENCE_SQL]  # 空 usage 直接返回，只查了那一条引用


# --------------------------------------------------------------------------- #
# 引用自身状态与对象存活（设计 :178「仍…验证…引用自身状态及源未删除」）
# --------------------------------------------------------------------------- #
@pytest.mark.asyncio
async def test_revoked_reference_blocks_new_freeze_with_409(monkeypatch):
    db = FakeDb([reference_row(state="revoked")])
    monkeypatch.setattr(guard.scope, "assert_member", _ok_member)

    with pytest.raises(ApiError) as caught:
        await _call(db, [("operator", "op_demo")])

    assert caught.value.err == "workspace.reference_in_use"
    assert caught.value.http_status == 409
    assert "撤销" in caught.value.message
    assert db.queries == [guard._REFERENCE_SQL], "撤销是最先判的，不必再查源"


@pytest.mark.asyncio
async def test_deleted_source_workspace_blocks_but_archived_one_does_not(monkeypatch):
    monkeypatch.setattr(guard.scope, "assert_member", _ok_member)

    with pytest.raises(ApiError) as caught:
        await _call(FakeDb([reference_row()], workspace=None), [("operator", "op_demo")])
    assert caught.value.err == "workspace.reference_in_use"
    assert "源业务空间已被删除" in caught.value.message

    archived = FakeDb([reference_row()], workspace={"id": SOURCE, "status": "archived"})
    await _call(archived, [("operator", "op_demo")])  # 归档不撤销既有引用（:178 / :248）


@pytest.mark.asyncio
async def test_deleted_source_asset_blocks(monkeypatch):
    monkeypatch.setattr(guard.scope, "assert_member", _ok_member)

    with pytest.raises(ApiError) as caught:
        await _call(FakeDb([reference_row()], asset_alive=False), [("operator", "op_demo")])
    assert caught.value.err == "workspace.reference_in_use"
    assert "源资产已被删除" in caught.value.message


@pytest.mark.asyncio
async def test_missing_source_version_blocks(monkeypatch):
    monkeypatch.setattr(guard.scope, "assert_member", _ok_member)

    class NoVersion(FakeDb):
        async def fetch_one(self, sql, args=()):
            if "version" in sql and sql != guard._SOURCE_WORKSPACE_SQL:
                self.queries.append(sql)
                return None
            return await super().fetch_one(sql, args)

    with pytest.raises(ApiError) as caught:
        await _call(NoVersion([reference_row()]), [("operator", "op_demo")])
    assert caught.value.err == "workspace.reference_in_use"
    assert "源版本已不存在" in caught.value.message


@pytest.mark.asyncio
async def test_contract_drift_blocks_via_frozen_hash(monkeypatch):
    """源版本内容与建引用时的 `source_contract_hash` 不同 → 契约不兼容（409）。"""
    monkeypatch.setattr(guard.scope, "assert_member", _ok_member)

    # 场景一：算子被下线（status published → offline，status 在 CONTRACT_FIELDS 里）
    offline = FakeDb(
        [reference_row()], versions={"operator": {**OPERATOR_VERSION, "status": "offline"}}
    )
    with pytest.raises(ApiError) as caught:
        await _call(offline, [("operator", "op_demo")])
    assert caught.value.err == "workspace.reference_in_use"
    assert "契约不兼容" in caught.value.message

    # 场景二：同一个 operator 的代码摘要变了（引用冻结的版本内容本应不可变）
    rewrote = FakeDb(
        [reference_row()], versions={"operator": {**OPERATOR_VERSION, "code_sha256": "f" * 64}}
    )
    with pytest.raises(ApiError) as caught:
        await _call(rewrote, [("operator", "op_demo")])
    assert "契约不兼容" in caught.value.message


@pytest.mark.asyncio
async def test_model_reference_round_trips_its_frozen_contract(monkeypatch):
    """model 类走同一判据：版本存活 + 合约摘要一致即放行（目标空间 flow/publish）。"""
    db = FakeDb([reference_row("model", "model_1", "7")])
    calls: list[tuple] = []
    monkeypatch.setattr(
        guard.perm,
        "assert_space",
        lambda user, ws, module, action: calls.append((ws, module, action)),
    )
    await _call(db, [("model", "model_1")], target_module="flow", target_action="publish")
    assert calls == [(TARGET, "flow", "publish")]
    assert "dfc_model_version" in db.tables and "dfc_model " in db.tables


# --------------------------------------------------------------------------- #
# usage 归一化（快照/算子清单 → (kind, asset_id)）
# --------------------------------------------------------------------------- #
def test_usages_of_snapshot_reads_model_ref_and_datasource_ids():
    snapshot = {
        "nodes": [
            {"id": "n1", "model_ref": "model_1@7"},
            {"id": "n2", "model_ref": "model_1@7"},
            {"id": "n3", "read": {"ds_id": "ds_a", "table": "t"}, "write": {"ds_id": "ds_b"}},
            {"id": "n4"},
            "not-a-node",
        ]
    }
    assert guard.usages_of_snapshot(snapshot) == [
        ("model", "model_1"),
        ("datasource", "ds_a"),
        ("datasource", "ds_b"),
    ]
    assert guard.usages_of_snapshot(None) == []


def test_usages_of_operators_is_the_frozen_candidate_list():
    frozen = [{"op": "op_a", "version": 2}, {"op": "op_a", "version": 2}, {"op": ""}, None]
    assert guard.usages_of_operators(frozen) == [("operator", "op_a")]


def test_unknown_asset_kind_is_dropped_not_guessed():
    """只有 `scope.ASSET_READ_ACTIONS` 里的类参与复验；拼错的 kind 不会被当成资产。"""
    assert guard._collect([("widget", "w1"), ("model", "model_1"), "operator:op_a"]) == [
        ("model", "model_1"),
        ("operator", "op_a"),
    ]
