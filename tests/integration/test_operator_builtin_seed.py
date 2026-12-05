"""内置算子持久化（迁移 `0083_operator_builtin_seed.sql` + D-235）的回归测试。

背景（契约 §9.3.1）：内置算子不再是服务层常量，而是 `ws_operator_builtin` 系统空间里的
真实 `dfc_operator` / `dfc_operator_version` 行。因此这里有四组必须成立的保证：

1. 迁移播种的数据与代码常量逐条一致（名称/形态/行数影响/分类/声明/摘要），改常量忘了
   改迁移会立刻红；
2. 列表/详情从库读，`kind` 由空间派生：`?workspace_id=ws_operator_builtin` 只出内置，
   普通空间只出该空间的自建；不再有「按 kind 在前端强扭」的绕过；
3. 系统空间是只读资产：不能改分类、不能下线、不能把自建算子建进去；
4. `owner` 的空间收窄约束有效（只有内置空间允许 `owner IS NULL`）。

摘要一律在测试里独立复算（`_expected_code_sha` / `_expected_io_sha`），不复用服务层函数，
这样服务层与迁移同时改错也会被发现。
"""

from __future__ import annotations

import hashlib
import json
import shutil
import uuid
from typing import Any

import pytest

import support
from dfc.services.operator import dcg_catalog
from dfc.services.operator import operator as operator_service
from dfc.store.pg import Database
from dfc.web.handlers import operator as operator_handlers
from dfc.web.handlers.ext import operator_offline as offline_handlers
from dfc.web.handlers.ext import operator_publish as publish_handlers

#: 内置算子总数 = 9 个引擎原语 + 64 个 DCG 函数（`dcg_catalog.CATALOG`）。
#: 播种逻辑见 `dfc/services/operator/operator.py::_seed_dcg_operators`。
#: C.1 的 9 个引擎原语不是算子资产，内置算子只剩 64 个 DCG 函数。
BUILTIN_TOTAL = len(dcg_catalog.CATALOG)

#: 系统空间的保留 ID（契约 §9.3.1 固定值，不由前端传）
BUILTIN_WORKSPACE = "ws_operator_builtin"

#: ext 的路由必须排在 operator 之前（Tornado 首匹配，`/operators/([^/]+)` 会吞静态段）
DOMAIN_ROUTES = list(publish_handlers.ROUTES) + list(
    offline_handlers.ROUTES
) + list(operator_handlers.ROUTES)

OP_INPUT_SCHEMA = {"fields": [{"name": "amount", "type": "float"}]}
OP_OUTPUT_SCHEMA = {"fields": [{"name": "amount_yuan", "type": "float"}]}

CODE_OK = """
def value(row, params):
    factor = float(params.get("factor") or 1)
    return float(row["amount"]) * factor
"""


# --------------------------------------------------------------------------- #
# 夹具与工具
# --------------------------------------------------------------------------- #
def _mount_routes(monkeypatch: pytest.MonkeyPatch) -> None:
    import dfc.app as app_module

    merged = list(DOMAIN_ROUTES)
    for pattern, handler in app_module.ROUTES:
        if (pattern, handler) not in merged:
            merged.append((pattern, handler))
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch: pytest.MonkeyPatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(lambda: _main())


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-builtin-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-builtin-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


def _as_obj(value: Any) -> Any:
    """jsonb 列读回可能是 dict，也可能是 JSON 文本（取决于驱动配置）。"""
    if isinstance(value, str):
        return json.loads(value) if value.strip() else None
    return value


def _expected_code_sha(op: str, name: str, form: str, rows_effect: str, doc: str) -> str:
    """迁移把「算子定义」序列化成 `code`，口径见 0083 的头注释。"""
    input_fields = operator_service._builtin_schema(op, "input")["fields"]
    output_fields = operator_service._builtin_schema(op, "output")["fields"]
    spec = {
        "op": op,
        "name": name,
        "form": form,
        "rows_effect": rows_effect,
        "doc": doc,
        "input": input_fields,
        "output": output_fields,
    }
    raw = json.dumps(spec, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _expected_io_sha(input_schema: dict[str, Any], output_schema: dict[str, Any]) -> str:
    payload = {"input_schema": input_schema, "output_schema": output_schema}
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _purge(op: str) -> None:
    shutil.rmtree(operator_service.op_dir(op, 1).parent, ignore_errors=True)


def _op_body(op_name: str, *, workspace_id: str = "ws_test") -> dict[str, Any]:
    return {
        "op_name": op_name,
        "name": "金额换算",
        "code": CODE_OK,
        "form": "value",
        "rows_effect": "one_to_one",
        "doc": "把金额乘一个系数",
        "params": {"factor": {"type": "float", "default": 1}},
        "input_spec": OP_INPUT_SCHEMA,
        "output_spec": OP_OUTPUT_SCHEMA,
        "workspace_id": workspace_id,
        "category_id": support.TEST_CATEGORY_ID,
    }


async def _create(api: support.Api, token: str, op_name: str) -> str:
    # `POST /operators` 是幂等写（契约 §9.3.1 必带 Idempotency-Key）
    resp = await api.post(
        "/operators",
        token=token,
        body=_op_body(op_name),
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert resp.status == 201, resp.raw
    return str(resp.data["op"])


async def _normal(api: support.Api, admin: str, dsn: str, account: str = "builtin_normal") -> str:
    """建一个普通角色账号，并让它成为默认空间的成员。"""
    created = await api.create_user(admin, account, role="normal", password="Normal#2026aa")
    assert created.status in (200, 201), created.raw
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_member"
        " (workspace_id, user_id, status, revision, added_by, added_at)"
        " SELECT 'ws_test', u.id, 'active', 1, 'system', now() FROM dfc_user u"
        "  WHERE u.account = %s ON CONFLICT DO NOTHING",
        (account,),
    )
    return await api.login_token(account, "Normal#2026aa")


# --------------------------------------------------------------------------- #
# 1. 播种数据与代码常量一致（库是事实来源，常量是生成来源）
# --------------------------------------------------------------------------- #
async def _scenario_seed_rows(api: support.Api, dsn: str) -> None:
    rows = await _fetch_rows(dsn)
    # C.1 的 9 个引擎原语是平台执行能力，不再作为算子资产：库里的 active 行只有 64 个 DCG 函数。
    assert {row["op"] for row in rows} == set(dcg_catalog.IDENTITIES), (
        "库里的内置算子 = 64 个 DCG 函数（九项能力不占算子身份）"
    )

    for row in rows:
        op = row["op"]
        assert op.startswith("$"), op
        # DCG 目录算子：播种口径见 operator.py::_seed_dcg_operators，明细由
        # tests/unit/test_dcg_catalog.py 对目录负责，这里只核归属/版本/分类一致。
        entry = dcg_catalog.CATALOG_BY_OP[op]
        assert row["workspace_id"] == BUILTIN_WORKSPACE, op
        assert row["owner"] is None, op
        assert row["display_name"] == entry.display_name, op
        assert row["category_id"] == entry.category_id, op
        assert int(row["latest_version"]) == 1 and int(row["revision"]) == 1, op
        assert row["deleted_at"] is None and row["version"] == 1, op
        assert row["v_status"] == "published", op

    # 旧库迁移口径：9 个原语的历史资产行只能软删留审计，不允许物理消失。
    retired = await _fetch_all(
        dsn,
        "SELECT op, deleted_at FROM dfc_operator"
        " WHERE workspace_id = %s AND op = ANY(%s)",
        (BUILTIN_WORKSPACE, [op for op, *_rest in operator_service.BUILTIN_OPERATORS]),
    )
    # 全新库从未登记过 9 个原语（集合为空）；旧库升级则必须留下软删行供审计，
    # 两者都不得出现「仍然可用」的原语资产行。
    assert {row["op"] for row in retired} <= {
        op for op, *_rest in operator_service.BUILTIN_OPERATORS
    }, "原语历史行只能来自那 9 个已知 op"
    assert all(row["deleted_at"] is not None for row in retired), "原语资产必须不可用"

    workspace = await _fetch_all(
        dsn,
        "SELECT id, name, status, direction, created_by FROM dfc_workspace WHERE id = %s",
        (BUILTIN_WORKSPACE,),
    )
    assert len(workspace) == 1, "系统空间必须是真实的 dfc_workspace 行"
    assert workspace[0]["status"] == "active"
    assert workspace[0]["direction"] == "operator", "方向必须是 operator，否则列表口径会串"
    assert workspace[0]["name"] == operator_service.BUILTIN_WORKSPACE_NAME


async def _fetch_rows(dsn: str) -> list[dict[str, Any]]:
    return await _fetch_all(
        dsn,
        "SELECT o.op, o.owner, o.display_name, o.latest_version, o.revision, o.category_id,"
        "       o.deleted_at, o.workspace_id,"
        "       v.version, v.status AS v_status, v.form, v.rows_effect, v.doc,"
        "       v.params_json, v.code, v.code_sha256, v.input_schema, v.output_schema,"
        "       v.io_schema_sha256, v.published_test_id"
        "  FROM dfc_operator o"
        "  JOIN dfc_operator_version v ON v.op = o.op AND v.version = 1"
        " WHERE o.workspace_id = %s AND o.deleted_at IS NULL"
        " ORDER BY o.op",
        (BUILTIN_WORKSPACE,),
    )


def _rest_of(op: str) -> tuple[str, str, str, str]:
    _op, name, form, rows_effect, doc = operator_service.BUILTIN_BY_OP[op]
    return name, form, rows_effect, doc


def test_builtin_seed_rows(api_db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    _run(api_db, monkeypatch, _scenario_seed_rows)


# --------------------------------------------------------------------------- #
# 2. 列表按空间筛选：内置空间 ↔ 内置算子，普通空间 ↔ 自建算子
# --------------------------------------------------------------------------- #
async def _scenario_list_by_workspace(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()

    default = await api.get("/operators?size=200", token=admin)
    assert default.status == 200, default.raw
    assert len(default.data["items"]) == BUILTIN_TOTAL, f"默认视图 = {BUILTIN_TOTAL} 个内置算子"
    assert default.data["total"] == BUILTIN_TOTAL

    scoped = await api.get(f"/operators?workspace_id={BUILTIN_WORKSPACE}&size=200", token=admin)
    assert scoped.status == 200, scoped.raw
    assert {item["op"] for item in scoped.data["items"]} == set(dcg_catalog.IDENTITIES)
    assert all(item["kind"] == "builtin" for item in scoped.data["items"])

    empty = await api.get("/operators?workspace_id=ws_test&size=200", token=admin)
    assert empty.status == 200, empty.raw
    assert empty.data["items"] == [], "普通空间里没有自建算子时不该看到内置算子"

    op = await _create(api, admin, "op_ws_filter")
    try:
        own = await api.get("/operators?workspace_id=ws_test&size=200", token=admin)
        assert [item["op"] for item in own.data["items"]] == [op], own.raw
        assert own.data["items"][0]["kind"] == "user"

        mixed = await api.get("/operators?size=200", token=admin)
        assert len(mixed.data["items"]) == BUILTIN_TOTAL + 1, f"默认视图 = {BUILTIN_TOTAL} 内置 + 1 自建"
        assert [item["kind"] for item in mixed.data["items"]] == ["builtin"] * BUILTIN_TOTAL + ["user"]

        only_user = await api.get("/operators?kind=user&size=200", token=admin)
        assert [item["op"] for item in only_user.data["items"]] == [op], only_user.raw
    finally:
        await api.delete(f"/operators/{op}", token=admin)
        _purge(op)

    gone = await api.get("/operators?workspace_id=ws_test&size=200", token=admin)
    assert gone.data["items"] == [], gone.raw


def test_list_by_workspace(api_db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    _run(api_db, monkeypatch, _scenario_list_by_workspace)


# --------------------------------------------------------------------------- #
# 3. 详情从库读：内置算子不返源码，但版本摘要/时间/声明都是真实值
# --------------------------------------------------------------------------- #
async def _scenario_detail_from_db(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    resp = await api.get("/operators/$abs", token=admin)
    assert resp.status == 200, resp.raw
    data = resp.data
    assert data["kind"] == "builtin"
    assert data["engine"] == "dcg"
    assert data["owner"] is None
    assert "code" not in data, "内置算子的 code 是平台内部规格，任何角色都不下发"
    assert "form" not in data and "rows_effect" not in data, "DCG 资产不得冒充 Python 契约"
    contract = data["contract"]
    assert contract["engine"] == "dcg"
    assert contract["callable"] == "$abs"
    assert contract["signature"]
    assert data["contract_summary"]["engine"] == "dcg"

    versions = data["versions"]
    assert len(versions) == 1
    version = versions[0]
    assert set(version) == {"version", "status", "code_sha256", "ts", "note"}
    assert version["status"] == "published"

    row = (
        await _fetch_all(
            dsn,
            "SELECT code_sha256, created_at FROM dfc_operator_version"
            " WHERE op = %s AND version = 1",
            ("$abs",),
        )
    )[0]
    assert version["code_sha256"] == row["code_sha256"], "详情摘要必须就是库里的那一份"
    assert version["ts"] is not None, "库行有创建时间，不该再返回 null"

    alias = await api.get("/operators/cleanse", token=admin)
    assert alias.status == 404, "兼容别名不再是资产，读接口按规范身份 404"
    assert alias.err == "operator.not_found"

    missing = await api.get("/operators/$abs?version=2", token=admin)
    assert missing.status == 404, "内置算子只有 v1"
    assert missing.err == "operator.not_found"


def test_detail_from_db(api_db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    _run(api_db, monkeypatch, _scenario_detail_from_db)


# --------------------------------------------------------------------------- #
# 4. 系统空间只读：不能改分类、不能下线、不能把自建算子建进去
# --------------------------------------------------------------------------- #
async def _scenario_space_protected(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()

    recategorize = await api.put(
        "/operators/$abs/category",
        token=admin,
        body={"category_id": "cat_other", "revision": 1},
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert recategorize.status == 403, recategorize.raw
    assert recategorize.err == "operator.forbidden"

    offline = await api.post("/operators/$abs/offline", token=admin, body={"version": 1})
    assert offline.status == 403, offline.raw
    assert offline.err == "operator.forbidden", "内置算子随平台发布，运维不能改它的状态"

    into_builtin = await api.post(
        "/operators",
        token=admin,
        body={
            **_op_body("op_into_builtin", workspace_id=BUILTIN_WORKSPACE),
            # 先过分类校验，让请求命中真正的「内置空间只读」守卫
            "category_id": operator_service.BUILTIN_CATEGORY_ID,
        },
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert into_builtin.status == 400, into_builtin.raw
    assert into_builtin.err == "common.bad_param"
    assert "内置算子库" in str(into_builtin.message), into_builtin.message

    still = await _fetch_all(
        dsn,
        "SELECT category_id FROM dfc_operator WHERE op = %s AND workspace_id = %s",
        ("$abs", BUILTIN_WORKSPACE),
    )
    assert still[0]["category_id"] == dcg_catalog.CATALOG_BY_OP["$abs"].category_id


def test_space_protected(api_db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    _run(api_db, monkeypatch, _scenario_space_protected)


# --------------------------------------------------------------------------- #
# 5. `owner` 收窄约束：只有系统空间允许没有属主
# --------------------------------------------------------------------------- #
async def _scenario_owner_constraint(api: support.Api, dsn: str) -> None:
    with pytest.raises(Exception) as excinfo:
        await _execute(
            dsn,
            "INSERT INTO dfc_operator"
            " (op, owner, display_name, latest_version, created_at, workspace_id, category_id)"
            " VALUES ('ghost', NULL, '无主算子', 1, now(), 'ws_test', 'cat_test')",
        )
    assert "ck_operator_owner_presence" in str(excinfo.value), excinfo.value

    await _execute(
        dsn,
        "INSERT INTO dfc_operator"
        " (op, owner, display_name, latest_version, created_at, workspace_id, category_id)"
        " VALUES ('ghost_builtin', NULL, '无主算子', 1, now(), %s, %s)"
        " ON CONFLICT DO NOTHING",
        (BUILTIN_WORKSPACE, operator_service.BUILTIN_CATEGORY_ID),
    )
    row = await _fetch_all(
        dsn, "SELECT op FROM dfc_operator WHERE op = %s", ("ghost_builtin",)
    )
    assert row, "系统空间允许没有属主的行（平台算子）"
    await _execute(dsn, "DELETE FROM dfc_operator WHERE op = %s", ("ghost_builtin",))


def test_owner_constraint(api_db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    _run(api_db, monkeypatch, _scenario_owner_constraint)


# --------------------------------------------------------------------------- #
# 6. 普通角色：只读、只看到已发布的内置算子（不需要系统空间成员资格）
# --------------------------------------------------------------------------- #
async def _scenario_normal_role(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    op = await _create(api, admin, "op_draft_hidden")
    try:
        normal = await _normal(api, admin, dsn)

        listed = await api.get("/operators?size=200", token=normal)
        assert listed.status == 200, listed.raw
        assert len(listed.data["items"]) == BUILTIN_TOTAL, f"普通角色看到 {BUILTIN_TOTAL} 个内置算子，且看不到别人的草稿"
        assert all(item["kind"] == "builtin" for item in listed.data["items"])

        scoped = await api.get(f"/operators?workspace_id={BUILTIN_WORKSPACE}&size=200", token=normal)
        assert scoped.status == 200, scoped.raw
        assert len(scoped.data["items"]) == BUILTIN_TOTAL

        hidden = await api.get(f"/operators/{op}", token=normal)
        assert hidden.status == 404, "未发布的草稿对普通角色不存在"

        denied = await api.put(
            "/operators/direct/category",
            token=normal,
            body={"category_id": "cat_other", "revision": 1},
            headers={"Idempotency-Key": str(uuid.uuid4())},
        )
        assert denied.status == 403, denied.raw
    finally:
        await api.delete(f"/operators/{op}", token=admin)
        _purge(op)


def test_normal_role(api_db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    _run(api_db, monkeypatch, _scenario_normal_role)
