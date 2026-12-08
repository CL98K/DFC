"""A5：算子库端到端（真实 PG + 真实 HTTP）。

覆盖契约 §8.3.1 路由表、§9.3.1 逐接口：

- `GET /operators` 内置 74 个（9 个引擎原语 + 65 个 DCG 函数）与用户算子同列表（`kind=builtin`、`owner=null`、`status=published`）；
- 维护类接口（上传/改/试算/发布/下线/删除）**仅 super**，其他角色 403 `operator.forbidden`
  （不是权限门的 `auth.forbidden`），内置算子不可改；
- 每次 PUT 产生**新版本行**（旧行不动），`base_version` 不是最新 → 409 `operator.version_conflict`；
- 试算三关（schema 自洽 / 样例试算 / 行数契约）：不通过一律 **422 `operator.test_failed`**，
  body 仍带 `checks`，`detail` 不泄露异常类/源码行/路径；
- 用户代码**不在 API 进程里 import/执行**（独立子进程 + 超时 + 输出上限）；
- 发布要求报告与当前版本一致（失配 409 `operator.test_stale`），下线幂等，
  被 release 引用的算子只能下线不能删除（409 `operator.in_use`）。

说明：`dfc/web/routes.py` 不在本域写域内，尚未挂载本域路由；这里在测试内把本域
`ROUTES` 插到 `/api/v1/.*` 兜底之前（幂等），保证真实 HTTP 打到真实 handler。
"""

from __future__ import annotations

import hashlib
import json
import shutil
import sys
import uuid
from typing import Any

import pytest
import support

from dfc import config
from dfc.common import timeutil
from dfc.services.operator import operator as operator_service
from dfc.services.operator import sandbox
from dfc.store.pg import Database
from dfc.web.handlers import operator as operator_handlers
from dfc.web.handlers.ext import operator_offline as offline_handlers
from dfc.web.handlers.ext import operator_publish as publish_handlers

# --------------------------------------------------------------------------- #
# 夹具辅助
# --------------------------------------------------------------------------- #
DOMAIN_ROUTES = (
    # ext 路由必须排在 operator 模块之前：生产里 ext 包先于 `dfc.web.handlers.operator`
    # 注册（`dfc/web/routes.py`），而 Tornado 首匹配 —— `/operators/([^/]+)` 会把
    # `categories` 当成算子标识吞掉。
    list(publish_handlers.ROUTES)
    + list(offline_handlers.ROUTES)
    + list(operator_handlers.ROUTES)
)

#: `GET /operators` 每项字段（内置与用户算子同形，契约 §9.3.1）。
#: `kind` 是内置/自建，`engine` 是 python/dcg 契约维度；`contract_summary` 按引擎给摘要，
#: DCG 不拿 Python 的 form/rows_effect 冒充契约。`category_id`/`category_name` 是业务分类。
#: 空间/目录键不是列表项字段：过滤走 query 参数，服务端内部处理。
ITEM_KEYS = {
    "op",
    "name",
    "kind",
    "engine",
    "category_id",
    "category_name",
    "status",
    "version",
    "rows_effect",
    "contract_summary",
    "owner",
    "ts",
}

#: 详情里 `versions[]` 每项字段
VERSION_ITEM_KEYS = {"version", "status", "rows_effect", "code_sha256", "ts", "note"}

#: 详情字段（super 额外多一个 `code`）；声明键按契约叫 `input_spec`/`output_spec`
DETAIL_KEYS = {
    "op",
    "name",
    "kind",
    "owner",
    "category_id",
    "category_name",
    "revision",
    "versions",
    "version",
    "engine",
    "form",
    "rows_effect",
    "doc",
    "params",
    "input_spec",
    "output_spec",
    "contract_summary",
}

#: 版本声明（POST 必填，试算必须与之一致；契约 §9.3.1）
OP_INPUT_SCHEMA = {"fields": [{"name": "amount", "type": "float"}]}
OP_OUTPUT_SCHEMA = {"fields": [{"name": "amount_yuan", "type": "float"}]}

#: 架构 C.1：9 个引擎原语是画布建模/执行能力，不是可调用函数，不进算子资产表。
#: 内置空间只有 65 个 DCG 函数身份（55 A + 7 B + 4 C，`$sort` 重叠一次）。
ENGINE_PRIMITIVES = {
    "direct",
    "const",
    "expr",
    "lookup",
    "filter",
    "expand",
    "aggregate",
    "router",
    "clean",
}

#: 三关名称（顺序固定）
CHECK_SCHEMA = "schema 自洽"
CHECK_SAMPLE = "样例试算"
CHECK_ROWS = "行数契约"

#: 一个能通过三关的 value 算子：金额乘系数
CODE_OK = """
def value(row, params):
    factor = float(params.get("factor") or 1)
    return float(row["amount"]) * factor
"""

#: 每行返回一个数组 → 第二关类型不符
CODE_BAD_TYPE = """
def value(row, params):
    return [1, 2]
"""

#: 模块级异常 → 只能报「代码加载失败」，不许回传异常类/消息
CODE_BOOM = """
raise RuntimeError("boom at C:\\\\secret\\\\operator.py")
"""

#: 死循环 → 5 秒硬超时
CODE_LOOP = """
def value(row, params):
    while True:
        pass
"""


def _mount_routes(monkeypatch) -> None:
    """把本域路由插到 `/api/v1/.*` 兜底之前（重复调用幂等）。"""
    import dfc.app as app_module

    merged = list(DOMAIN_ROUTES)
    for pattern, handler in app_module.ROUTES:
        if (pattern, handler) not in merged:
            merged.append((pattern, handler))
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


# 隔离不可用时的拒绝文案必须自己说清「为什么不能做」和「找谁处理」，且不能把平台内部
# 机制（沙箱、隔离手段、路径、堆栈）漏给客户。试算与发布两个场景共用这一组断言。
_REFUSAL_LEAKS = ("sandbox", "isolation_", "rlimit", "unshare", "setuid", "Traceback", ".py", "C:\\", "C:/")


def _assert_refused(response: support.Response) -> str:
    assert response.status == 503, response.raw
    assert response.err == "common.not_ready", response.raw
    detail = str(response.message or "")
    assert "已停用" in detail, "拒绝要说清该入口已停用：" + detail
    assert "管理员" in detail, "拒绝要说清找谁处理：" + detail
    for leak in _REFUSAL_LEAKS:
        assert leak not in response.raw, f"泄露了 {leak}：{response.raw}"
    return detail


def _reports_of(value: Any) -> dict[str, Any]:
    # 新版本的 test_report 默认是 '{"reports": {}}'，所以「没登记报告」要看 reports 是否为空。
    if isinstance(value, str):
        value = _json.loads(value) if value.strip() else {}
    return ((value or {}).get("reports") or {})


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-operator-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-operator-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


def _purge(op: str) -> None:
    """清掉落盘副本（测试自己造的数据，别留在 data/operators 里）。"""
    shutil.rmtree(operator_service.op_dir(op, 1).parent, ignore_errors=True)


#: 版本声明摘要的口径：`sha256(json.dumps({"input_schema": …, "output_schema": …},
#: sort_keys=True, ensure_ascii=False))`，与服务层 `_io_schema_hash` 一一对应。
#: 这里独立算一遍（不复用服务层函数），这样改了口径测试就会失败。
def _expected_io_sha(
    input_schema: dict[str, Any], output_schema: dict[str, Any]
) -> str:
    payload = {"input_schema": input_schema, "output_schema": output_schema}
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _as_obj(value: Any) -> Any:
    """jsonb 列读回可能是 dict，也可能是 JSON 文本（取决于驱动配置）。"""
    if isinstance(value, str):
        return json.loads(value) if value.strip() else None
    return value


async def _version_hashes(dsn: str, op: str) -> list[dict[str, Any]]:
    return await _fetch_all(
        dsn,
        "SELECT version, io_schema_sha256, input_schema, output_schema"
        "  FROM dfc_operator_version WHERE op = %s ORDER BY version",
        (op,),
    )


def _op_body(
    op_name: str,
    *,
    code: str = CODE_OK,
    form: str = "value",
    rows_effect: str = "one_to_one",
    name: str = "金额换算",
    doc: str = "把金额乘一个系数",
    params: dict[str, Any] | None = None,
    workspace_id: str | None = "ws_test",
    category_id: str = "cat_test",
    input_schema: dict[str, Any] | None = None,
    output_schema: dict[str, Any] | None = None,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "op_name": op_name,
        "name": name,
        "code": code,
        "form": form,
        "rows_effect": rows_effect,
        "doc": doc,
        "params": params if params is not None else {"factor": {"type": "float", "default": 1}},
        # 声明随版本落库（0032 迁移），列表/详情读回，试算必须与之一致。
        "input_spec": OP_INPUT_SCHEMA if input_schema is None else input_schema,
        "output_spec": OP_OUTPUT_SCHEMA if output_schema is None else output_schema,
    }
    if workspace_id is not None:  # None = 故意不带，测「缺 workspace_id → 400」
        body["workspace_id"] = workspace_id
        # 分类跟着空间走：创建必须显式指向同空间的一条业务分类（分类模型定稿）
        body["category_id"] = category_id
    return body


def _test_body(**overrides: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "version": "v1",
        "input_spec": OP_INPUT_SCHEMA,
        "output_spec": OP_OUTPUT_SCHEMA,
        "expected_scalar_spec": {"fields": [{"name": "amount_yuan", "type": "float"}]},
        "target_field": "amount_yuan",
        "sample_rows": [{"amount": 1.5}, {"amount": 2.0}],
        "params": {"factor": 2},
    }
    body.update(overrides)
    return body


async def _post_op(
    api: support.Api,
    token: str | None,
    op_name: str,
    *,
    key: str | None = None,
    no_key: bool = False,
    **kwargs: Any,
) -> support.Response:
    """`POST /operators`：契约 :892 要求带幂等键，`no_key=True` 表示故意不带（测拒绝）。"""
    headers = None if no_key else {"Idempotency-Key": key or _key()}
    return await api.post("/operators", token=token, body=_op_body(op_name, **kwargs), headers=headers)


async def _create(api: support.Api, token: str, op_name: str, **kwargs: Any) -> str:
    """建一个算子，返回 `u.<owner>.<op_name>`。"""
    resp = await _post_op(api, token, op_name, **kwargs)
    assert resp.status == 201, resp.raw
    op = resp.data["op"]
    assert op.endswith(f".{op_name}"), f"op 由服务端拼接：{op}"
    return op


async def _join_default_workspace(dsn: str, account: str) -> None:
    """把账号登记为默认空间的 active 成员。

    真实流程里「账号加入空间」由管理员在业务空间页操作；测试用 `create_user` 建的账号只
    落在 dfc_user，不会自动成为 ws_test 成员。算子的可见性按空间成员判定，所以这里补
    上归属事实——否则非全局角色连自己空间里的已发布算子都看不到。
    """
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_member"
        " (workspace_id, user_id, status, revision, added_by, added_at)"
        " SELECT 'ws_test', u.id, 'active', 1, 'system', now() FROM dfc_user u"
        "  WHERE u.account = %s ON CONFLICT DO NOTHING",
        (account,),
    )


async def _normal(api: support.Api, admin: str, dsn: str, account: str = "op_normal") -> str:
    await api.create_user(admin, account, role="normal", password="Normal#2026aa")
    await _join_default_workspace(dsn, account)
    return await api.login_token(account, "Normal#2026aa")


# --------------------------------------------------------------------------- #
# 1. 列表 + 内置算子 + 维护类接口的授权口径
# --------------------------------------------------------------------------- #
async def _scenario_list(api: support.Api, dsn: str) -> None:
    anon = await api.get("/operators")
    assert anon.status == 401, anon.raw
    assert anon.err == "auth.required"

    admin = await api.ready_token()
    # 契约 §9.3.1：列表回 `{items,total,page,size}` 信封；size 显式给 200（上限）拿整表。
    resp = await api.get("/operators?size=200", token=admin)
    assert resp.status == 200, resp.raw
    assert set(resp.data) == {"items", "total", "page", "size"}, sorted(resp.data)
    items = resp.data["items"]
    assert resp.data["total"] == 65 and resp.data["page"] == 1 and resp.data["size"] == 200
    ops = {item["op"] for item in items}
    assert isinstance(items, list) and len(items) == 65, f"内置 65 个 DCG 函数：{len(items)}"
    # 架构 C.1：9 个引擎原语是画布能力，不是可调用函数，不进算子资产表/计数。
    assert ENGINE_PRIMITIVES.isdisjoint(ops), f"引擎原语不应登记为算子：{sorted(ENGINE_PRIMITIVES & ops)}"
    assert sum(1 for op in ops if op.startswith("$")) == 65, "65 个 DCG 函数按 $name 身份登记"
    for item in items:
        assert set(item) == ITEM_KEYS, f"列表项字段：{sorted(item)}"
        assert item["kind"] == "builtin"
        assert item["engine"] == "dcg", item["op"]
        assert item["owner"] is None, "内置算子没有 owner"
        assert item["status"] == "published"
        assert item["version"] == "v1"
        # 65 个 DCG 函数按设计落在 9 个 dcg 业务分类
        assert item["category_id"].startswith("cls_dcg_"), item["op"]
        assert item["contract_summary"]["engine"] == "dcg", item["op"]
        assert "code" not in item, "列表不得带源码"

    # 分页在同一条有序集合上切；total 是分页前总数；size 超上限夹到 200；非法 page 400。
    # 缺省分页是契约 §9.3.1 的 page=1/size=20（不是通用列表的 10）。
    default_paged = await api.get("/operators", token=admin)
    assert default_paged.status == 200, default_paged.raw
    assert default_paged.data["page"] == 1 and default_paged.data["size"] == 20, default_paged.data
    assert len(default_paged.data["items"]) == 20, default_paged.raw
    assert default_paged.data["total"] == 65, default_paged.raw

    paged = await api.get("/operators?page=2&size=2", token=admin)
    assert paged.status == 200, paged.raw
    assert [i["op"] for i in paged.data["items"]] == [i["op"] for i in items[2:4]], paged.raw
    assert paged.data["total"] == 65 and paged.data["page"] == 2 and paged.data["size"] == 2
    clamped = await api.get("/operators?size=999", token=admin)
    assert clamped.status == 200 and clamped.data["size"] == 200, clamped.raw
    bad_page = await api.get("/operators?page=0", token=admin)
    assert bad_page.status == 400 and bad_page.err == "common.bad_param", bad_page.raw

    only_user = await api.get("/operators?kind=user", token=admin)
    assert only_user.status == 200 and only_user.data["items"] == [], only_user.raw
    assert only_user.data["total"] == 0

    searched = await api.get("/operators?q=filter", token=admin)
    assert searched.status == 200, searched.raw
    # 引擎原语 filter 已不是资产；内置目录里的同名身份是 DCG 的 `$filter`。
    assert "$filter" in [i["op"] for i in searched.data["items"]], searched.raw

    drafts = await api.get("/operators?status=draft", token=admin)
    assert drafts.status == 200 and drafts.data["items"] == [], drafts.raw

    # 内置算子取一个 DCG 身份：契约按 engine 分支，DCG 只给签名/出参/约束/参数槽，
    # 不把 Python 的 form/rows_effect 当 DCG 契约输出。
    builtin = await api.get("/operators/$abs", token=admin)
    assert builtin.status == 200, builtin.raw
    assert builtin.data["kind"] == "builtin"
    assert builtin.data["engine"] == "dcg"
    assert builtin.data["owner"] is None
    assert "code" not in builtin.data, "内置算子没有源码"
    assert "form" not in builtin.data and "rows_effect" not in builtin.data, sorted(builtin.data)
    contract = builtin.data["contract"]
    assert contract["engine"] == "dcg" and contract["callable"] == "$abs", contract
    assert contract["signature"] and contract["returns"], contract
    assert set(builtin.data["versions"][0]) == {"version", "status", "code_sha256", "ts", "note"}
    assert builtin.data["category_id"].startswith("cls_dcg_")

    # `cleanse` 是画布旧拼写；`clean` 已按 C.1 移出算子资产，别名不再回资产详情。
    alias = await api.get("/operators/cleanse", token=admin)
    assert alias.status == 404 and alias.err == "operator.not_found", alias.raw

    # 内置算子不可改、不可删（先撞 super 校验，仍报 forbidden）
    put_builtin = await api.put(
        "/operators/$abs",
        token=admin,
        body={"base_version": 1, "name": "改内置"},
        headers={"Idempotency-Key": _key()},
    )
    assert put_builtin.status == 403, put_builtin.raw
    assert put_builtin.err == "operator.forbidden"
    del_builtin = await api.delete("/operators/$abs", token=admin)
    assert del_builtin.status == 403 and del_builtin.err == "operator.forbidden", del_builtin.raw

    # 非 super：能看列表（normal / auditor 经 `DEFAULT_EXTRA_LEVELS` 补了 operator.read=read，
    # 见 `dfc/services/auth/perm.py` 与差异文档 D-204），但维护类动作一律到不了服务层。
    normal = await _normal(api, admin, dsn)
    normal_list = await api.get("/operators?size=200", token=normal)
    assert normal_list.status == 200, normal_list.raw
    assert len(normal_list.data["items"]) == 65, (
        f"普通账号能看到 65 个内置算子：{len(normal_list.data['items'])}")

    # 两条拒绝路径要分开看（`dfc_role_module` 的种子矩阵不同）：
    #   normal  有 operator 模块布尔 ⇒ 过得了模块门禁，卡在服务层 `require_super` → `operator.forbidden`；
    #   auditor 只有 audit 模块 ⇒ `dfc/web/handlers/base.py` 的模块门禁直接 403 `auth.forbidden`。
    for token_name, token, want_err in (
        ("normal", normal, "operator.forbidden"),
        ("auditor", await _auditor(api, admin, dsn), "auth.forbidden"),
    ):
        denied = await _post_op(api, token, f"nope_{token_name}")
        assert denied.status == 403, f"{token_name}: {denied.raw}"
        assert denied.err == want_err, f"{token_name}: {denied.raw}"

    # super 上传：op 由服务端拼成 u.<owner>.<op_name>
    create_key = _key()
    created = await _post_op(api, admin, "op_map", key=create_key)
    assert created.status == 201, created.raw
    assert set(created.data) == {"op", "version", "status", "rows_effect"}, sorted(created.data)
    op = created.data["op"]
    assert op == "u.admin.op_map", op
    assert created.data["version"] == "v1" and created.data["status"] == "draft"

    # 契约 :892：创建走幂等键——同键重放回首次响应，不重复建、也不撞 name_taken
    replay = await _post_op(api, admin, "op_map", key=create_key)
    assert replay.status == 201, replay.raw
    assert replay.data == created.data, "同键重放必须回首次响应"
    missing_key = await _post_op(api, admin, "op_no_key", no_key=True)
    assert missing_key.status == 400, missing_key.raw
    assert missing_key.err == "common.bad_param", missing_key.raw
    try:
        taken = await _post_op(api, admin, "op_map")
        assert taken.status == 409 and taken.err == "operator.name_taken", taken.raw

        bad_name = await _post_op(api, admin, "Bad-Name")
        assert bad_name.status == 400 and bad_name.err == "common.bad_param", bad_name.raw

        bad_effect = await _post_op(
            api, admin, "op_bad_effect", form="value", rows_effect="may_drop"
        )
        assert bad_effect.status == 400 and bad_effect.err == "common.bad_param", bad_effect.raw
        # 契约 §5：客户文案不出现字段名，只给可操作的提示（D-147）
        assert "rows_effect" not in bad_effect.message, bad_effect.message
        assert "请按提示填写" in bad_effect.message, bad_effect.message

        # 契约 §9.3.1：创建必须显式选目标 active 业务空间
        no_ws = await _post_op(api, admin, "op_no_ws", workspace_id=None)
        assert no_ws.status == 400 and no_ws.err == "common.bad_param", no_ws.raw
        assert "workspace_id" not in no_ws.message, no_ws.message
        assert "请按提示填写" in no_ws.message, no_ws.message

        ghost_ws = await _post_op(api, admin, "op_ghost_ws", workspace_id="ws_ghost")
        assert ghost_ws.status == 404 and ghost_ws.err == "workspace.not_found", ghost_ws.raw

        user_items = await api.get("/operators?kind=user", token=admin)
        assert user_items.status == 200 and len(user_items.data["items"]) == 1, user_items.raw
        item = user_items.data["items"][0]
        assert set(item) == ITEM_KEYS, sorted(item)
        assert item["kind"] == "user" and item["owner"] == "admin"
        assert item["status"] == "draft" and item["version"] == "v1"

        # 非 super 读不到未发布的用户算子：详情对普通账号 404，不泄露存在性
        # （普通账号有 operator.read，能过权限门，但服务层只给它已发布版本）。
        hidden = await api.get(f"/operators/{op}", token=normal)
        assert hidden.status == 404, hidden.raw
        assert hidden.err == "operator.not_found"

        # 空间隔离：别的空间的算子对非全局角色「不存在」（列表不返回、详情 404，不泄露存在性）。
        await _execute(
            dsn,
            "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at, direction, module_type)"
            " VALUES ('ws_other', '别的空间', 'active', 1, 'system', now(), 'operator', 'business')",
        )
        await _execute(
            dsn,
            # created_by 自 0090 起是 NOT NULL 无 DEFAULT，夹具必须给值
            #（空间隔离场景里「谁是创建者」与断言无关，用 system 即可）。
            "INSERT INTO dfc_asset_classification (id, workspace_id, name, created_by, created_at)"
            " SELECT 'cat_other', 'ws_other', '别的分类', 'system', now() WHERE EXISTS"
            "  (SELECT 1 FROM dfc_workspace WHERE id = 'ws_other')",
        )
        await _execute(
            dsn,
            "INSERT INTO dfc_operator (op, owner, display_name, latest_version, created_at, workspace_id,"
            " category_id)"
            " SELECT 'u.admin.op_other', u.id, '别人的算子', 1, now(), 'ws_other', 'cat_other'"
            "   FROM dfc_user u WHERE u.account = 'admin'",
        )
        # 详情要有版本行才读得到（拿到 head 但无可见版本同样 404）
        await _execute(
            dsn,
            "INSERT INTO dfc_operator_version"
            # 0090 起 input_schema/output_schema 无 DEFAULT，夹具必须显式给列
            #（显式 {"fields": []} 是合法空声明）。
            " (op, version, form, rows_effect, params_json, doc, code, code_sha256, status,"
            "  test_report, created_at, input_schema, output_schema, io_schema_sha256)"
            " VALUES ('u.admin.op_other', 1, 'value', 'one_to_one', '{}', '', '', '', 'draft',"
            "         '{\"reports\": {}}'::jsonb, now(),"
            "         '{\"fields\": []}'::jsonb, '{\"fields\": []}'::jsonb, NULL)",
        )
        other_list = await api.get("/operators?kind=user", token=normal)
        assert other_list.status == 200 and other_list.data["items"] == [], other_list.raw
        other_detail = await api.get("/operators/u.admin.op_other", token=normal)
        assert other_detail.status == 404 and other_detail.err == "operator.not_found", other_detail.raw
        global_detail = await api.get("/operators/u.admin.op_other", token=admin)
        assert global_detail.status == 200, global_detail.raw
    finally:
        _purge(op)


async def _auditor(api: support.Api, admin: str, dsn: str, account: str = "op_auditor") -> str:
    await api.create_user(admin, account, role="auditor", password="Auditor#2026aa")
    await _join_default_workspace(dsn, account)
    return await api.login_token(account, "Auditor#2026aa")


# --------------------------------------------------------------------------- #
# 2. 详情 / 改版本 / 乐观并发 / 幂等
# --------------------------------------------------------------------------- #
async def _scenario_versions(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    op = await _create(api, admin, "op_ver")
    try:
        detail = await api.get(f"/operators/{op}", token=admin)
        assert detail.status == 200, detail.raw
        data = detail.data
        assert set(data) == DETAIL_KEYS | {"code"}, f"super 详情字段：{sorted(data)}"
        assert data["kind"] == "user" and data["owner"] == "admin"
        assert data["form"] == "value" and data["rows_effect"] == "one_to_one"
        assert data["params"] == {"factor": {"type": "float", "default": 1}}
        assert data["code"].strip() == CODE_OK.strip(), "super 可读源码（诊断用）"
        assert len(data["versions"]) == 1
        assert set(data["versions"][0]) == VERSION_ITEM_KEYS, sorted(data["versions"][0])
        assert data["versions"][0]["status"] == "draft"
        assert data["versions"][0]["note"] is None
        # 声明随版本落库并读回（契约 §9.3.1：input_spec/output_spec 属于版本内容）
        # 响应键用契约的 `*_spec`；创建时没给分类 → 空串（未分类，不是「其他」）
        assert data["category_id"] == "cat_test", data["category_id"]
        assert data["input_spec"] == OP_INPUT_SCHEMA, data["input_spec"]
        assert data["output_spec"] == OP_OUTPUT_SCHEMA, data["output_spec"]

        # PUT 必须带幂等键
        no_key = await api.put(
            "/operators/" + op, token=admin, body={"base_version": 1, "doc": "x"}
        )
        assert no_key.status == 400, no_key.raw
        assert no_key.err == "common.bad_param"
        assert "Idempotency-Key" not in no_key.message, no_key.message
        assert "请刷新页面后重新提交" in no_key.message

        # base_version 必填
        missing_base = await api.put(
            "/operators/" + op,
            token=admin,
            body={"doc": "x"},
            headers={"Idempotency-Key": _key()},
        )
        assert missing_base.status == 400, missing_base.raw
        assert "base_version" not in missing_base.message, missing_base.message
        assert "请按提示填写" in missing_base.message

        # 基线不是最新 → 409
        stale = await api.put(
            "/operators/" + op,
            token=admin,
            body={"base_version": 9, "doc": "x"},
            headers={"Idempotency-Key": _key()},
        )
        assert stale.status == 409, stale.raw
        assert stale.err == "operator.version_conflict"

        key = _key()
        body = {
            "base_version": 1,
            "name": "金额换算 v2",
            "doc": "改成乘三",
            "code": """
def value(row, params):
    return float(row["amount"]) * 3
""",
            "note": "改系数",
            # 声明随新版本演进，旧版本行保持原样（请求用契约名 `input_spec`；
            # `input_schema` 作为历史别名同样接受，见 D-172）。
            # 契约 §9.3.1 把两份声明都标成必填 `!`：新版本必须同时显式给出，
            # 缺一份就 400（不许「沿用基线」——架构 :4314-4316 要求新写三者必填）。
            "input_spec": {"fields": [{"name": "amount", "type": "float"}, {"name": "currency", "type": "string(3)"}]},
            "output_spec": OP_OUTPUT_SCHEMA,
        }
        updated = await api.put(
            "/operators/" + op, token=admin, body=body, headers={"Idempotency-Key": key}
        )
        assert updated.status == 200, updated.raw
        assert updated.data["version"] == "v2" and updated.data["status"] == "draft"
        assert updated.data["op"] == op

        replay = await api.put(
            "/operators/" + op, token=admin, body=body, headers={"Idempotency-Key": key}
        )
        assert replay.status == 200, replay.raw
        assert replay.data == updated.data, "同键重放必须回首次响应"

        rows = await _fetch_all(
            dsn,
            "SELECT version, code_sha256, status FROM dfc_operator_version"
            " WHERE op = %s ORDER BY version",
            (op,),
        )
        assert [row["version"] for row in rows] == [1, 2], "每次 PUT 只新增一版本行（重放不多写）"
        assert rows[0]["code_sha256"] != rows[1]["code_sha256"], "新版本换 code_sha256"
        assert rows[0]["status"] == "draft" and rows[1]["status"] == "draft"

        head = await _fetch_all(dsn, "SELECT latest_version, display_name FROM dfc_operator WHERE op = %s", (op,))
        assert int(head[0]["latest_version"]) == 2, head
        assert head[0]["display_name"] == "金额换算 v2"

        after = await api.get(f"/operators/{op}?version=v1", token=admin)
        assert after.status == 200, after.raw
        assert after.data["version"] == "v1"
        assert after.data["code"].strip() == CODE_OK.strip(), "旧版本行不被改写"
        assert len(after.data["versions"]) == 2
        assert after.data["input_spec"] == OP_INPUT_SCHEMA, "旧版本的声明不被新版本覆盖"

        v2 = await api.get(f"/operators/{op}?version=v2", token=admin)
        assert v2.status == 200, v2.raw
        assert v2.data["input_spec"] == {
            "fields": [{"name": "amount", "type": "float"}, {"name": "currency", "type": "string(3)"}]
        }, v2.data["input_spec"]
        assert v2.data["output_spec"] == OP_OUTPUT_SCHEMA, "未声明的字段沿用基线版本"
    finally:
        _purge(op)


# --------------------------------------------------------------------------- #
# 3. 试算三关：通过 / schema 不自洽 / 类型不符 / 代码加载失败 / 超时
# --------------------------------------------------------------------------- #
async def _scenario_test(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    normal = await _normal(api, admin, dsn)
    ok_op = await _create(api, admin, "op_test_ok")
    type_op = await _create(api, admin, "op_test_type", code=CODE_BAD_TYPE)
    boom_op = await _create(api, admin, "op_test_boom", code=CODE_BOOM)
    loop_op = await _create(api, admin, "op_test_loop", code=CODE_LOOP)
    try:
        no_key = await api.post(f"/operators/{ok_op}/test", token=admin, body=_test_body())
        assert no_key.status == 400, no_key.raw
        assert "Idempotency-Key" not in no_key.message, no_key.message
        assert "请刷新页面后重新提交" in no_key.message

        # 非 super 不能试算：上传/改/试算/发布/下线/删除是锁定动作，服务端只认 SUPER，
        # 错误码是 403 `operator.forbidden`（模块级判定已放行 operator 模块）。
        denied = await api.post(
            f"/operators/{ok_op}/test",
            token=normal,
            body=_test_body(),
            headers={"Idempotency-Key": _key()},
        )
        assert denied.status == 403, denied.raw
        assert denied.err == "operator.forbidden", denied.raw
        builtin = await api.post(
            "/operators/direct/test",
            token=admin,
            body=_test_body(),
            headers={"Idempotency-Key": _key()},
        )
        assert builtin.status == 403 and builtin.err == "operator.forbidden", builtin.raw

        # 试算不得临时覆盖版本声明（契约 §9.3.1）
        mismatched = await api.post(
            f"/operators/{ok_op}/test",
            token=admin,
            body=_test_body(input_schema={"fields": [{"name": "amount", "type": "string"}]}),
            headers={"Idempotency-Key": _key()},
        )
        assert mismatched.status == 400, mismatched.raw
        assert mismatched.err == "common.bad_param", mismatched.raw
        assert "input_schema" not in mismatched.message, mismatched.message
        assert "请按提示填写" in mismatched.message

        # 契约 §9.3.1：平台隔离落实不了就**禁用试算入口**（fail-closed），不退回「只有
        # 进程隔离」的静默降级。四条与隔离无关的断言在上面（幂等键 / 非 super / 内置算子 /
        # 临时改声明），闸门在它们之后、恢复代码副本之前，所以这里只能验证**拒绝路径**：
        # 不同代码（正常 / 类型不符 / 加载即抛 / 死循环）都必须拿到同一句「已停用」，
        # 版本停在 draft、不登记报告、API 进程不 import 用户模块。
        if not sandbox.sandbox_available():
            refusals = []
            for op_name in (ok_op, type_op, boom_op, loop_op):
                refused = await api.post(
                    f"/operators/{op_name}/test",
                    token=admin,
                    body=_test_body(),
                    headers={"Idempotency-Key": _key()},
                )
                refusals.append(_assert_refused(refused))
            assert len(set(refusals)) == 1, "四种代码形态应给同一句拒绝理由"

            versions = await _fetch_all(
                dsn,
                "SELECT op, status, test_report FROM dfc_operator_version WHERE op = ANY(%s)",
                ([ok_op, type_op, boom_op, loop_op],),
            )
            assert {row["op"] for row in versions} == {ok_op, type_op, boom_op, loop_op}, versions
            assert all(row["status"] == "draft" for row in versions), [
                row["status"] for row in versions
            ]
            assert all(
                not _reports_of(row["test_report"]) for row in versions
            ), "被拒绝的试算不得登记报告"
            assert "dfc_user_operator" not in sys.modules, "拒绝路径也绝不在 API 进程 import 用户模块"
            # 审计 T13：以前这里 `return` 让「成功试算 / 类型不符 / 超时」三条主路径
            # 悄悄不执行，绿灯看不出没测到。改成显式 skip 并写明原因与已覆盖范围。
            pytest.skip(
                "sandbox 不可用（"
                + sandbox.unavailable_detail()
                + "）：已断言 fail-closed 拒绝路径，成功试算/类型不符/超时未执行"
            )

        key = _key()
        passed = await api.post(
            f"/operators/{ok_op}/test",
            token=admin,
            body=_test_body(),
            headers={"Idempotency-Key": key},
        )
        assert passed.status == 200, passed.raw
        assert set(passed.data) == {
            "ok",
            "test_id",
            "code_sha256",
            "schema_hash",
            "sample_hash",
            "checks",
            "rows_out",
            "ms",
        }, sorted(passed.data)
        assert passed.data["ok"] is True
        assert passed.data["test_id"].startswith("ot_")
        assert passed.data["rows_out"] == 2
        names = [item["name"] for item in passed.data["checks"]]
        assert names == [CHECK_SCHEMA, CHECK_SAMPLE, CHECK_ROWS], names
        assert all(item["ok"] for item in passed.data["checks"]), passed.data["checks"]

        replay = await api.post(
            f"/operators/{ok_op}/test",
            token=admin,
            body=_test_body(),
            headers={"Idempotency-Key": key},
        )
        assert replay.status == 200, replay.raw
        assert replay.data == passed.data, "同键重放必须回首次响应"

        version_rows = await _fetch_all(
            dsn,
            "SELECT status, test_report FROM dfc_operator_version WHERE op = %s AND version = 1",
            (ok_op,),
        )
        assert version_rows[0]["status"] == "tested", version_rows[0]["status"]
        report = version_rows[0]["test_report"]
        if isinstance(report, str):
            import json as _json

            report = _json.loads(report)
        assert list(report["reports"]) == [passed.data["test_id"]], "重放不得重复登记报告"

        # 第一关失败：value 形态缺 expected_scalar_spec / target_field
        schema_fail = await api.post(
            f"/operators/{ok_op}/test",
            token=admin,
            body=_test_body(expected_scalar_spec=None, target_field=None),
            headers={"Idempotency-Key": _key()},
        )
        assert schema_fail.status == 422, schema_fail.raw
        assert schema_fail.err == "operator.test_failed"
        # 契约 §9.3.1（`docs/design/接口契约.md:1006`）：被拒仍是 422，响应体按成功形状
        # 返回逐项 checks，`ok` 是前端唯一判据，必须在失败体里显式为 false。
        assert schema_fail.data["ok"] is False, schema_fail.raw
        checks = schema_fail.data["checks"]
        assert [item["ok"] for item in checks] == [False, False, False], checks
        assert checks[0]["name"] == CHECK_SCHEMA
        assert "expected_scalar_schema" in checks[0]["detail"], checks[0]["detail"]
        assert "未执行样例试算" in checks[1]["detail"], checks[1]["detail"]

        # 第二关失败：每行返回数组，与 expected 标量类型不符
        type_fail = await api.post(
            f"/operators/{type_op}/test",
            token=admin,
            body=_test_body(),
            headers={"Idempotency-Key": _key()},
        )
        assert type_fail.status == 422, type_fail.raw
        assert type_fail.err == "operator.test_failed"
        assert type_fail.data["ok"] is False, type_fail.raw
        assert [item["ok"] for item in type_fail.data["checks"]] == [True, False, False]
        assert type_fail.data["checks"][1]["name"] == CHECK_SAMPLE

        # 代码加载失败：detail 必须脱敏（无异常类/源码行/路径）
        boom = await api.post(
            f"/operators/{boom_op}/test",
            token=admin,
            body=_test_body(),
            headers={"Idempotency-Key": _key()},
        )
        assert boom.status == 422, boom.raw
        assert boom.err == "operator.test_failed"
        assert boom.data["ok"] is False, boom.raw
        boom_detail = boom.data["checks"][1]["detail"]
        assert boom.data["checks"][1]["ok"] is False
        for leak in ("RuntimeError", "boom", "secret", "Traceback", ".py", "C:\\", "C:/"):
            assert leak not in boom.raw, f"泄露了 {leak}：{boom.raw}"
        assert "代码加载失败" in boom_detail, boom_detail

        # 死循环：5 秒硬超时后在**独立子进程**里被杀掉
        loop = await api.post(
            f"/operators/{loop_op}/test",
            token=admin,
            body=_test_body(),
            headers={"Idempotency-Key": _key()},
        )
        assert loop.status == 422, loop.raw
        assert loop.err == "operator.test_failed"
        assert loop.data["ok"] is False, loop.raw
        assert "超时" in loop.data["checks"][1]["detail"], loop.data["checks"][1]["detail"]

        assert "dfc_user_operator" not in sys.modules, "API 进程绝不 import 用户模块"
    finally:
        for op in (ok_op, type_op, boom_op, loop_op):
            _purge(op)


# --------------------------------------------------------------------------- #
# 4. 发布 / 下线 / 删除（引用中只能下线）
# --------------------------------------------------------------------------- #
async def _scenario_publish(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    normal = await _normal(api, admin, dsn, "op_normal_pub")
    live = await _create(api, admin, "op_live")
    fresh = await _create(api, admin, "op_fresh")
    bare = await _create(api, admin, "op_bare")
    used = await _create(api, admin, "op_used")
    multi = await _create(api, admin, "op_multi")
    try:
        # 未试算不能发布
        # 未试算不能发布。隔离不可用时闸门排在状态检查之前，因此这里是「入口已停用」而不是
        # 「还不能发布」——拒绝更早、更硬，但同样明确。
        untested = await api.post(
            f"/operators/{bare}/publish",
            token=admin,
            body={"version": "v1", "test_id": "ot_deadbeef"},
            headers={"Idempotency-Key": _key()},
        )
        if sandbox.sandbox_available():
            assert untested.status == 409, untested.raw
            assert untested.err == "operator.not_publishable"
        else:
            _assert_refused(untested)

        # 草稿版本不能下线：契约 §9.3.1 只允许已发布版本下线（否则版本既不可选也无法再发布）
        off_draft = await api.post(
            f"/operators/{bare}/offline", token=admin, body={"version": "v1"}
        )
        assert off_draft.status == 409, off_draft.raw
        assert off_draft.err == "operator.not_offlineable", off_draft.raw

        if sandbox.sandbox_available():
            passed = await api.post(
                f"/operators/{live}/test",
                token=admin,
                body=_test_body(),
                headers={"Idempotency-Key": _key()},
            )
            assert passed.status == 200, passed.raw
            test_id = passed.data["test_id"]

            # 发布必须带幂等键
            no_key = await api.post(
                f"/operators/{live}/publish", token=admin, body={"version": "v1", "test_id": test_id}
            )
            assert no_key.status == 400, no_key.raw
            assert no_key.err == "common.bad_param"

            key = _key()
            published = await api.post(
                f"/operators/{live}/publish",
                token=admin,
                body={"version": "v1", "test_id": test_id},
                headers={"Idempotency-Key": key},
            )
            assert published.status == 200, published.raw
            assert set(published.data) == {"op", "version", "status", "code_sha256"}, sorted(published.data)
            assert published.data["status"] == "published" and published.data["version"] == "v1"

            replay = await api.post(
                f"/operators/{live}/publish",
                token=admin,
                body={"version": "v1", "test_id": test_id},
                headers={"Idempotency-Key": key},
            )
            assert replay.status == 200, replay.raw
            assert replay.data == published.data, "同键重放必须回首次响应"

            # 另一个 key、同一报告：已发布版本的重复发布仍是幂等 200
            again = await api.post(
                f"/operators/{live}/publish",
                token=admin,
                body={"version": "v1", "test_id": test_id},
                headers={"Idempotency-Key": _key()},
            )
            assert again.status == 200, again.raw
            assert again.data["status"] == "published"

            # 报告与当前版本不匹配 → 409 test_stale（找一个 tested 但没发布的算子）
            fresh_test = await api.post(
                f"/operators/{fresh}/test",
                token=admin,
                body=_test_body(),
                headers={"Idempotency-Key": _key()},
            )
            assert fresh_test.status == 200, fresh_test.raw

            # 试算通过但没发布的版本同样不能下线（下发了也不可选，还断掉再发布的路）
            off_tested = await api.post(
                f"/operators/{fresh}/offline", token=admin, body={"version": "v1"}
            )
            assert off_tested.status == 409, off_tested.raw
            assert off_tested.err == "operator.not_offlineable", off_tested.raw

            stale = await api.post(
                f"/operators/{fresh}/publish",
                token=admin,
                body={"version": "v1", "test_id": "ot_0000000000000000"},
                headers={"Idempotency-Key": _key()},
            )
            assert stale.status == 409, stale.raw
            assert stale.err == "operator.test_stale"

            # 试算之后版本声明被改（这里改输入声明）：旧实现只比代码/参数/form/rows_effect，
            # 会让「按旧 schema 通过的报告」发布掉新 schema；现在必须判 409 test_stale
            await _execute(
                dsn,
                "UPDATE dfc_operator_version"
                " SET input_schema = '{\"fields\": [{\"name\": \"other\", \"type\": \"int\"}]}'::jsonb"
                " WHERE op = %s AND version = 1",
                (fresh,),
            )
            tampered = await api.post(
                f"/operators/{fresh}/publish",
                token=admin,
                body={"version": "v1", "test_id": fresh_test.data["test_id"]},
                headers={"Idempotency-Key": _key()},
            )
            assert tampered.status == 409, tampered.raw
            assert tampered.err == "operator.test_stale"
            assert "重新试算" in tampered.message, tampered.message

            # 已发布的版本对普通账号可见（且不带源码）：普通账号有 operator.read=read
            # （`DEFAULT_EXTRA_LEVELS` 补的，见差异文档 D-204），服务层只给它已发布版本。
            visible = await api.get(f"/operators/{live}", token=normal)
            assert visible.status == 200, visible.raw
            assert visible.data["version"] == "v1"
            assert "code" not in visible.data, "非 super 不得拿到源码"

            # 下线：幂等 200
            off = await api.post(f"/operators/{live}/offline", token=admin, body={"version": "v1"})
            assert off.status == 200, off.raw
            assert off.data["status"] == "offline" and off.data["version"] == "v1"
            assert "下线" in off.data["message"], off.data["message"]
            off2 = await api.post(f"/operators/{live}/offline", token=admin, body={"version": "v1"})
            assert off2.status == 200, off2.raw
            assert off2.data["status"] == "offline"

            # 下线后对普通账号不可见（只剩非 published 版本 → 服务层按「不存在」处理）。
            hidden = await api.get(f"/operators/{live}", token=normal)
            assert hidden.status == 404, hidden.raw
            assert hidden.err == "operator.not_found", hidden.raw

            # 删除：未被引用 → 200
            gone = await api.delete(f"/operators/{live}", token=admin)
            assert gone.status == 200, gone.raw
            assert gone.data is None
            assert (await api.get(f"/operators/{live}", token=admin)).status == 404
        else:
            # 隔离不可用：试算入口已停用，两条链路都只能验证拒绝，版本一律停在 draft。
            for op_name in (live, fresh):
                refused = await api.post(
                    f"/operators/{op_name}/test",
                    token=admin,
                    body=_test_body(),
                    headers={"Idempotency-Key": _key()},
                )
                _assert_refused(refused)
            drafts = await _fetch_all(
                dsn,
                "SELECT op, status FROM dfc_operator_version WHERE op = ANY(%s) ORDER BY op",
                ([live, fresh],),
            )
            assert len(drafts) == 2 and all(row["status"] == "draft" for row in drafts), drafts
            # 草稿对普通账号不可见（服务层只给已发布版本 → 404）；
            # 未被引用的草稿允许直接删除。
            hidden_draft = await api.get(f"/operators/{live}", token=normal)
            assert hidden_draft.status == 404, hidden_draft.raw
            assert hidden_draft.err == "operator.not_found", hidden_draft.raw
            draft_gone = await api.delete(f"/operators/{live}", token=admin)
            assert draft_gone.status == 200, draft_gone.raw
            assert draft_gone.data is None
            assert (await api.get(f"/operators/{live}", token=admin)).status == 404
        missing = await api.delete("/operators/u.admin.op_ghost", token=admin)
        assert missing.status == 404 and missing.err == "operator.not_found", missing.raw

        # 被流程引用 → 409 in_use（只能下线）
        stamp = timeutil.utcnow()
        await _execute(
            dsn,
            "INSERT INTO dfc_flow (id, name, status, release, draft_revision, cron,"
            " retention_age_min, retention_bytes_gb, max_chain, owner, created_at, updated_at, workspace_id, category_id)"
            " VALUES (%s, %s, 'draft', NULL, 1, NULL, 30, 30, 5, 'admin', %s, %s, 'ws_test', 'cat_test')",
            ("flow_op", "算子引用流程", stamp, stamp),
        )
        await _execute(
            dsn,
            "INSERT INTO dfc_flow_step (flow_id, step_id, name, kind, model_ref, topic_out,"
            " read_json, write_json, descr, x, y, w, h)"
            " VALUES (%s, 's1', '转换', 'transform', NULL, NULL, NULL, %s, NULL, 10, 20, 120, 60)",
            ("flow_op", '{"mapping": {"to": "' + used + '@v1"}}'),
        )
        in_use = await api.delete(f"/operators/{used}", token=admin)
        assert in_use.status == 409, in_use.raw
        assert in_use.err == "operator.in_use"
        assert "下线" in in_use.message, in_use.message

        # 删单版本只删该版本的代码目录；其余版本的源码仍可读回
        # （PUT 出新版本必须同时显式重报两份声明——契约 §9.3.1 的 `!`，架构 :4314-4316）
        bumped = await api.put(
            "/operators/" + multi,
            token=admin,
            body={
                "base_version": 1,
                "code": CODE_OK,
                "note": "先出 v2",
                "input_spec": OP_INPUT_SCHEMA,
                "output_spec": OP_OUTPUT_SCHEMA,
            },
            headers={"Idempotency-Key": _key()},
        )
        assert bumped.status == 200, bumped.raw
        assert bumped.data["version"] == "v2", bumped.raw
        # 审计 B21：落盘副本不再在创建/改版事务里写，只在试算/执行入口按库行重写
        # （见 `create_operator` 注释）。v2 未试算过时目录本就不存在，所以这里
        # 只能断言「根目录没被整棵 rmtree、v1 目录已清」；若 v2 曾落盘则必须保留。
        v2_dir_had_code = operator_service.op_dir(multi, 2).joinpath("operator.py").is_file()
        if not v2_dir_had_code:
            # B21 之后创建/改版不再落盘，只有试算/执行入口写副本。这里手工补一份
            # 「v2 已落盘」的兄弟目录，才能验证「删 v1 不许把根目录整棵 rmtree」。
            v2_dir = operator_service.op_dir(multi, 2)
            v2_dir.mkdir(parents=True, exist_ok=True)
            (v2_dir / "operator.py").write_text("# 试算落盘副本\n", encoding="utf-8")
        dropped = await api.delete(f"/operators/{multi}?version=v1", token=admin)
        assert dropped.status == 200, dropped.raw
        assert operator_service.op_dir(multi, 1).parent.is_dir(), (
            "删 v1 不得抹掉整个算子目录（旧实现 rmtree 根目录，v2 代码会一起丢）"
        )
        if v2_dir_had_code:
            assert operator_service.op_dir(multi, 2).joinpath("operator.py").is_file(), (
                "v2 已落盘的代码目录必须保留"
            )
        assert not operator_service.op_dir(multi, 1).exists(), "被删版本的目录应清掉"
        surviving = await api.get(f"/operators/{multi}?version=v2", token=admin)
        assert surviving.status == 200, surviving.raw
        assert surviving.data["code"].strip() == CODE_OK.strip(), "剩余版本仍能读回源码"
    finally:
        for op in (live, fresh, bare, used, multi):
            _purge(op)


# --------------------------------------------------------------------------- #
# 6. 版本声明摘要：io_schema_sha256 与声明同事务落库 / 同声明同摘要 / 版本行不可覆盖
# --------------------------------------------------------------------------- #
async def _scenario_io_schema_sha256(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    op = await _create(api, admin, "op_iosha")
    try:
        rows = await _version_hashes(dsn, op)
        assert [row["version"] for row in rows] == [1], rows
        v1_sha = rows[0]["io_schema_sha256"]
        assert isinstance(v1_sha, str), f"新建算子必须落摘要，实际 {v1_sha!r}"
        assert len(v1_sha) == 64 and v1_sha == v1_sha.lower(), v1_sha
        assert set(v1_sha) <= set("0123456789abcdef"), v1_sha
        assert v1_sha == _expected_io_sha(OP_INPUT_SCHEMA, OP_OUTPUT_SCHEMA), (
            "摘要必须只覆盖版本自己的 input/output 声明（sort_keys + ensure_ascii=False + UTF-8）"
        )

        # 只改代码、声明不变 → 新版本行，摘要不变。
        # 声明必须显式重报（新版本三者必填，架构 :4314-4316）；重报同一份 ⇒ 摘要不变。
        same = await api.put(
            "/operators/" + op,
            token=admin,
            body={
                "base_version": 1,
                "code": CODE_OK + "\n# 只改代码，声明不动\n",
                "note": "只改代码",
                "input_spec": OP_INPUT_SCHEMA,
                "output_spec": OP_OUTPUT_SCHEMA,
            },
            headers={"Idempotency-Key": _key()},
        )
        assert same.status == 200, same.raw
        assert same.data["version"] == "v2", same.raw

        # 改声明 → 新版本行，摘要随声明变
        changed_input = {
            "fields": [
                {"name": "amount", "type": "float"},
                {"name": "currency", "type": "string(3)"},
            ]
        }
        moved = await api.put(
            "/operators/" + op,
            token=admin,
            body={
                "base_version": 2,
                "input_spec": changed_input,
                "output_spec": OP_OUTPUT_SCHEMA,
                "note": "多声明一个入参",
            },
            headers={"Idempotency-Key": _key()},
        )
        assert moved.status == 200, moved.raw
        assert moved.data["version"] == "v3", moved.raw

        rows = await _version_hashes(dsn, op)
        assert [row["version"] for row in rows] == [1, 2, 3], "每次 PUT 只新增一版本行"
        assert rows[1]["io_schema_sha256"] == v1_sha, "声明没变，摘要必须一样"
        assert rows[2]["io_schema_sha256"] == _expected_io_sha(
            changed_input, OP_OUTPUT_SCHEMA
        ), rows[2]["io_schema_sha256"]
        assert rows[2]["io_schema_sha256"] != v1_sha, "声明变了，摘要必须变"

        # 版本行不可覆盖：v1/v2 的声明与摘要不被后面的 PUT 动过
        assert rows[0]["io_schema_sha256"] == v1_sha
        assert _as_obj(rows[0]["input_schema"]) == OP_INPUT_SCHEMA
        assert _as_obj(rows[1]["input_schema"]) == OP_INPUT_SCHEMA, "v2 显式重报了同一份声明，且不覆盖旧行"
        assert _as_obj(rows[2]["input_schema"]) == changed_input
        assert _as_obj(rows[0]["output_schema"]) == OP_OUTPUT_SCHEMA
        assert _as_obj(rows[1]["output_schema"]) == OP_OUTPUT_SCHEMA

        # 摘要属于版本内容，头表只记 latest_version
        head = await _fetch_all(
            dsn, "SELECT latest_version FROM dfc_operator WHERE op = %s", (op,)
        )
        assert int(head[0]["latest_version"]) == 3, head

        # 详情响应不加这个键（契约 §9.3.1 的键集固定）
        detail = await api.get(f"/operators/{op}", token=admin)
        assert detail.status == 200, detail.raw
        assert "io_schema_sha256" not in detail.raw, "摘要不是对外字段"

        # 约束兜住旁路写入：只接受 64 位小写十六进制
        rejected = 0
        for bad in ("", "abc", "F" * 64, "f" * 63, "z" * 64):
            try:
                await _execute(
                    dsn,
                    "UPDATE dfc_operator_version SET io_schema_sha256 = %s"
                    " WHERE op = %s AND version = 1",
                    (bad, op),
                )
            except Exception:  # psycopg.errors.CheckViolation
                rejected += 1
        assert rejected == 5, f"CHECK 必须拒绝非 64 位小写十六进制的摘要（放过了 {5 - rejected} 个）"

        # 被拒的写入没有污染 v1
        rows = await _version_hashes(dsn, op)
        assert rows[0]["io_schema_sha256"] == v1_sha, rows[0]["io_schema_sha256"]
    finally:
        _purge(op)


# --------------------------------------------------------------------------- #
# 字段「含义」（desc）随声明透传：创建落库、详情读回、新版本演进
# --------------------------------------------------------------------------- #
async def _scenario_schema_desc(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    input_spec = {
        "fields": [
            {"name": "amount", "type": "float", "desc": " 金额（元） ", "nullable": True},
            {"name": "currency", "type": "string(3)", "desc": "x" * 250},
            # 含义不是字符串时忽略，不报错（纯展示字段，不参与校验）
            {"name": "memo", "type": "string(64)", "desc": 123},
            {"name": "blank", "type": "string(8)", "desc": "   "},
        ]
    }
    output_spec = {"fields": [{"name": "amount_yuan", "type": "float", "desc": "换算结果"}]}
    op = await _create(api, admin, "op_desc", input_schema=input_spec, output_schema=output_spec)
    try:
        detail = await api.get(f"/operators/{op}", token=admin)
        assert detail.status == 200, detail.raw
        # strip 后保存、200 字截断、非法类型/空串丢弃；出入参同一口径
        assert detail.data["input_spec"] == {
            "fields": [
                {"name": "amount", "type": "float", "nullable": True, "desc": "金额（元）"},
                {"name": "currency", "type": "string(3)", "desc": "x" * 200},
                {"name": "memo", "type": "string(64)"},
                {"name": "blank", "type": "string(8)"},
            ]
        }, detail.data["input_spec"]
        assert detail.data["output_spec"] == output_spec, detail.data["output_spec"]

        # 新版本换含义：v2 用新值，v1 保留旧值（desc 属于版本内容）
        v2_input = {
            "fields": [
                {"name": "amount", "type": "float", "desc": "金额（分）", "nullable": True},
                {"name": "currency", "type": "string(3)", "desc": "x" * 200},
                {"name": "memo", "type": "string(64)"},
                {"name": "blank", "type": "string(8)"},
            ]
        }
        updated = await api.put(
            f"/operators/{op}",
            token=admin,
            body={"base_version": 1, "input_spec": v2_input, "output_spec": output_spec},
            headers={"Idempotency-Key": _key()},
        )
        assert updated.status == 200, updated.raw
        v2 = await api.get(f"/operators/{op}?version=v2", token=admin)
        assert v2.status == 200, v2.raw
        assert v2.data["input_spec"] == v2_input, v2.data["input_spec"]
        v1 = await api.get(f"/operators/{op}?version=v1", token=admin)
        assert v1.status == 200, v1.raw
        assert v1.data["input_spec"]["fields"][0]["desc"] == "金额（元）", v1.data["input_spec"]
    finally:
        _purge(op)


# --------------------------------------------------------------------------- #
# 入口
# --------------------------------------------------------------------------- #
def test_operator_list_and_authorization(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_list)


def test_operator_detail_update_versions(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_versions)


def test_operator_test_three_gates(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_test)


def test_operator_publish_offline_delete(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_publish)


def test_operator_io_schema_sha256(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_io_schema_sha256)


def test_operator_schema_desc(api_db: str, monkeypatch) -> None:
    """入参/出参的「含义」（desc）必须随声明保存：strip、≤200 字、非法类型忽略、按版本隔离。"""
    _run(api_db, monkeypatch, _scenario_schema_desc)
