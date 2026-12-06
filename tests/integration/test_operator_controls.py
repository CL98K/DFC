"""算子入出参类型闭集与画布控件（契约 §9.3.1 :995，2026-12-03 裁决）。

- 声明类型只认 C.4 闭集：int/float/decimal(p,s)/string(n)/bool/date/datetime 与
  完整声明的 `list<…>` / `object<…>`；`any`、裸 `list`/`object`、资源专用名
  （`int64`/`float64`/`str`）一律 400 `common.bad_param`，文案点名出问题的字段。
- 入参可带 `control: input|select|iselect`：省略按 input 解释但**不回填**旧声明；
  出参不接受 control/options；select/iselect 必须有静态、去重、类型合法的 options。
- 控件与选项落在不可变版本里，进 `io_schema_sha256`——改控件就是新合同。
- 画布节点用 `spec.param_values` 存固定值：select/iselect 只能填固定值（提交
  param_bindings 即 400），input 允许绑定与固定值二选一，不能双写。

说明：`dfc/web/routes.py` 尚未挂本域路由，这里在测试内把本域 `ROUTES` 插到
`/api/v1/.*` 兜底之前（幂等），保证真实 HTTP 打到真实 handler。
"""

from __future__ import annotations

import hashlib
import json
import shutil
import uuid
from typing import Any

import support

from dfc.common import timeutil
from dfc.services.operator import operator as operator_service
from dfc.store.pg import Database
from dfc.web.handlers import model as model_handlers
from dfc.web.handlers import operator as operator_handlers
from dfc.web.handlers.ext import operator_offline as offline_handlers
from dfc.web.handlers.ext import operator_publish as publish_handlers

DOMAIN_ROUTES = (
    # ext 路由必须排在 operator 模块之前（同 test_operator_api.py 的理由）
    list(publish_handlers.ROUTES)
    + list(offline_handlers.ROUTES)
    + list(operator_handlers.ROUTES)
    + list(model_handlers.ROUTES)
)

#: 一个能过写的 value 算子（本文件不试算，只验声明与控件）
CODE_OK = """
def value(row, params):
    return float(row.get("amount") or 0)
"""

EMPTY_OUTPUT = {"fields": []}


# --------------------------------------------------------------------------- #
# 脚手架
# --------------------------------------------------------------------------- #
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


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-controls-read", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-controls-write", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


def _purge(op: str) -> None:
    """清掉落盘副本（测试自己造的数据，别留在 data/operators 里）。"""
    shutil.rmtree(operator_service.op_dir(op, 1).parent, ignore_errors=True)


def _expected_io_sha(input_schema: dict[str, Any], output_schema: dict[str, Any]) -> str:
    """版本声明摘要：`sha256(json.dumps({input_schema, output_schema}, sort_keys=True))`。

    独立算一遍（不复用服务层函数），改了口径这里就会失败。
    """
    payload = {"input_schema": input_schema, "output_schema": output_schema}
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _as_obj(value: Any) -> Any:
    if isinstance(value, str):
        return json.loads(value) if value.strip() else None
    return value


def _op_body(
    op_name: str,
    *,
    input_schema: dict[str, Any],
    output_schema: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "op_name": op_name,
        "name": "控件算子",
        "code": CODE_OK,
        "form": "value",
        "rows_effect": "one_to_one",
        "doc": "验声明与控件",
        "params": {},
        "workspace_id": "ws_test",
        "category_id": "cat_test",
        "input_spec": input_schema,
        "output_spec": EMPTY_OUTPUT if output_schema is None else output_schema,
    }


async def _post(api: support.Api, token: str, body: dict[str, Any]) -> support.Response:
    return await api.post(
        "/operators", token=token, body=body, headers={"Idempotency-Key": _key()}
    )


async def _create(
    api: support.Api, token: str, op_name: str, **kwargs: Any
) -> tuple[str, support.Response]:
    resp = await _post(api, token, _op_body(op_name, **kwargs))
    assert resp.status == 201, resp.raw
    return resp.data["op"], resp


async def _detail(api: support.Api, token: str, op: str) -> dict[str, Any]:
    resp = await api.get(f"/operators/{op}", token=token)
    assert resp.status == 200, resp.raw
    return resp.data


def _assert_bad(response: support.Response, *needles: str) -> str:
    assert response.status == 400, response.raw
    assert response.err == "common.bad_param", response.raw
    message = str(response.message or "")
    for needle in needles:
        assert needle in message, f"提示里应包含「{needle}」，实际是：{message}"
    # §5：客户可见文案不出现请求字段名与 HTTP 码
    for banned in ("input_schema", "output_schema", "nodes", "edges", "param_bindings", "400", "common."):
        assert banned not in message, f"提示里不该出现「{banned}」：{message}"
    return message


# --------------------------------------------------------------------------- #
# 1. 类型闭集（写路径：create / update / test 同一份 _parse_schema）
# --------------------------------------------------------------------------- #
async def _scenario_type_closed_set(api: support.Api, dsn: str) -> None:
    token = await api.ready_token()

    # 合法：decimal(p,s)、string(n)、list<…>、object<…>，类型文本被规范成小写紧凑形式
    op, _ = await _create(
        api,
        token,
        "spec_ok",
        input_schema={
            "fields": [
                {"name": "amount", "type": "DECIMAL(18,2)"},
                {"name": "currency", "type": "string(3)"},
                {"name": "tags", "type": "list<string(64)>"},
                {"name": "meta", "type": "object<a:int, b:float>"},
            ]
        },
        output_schema={"fields": [{"name": "total", "type": "decimal(18,2)"}]},
    )
    detail = await _detail(api, token, op)
    types = {field["name"]: field["type"] for field in detail["input_spec"]["fields"]}
    assert types == {
        "amount": "decimal(18,2)",
        "currency": "string(3)",
        "tags": "list<string(64)>",
        "meta": "object<a:int,b:float>",
    }, types
    # 省略 control 不回填：声明里不该冒出 `control: input`
    for field in detail["input_spec"]["fields"]:
        assert "control" not in field, field
        assert "options" not in field, field

    # 摘要按落库的规范文本算（控件/选项一并进摘要）
    rows = await _fetch_all(
        dsn,
        "SELECT input_schema, output_schema, io_schema_sha256 FROM dfc_operator_version"
        " WHERE op = %s AND version = 1",
        (op,),
    )
    assert len(rows) == 1, rows
    want = _expected_io_sha(_as_obj(rows[0]["input_schema"]), _as_obj(rows[0]["output_schema"]))
    assert rows[0]["io_schema_sha256"] == want, (rows[0]["io_schema_sha256"], want)

    # 空声明是合法的「声明为空」，不等于「没声明」；缺键才是 400
    empty_op, _ = await _create(api, token, "spec_empty", input_schema={"fields": []})
    empty = await _detail(api, token, empty_op)
    assert empty["input_spec"] == {"fields": []}, empty["input_spec"]
    assert empty["output_spec"] == {"fields": []}, empty["output_spec"]
    missing_key = _op_body("spec_missing", input_schema={"fields": []})
    del missing_key["input_spec"]
    _assert_bad(await _post(api, token, missing_key), "fields")
    _purge(empty_op)

    bad_types = [
        ("int64", "不在支持范围"),
        ("float64", "不在支持范围"),
        ("str", "不在支持范围"),
        ("any", "不在支持范围"),
        ("Decimal128", "不在支持范围"),
        ("list", "元素类型"),
        ("object", "成员类型"),
        ("decimal(0,2)", "正整数"),
        ("decimal(2,3)", "小数位不能大于精度"),
        ("string(0)", "正整数"),
        ("float(10)", "不接受括号参数"),
        ("list<int", "括号没有闭合"),
        ("object<a>", "名称:类型"),
    ]
    index = 0
    for text, hint in bad_types:
        index += 1
        body = _op_body(f"spec_bad_{index}", input_schema={"fields": [{"name": "amount", "type": text}]})
        _assert_bad(await _post(api, token, body), "amount", hint)
    _purge(op)

    # 出参不接受控件与选项
    for extra in ({"control": "select", "options": [{"label": "甲", "value": "a"}]}, {"control": "input"}):
        field = {"name": "total", "type": "string(16)"}
        field.update(extra)
        body = _op_body(
            "spec_out_control",
            input_schema={"fields": []},
            output_schema={"fields": [field]},
        )
        _assert_bad(await _post(api, token, body), "total", "不接受控件或选项")


# --------------------------------------------------------------------------- #
# 2. 画布控件 input/select/iselect 与静态选项
# --------------------------------------------------------------------------- #
async def _scenario_controls(api: support.Api, dsn: str) -> None:
    token = await api.ready_token()

    # select：静态选项冻结进版本，label 去空白、value 按字段 codec 规范化
    op, _ = await _create(
        api,
        token,
        "ctl_select",
        input_schema={
            "fields": [
                {
                    "name": "currency",
                    "type": "string(3)",
                    "control": "select",
                    "options": [
                        {"label": " 人民币 ", "value": "CNY"},
                        {"label": "美元", "value": "USD"},
                    ],
                },
                {
                    "name": "level",
                    "type": "int",
                    "control": "iselect",
                    "options": [{"label": "一", "value": 1}],
                },
            ]
        },
    )
    detail = await _detail(api, token, op)
    fields = {field["name"]: field for field in detail["input_spec"]["fields"]}
    assert fields["currency"]["control"] == "select", fields["currency"]
    assert fields["currency"]["options"] == [
        {"label": "人民币", "value": "CNY"},
        {"label": "美元", "value": "USD"},
    ], fields["currency"]
    assert fields["level"]["control"] == "iselect" and fields["level"]["options"] == [
        {"label": "一", "value": 1}
    ], fields["level"]

    # 控件进摘要：同样的字段，一个 select 一个 input，io_schema_sha256 不同
    plain_op, _ = await _create(
        api,
        token,
        "ctl_plain",
        input_schema={"fields": [{"name": "currency", "type": "string(3)"}]},
    )
    rows = await _fetch_all(
        dsn,
        "SELECT op, io_schema_sha256 FROM dfc_operator_version WHERE op = ANY(%s) AND version = 1",
        ([op, plain_op],),
    )
    hashes = {row["op"]: row["io_schema_sha256"] for row in rows}
    assert hashes[op] != hashes[plain_op], hashes
    assert all(hashes.values()), hashes

    # PUT 出新版本：改选项 = 新合同，旧版本原样不动
    put = await api.put(
        f"/operators/{op}",
        token=token,
        body={
            "base_version": 1,
            "input_spec": {
                "fields": [
                    {
                        "name": "currency",
                        "type": "string(3)",
                        "control": "select",
                        "options": [{"label": "人民币", "value": "CNY"}],
                    }
                ]
            },
            "output_spec": EMPTY_OUTPUT,
        },
        headers={"Idempotency-Key": _key()},
    )
    assert put.status == 200, put.raw
    versions = await _fetch_all(
        dsn,
        "SELECT version, input_schema, io_schema_sha256 FROM dfc_operator_version"
        " WHERE op = %s ORDER BY version",
        (op,),
    )
    assert [row["version"] for row in versions] == [1, 2], versions
    v1, v2 = (_as_obj(versions[0]["input_schema"]), _as_obj(versions[1]["input_schema"]))
    assert v1 == detail["input_spec"], "旧版本声明不因新版本改动而变"
    assert len(v2["fields"][0]["options"]) == 1, v2
    assert versions[0]["io_schema_sha256"] != versions[1]["io_schema_sha256"], versions

    # 各类不合法控件/选项
    cases: list[tuple[str, dict[str, Any], tuple[str, ...]]] = [
        (
            "没选项",
            {"name": "c", "type": "string(16)", "control": "select"},
            ("c", "选项必须是数组"),
        ),
        (
            "空选项",
            {"name": "c", "type": "string(16)", "control": "select", "options": []},
            ("c", "至少要有 1 个选项"),
        ),
        (
            "控件值不认识",
            {"name": "c", "type": "string(16)", "control": "dropdown"},
            ("c", "input / select / iselect"),
        ),
        (
            "input 带选项",
            {"name": "c", "type": "string(16)", "options": [{"label": "甲", "value": "a"}]},
            ("c", "不接受选项"),
        ),
        (
            "结构类型做下拉",
            {"name": "c", "type": "list<int>", "control": "select", "options": [{"label": "甲", "value": [1]}]},
            ("c", "结构类型只能用输入框"),
        ),
        (
            "label 太长",
            {"name": "c", "type": "string(16)", "control": "select", "options": [{"label": "长" * 129, "value": "a"}]},
            ("c", "选项名太长"),
        ),
        (
            "缺 label",
            {"name": "c", "type": "string(16)", "control": "select", "options": [{"value": "a"}]},
            ("c", "缺少 label"),
        ),
        (
            "缺 value",
            {"name": "c", "type": "string(16)", "control": "select", "options": [{"label": "甲"}]},
            ("c", "缺少 value"),
        ),
        (
            "取值类型不符",
            {"name": "c", "type": "int", "control": "select", "options": [{"label": "甲", "value": "abc"}]},
            ("c", "整数"),
        ),
        (
            "取值重复（1 与 1.0 同值）",
            {
                "name": "c",
                "type": "float",
                "control": "select",
                "options": [{"label": "甲", "value": 1}, {"label": "乙", "value": 1.0}],
            },
            ("c", "选项值重复"),
        ),
        (
            "选项过多",
            {
                "name": "c",
                "type": "int",
                "control": "select",
                "options": [{"label": f"项{i}", "value": i} for i in range(201)],
            },
            ("c", "选项太多"),
        ),
        (
            "单项超过 8KiB",
            {
                "name": "c",
                "type": "string(20000)",
                "control": "select",
                "options": [{"label": "大", "value": "x" * (9 * 1024)}],
            },
            ("c", "太大"),
        ),
    ]
    for index, (title, field, needles) in enumerate(cases):
        body = _op_body(f"ctl_bad_{index}", input_schema={"fields": [field]})
        try:
            _assert_bad(await _post(api, token, body), *needles)
        except AssertionError as exc:  # 便于定位是哪个用例
            raise AssertionError(f"用例「{title}」不通过：{exc}") from None
    _purge(op)
    _purge(plain_op)


# --------------------------------------------------------------------------- #
# 3. 画布 param_values：select/iselect 只能填固定值
# --------------------------------------------------------------------------- #
SELECT_INPUT = {
    "fields": [
        {
            "name": "currency",
            "type": "string(3)",
            "control": "select",
            "options": [{"label": "人民币", "value": "CNY"}, {"label": "美元", "value": "USD"}],
        },
        {"name": "note", "type": "string(16)"},
    ]
}
# 连边语义只要求 input 控件的入参能在上游输出里找到（select/iselect 只吃固定值，
# 见 model.py 连边段），所以上游不出现 currency 也能保存。
#: 画布节点的字段声明（契约 :915 起 business_name 必填）
FLOW_FIELDS = [
    {"name": "order_id", "business_name": "订单号", "type": "string(16)"},
    {"name": "amount", "business_name": "金额", "type": "float"},
    {"name": "note", "business_name": "备注", "type": "string(16)"},
]


async def _new_operator(dsn: str, op: str, *, input_schema: dict[str, Any]) -> None:
    """造一个已发布算子（保存不执行代码，所以不需要真实实现）。"""
    await _execute(
        dsn,
        "INSERT INTO dfc_operator (op, owner, display_name, latest_version, created_at, workspace_id,"
        " category_id) SELECT %s, u.id, %s, 1, now(), 'ws_test', 'cat_test'"
        " FROM dfc_user u WHERE u.account = 'admin'",
        (op, "控件算子"),
    )
    stale = operator_service.op_dir(op, 1) / "operator.py"
    if stale.exists():
        stale.unlink()
    await _execute(
        dsn,
        "INSERT INTO dfc_operator_version (op, version, form, rows_effect, params_json,"
        " doc, code, code_sha256, status, test_report, created_at, output_schema,"
        " input_schema, io_schema_sha256)"
        " VALUES (%s, 1, 'value', 'one_to_one', '{}'::jsonb, '', %s, '', 'published',"
        " '{\"reports\": {}}'::jsonb, now(), %s::jsonb, %s::jsonb, NULL)",
        (
            op,
            "def value(row, params):\n    return row\n",
            json.dumps({"fields": [dict(item) for item in FLOW_FIELDS]}, ensure_ascii=False),
            json.dumps(input_schema, ensure_ascii=False),
        ),
    )


async def _new_model(dsn: str, model_id: str) -> None:
    stamp = timeutil.fmt()
    await _execute(
        dsn,
        "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner,"
        " descr, created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, 'v1', 1, 'draft', 'admin', '控件模型', %s, %s, 'ws_test', 'cat_test')",
        (model_id, f"控件模型-{model_id}", stamp, stamp),
    )


def _nodes(op: str, *, spec: dict[str, Any]) -> list[dict[str, Any]]:
    """一张过保存门禁的最小图（契约 :912）：start/input/end 各 1、output ≥ 1。

    `start` 出边必须恰好 1 条（无资源节点），所以主链是
    start → input → operator → output → end；算子节点仍以 `n_start` 为上游，
    因此 `from_node: "n_start"` 的参数绑定路径不变。
    """
    return [
        {
            "id": "n_start",
            "type": "start",
            "title": "开始",
            "sub": "",
            "x": 20,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"fields": [dict(item) for item in FLOW_FIELDS]},
        },
        {
            "id": "n_input",
            "type": "input",
            "title": "输入订单",
            "sub": "kafka: orders",
            "x": 160,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"structure": support.io_structure([dict(item) for item in FLOW_FIELDS]), "mapping": support.io_mapping([dict(item) for item in FLOW_FIELDS])},
        },
        {
            "id": "n_mid",
            "type": "operator",
            "title": "控件算子",
            "sub": "param_values",
            "x": 240,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"operator_ref": {"op": op, "version": "v1"}, **spec},
        },
        {
            "id": "n_sink",
            "type": "output",
            "title": "写出",
            "sub": "dwd_orders",
            "x": 440,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"structure": support.io_structure([dict(item) for item in FLOW_FIELDS]), "mapping": support.io_mapping([dict(item) for item in FLOW_FIELDS])},
        },
        {
            "id": "n_end",
            "type": "end",
            "title": "结束",
            "sub": "",
            "x": 600,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {},
        },
    ]


EDGES = [
    {"id": "e1", "from": "n_start", "to": "n_input"},
    {"id": "e2", "from": "n_input", "to": "n_mid"},
    {"id": "e3", "from": "n_mid", "to": "n_sink"},
    {"id": "e4", "from": "n_sink", "to": "n_end"},
]


async def _revision(dsn: str, model_id: str) -> int:
    rows = await _fetch_all(dsn, "SELECT draft_revision FROM dfc_model WHERE id = %s", (model_id,))
    assert rows, model_id
    return int(rows[0]["draft_revision"])


async def _save(api: support.Api, token: str, dsn: str, model_id: str, spec: dict[str, Any]):
    revision = await _revision(dsn, model_id)
    return await api.put(
        f"/models/{model_id}",
        token=token,
        body={
            "expected_draft_revision": revision,
            "nodes": _nodes(spec.pop("__op__"), spec=spec),
            "edges": EDGES,
        },
    )


async def _scenario_param_values(api: support.Api, dsn: str) -> None:
    token = await api.ready_token()
    op = f"u.admin.ctl_model_{uuid.uuid4().hex[:8]}"
    await _new_operator(dsn, op, input_schema=SELECT_INPUT)
    model_id = f"mdl_ctl_{uuid.uuid4().hex[:8]}"
    await _new_model(dsn, model_id)

    # select 入参提交 param_bindings：后端必须拒（不能前端禁用而后端放行）
    resp = await _save(
        api,
        token,
        dsn,
        model_id,
        {
            "__op__": op,
            "param_bindings": {"currency": {"from_node": "n_start", "output_field": "order_id"}},
        },
    )
    _assert_bad(resp, "currency", "只能填固定值")

    # input 入参绑定上游：允许
    ok = await _save(
        api,
        token,
        dsn,
        model_id,
        {"__op__": op, "param_bindings": {"note": {"from_node": "n_start", "output_field": "order_id"}}},
    )
    assert ok.status == 200, ok.raw

    # select 入参填固定值且在候选里：允许
    ok = await _save(api, token, dsn, model_id, {"__op__": op, "param_values": {"currency": "CNY"}})
    assert ok.status == 200, ok.raw
    node = await _fetch_all(
        dsn,
        "SELECT spec_json FROM dfc_model_node WHERE model_id = %s AND node_id = 'n_mid'",
        (model_id,),
    )
    assert _as_obj(node[0]["spec_json"])["param_values"] == {"currency": "CNY"}, node[0]

    # 不在候选里的值：拒
    resp = await _save(api, token, dsn, model_id, {"__op__": op, "param_values": {"currency": "GBP"}})
    _assert_bad(resp, "currency", "只能用下拉里给出的选项")

    # 同一入参又绑定又固定：拒
    resp = await _save(
        api,
        token,
        dsn,
        model_id,
        {
            "__op__": op,
            "param_bindings": {"note": {"from_node": "n_start", "output_field": "order_id"}},
            "param_values": {"note": "x"},
        },
    )
    _assert_bad(resp, "note", "只能选一种")

    # 未知入参名：拒
    resp = await _save(api, token, dsn, model_id, {"__op__": op, "param_values": {"nope": "x"}})
    _assert_bad(resp, "nope", "不在算子的入参声明里")

    # 取值类型不符：拒
    resp = await _save(api, token, dsn, model_id, {"__op__": op, "param_values": {"note": 12}})
    _assert_bad(resp, "note", "要写成文本")

    # 引用版本声明里的类型不在闭集：保存也拒（闭集第二道闸）
    bad_op = f"u.admin.ctl_legacy_{uuid.uuid4().hex[:8]}"
    await _new_operator(dsn, bad_op, input_schema={"fields": [{"name": "legacy", "type": "int64"}]})
    resp = await _save(api, token, dsn, model_id, {"__op__": bad_op})
    _assert_bad(resp, bad_op.split(".")[-1], "类型不合规")

    _purge(op)
    _purge(bad_op)


# --------------------------------------------------------------------------- #
# 用例
# --------------------------------------------------------------------------- #
def test_operator_spec_type_closed_set(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_type_closed_set)


def test_operator_controls(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_controls)


def test_model_param_values(api_db: str, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_param_values)
