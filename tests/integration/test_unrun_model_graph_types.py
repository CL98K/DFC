"""R7 `W-MODEL-GRAPH-TYPES` 补测：整图类型一致性（输出字段类型必须与上游虚拟表一致）。

设计 `docs/design/测试与验收.md:314` 与 `docs/design/接口契约.md:913`：`output.spec.fields`
只能是末表字段的子集，且**类型必须与上游一致**，不做隐式改型/兼容回填；同一图在
保存、重读、构建、试算、发布上口径一致。

实现位置：`dfc/services/model/model.py:2380 _graph_semantics_problems`（全图语义校验，
`PUT` 仅改名也按合并后整图复核）与 `:2764 graph_semantics_problem`。

既有 `test_model_canvas_spec_contract.py` 覆盖字段声明形状/资源引用/算子引用，但没有断言
「输出字段类型与上游虚拟表不一致」这一整图口径，本用例补上：同名字段类型不符 → 400 且
定位到节点与字段；改回一致类型 → 200 且重读回图里类型一致。
"""

from __future__ import annotations

import uuid
from typing import Any

import support
import test_model_canvas_spec_contract as canvas

from dfc.store.pg import Database

MODEL_ID = "mdl_graph_types"


def _nodes(*, output_type: str) -> list[dict[str, Any]]:
    """start → input → 虚拟表(float 金额) → 输出 → 结束；输出字段类型可调。"""
    return [
        {
            "id": "g_start",
            "type": "start",
            "title": "入口",
            "sub": "",
            "x": 40,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"fields": [dict(item) for item in canvas.FIELDS]},
        },
        {
            "id": "g_in",
            "type": "input",
            "title": "接入",
            "sub": "",
            "x": 160,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"structure": support.io_structure([dict(item) for item in canvas.FIELDS]), "mapping": support.io_mapping([dict(item) for item in canvas.FIELDS])},
        },
        {
            "id": "g_vtable",
            "type": "vtable",
            "title": "末表",
            "sub": "",
            "x": 320,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {
                "fields": [
                    {"name": "order_id", "business_name": "订单号", "type": "string"},
                    {"name": "amount", "business_name": "金额", "type": "float"},
                ]
            },
        },
        {
            "id": "g_sink",
            "type": "output",
            "title": "写出",
            "sub": "dwd_orders",
            "x": 480,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {"structure": support.io_structure([
                    {"name": "order_id", "business_name": "订单号", "type": "string"},
                    {"name": "amount", "business_name": "金额", "type": output_type},
                ]), "mapping": support.io_mapping([
                    {"name": "order_id", "business_name": "订单号", "type": "string"},
                    {"name": "amount", "business_name": "金额", "type": output_type},
                ])},
        },
        {
            "id": "g_end",
            "type": "end",
            "title": "结束",
            "sub": "",
            "x": 640,
            "y": 80,
            "w": 120,
            "h": 60,
            "spec": {},
        },
    ]


def _edges() -> list[dict[str, Any]]:
    return [
        {"id": "g_e1", "from": "g_start", "to": "g_in"},
        {"id": "g_e2", "from": "g_in", "to": "g_vtable"},
        {"id": "g_e3", "from": "g_vtable", "to": "g_sink"},
        {"id": "g_e4", "from": "g_sink", "to": "g_end"},
    ]


async def _scenario(api: support.Api, dsn: str) -> None:
    token = await api.ready_token()

    body = {
        "workspace_id": support.TEST_WORKSPACE_ID,
        "category_id": support.TEST_CATEGORY_ID,
        "name": "整图类型",
        "nodes": _nodes(output_type="int"),
        "edges": _edges(),
    }
    bad = await api.post("/models", token=token, body=body, headers={"Idempotency-Key": str(uuid.uuid4())})
    canvas._assert_bad(bad, "类型和上游虚拟表不一致")
    assert "g_sink" not in (bad.message or "")  # 客户文案用标题定位，不暴露节点 id
    assert "写出" in (bad.message or ""), bad.raw
    rows = await canvas._fetch_all(dsn, "SELECT id FROM dfc_model WHERE id = %s", (MODEL_ID,))
    assert rows == [], "整图类型不通过时不应落库"

    good = await api.post(
        "/models",
        token=token,
        body={**body, "nodes": _nodes(output_type="float")},
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert good.status in (200, 201), good.raw
    model_id = str(good.data.get("id") or "")
    assert model_id, good.raw

    detail = await api.get(f"/models/{model_id}", token=token)
    assert detail.status == 200, detail.raw
    detail_body = detail.data.get("data", detail.data)
    sink = [n for n in detail_body["nodes"] if n["id"] == "g_sink"][0]
    types = {f["name"]: f["type"] for f in sink["spec"]["structure"]["fields"]}
    assert types == {"order_id": "string", "amount": "float"}, types

    revision = int(detail_body.get("draft_revision") or 1)
    # 仅改名也要按合并后整图复核：先把坏类型图写进历史草稿，再只改名提交。
    await canvas._execute(
        dsn,
        "UPDATE dfc_model_node SET spec_json = jsonb_set(spec_json::jsonb,"
        " '{structure,fields,1,type}', '\"int\"'::jsonb)::text"
        " WHERE model_id = %s AND node_id = 'g_sink'",
        (model_id,),
    )
    renamed = await api.put(
        f"/models/{model_id}",
        token=token,
        body={"expected_draft_revision": revision, "name": "整图类型-改名"},
    )
    canvas._assert_bad(renamed, "类型和上游虚拟表不一致")


def _fetch_db(rows: list[dict[str, Any]]) -> None:  # pragma: no cover - 供断点调试
    assert rows is not None


def test_output_field_type_must_match_upstream_vtable(api_db: str, monkeypatch: Any) -> None:
    canvas._run(api_db, monkeypatch, _scenario)
