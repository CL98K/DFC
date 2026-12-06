"""B4/#6 回归：flow 快照恢复的逐字段往返与缺料拒绝。

设计裁定（`docs/impl/文档与实现差异.md` §5.3 第 6 行）：按当前 snapshot **可编辑业务
语义完整恢复**；条件字段不凭空全必填；**缺证明回 409 `flow.restore_unavailable`**。

本文件只测 `dfc/services/publication/gate._flow_steps_from_snapshot` 这个纯函数：
它把冻结快照折回草稿的 step 列表。需要真库的事务/依赖校验在
`tests/integration/test_flow_snapshot_restore.py` 覆盖。

已知缺口（本文件锁定）：
* `sink.write_json` 缺 `mapping` / `ds_id` / `table` 时，旧实现照样拼出 step，把
  「快照缺料」推给后面的 `_prepare_body` 变成 400 `flow.invalid`——合同要求这类
  缺证明回 409 `flow.restore_unavailable`；
* `parallelism` / `shards` 只应还原成 `>= 2` 的整数（草稿语义只有 >1 才落库，
  `flow_service.step_payload:237-242`），0/负数/布尔不能塞进草稿。
"""

from __future__ import annotations

import pytest

from dfc.common.errors import ApiError
from dfc.services.publication import gate


def _extract_node(**over: object) -> dict:
    node = {
        "step_id": "s1",
        "name": "抽数",
        "kind": "extract",
        "model": None,
        "inputs": [
            {
                "input_id": "s1:src",
                "kind": "datasource",
                "datasource_id": "ds-1",
                "datasource_revision": 7,
                "credential_ref": "cred-1",
                "credential_version": "3",
                "source_version": {},
                "read_json": {
                    "ds_id": "ds-1",
                    "table": "orders",
                    "where": "id > 10",
                    "keyset": ["id"],
                    "columns": ["id", "name"],
                    "no_data": {"mode": "fail", "idle_s": 30},
                },
            }
        ],
        "sink": None,
        "parallelism": 4,
    }
    node.update(over)
    return node


def _load_node(**over: object) -> dict:
    node = {
        "step_id": "s3",
        "name": "写数",
        "kind": "load",
        "model": None,
        "inputs": [],
        "sink": {
            "datasource_id": "ds-2",
            "datasource_revision": 9,
            "credential_ref": "cred-2",
            "credential_version": "5",
            "write_json": {
                "ds_id": "ds-2",
                "table": "dw_orders",
                "mode": "upsert",
                "mapping": {"id": "id", "name": "name"},
                "match_keys": ["id"],
                "update_columns": ["name"],
            },
            "write_policy": "upsert",
            "mapping": {"id": "id", "name": "name"},
            "target": {"table": "dw_orders"},
        },
        "shards": 3,
    }
    node.update(over)
    return node


def _transform_node(**over: object) -> dict:
    node = {
        "step_id": "s2",
        "name": "清洗",
        "kind": "transform",
        "model": {"id": "op-clean", "version": "1.2.0", "content_hash": "abc"},
        "inputs": [
            {
                "input_id": "s2:s1:stream",
                "kind": "step",
                "from_step": "s1",
                "role": "stream",
                "schema": {"table": "orders"},
                "schema_sha256": "sha",
            }
        ],
        "sink": None,
    }
    node.update(over)
    return node


def _snapshot(nodes: list[dict], *, layout: list[dict] | None = None, edges: list[dict] | None = None) -> dict:
    return {
        "asset_kind": "flow",
        "nodes": nodes,
        "layout": {"steps": layout or []},
        "edges": edges
        if edges is not None
        else [
            {"edge_id": "e1", "from_step": "s1", "to_step": "s2", "role": "stream"},
            {"edge_id": "e2", "from_step": "s2", "to_step": "s3", "role": "stream"},
        ],
    }


def test_roundtrip_keeps_every_carried_field() -> None:
    """快照里有的字段必须原样回到草稿：读/写全键、model_ref、布局、边、并发/分片。"""
    snapshot = _snapshot(
        [_extract_node(), _transform_node(), _load_node()],
        layout=[{"step_id": "s1", "x": 10.5, "y": 20, "w": 180, "h": 60}],
    )
    steps, edges = gate._flow_steps_from_snapshot(snapshot)
    by_id = {step["id"]: step for step in steps}

    extract = by_id["s1"]
    assert extract["kind"] == "extract"
    assert extract["read"] == {
        "ds_id": "ds-1",
        "table": "orders",
        "where": "id > 10",
        "keyset": ["id"],
        "columns": ["id", "name"],
        "no_data": {"mode": "fail", "idle_s": 30},
    }
    assert extract["parallelism"] == 4
    assert extract["x"] == 10.5 and extract["y"] == 20.0

    transform = by_id["s2"]
    assert transform["model_ref"] == "op-clean@1.2.0"
    assert transform["read"] is None and transform["write"] is None

    load = by_id["s3"]
    assert load["write"] == {
        "ds_id": "ds-2",
        "table": "dw_orders",
        "mode": "upsert",
        "mapping": {"id": "id", "name": "name"},
        "match_keys": ["id"],
        "update_columns": ["name"],
    }
    assert load["shards"] == 3

    assert edges == [
        {"from": "s1", "to": "s2", "role": "stream"},
        {"from": "s2", "to": "s3", "role": "stream"},
    ]


def test_missing_extract_source_is_restore_unavailable() -> None:
    """快照节点没有外部源定义 → 409 `flow.restore_unavailable`（不是 400 invalid）。"""
    node = _extract_node(inputs=[])
    with pytest.raises(ApiError) as excinfo:
        gate._flow_steps_from_snapshot(_snapshot([node]))
    assert excinfo.value.err == "flow.restore_unavailable"
    assert excinfo.value.http_status == 409
    assert "s1" in str(excinfo.value)


def test_missing_load_target_is_restore_unavailable() -> None:
    """快照节点没有目标定义 → 409 `flow.restore_unavailable`。"""
    node = _load_node(sink=None)
    with pytest.raises(ApiError) as excinfo:
        gate._flow_steps_from_snapshot(_snapshot([node]))
    assert excinfo.value.err == "flow.restore_unavailable"
    assert excinfo.value.http_status == 409
    assert "s3" in str(excinfo.value)


def test_sink_without_mapping_is_restore_unavailable() -> None:
    """`write_json` 与 `sink.mapping` 都没有 mapping：缺证明，不能拼出半截草稿。"""
    sink = dict(_load_node()["sink"])
    sink["write_json"] = {"ds_id": "ds-2", "table": "dw_orders", "mode": "upsert"}
    sink["mapping"] = {}
    with pytest.raises(ApiError) as excinfo:
        gate._flow_steps_from_snapshot(_snapshot([_extract_node(), _load_node(sink=sink)]))
    assert excinfo.value.err == "flow.restore_unavailable"
    assert excinfo.value.http_status == 409
    assert "mapping" in str(excinfo.value)


def test_sink_without_datasource_id_is_restore_unavailable() -> None:
    """`write_json` 与 sink 都没有数据源 id：同样按缺料拒绝。"""
    sink = dict(_load_node()["sink"])
    sink["datasource_id"] = ""
    sink["write_json"] = {"table": "dw_orders", "mode": "upsert", "mapping": {"id": "id"}}
    with pytest.raises(ApiError) as excinfo:
        gate._flow_steps_from_snapshot(_snapshot([_load_node(sink=sink)]))
    assert excinfo.value.err == "flow.restore_unavailable"
    assert excinfo.value.http_status == 409


def test_sink_mapping_falls_back_to_sink_level_map() -> None:
    """`write_json` 没写 mapping 但快照 sink 上有时，用 sink 的（这是快照自带的证明）。"""
    sink = dict(_load_node()["sink"])
    sink["write_json"] = {"ds_id": "ds-2", "table": "dw_orders", "mode": "upsert"}
    sink["mapping"] = {"id": "id"}
    steps, _edges = gate._flow_steps_from_snapshot(_snapshot([_load_node(sink=sink)]))
    assert steps[0]["write"]["mapping"] == {"id": "id"}


def test_non_positive_ports_are_not_restored() -> None:
    """0/负数/布尔的 parallelism、shards 不能进草稿（草稿只认 >= 2 的整数）。"""
    nodes = [
        _extract_node(parallelism=0),
        _load_node(shards=-1),
    ]
    steps, _edges = gate._flow_steps_from_snapshot(_snapshot(nodes))
    by_id = {step["id"]: step for step in steps}
    assert "parallelism" not in by_id["s1"]
    assert "shards" not in by_id["s3"]
