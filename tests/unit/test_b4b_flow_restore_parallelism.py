"""B17：流程快照恢复必须带回已冻结的 `parallelism` / `shards`。

`dfc/services/publication/gate.py::_flow_steps_from_snapshot` 把 §9.4 冻结快照投影回
草稿步骤时，原来只搬 `id/name/kind/model_ref/read/write/x/y/w/h`，于是
`dfc/services/release/release.py:137-156` 已经冻结的 `parallelism` / `shards`
在恢复后被默认成「没有声明」——草稿看着没变，实际抽取并发与写入分片被静默降成 1：

- `dfc/services/flow/flow.py:483-496` 的 `_prepare_body` 只认步骤顶层的
  `parallelism` / `shards`，并折进 `read_json["__parallelism__"]` /
  `write_json["__shards__"]`；
- 反过来 `dfc/services/flow/flow.py:220-244` 的 `step_payload` 把它们从
  `read_json` / `write_json` 里摘出来放回顶层，所以 release 快照里的节点是
  **顶层** `parallelism` / `shards`，`read` / `write` 里没有这两个键。

恢复时若不带回顶层字段，`_prepare_body` 收到的是 `None`，草稿的分片声明就丢了。
"""

from __future__ import annotations

import support

from dfc.services.flow import flow as flow_service
from dfc.services.publication import gate as gate_service


def _extract_node(*, parallelism: int | None = 4, topic_out: str | None = None) -> dict:
    node = {
        "step_id": "s_read",
        "name": "抽取",
        "kind": "extract",
        "inputs": [
            {
                "kind": "datasource",
                "datasource_id": "ds_src",
                "read_json": {"ds_id": "ds_src", "table": "orders"},
            }
        ],
    }
    if parallelism is not None:
        node["parallelism"] = parallelism
    if topic_out is not None:
        node["topic_out"] = topic_out
    return node


def _load_node(*, shards: int | None = 3) -> dict:
    node = {
        "step_id": "s_write",
        "name": "写入",
        "kind": "load",
        "sink": {
            "datasource_id": "ds_dst",
            "write_json": {"ds_id": "ds_dst", "table": "orders_clean"},
            "mapping": {"order_id": "order_id"},
            "write_policy": "upsert",
        },
    }
    if shards is not None:
        node["shards"] = shards
    return node


def test_snapshot_restore_keeps_frozen_parallelism_and_shards() -> None:
    snapshot = {"nodes": [_extract_node(), _load_node()], "edges": []}
    steps, edges = gate_service._flow_steps_from_snapshot(snapshot)

    assert edges == []
    by_id = {step["id"]: step for step in steps}
    assert by_id["s_read"]["parallelism"] == 4, "恢复丢失了冻结的 parallelism"
    assert by_id["s_write"]["shards"] == 3, "恢复丢失了冻结的 shards"


def test_restored_steps_keep_parallelism_through_prepare_body() -> None:
    snapshot = {
        "nodes": [_extract_node(parallelism=6), _load_node(shards=5)],
        # load 必须有上游 stream 输入（`_prepare_body` 会校验），所以带上一条边。
        "edges": [{"from": "s_read", "to": "s_write", "role": "stream"}],
    }
    steps, edges = gate_service._flow_steps_from_snapshot(snapshot)

    prepared = support.run(lambda: flow_service._prepare_body({"steps": steps, "edges": edges}))

    by_id = {step["id"]: step for step in prepared["steps"]}
    assert (by_id["s_read"]["read"] or {}).get(flow_service.PARALLELISM_KEY) == 6
    assert (by_id["s_write"]["write"] or {}).get(flow_service.SHARDS_KEY) == 5


def test_restore_without_parallelism_declaration_stays_undeclared() -> None:
    snapshot = {"nodes": [_extract_node(parallelism=None), _load_node(shards=None)], "edges": []}
    steps, _ = gate_service._flow_steps_from_snapshot(snapshot)

    by_id = {step["id"]: step for step in steps}
    assert "parallelism" not in by_id["s_read"]
    assert "shards" not in by_id["s_write"]


def test_restore_does_not_bake_run_scoped_topic_out_into_draft() -> None:
    """`topic_out` 是某一次 run 的冻结模板（`dfc.<run_id>.{execution_id}.<step>`）。

    恢复草稿时搬进草稿会把一次执行的 run_id 焊死在草稿里，下次发布就会复用旧模板；
    草稿侧的正确形态是「没有覆盖」，由发布重新生成。
    """
    snapshot = {
        "nodes": [_extract_node(topic_out="dfc.run_abc.{execution_id}.s_read")],
        "edges": [],
    }
    steps, _ = gate_service._flow_steps_from_snapshot(snapshot)

    assert steps[0].get("topic_out") in (None, ""), steps[0]
