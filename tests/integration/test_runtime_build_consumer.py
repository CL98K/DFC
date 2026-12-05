# -*- coding: utf-8 -*-
"""构建意图消费者集成测试：真库验证「pending 意图 → 冻结快照编译 → 落盘 → 版本 built」。

为什么要真库：这条路径的价值全在数据库状态推进上（`dfc_build_intent.state`、
`dfc_model_version.status`、`dfc_package` 三张表要么一起动要么都不动，§4.14 第 ⑤ 步），
以及「编译输入只能是发布时冻结的 `snapshot_json`，不能回读草稿」（契约 §6.1）。
换成替身只能证明替身自洽。

测试库：`DFC_TEST_DB=dfc_test_rt`（`tests/conftest.py::api_db` 每用例清场）。
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from psycopg.types.json import Jsonb

import support
from dfc.build import compiler
from dfc.common import timeutil
from dfc.runtime.worker import build_consumer
from dfc.store.pg import Database

MODEL_ID = "m_rt_consumer"
VERSION = "v1"
OWNER = "rt-builder:9001"

FIELDS = [
    {"name": "id", "type": "int", "nullable": False},
    {"name": "amount", "type": "decimal(12,2)"},
    {"name": "name", "type": "string(32)"},
]


def _snapshot(*, threshold: str = "10") -> dict:
    """发布接口（`dfc/services/model/publish.py`）写入 `snapshot_json` 的真实形状。

    键名照抄 `publish.request_publish`：节点是 `{id,type,title,sub,x,y,w,h,spec}`，
    边是 `{id,from,to,label}`，外面套 `{model:{id,...},draft_revision,nodes,edges,frozen_at}`。
    """
    nodes = [
        {"id": "s1", "type": "start", "title": "", "sub": "", "x": 0, "y": 0, "w": 100, "h": 40, "spec": {}},
        {
            "id": "v1",
            "type": "vtable",
            "title": "源表",
            "sub": "",
            "x": 0,
            "y": 100,
            "w": 160,
            "h": 90,
            "spec": {"fields": FIELDS},
        },
        {
            "id": "op1",
            "type": "operator",
            "title": "过滤",
            "sub": "",
            "x": 0,
            "y": 220,
            "w": 160,
            "h": 70,
            "spec": {"op": "filter", "expr": f"$.amount > {threshold}"},
        },
        {
            "id": "v2",
            "type": "vtable",
            "title": "中间表",
            "sub": "",
            "x": 0,
            "y": 320,
            "w": 160,
            "h": 90,
            "spec": {"fields": FIELDS},
        },
        {
            "id": "out1",
            "type": "output",
            "title": "出口",
            "sub": "",
            "x": 0,
            "y": 440,
            "w": 160,
            "h": 70,
            "spec": {"fields": ["id", "amount"]},
        },
    ]
    edges = [
        {"id": "e1", "from": "s1", "to": "v1", "label": ""},
        {"id": "e2", "from": "v1", "to": "op1", "label": ""},
        {"id": "e3", "from": "op1", "to": "v2", "label": ""},
        {"id": "e4", "from": "v2", "to": "out1", "label": ""},
    ]
    return {
        "model": {"id": MODEL_ID, "name": "消费者测试模型", "version": VERSION, "owner": "rt-test", "desc": ""},
        "draft_revision": 3,
        "nodes": nodes,
        "edges": edges,
        "frozen_at": timeutil.fmt(),
    }


async def _seed(db, *, snapshot: dict | None = None, version: str = VERSION, building: bool = True) -> str:
    """造「发布接口写过的那三行」：模型 + 版本(building) + 意图(pending)。

    外键 `dfc_build_intent.model_id → dfc_model(id)` 要求先有模型行。
    """
    now = timeutil.fmt()
    await db.execute(
        "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr,"
        " created_at, updated_at, workspace_id, category_id) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'ws_test', 'cat_test')"
        " ON CONFLICT (id) DO NOTHING",
        (MODEL_ID, "消费者测试模型", "v0", 3, "draft", "rt-test", None, now, now),
    )
    await db.execute(
        "INSERT INTO dfc_model_version (model_id, version, workspace_id, status, owner, note, build_id, created_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
        (MODEL_ID, version, support.TEST_WORKSPACE_ID, "building" if building else "draft", "rt-test", None, "bld_seed", now),
    )
    intent = "bld_seed_consumer"
    await db.execute(
        "INSERT INTO dfc_build_intent (id, model_id, draft_revision, target_version, owner_instance_id,"
        " frozen_candidates, snapshot_json, state, attempt, created_at, updated_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, 'pending', 0, %s, %s)",
        (
            intent,
            MODEL_ID,
            3,
            version,
            "api:1",
            Jsonb({"operators": []}),
            Jsonb(_snapshot() if snapshot is None else snapshot),
            now,
            now,
        ),
    )
    return intent


def _run(dsn: str, body, *, seed: bool = True, **seed_kwargs):
    """开一个执行面专用连接池跑协程（Windows 必须 SelectorEventLoop，由 `support.run` 兜住）。"""

    async def wrapper():
        db = Database(dsn, name="rt-build-consumer", min_size=1, max_size=2)
        await db.open()
        try:
            if seed:
                await _seed(db, **seed_kwargs)
            return await body(db)
        finally:
            await db.close()

    return support.run(wrapper)


async def _version(db, version: str = VERSION) -> dict:
    return await db.fetch_one(
        "SELECT status, package_ref, fp_source, fp_package, fp_env, build_id, fail_reason"
        "  FROM dfc_model_version WHERE model_id = %s AND version = %s",
        (MODEL_ID, version),
    )


# ---- 正常路径 ------------------------------------------------------------
def test_consume_once_builds_and_publishes(api_db, tmp_path):
    """消费 pending 意图：版本 building → built（构建成功不等于上线），包落盘 + 落库，意图 succeeded。"""

    async def body(db):
        results = await build_consumer.consume_once(
            db, owner_instance_id=OWNER, root=tmp_path, when=timeutil.fmt()
        )
        assert len(results) == 1
        result = results[0]
        assert result.status == "built", result.detail
        assert result.target_version == VERSION
        assert result.package_id and result.package_id.startswith("pkg_")
        assert result.package_ref

        # 版本推进：不能停在 building（否则 `_BLOCKING_VERSION_STATES` 会挡住后续发布），
        # 但构建成功只到 built——`published` 与线上指针由 promote 一起切（契约 §8.3 `:847`）
        row = await _version(db)
        assert row["status"] == "built"
        assert row["fail_reason"] is None
        assert row["package_ref"] == result.package_ref
        assert len(row["fp_source"]) == 64 and len(row["fp_package"]) == 64 and len(row["fp_env"]) == 64
        assert row["build_id"] == result.package_id

        # 模型头只更新「最近构建版本」，上线状态与线上指针一律不动（没有 promote）
        head = await db.fetch_one(
            "SELECT version, status, current_version, promoted_at, publication_operation_id"
            "  FROM dfc_model WHERE id = %s",
            (MODEL_ID,),
        )
        assert head["version"] == VERSION
        assert head["status"] == "draft"
        assert head["current_version"] is None
        assert head["promoted_at"] is None
        assert head["publication_operation_id"] is None

        # 包落盘：`package_ref` 是相对包根目录的 `模型/版本`（0006 迁移的列注释）
        assert result.package_ref == f"{MODEL_ID}/{VERSION}"
        manifest_path = Path(tmp_path) / result.package_ref / "manifest.json"
        assert manifest_path.is_file()
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        assert manifest["format"] == "dfc.dcg.frozen.v1"
        assert set(manifest["fingerprints"]) == {"fp_source", "fp_package", "fp_env"}
        assert sorted(manifest["steps"]) == ["op1", "out1"]
        assert manifest["steps"]["op1"]["operators"][0]["op"] == "filter"

        # 落库：`dfc_package` 一行 ready，manifest_json 与落盘内容一致
        package = await db.fetch_one(
            "SELECT status, package_ref, manifest_json, fp_source FROM dfc_package"
            " WHERE model_id = %s AND version = %s",
            (MODEL_ID, VERSION),
        )
        assert package["status"] == "built"
        assert package["fp_source"] == row["fp_source"]
        # `dfc_package.manifest_json` 是 TEXT（迁移 0013 如此），存的是 json.dumps 结果
        stored = json.loads(package["manifest_json"])
        assert stored["steps"]["out1"]["operators"][0]["op"] == "select"
        assert stored["fingerprints"]["fp_source"] == row["fp_source"]

        # 意图终态：succeeded，result_json 只留记账键（不塞整包）
        intent = await db.fetch_one(
            "SELECT state, attempt, result_json, lease_until FROM dfc_build_intent WHERE id = %s",
            (result.intent_id,),
        )
        assert intent["state"] == "succeeded"
        assert intent["attempt"] == 1
        assert intent["lease_until"] is None
        assert intent["result_json"]["ok"] is True
        assert intent["result_json"]["package_id"] == result.package_id
        assert "package" not in intent["result_json"]

    _run(api_db, body)


def test_second_tick_is_idempotent(api_db, tmp_path):
    """再扫一轮不该重复构建：意图已 succeeded，版本已 built。"""

    async def body(db):
        first = await build_consumer.consume_once(db, owner_instance_id=OWNER, root=tmp_path)
        assert [r.status for r in first] == ["built"]
        second = await build_consumer.consume_once(db, owner_instance_id=OWNER, root=tmp_path)
        assert second == [], "终态意图不能再被扫出来（否则会重复打包/重复写库）"
        assert int(await db.fetch_value("SELECT count(*) FROM dfc_package")) == 1

    _run(api_db, body)


# ---- 冻结快照优先于草稿（契约 §6.1，Lead 明确要求）------------------------
def test_live_draft_change_does_not_leak_into_build(api_db, tmp_path):
    """发布后、构建前改草稿：产物必须仍来自冻结快照，多出来的节点不能出现。

    构造法：意图里冻结的是 `$.amount > 10`；随后往 `dfc_model_node`/`dfc_model_edge`
    塞一个真实存在的草稿画布（改阈值 + 多一个 filter 节点）。若实现回读草稿
    （`compiler.compile_model`），产物会包含 `op2` 且 fp_source 变化——两种结果都可判。
    """

    async def body(db):
        now = timeutil.fmt()
        # 草稿被改成「两个 filter 节点、阈值 99」
        for node_id, node_type, spec in (
            ("v1", "vtable", {"fields": FIELDS}),
            ("op1", "operator", {"op": "filter", "expr": "$.amount > 99"}),
            ("op2", "operator", {"op": "filter", "expr": "$.id > 1"}),
            ("v2", "vtable", {"fields": FIELDS}),
            ("out1", "output", {"fields": ["id", "amount"]}),
        ):
            await db.execute(
                "INSERT INTO dfc_model_node (model_id, node_id, node_type, title, sub, x, y, w, h, spec_json)"
                " VALUES (%s, %s, %s, '', '', 0, 0, 100, 40, %s)",
                (MODEL_ID, node_id, node_type, json.dumps(spec, ensure_ascii=False)),
            )
        for edge_id, src, dst in (("e2", "v1", "op1"), ("e5", "op1", "op2"), ("e3", "op2", "v2"), ("e4", "v2", "out1")):
            await db.execute(
                "INSERT INTO dfc_model_edge (model_id, edge_id, from_node, to_node, label)"
                " VALUES (%s, %s, %s, %s, '')",
                (MODEL_ID, edge_id, src, dst),
            )

        results = await build_consumer.consume_once(db, owner_instance_id=OWNER, root=tmp_path)
        assert [r.status for r in results] == ["built"], results[0].detail

        manifest = json.loads(
            (Path(tmp_path) / results[0].package_ref / "manifest.json").read_text(encoding="utf-8")
        )
        assert sorted(manifest["steps"]) == ["op1", "out1"], "草稿里的 op2 不该出现在产物里"
        assert manifest["steps"]["op1"]["operators"][0]["expr"] == "$.amount > 10", "必须用冻结的阈值"

        # 指纹也必须等于「拿冻结快照重算」的结果，而不是草稿的结果
        frozen = compiler.compile_snapshot(
            compiler.parse_snapshot(_snapshot(), model_id=MODEL_ID), target_version=VERSION
        )
        assert manifest["fingerprints"]["fp_source"] == frozen.fingerprints["fp_source"]

    _run(api_db, body)


# ---- 失败路径 ------------------------------------------------------------
def test_missing_snapshot_fails_version(api_db, tmp_path):
    """`snapshot_json` 为空：不能退回读草稿，版本必须 failed 且写明原因。"""

    async def body(db):
        results = await build_consumer.consume_once(db, owner_instance_id=OWNER, root=tmp_path)
        assert len(results) == 1
        assert results[0].status == "failed"
        assert results[0].reason == "snapshot_missing"

        row = await _version(db)
        assert row["status"] == "failed", "卡在 building 会永久挡住这个模型的后续发布"
        assert "冻结快照" in (row["fail_reason"] or "")
        assert int(await db.fetch_value("SELECT count(*) FROM dfc_package")) == 0

        intent = await db.fetch_one(
            "SELECT state, result_json FROM dfc_build_intent WHERE id = %s", (results[0].intent_id,)
        )
        assert intent["state"] == "failed"
        assert intent["result_json"]["ok"] is False

    _run(api_db, body, snapshot={})


def test_uncompilable_snapshot_fails_version(api_db, tmp_path):
    """画布有环：编译期拒绝，版本 failed 且原因可读（不是裸 traceback）。"""

    async def body(db):
        results = await build_consumer.consume_once(db, owner_instance_id=OWNER, root=tmp_path)
        assert [r.status for r in results] == ["failed"]
        assert results[0].reason == "cycle"

        row = await _version(db)
        assert row["status"] == "failed"
        assert "环" in (row["fail_reason"] or "") or "cycle" in (row["fail_reason"] or "")

    snapshot = _snapshot()
    snapshot["edges"][3] = {"id": "e4", "from": "v2", "to": "op1", "label": ""}  # v2 → op1 成环
    _run(api_db, body, snapshot=snapshot)


# ---- 候选筛选 ------------------------------------------------------------
def test_candidates_skip_leased_and_terminal(api_db):
    """只有 pending 与「租约过期的 running」才会被扫出来；别人正持有的不能抢。"""

    async def body(db):
        now = timeutil.fmt()
        # 换一条与种子意图不同的 model/version，避免撞唯一键
        await db.execute(
            "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr,"
            " created_at, updated_at, workspace_id, category_id) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'ws_test', 'cat_test')",
            ("m_rt_consumer2", "候选筛选", "v0", 1, "draft", "rt-test", None, now, now),
        )
        for intent, state, lease in (
            ("bld_pending", "pending", None),
            ("bld_leased", "running", timeutil.utcnow().replace(year=2999)),
            ("bld_stale", "running", timeutil.utcnow().replace(year=2000)),
            ("bld_done", "succeeded", None),
        ):
            await db.execute(
                "INSERT INTO dfc_build_intent (id, model_id, draft_revision, target_version, owner_instance_id,"
                " frozen_candidates, snapshot_json, state, attempt, lease_until, created_at, updated_at)"
                " VALUES (%s, %s, 1, %s, %s, %s, %s, %s, 1, %s, %s, %s)",
                (
                    intent,
                    "m_rt_consumer2",
                    intent,
                    "x:1",
                    Jsonb({}),
                    Jsonb(_snapshot()),
                    state,
                    lease,
                    now,
                    now,
                ),
            )
        picked = {row["id"] for row in await build_consumer.candidates(db, limit=10)}
        assert "bld_pending" in picked
        assert "bld_stale" in picked, "租约过期的 running 要能被接管（§6.3）"
        assert "bld_leased" not in picked, "别人正持有的意图不能抢"
        assert "bld_done" not in picked

    _run(api_db, body)
