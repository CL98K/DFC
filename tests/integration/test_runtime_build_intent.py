# -*- coding: utf-8 -*-
"""构建意图（durable build intent）集成测试：真库验证抢唯一权、幂等与代际围栏。

为什么必须用真库：`INSERT ... ON CONFLICT DO NOTHING`、`SELECT ... FOR UPDATE` 与
`WHERE attempt = %s` 的语义就是全部正确性来源（§4.14 第 ⑤ 步、§6.3 旧代际上报拒收），
用替身写假的 SQL 只能证明自己写的假 SQL 自洽。外部构建（编译/打包）一律在事务外，
这里也照实让 `build_fn` 跑在 `run_build` 的事务之外。

测试库：`DFC_TEST_DB=dfc_test_rt`（`tests/conftest.py::api_db` 每用例清场）。
"""

from __future__ import annotations

import pytest
from psycopg.types.json import Jsonb

import support
from dfc.build import compiler
from dfc.common import timeutil
from dfc.build import intent as I
from dfc.store.pg import Database

MODEL_ID = "m_rt_intent"
VERSION = "v1"
OWNER_A = "rt-node-a:1001"
OWNER_B = "rt-node-b:2002"

FIELDS = [
    {"name": "id", "type": "int", "nullable": False},
    {"name": "amount", "type": "decimal(12,2)"},
    {"name": "name", "type": "string(32)"},
]


def _model(threshold: str = "10") -> dict:
    """最小可编译画布：start → v1 →(filter)→ v2 →(output 出口)。"""
    nodes = [
        {"node_id": "s1", "node_type": "start", "spec": {}},
        {"node_id": "v1", "node_type": "vtable", "spec": {"fields": FIELDS}},
        {
            "node_id": "op1",
            "node_type": "operator",
            "spec": {"op": "filter", "expr": f"$.amount > {threshold}"},
        },
        {"node_id": "v2", "node_type": "vtable", "spec": {"fields": FIELDS}},
        {"node_id": "out1", "node_type": "output", "spec": {"fields": ["id", "amount"]}},
    ]
    edges = [
        {"edge_id": "e1", "from_node": "s1", "to_node": "v1"},
        {"edge_id": "e2", "from_node": "v1", "to_node": "op1"},
        {"edge_id": "e3", "from_node": "op1", "to_node": "v2"},
        {"edge_id": "e4", "from_node": "v2", "to_node": "out1"},
    ]
    return {"model_id": MODEL_ID, "nodes": nodes, "edges": edges}


async def _seed_model(db) -> None:
    """意图表有 `model_id → dfc_model(id)` 外键，所以先造一个模型行（发布接口正常也是先有模型）。"""
    now = timeutil.fmt()
    await db.execute(
        "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr, "
        " created_at, updated_at, workspace_id, category_id) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'ws_test', 'cat_test') "
        "ON CONFLICT (id) DO NOTHING",
        (MODEL_ID, "运行时意图测试模型", "v0", 1, "draft", "rt-test", None, now, now),
    )


def _run(dsn: str, body):
    """开一个执行面专用的连接池跑协程（Windows 上必须走 SelectorEventLoop，由 support.run 兜住）。"""

    async def wrapper():
        db = Database(dsn, name="rt-build-intent", min_size=1, max_size=2)
        await db.open()
        try:
            await _seed_model(db)
            return await body(db)
        finally:
            await db.close()

    return support.run(wrapper)


async def _claim(db, *, owner=OWNER_A, snapshot=None, draft_revision=0, lease_seconds=I.DEFAULT_LEASE_SECONDS):
    return await I.claim(
        db,
        model_id=MODEL_ID,
        target_version=VERSION,
        snapshot=_model() if snapshot is None else snapshot,
        draft_revision=draft_revision,
        owner_instance_id=owner,
        lease_seconds=lease_seconds,
    )


async def _rows(db) -> int:
    return int(await db.fetch_value("SELECT count(*) FROM dfc_build_intent") or 0)


# ---- 抢意图 --------------------------------------------------------------
def test_claim_creates_running_intent(api_db):
    async def body(db):
        claim = await _claim(db, draft_revision=3)
        assert claim.claimed is True
        assert claim.reason == I.REASON_NEW
        intent = claim.intent
        assert intent.id == I.intent_id(MODEL_ID, VERSION)
        assert (intent.state, intent.attempt, intent.draft_revision) == (I.STATE_RUNNING, 1, 3)
        assert intent.owner_instance_id == OWNER_A
        assert intent.lease_until is not None, "抢到之后必须有租约，否则别人随时能接管"
        assert await _rows(db) == 1
        # 快照落库：接管者靠它接着干，而不是重新问发布接口要
        stored = await db.fetch_value(
            "SELECT snapshot_json FROM dfc_build_intent WHERE id = %s", (intent.id,)
        )
        assert stored["nodes"][0]["node_id"] == "s1"
        # 两条读路径都可用
        assert (await I.find(db, MODEL_ID, VERSION)).attempt == 1
        assert (await I.load(db, intent.id)).state == I.STATE_RUNNING

    _run(api_db, body)


def test_second_claim_while_running_is_refused(api_db):
    async def body(db):
        first = await _claim(db, owner=OWNER_A)
        assert first.claimed is True
        second = await _claim(db, owner=OWNER_B)
        assert second.claimed is False
        assert second.reason == I.REASON_RUNNING
        assert bool(second) is False, "Claim 的布尔值就是「我抢到了吗」"
        # 别人的构建还在跑，attempt 不许被顶掉（否则两边都以为自己在写同一版本）
        assert second.intent.attempt == 1
        assert second.intent.owner_instance_id == OWNER_A
        assert await _rows(db) == 1

    _run(api_db, body)


def test_heartbeat_extends_lease_and_stops_after_terminal(api_db):
    async def body(db):
        claim = await _claim(db)
        before = claim.intent.lease_until
        assert await I.heartbeat(db, claim.intent, lease_seconds=1800) is True
        after = await I.load(db, claim.intent.id)
        assert after.lease_until > before
        done = await I.finish(db, claim.intent, ok=True, result={"package_id": "pkg_x"})
        assert done.state == I.STATE_SUCCEEDED
        assert done.lease_until is None, "终态不该继续占着租约"
        # 终态后心跳必须失败：构建已经结束，续租等于允许覆盖已完成的结果
        assert await I.heartbeat(db, claim.intent) is False

    _run(api_db, body)


# ---- 幂等 ---------------------------------------------------------------
def test_finish_then_claim_is_idempotent(api_db):
    async def body(db):
        claim = await _claim(db)
        done = await I.finish(
            db,
            claim.intent,
            ok=True,
            result={"package_id": "pkg_x", "fingerprints": {"fp_source": "a" * 64}},
        )
        assert done.result_json["ok"] is True
        assert done.result_json["package_id"] == "pkg_x"
        assert done.result_json["format"] == I.INTENT_FORMAT
        # 同一个 (model, version) 再发布一次：不重做，直接拿上次结果
        again = await _claim(db, owner=OWNER_B)
        assert again.claimed is False
        assert again.reason == I.REASON_DONE
        assert again.intent.attempt == 1, "已成功的版本不许新起 attempt"
        assert again.intent.result_json["package_id"] == "pkg_x"
        assert await _rows(db) == 1

    _run(api_db, body)


def test_run_build_compiles_once_and_reuses_result(api_db):
    async def body(db):
        calls: list[int] = []

        def build_once(intent):
            calls.append(intent.attempt)
            model = _model()
            snapshot = compiler.parse_snapshot(model, model_id=MODEL_ID)
            return compiler.compile_snapshot(snapshot, target_version=VERSION)

        outcome = await I.run_build(
            db,
            model_id=MODEL_ID,
            target_version=VERSION,
            snapshot=_model(),
            owner_instance_id=OWNER_A,
            build_fn=build_once,
        )
        assert outcome.claimed is True and outcome.reason == I.REASON_NEW
        assert calls == [1], "抢到权才构建，且只构建一次"
        intent = outcome.intent
        assert intent.state == I.STATE_SUCCEEDED
        payload = intent.result_json
        assert set(payload) == {
            "format",
            "ok",
            "error",
            "package_id",
            "target_version",
            "fingerprints",
            "steps",
        }, "result_json 只留记账键，不许把整包塞进库"
        assert payload["package_id"].startswith("pkg_")
        assert set(payload["fingerprints"]) == {"fp_source", "fp_package", "fp_env"}
        assert payload["target_version"] == VERSION
        assert payload["steps"] == ["op1", "out1"]

        # 第二次发布同一版本：一个字节都不重新编译
        again = await I.run_build(
            db,
            model_id=MODEL_ID,
            target_version=VERSION,
            snapshot=_model(),
            owner_instance_id=OWNER_B,
            build_fn=build_once,
        )
        assert again.claimed is False
        assert again.reason == I.REASON_DONE
        assert calls == [1]
        assert await _rows(db) == 1

    _run(api_db, body)


def test_run_build_failure_writes_failed_state(api_db):
    async def body(db):
        def boom(intent):
            raise RuntimeError("编译器崩了")

        with pytest.raises(RuntimeError, match="编译器崩了"):
            await I.run_build(
                db,
                model_id=MODEL_ID,
                target_version=VERSION,
                snapshot=_model(),
                owner_instance_id=OWNER_A,
                build_fn=boom,
            )
        row = await I.find(db, MODEL_ID, VERSION)
        assert row.state == I.STATE_FAILED, "失败也要落终态，否则永远卡 running"
        assert row.result_json["ok"] is False
        assert "编译器崩了" in row.result_json["error"]
        assert row.lease_until is None
        # 失败过的版本再来发布：不自动重试（重试策略在调度侧，不在意图里）
        again = await _claim(db, owner=OWNER_B)
        assert again.claimed is False
        assert again.reason == I.REASON_FAILED_EXISTS

    _run(api_db, body)


# ---- 租约接管与代际围栏 --------------------------------------------------
def test_expired_lease_is_taken_over_and_old_attempt_is_fenced(api_db):
    async def body(db):
        old = await _claim(db, owner=OWNER_A)
        # 模拟「构建进程被 kill」：租约过期但行还在 running
        await db.execute(
            "UPDATE dfc_build_intent SET lease_until = now() - interval '1 hour' WHERE id = %s",
            (old.intent.id,),
        )
        new = await _claim(db, owner=OWNER_B)
        assert new.claimed is True
        assert new.reason == I.REASON_TAKEOVER
        assert new.intent.attempt == 2, "接管必须递增 attempt，否则两代无法区分"
        assert new.intent.owner_instance_id == OWNER_B

        # 旧代际的心跳失效
        assert await I.heartbeat(db, old.intent) is False
        # 旧代际的结果被拒收（§6.3），且不会污染新代际的行
        with pytest.raises(I.IntentError) as excinfo:
            await I.finish(db, old.intent, ok=True, result={"package_id": "pkg_old"})
        assert excinfo.value.kind == "intent_lost"
        row = await I.load(db, old.intent.id)
        assert (row.state, row.attempt) == (I.STATE_RUNNING, 2)
        assert row.result_json is None
        assert await _rows(db) == 1

    _run(api_db, body)


# ---- 发布侧的 pending 行 ------------------------------------------------
def test_pending_row_with_same_draft_resumes(api_db):
    """发布接口只写 pending 行（`dfc/services/model/publish.py`），运行时来抢时按草稿摘要判断。"""

    async def body(db):
        await db.execute(
            "INSERT INTO dfc_build_intent (id, model_id, draft_revision, target_version, "
            " owner_instance_id, frozen_candidates, snapshot_json, state, attempt, lease_until, "
            " result_json, created_at, updated_at) "
            "VALUES (%s, %s, %s, %s, NULL, %s, %s, %s, 0, NULL, NULL, now(), now())",
            (
                I.intent_id(MODEL_ID, VERSION),
                MODEL_ID,
                1,
                VERSION,
                Jsonb({}),
                Jsonb(_model()),
                I.STATE_PENDING,
            ),
        )
        resumed = await _claim(db, draft_revision=1)
        assert resumed.claimed is True
        assert resumed.reason == I.REASON_RESUME, "草稿没变，接着上次的意图干"
        assert resumed.intent.attempt == 1
        assert resumed.intent.state == I.STATE_RUNNING
        assert resumed.intent.owner_instance_id == OWNER_A

    _run(api_db, body)


def test_pending_row_with_changed_draft_is_rebuilt(api_db):
    async def body(db):
        await db.execute(
            "INSERT INTO dfc_build_intent (id, model_id, draft_revision, target_version, "
            " owner_instance_id, frozen_candidates, snapshot_json, state, attempt, lease_until, "
            " result_json, created_at, updated_at) "
            "VALUES (%s, %s, %s, %s, NULL, %s, %s, %s, 0, NULL, NULL, now(), now())",
            (
                I.intent_id(MODEL_ID, VERSION),
                MODEL_ID,
                1,
                VERSION,
                Jsonb({}),
                Jsonb(_model(threshold="10")),
                I.STATE_PENDING,
            ),
        )
        changed = await _claim(db, snapshot=_model(threshold="99"), draft_revision=2)
        assert changed.claimed is True
        assert changed.reason == I.REASON_REVISION_CHANGED
        assert changed.intent.attempt == 1
        assert changed.intent.draft_revision == 2
        # 落库的是新草稿：接着干的人不能拿旧画布编译
        stored = await I.load(db, changed.intent.id)
        dumped = str(stored.snapshot_json)
        assert "99" in dumped and "'10'" not in dumped

    _run(api_db, body)
