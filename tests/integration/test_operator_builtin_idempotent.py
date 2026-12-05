"""内置算子播种的**幂等性取证**（差异文档 D-235 收口，task-159）。

背景与裁定
----------
内置算子由迁移 `0083_operator_builtin_seed.sql` 播种进 `ws_operator_builtin` 系统空间；
`dfc/services/operator/operator.py` 里的
`async def ensure_builtin_operators(db: Any) -> int`（同文件 :601）是同一份播种逻辑的
可调用形态，目前只被 `tests/conftest.py` 在清场后调用。

Lead 已裁定 **不做启动期自愈**：迁移是版本化事实源，`TRUNCATE dfc_operator` 属运维事故，
恢复手段是重跑 `ensure_builtin_operators()`（或重跑 0083 的种子段），而不是在
`dfc/app.py` 启动时隐式写业务表（那会让「读启动」带副作用，与「迁移是唯一进库路径」的
既有约定冲突）。

既然自愈不接，就必须证明「**幂等且可重复调用**」——否则这条恢复手段本身会造成数据漂移。
本文件锁的就是这件事，连同 `kind` / `workspace_id` 的派生口径：

1. 空表重播：删掉内置行（含系统空间行）后重播，BUILTIN_TOTAL 条算子 + 同量版本 + 系统空间行都回来，
   摘要仍是合法 sha256 且与独立复算一致；
2. 连续两次调用：第二次不改既有行、不产生重复行（行数恒 BUILTIN_TOTAL/BUILTIN_TOTAL）；
3. 脏数据：有人手改了内置行的字段，重播**不会**覆盖（`ON CONFLICT DO NOTHING` 的现状），
   本文件如实断言这一点，并在断言旁写清恢复口径；
4. `workspace_id` 恒为系统空间、`kind` 由空间派生为 `builtin`（列表端点口径）。

返回值口径（报告要给 Lead 的）：`ensure_builtin_operators()` 返回的是**播种后按系统空间
统计的存活内置行数**，不是「新建了几条」。所以重复调用返回的始终是 BUILTIN_TOTAL（64 个 DCG 函数身份）——「第二次返回 0」
这种 created 计数在这个实现里不存在，幂等性靠「行内容/行数不变」取证。

摘要一律在测试里独立复算，不复用服务层 `_io_schema_hash`，避免服务层与迁移同时改错时
自证清白。
"""

from __future__ import annotations

import hashlib
import json
import re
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

#: 内置算子总数 = 64 个 DCG 函数身份（`dcg_catalog.CATALOG`）。
#: 9 个画布原语不是可调用资产，不再登记（架构 C.1）；播种逻辑见
#: `dfc/services/operator/operator.py::_seed_dcg_operators`。
BUILTIN_TOTAL = len(dcg_catalog.CATALOG)

#: 系统空间的保留 ID（契约 §9.3.1 固定值，不由前端传）
BUILTIN_WORKSPACE = "ws_operator_builtin"

#: `code_sha256` 的列约束口径（`ck_operator_version_io_schema_sha256` 同族）
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")

#: ext 的路由必须排在 operator 之前（Tornado 首匹配，`/operators/([^/]+)` 会吞静态段）
DOMAIN_ROUTES = list(publish_handlers.ROUTES) + list(
    offline_handlers.ROUTES
) + list(operator_handlers.ROUTES)

BUILTIN_OPS = dcg_catalog.IDENTITIES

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


async def _with_db(dsn: str, name: str, body) -> Any:
    db = Database(dsn, name=name, min_size=1, max_size=2)
    await db.open()
    try:
        return await body(db)
    finally:
        await db.close()


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    return await _with_db(dsn, "dfc-test-builtin-idem-read", lambda db: db.fetch_all(sql, params))


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    async def _body(db: Any) -> None:
        await db.execute(sql, params)

    await _with_db(dsn, "dfc-test-builtin-idem-write", _body)


async def _ensure(dsn: str) -> int:
    """按真实签名调用播种函数，返回它自己的返回值（存活内置行数）。"""

    async def _body(db: Any) -> int:
        return await operator_service.ensure_builtin_operators(db)

    value = await _with_db(dsn, "dfc-test-builtin-idem-seed", _body)
    assert isinstance(value, int), f"ensure_builtin_operators 应返回 int，实际 {type(value)!r}"
    return value


def _as_obj(value: Any) -> Any:
    """jsonb 列读回可能是 dict，也可能是 JSON 文本（取决于驱动配置）。"""
    if isinstance(value, str):
        return json.loads(value) if value.strip() else None
    return value


def _expected_code_sha(op: str) -> str:
    """独立复算 `code_sha256`：原语按 BUILTIN_OPERATORS 拼 spec；DCG 按目录项重生成 code。

    复算口径见 0083 的头注释与 `ensure_builtin_operators`；DCG 分支相当于把
    `_dcg_code(entry)` 的产物重新哈希一遍，能同时发现「目录改了没升版本」的漂移。
    """
    if op in operator_service.BUILTIN_BY_OP:
        _op, name, form, rows_effect, doc = operator_service.BUILTIN_BY_OP[op]
        spec = {
            "op": op,
            "name": name,
            "form": form,
            "rows_effect": rows_effect,
            "doc": doc,
            "input": operator_service._builtin_schema(op, "input")["fields"],
            "output": operator_service._builtin_schema(op, "output")["fields"],
        }
        raw = json.dumps(spec, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()
    entry = dcg_catalog.CATALOG_BY_OP[op]
    return hashlib.sha256(operator_service._dcg_code(entry).encode("utf-8")).hexdigest()


def _expected_io_sha(op: str) -> str:
    if op in operator_service.BUILTIN_BY_OP:
        payload = {
            "input_schema": operator_service._builtin_schema(op, "input"),
            "output_schema": operator_service._builtin_schema(op, "output"),
        }
    else:
        input_schema, output_schema = operator_service._dcg_schemas()
        payload = {"input_schema": input_schema, "output_schema": output_schema}
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


async def _rows(dsn: str) -> list[dict[str, Any]]:
    return await _fetch_all(
        dsn,
        "SELECT o.op, o.owner, o.workspace_id, o.display_name, o.category_id AS category, o.latest_version,"
        "       o.revision, o.deleted_at, v.version, v.status AS v_status, v.doc,"
        "       v.code, v.code_sha256, v.input_schema, v.output_schema, v.io_schema_sha256,"
        "       v.created_at AS v_created_at"
        "  FROM dfc_operator o"
        "  JOIN dfc_operator_version v ON v.op = o.op AND v.version = 1"
        " WHERE o.workspace_id = %s"
        " ORDER BY o.op",
        (BUILTIN_WORKSPACE,),
    )


async def _snapshot(dsn: str) -> dict[str, tuple]:
    """每条内置算子的「不该被重播改动的字段」快照。"""
    rows = await _rows(dsn)
    return {
        row["op"]: (
            row["display_name"],
            row["category"],
            int(row["latest_version"]),
            int(row["revision"]),
            row["version"],
            row["v_status"],
            row["doc"],
            row["code_sha256"],
            row["io_schema_sha256"],
            row["v_created_at"],
        )
        for row in rows
    }


async def _counts(dsn: str) -> tuple[int, int]:
    ops = await _fetch_all(
        dsn,
        "SELECT count(*) AS n FROM dfc_operator WHERE workspace_id = %s",
        (BUILTIN_WORKSPACE,),
    )
    versions = await _fetch_all(
        dsn,
        "SELECT count(*) AS n FROM dfc_operator_version v"
        "  JOIN dfc_operator o ON o.op = v.op"
        " WHERE o.workspace_id = %s",
        (BUILTIN_WORKSPACE,),
    )
    return int(ops[0]["n"]), int(versions[0]["n"])


def _purge(op: str) -> None:
    shutil.rmtree(operator_service.op_dir(op, 1).parent, ignore_errors=True)


def _op_body(op_name: str) -> dict[str, Any]:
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
        "workspace_id": "ws_test",
        "category_id": "cat_test",
    }


# --------------------------------------------------------------------------- #
# 1. 空表重播：删掉内置行 + 系统空间行后，一次调用全部补回
# --------------------------------------------------------------------------- #
async def _scenario_reseed_after_wipe(api: support.Api, dsn: str) -> None:
    # 只清内置资产，不动业务表（这是运维事故的最小复刻）。
    await _execute(
        dsn,
        "DELETE FROM dfc_dcg_function_version WHERE op IN"
        " (SELECT op FROM dfc_operator WHERE workspace_id = %s)",
        (BUILTIN_WORKSPACE,),
    )
    await _execute(
        dsn,
        "DELETE FROM dfc_operator_version WHERE op IN"
        " (SELECT op FROM dfc_operator WHERE workspace_id = %s)",
        (BUILTIN_WORKSPACE,),
    )
    await _execute(dsn, "DELETE FROM dfc_operator WHERE workspace_id = %s", (BUILTIN_WORKSPACE,))
    await _execute(
        dsn,
        "DELETE FROM dfc_workspace_member WHERE workspace_id = %s",
        (BUILTIN_WORKSPACE,),
    )
    await _execute(
        dsn,
        "DELETE FROM dfc_asset_classification WHERE workspace_id = %s",
        (BUILTIN_WORKSPACE,),
    )
    await _execute(dsn, "DELETE FROM dfc_workspace WHERE id = %s", (BUILTIN_WORKSPACE,))
    assert await _counts(dsn) == (0, 0), "前置：内置资产应已清空"
    space = await _fetch_all(dsn, "SELECT id FROM dfc_workspace WHERE id = %s", (BUILTIN_WORKSPACE,))
    assert space == [], "前置：系统空间行也应已删除"

    created = await _ensure(dsn)

    assert created == BUILTIN_TOTAL, f"重播后应返回 {BUILTIN_TOTAL} 条存活内置算子，实际 {created}"
    ops_count, versions_count = await _counts(dsn)
    assert (ops_count, versions_count) == (BUILTIN_TOTAL, BUILTIN_TOTAL), (ops_count, versions_count)

    workspace = await _fetch_all(
        dsn,
        "SELECT id, name, status, direction, created_by, remark FROM dfc_workspace WHERE id = %s",
        (BUILTIN_WORKSPACE,),
    )
    assert len(workspace) == 1, "重播必须把系统空间行补回来"
    assert workspace[0]["name"] == operator_service.BUILTIN_WORKSPACE_NAME
    assert workspace[0]["status"] == "active"
    assert workspace[0]["direction"] == "operator", "方向不是 operator 的话列表口径会串"
    assert workspace[0]["created_by"] == "system"
    assert workspace[0]["remark"] == operator_service.BUILTIN_WORKSPACE_REMARK

    rows = await _rows(dsn)
    assert [row["op"] for row in rows] == sorted(BUILTIN_OPS)
    for row in rows:
        op = row["op"]
        assert row["workspace_id"] == BUILTIN_WORKSPACE, op
        assert row["owner"] is None, f"{op} 是平台算子，不该有属主"
        assert row["deleted_at"] is None, op
        assert SHA256_RE.match(str(row["code_sha256"])), f"{op} 的 code_sha256 不是 64 位小写 hex"
        assert row["code_sha256"] == _expected_code_sha(op), f"{op} 的 code_sha256 与独立复算不一致"
        assert row["code_sha256"] == hashlib.sha256(row["code"].encode("utf-8")).hexdigest(), op
        assert row["io_schema_sha256"] == _expected_io_sha(op), op
        assert row["v_status"] == "published", op
        assert int(row["version"]) == 1, op


def test_reseed_after_wipe(api_db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    _run(api_db, monkeypatch, _scenario_reseed_after_wipe)


# --------------------------------------------------------------------------- #
# 2. 连续调用两次：第二次不动既有行，也不产生重复行
# --------------------------------------------------------------------------- #
async def _scenario_second_call_is_noop(api: support.Api, dsn: str) -> None:
    before = await _snapshot(dsn)
    assert len(before) == BUILTIN_TOTAL, f"前置：夹具应已播种 {BUILTIN_TOTAL} 条内置算子"

    first = await _ensure(dsn)
    assert first == BUILTIN_TOTAL, f"首次调用返回 {first}"
    after_first = await _snapshot(dsn)
    assert after_first == before, "首次调用不该改既有行的内容"

    second = await _ensure(dsn)
    # 真实签名返回的是「存活行数」，不是 created 计数：幂等就体现在这里——仍是 64。
    assert second == BUILTIN_TOTAL, f"第二次调用应仍返回 {BUILTIN_TOTAL}（存活行数），实际 {second}"
    after_second = await _snapshot(dsn)
    assert after_second == before, "第二次调用不该改既有行的内容（含 code_sha256 / created_at）"

    ops_count, versions_count = await _counts(dsn)
    assert (ops_count, versions_count) == (BUILTIN_TOTAL, BUILTIN_TOTAL), f"重复调用产生了重复行：{ops_count}/{versions_count}"

    duplicated = await _fetch_all(
        dsn,
        "SELECT op, count(*) AS n FROM dfc_operator_version GROUP BY op HAVING count(*) > 1",
    )
    assert duplicated == [], f"同一算子出现多版本行：{duplicated}"


def test_second_call_is_noop(api_db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    _run(api_db, monkeypatch, _scenario_second_call_is_noop)


# --------------------------------------------------------------------------- #
# 3. 脏数据：重播不覆盖（现状口径），恢复需要人工干预
# --------------------------------------------------------------------------- #
async def _scenario_dirty_rows_kept(api: support.Api, dsn: str) -> None:
    """有人手改了内置行 → 重播**不会**修回去。

    这是 `ON CONFLICT DO NOTHING` 的必然结果，也是**有意保留**的口径：重播的语义是
    「把缺的补齐」，不是「把库里的值改回常量」——后者会让运维/设计的临时调整在下次
    重播时被静默回滚，排查起来更难。真要把某条内置算子恢复到平台定义，手段是
    `DELETE` 掉该行（含版本行）再调一次 `ensure_builtin_operators()`，本用例最后一段
    就演示这条路，并断言恢复后的摘要与独立复算一致。
    """
    await _execute(
        dsn,
        "UPDATE dfc_operator SET display_name = %s, category_id = %s WHERE op = %s",
        ("手改的名字", "cls_dcg_string", "$abs"),
    )
    await _execute(
        dsn,
        "UPDATE dfc_operator_version SET doc = %s WHERE op = %s AND version = 1",
        ("手改的说明", "$round"),
    )
    dirty = await _snapshot(dsn)
    assert dirty["$abs"][0] == "手改的名字"

    created = await _ensure(dsn)
    assert created == BUILTIN_TOTAL, f"重播应返回 {BUILTIN_TOTAL} 条存活行，实际 {created}"

    after = await _snapshot(dsn)
    assert after == dirty, "重播不该覆盖既有行（ON CONFLICT DO NOTHING 的现状口径）"
    kept = await _fetch_all(
        dsn,
        "SELECT o.op, o.display_name, o.category_id AS category, v.doc FROM dfc_operator o"
        "  JOIN dfc_operator_version v ON v.op = o.op AND v.version = 1"
        " WHERE o.op IN ('$abs', '$round') ORDER BY o.op",
    )
    assert kept == [
        {
            "op": "$abs",
            "display_name": "手改的名字",
            "category": "cls_dcg_string",
            "doc": operator_service._dcg_doc(dcg_catalog.by_op("$abs")),
        },
        {
            "op": "$round",
            "display_name": dcg_catalog.by_op("$round").display_name,
            "category": dcg_catalog.by_op("$round").category_id,
            "doc": "手改的说明",
        },
    ], kept
    assert await _counts(dsn) == (BUILTIN_TOTAL, BUILTIN_TOTAL), "重播即使不覆盖，也不该多出行"

    # 恢复手段（写在这里是为了让口径可执行，不是为了让实现变好看）：
    await _execute(
        dsn,
        "DELETE FROM dfc_dcg_function_version WHERE op IN ('$abs', '$round')",
    )
    await _execute(
        dsn,
        "DELETE FROM dfc_operator_version WHERE op IN ('$abs', '$round')",
    )
    await _execute(dsn, "DELETE FROM dfc_operator WHERE op IN ('$abs', '$round')")
    assert await _counts(dsn) == (BUILTIN_TOTAL - 2, BUILTIN_TOTAL - 2), "前置：已删掉两条内置行"

    created = await _ensure(dsn)
    assert created == BUILTIN_TOTAL, f"删除后重播应回到 {BUILTIN_TOTAL} 条，实际 {created}"
    restored = {row["op"]: row for row in await _rows(dsn)}
    assert restored["$abs"]["display_name"] == dcg_catalog.by_op("$abs").display_name, "重播补齐的行必须是目录定义"
    assert restored["$abs"]["category"] == dcg_catalog.by_op("$abs").category_id
    assert restored["$round"]["doc"] == operator_service._dcg_doc(dcg_catalog.by_op("$round"))
    assert restored["$abs"]["code_sha256"] == _expected_code_sha("$abs")


def test_dirty_rows_kept(api_db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    _run(api_db, monkeypatch, _scenario_dirty_rows_kept)


# --------------------------------------------------------------------------- #
# 4. 空间与 kind 的派生口径：系统空间 ↔ builtin，普通空间 ↔ user
# --------------------------------------------------------------------------- #
async def _scenario_kind_from_space(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()

    rows = await _rows(dsn)
    assert len(rows) == BUILTIN_TOTAL
    assert {row["workspace_id"] for row in rows} == {BUILTIN_WORKSPACE}, "内置行只应落在系统空间"

    scoped = await api.get(f"/operators?workspace_id={BUILTIN_WORKSPACE}&size=200", token=admin)
    assert scoped.status == 200, scoped.raw
    assert [item["op"] for item in scoped.data["items"]] == sorted(BUILTIN_OPS)
    assert {item["kind"] for item in scoped.data["items"]} == {"builtin"}, "系统空间里的行必须派生为 builtin"
    assert {item["owner"] for item in scoped.data["items"]} == {None}

    only_builtin = await api.get("/operators?kind=builtin&size=200", token=admin)
    assert only_builtin.status == 200, only_builtin.raw
    assert [item["op"] for item in only_builtin.data["items"]] == sorted(BUILTIN_OPS)
    assert {item["kind"] for item in only_builtin.data["items"]} == {"builtin"}

    op = ""
    resp = await api.post(
        "/operators",
        token=admin,
        body=_op_body("op_idem_kind"),
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert resp.status == 201, resp.raw
    op = str(resp.data["op"])
    try:
        own = await api.get("/operators?workspace_id=ws_test&size=200", token=admin)
        assert own.status == 200, own.raw
        assert [item["op"] for item in own.data["items"]] == [op], own.raw
        assert own.data["items"][0]["kind"] == "user", "普通空间里的行必须派生为 user"

        mixed = await api.get("/operators?size=200", token=admin)
        assert len(mixed.data["items"]) == BUILTIN_TOTAL + 1, f"默认视图 = {BUILTIN_TOTAL} 内置 + 1 自建"
        assert [item["kind"] for item in mixed.data["items"]] == ["builtin"] * BUILTIN_TOTAL + ["user"]
    finally:
        await api.delete(f"/operators/{op}", token=admin)
        _purge(op)


def test_kind_from_space(api_db: str, monkeypatch: pytest.MonkeyPatch) -> None:
    _run(api_db, monkeypatch, _scenario_kind_from_space)
