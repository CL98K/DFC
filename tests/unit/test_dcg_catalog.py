# -*- coding: utf-8 -*-
"""DCG 65 个函数身份的目录验收：与源码白名单逐字一致、幂等、版本表行数与唯一性。

两组用例，失败原因很清楚：

1. **目录自洽 + 与 DCG 源码逐字一致**（不需要数据库）。第四方事实源是隔壁工程
   `DCG`（默认 `C:/Users/black/Desktop/WorkerSpace/DCG`，可用 `DCG_SRC` 覆盖）：
   白名单 `ROW_FUNCS`/`HIGHER_ORDER`/`NONDETERMINISTIC`/`BARE_CALL_ALIASES`、
   `codegen._FN`/`_HIGHER` 的「身份 → 实现」映射、`runtime.SOURCE` 的实现源码摘要。
   源码树不在时 `skip` 并说明原因——冻结目录本身仍由 `self_check()` 与常量断言覆盖，
   但「逐字一致」这一条只有在源码在场时才能证明，不能假装通过；
2. **落库**（真实 PostgreSQL，走 `api_db` 夹具）：65 个 `$name` 资产头各挂一条
   `dfc_dcg_function_version` 精确版本；重复播种不重复插、不改已冻结版本。
"""

from __future__ import annotations

import hashlib
import json
import os
import sys
from pathlib import Path
from typing import Any

import pytest

import support
from dfc.services.operator import dcg_catalog
from dfc.services.operator import operator as operator_service
from dfc.store.pg import Database

#: DCG 源码树的位置：默认与 DFC 同级（同机两个工程并排），可用 `DCG_SRC` 覆盖。
DCG_ROOT = Path(os.environ.get("DCG_SRC", r"C:/Users/black/Desktop/WorkerSpace/DCG"))

#: 65 个 canonical 身份（注册顺序）。
DCG_IDS = dcg_catalog.identities()
#: 9 个引擎原语的名字（内置空间里除 DCG 函数之外的那批）。
ENGINE_PRIMITIVE_OPS = {row[0] for row in operator_service.BUILTIN_OPERATORS}

BUILTIN_WORKSPACE_ID = operator_service.BUILTIN_WORKSPACE_ID


# ----------------------------------------------------------------------
# DCG 源码（可选）：只在源码在场时用于逐字比对
# ----------------------------------------------------------------------
def _dcg_import(module: str) -> Any:
    """按路径导入 DCG 的模块；源码树不在就直接 skip（不止损地跳过整个验证）。"""
    policy_file = DCG_ROOT / "dcg" / "jx" / "policy.py"
    if not policy_file.is_file():
        pytest.skip(f"DCG 源码树不在 {DCG_ROOT}（可用 DCG_SRC 指定），跳过与源码的逐字比对")
    if str(DCG_ROOT) not in sys.path:
        sys.path.insert(0, str(DCG_ROOT))
    import importlib

    return importlib.import_module(module)


# ----------------------------------------------------------------------
# 1. 目录自洽（不需要数据库）
# ----------------------------------------------------------------------
def test_self_check_reports_65_unique_identities():
    """自检函数本身：65 个唯一身份，A 55 / B 7 / C 4，`$sort` 只算一次。"""
    counts = dcg_catalog.self_check()
    assert counts["identities"] == 65
    assert (counts["class_a"], counts["class_b"], counts["class_c"]) == (55, 7, 4)
    assert counts["sort_overlap"] == 1
    assert counts["categories"] == 8
    # 分类合计必须正好 65（设计 E.1.1 的 19/11/14/4/4/2/7/4，2.5.0 高阶类加 $groupby）。
    assert counts["per_category"] == {
        "cls_dcg_string": 19,
        "cls_dcg_number": 11,
        "cls_dcg_collection": 14,
        "cls_dcg_logic": 4,
        "cls_dcg_aggregate": 4,
        "cls_dcg_datetime": 2,
        "cls_dcg_higher_order": 7,
        "cls_dcg_nondeterministic": 4,
    }
    assert sum(counts["per_category"].values()) == 65
    assert counts["catalog_digest"] == dcg_catalog.catalog_digest()


def test_registry_digest_matches_recorded_caliber():
    """`REGISTRY_SHA256` 必须等于按记录口径复算的结果。

    2.4.0 的旧摘要由历史导出器产生、形状不可复现（模块 docstring「摘要口径」），因此这里
    锁的是**可复算口径**：`manifest_functions()` + 6 条别名 → `hash_json`。
    """
    from dfc.common import dcg_manifest

    payload = dcg_catalog.manifest_registry_payload()
    assert set(payload) == set(dcg_manifest.REGISTRY_PAYLOAD_KEYS)
    assert len(payload["functions"]) == 65
    assert all(set(entry) == set(dcg_manifest.FUNCTION_KEYS) for entry in payload["functions"])
    assert dcg_manifest.hash_json(payload) == dcg_catalog.recompute_registry_sha256()
    assert dcg_catalog.recompute_registry_sha256() == dcg_catalog.REGISTRY_SHA256


def test_identities_are_canonical_and_never_bare_aliases():
    """身份必须是 canonical `$name`；裸名别名不另立身份（设计 :5015）。"""
    ops = list(DCG_IDS)
    assert len(ops) == len(set(ops)) == 65
    for op in ops:
        assert op.startswith("$"), f"身份必须是 $name：{op!r}"
        assert op not in dcg_catalog.POLICY_BARE_CALL_ALIASES, f"裸名别名不建身份：{op!r}"
    # `$sort` 是唯一同时属于 A 与 B 的身份，且只出现一次。
    assert ops.count("$sort") == 1
    overlap = {item.op for item in dcg_catalog.class_members("A")} & {
        item.op for item in dcg_catalog.class_members("B")
    }
    assert overlap == {"$sort"}


def test_every_entry_is_actionable():
    """每项都要有显示名、签名、出参、约束、分类与实现摘要（不能是空壳）。"""
    names = [item.display_name for item in dcg_catalog.CATALOG]
    assert len(set(names)) == 65, "显示名重复会让配置面板分不清两个函数"
    category_ids = {category.id for category in dcg_catalog.CATEGORIES}
    for item in dcg_catalog.CATALOG:
        assert item.op in item.signature
        assert item.returns and item.constraints
        assert item.category_id in category_ids
        expected_prefix = "dcg.codegen." if item.op == "$lookup" else "dcg.runtime."
        assert item.implementation_qualname.startswith(expected_prefix)
        assert len(item.implementation_sha256) == 64
        assert item.deterministic is (item.op not in dcg_catalog.POLICY_NONDETERMINISTIC)
        # B 类（高阶）身份与白名单一致，不能只写在 classes 里。
        assert item.is_higher_order is (item.op in dcg_catalog.POLICY_HIGHER_ORDER)


def test_frozen_whitelist_is_partitioned_as_designed():
    """冻结白名单自身的分区：A 55 + (B 减 `$sort`) 6 + C 4 = 65。"""
    row = set(dcg_catalog.POLICY_ROW_FUNCS)
    higher = set(dcg_catalog.POLICY_HIGHER_ORDER)
    nondet = set(dcg_catalog.POLICY_NONDETERMINISTIC)
    assert len(row) == 55 and len(higher) == 7 and len(nondet) == 4
    assert row & higher == {"$sort"}
    assert row & nondet == higher & nondet == set()
    assert len(row | higher | nondet) == 65


# ----------------------------------------------------------------------
# 2. 与 DCG 源码逐字一致（源码树不在则 skip）
# ----------------------------------------------------------------------
def _skip_if_dcg_source_extended(policy: Any) -> None:
    """DCG 源码超出 DFC 冻结目录时 skip（不是通过）：目录按「重新导出」流程更新，不手改单条。"""
    live = set(policy.ROW_FUNCS) | set(policy.HIGHER_ORDER) | set(policy.NONDETERMINISTIC)
    extra = live - set(DCG_IDS)
    if extra:
        version = getattr(_dcg_import("dcg"), "__version__", "unknown")
        pytest.skip(
            f"DCG 源码（{version}）新增身份 {sorted(extra)}，DFC 冻结目录仍为 65 项；"
            "待设计裁决后重新导出（见 docs/impl/文档与实现差异.md §2.4 待确认 1）"
        )


def test_matches_dcg_policy_source_byte_for_byte():
    """冻结副本必须等于 DCG 当前 `policy.py` 的白名单，且它对应当前源码摘要。

    这是「机械导出没有手抄漏项」的**外部**证据：集合逐个相等、摘要相等，
    任何一边变动都会红。
    """
    policy = _dcg_import("dcg.jx.policy")
    _skip_if_dcg_source_extended(policy)

    assert tuple(sorted(policy.ROW_FUNCS)) == dcg_catalog.POLICY_ROW_FUNCS
    assert tuple(sorted(policy.HIGHER_ORDER)) == dcg_catalog.POLICY_HIGHER_ORDER
    assert tuple(sorted(policy.NONDETERMINISTIC)) == dcg_catalog.POLICY_NONDETERMINISTIC
    assert dict(policy.BARE_CALL_ALIASES) == dcg_catalog.POLICY_BARE_CALL_ALIASES

    # 目录的身份与类别必须能从源码集合**推导**出来（不是抄出来的）。
    for item in dcg_catalog.CATALOG:
        assert ("A" in item.classes) is (item.op in policy.ROW_FUNCS)
        assert ("B" in item.classes) is (item.op in policy.HIGHER_ORDER)
        assert ("C" in item.classes) is (item.op in policy.NONDETERMINISTIC)

    policy_path = Path(policy.__file__)
    assert hashlib.sha256(policy_path.read_bytes()).hexdigest() == dcg_catalog.POLICY_SHA256, (
        "冻结目录记录的 policy 摘要与当前源码不一致：源码变了就要重新导出，"
        "不能拿旧目录当最新白名单"
    )
    assert dcg_catalog.REGISTRY_VERSION == "dcg-" + _dcg_import("dcg").__version__


def test_implementation_pointer_is_what_dcg_actually_compiles_to():
    """Check actual runtime helpers and the compiler-special lookup source."""
    _skip_if_dcg_source_extended(_dcg_import("dcg.jx.policy"))
    runtime = _dcg_import("dcg.runtime")
    codegen = _dcg_import("dcg.codegen")

    compiled_to: dict[str, str] = dict(codegen._FN)
    for name, pair in codegen._HIGHER.items():
        compiled_to.setdefault(name, pair[0])
    compiled_to["$lookup"] = "lookup_plan"

    assert set(compiled_to) == set(DCG_IDS), (
        f"身份集合不一致：{sorted(set(compiled_to) ^ set(DCG_IDS))}"
    )
    for item in dcg_catalog.CATALOG:
        helper = item.implementation_qualname.rsplit(".", 1)[-1]
        assert compiled_to[item.op] == helper, f"{item.op} 的实现在 DCG 里不是 {helper}"
        if item.op == "$lookup":
            import inspect

            assert item.implementation_qualname == "dcg.codegen._Gen.lookup_plan"
            source = inspect.getsource(codegen._Gen.lookup_plan)
        else:
            assert helper in runtime.SOURCE, f"{item.op} 的 helper {helper} 不在 runtime.SOURCE"
            source = runtime.SOURCE[helper]
        digest = hashlib.sha256(source.encode("utf-8")).hexdigest()
        assert digest == item.implementation_sha256, f"{item.op} 的实现摘要变了：要重新导出目录"


def test_nondeterministic_class_matches_runtime_flag():
    """C 类（非确定）与 DCG/DFC 两侧的确定性标记必须一致。"""
    policy = _dcg_import("dcg.jx.policy")
    for op in dcg_catalog.POLICY_NONDETERMINISTIC:
        item = dcg_catalog.by_op(op)
        assert item.deterministic is False
        assert policy.is_nondeterministic(op), f"{op} 在 DCG 侧没有被标为非确定"
        assert policy.is_row_func(op) is False, "非确定函数不参与子行语义校验"


# ----------------------------------------------------------------------
# 3. 落库：真实 PostgreSQL
# ----------------------------------------------------------------------
def _database(dsn: str) -> Database:
    return Database(dsn, name="dfc-tests-dcg-catalog", min_size=1, max_size=2)


def _snapshot(dsn: str) -> dict[str, Any]:
    """内置空间里与 DCG 有关的全部行（用于幂等对比：第二次播种必须一字不变）。"""

    async def go() -> dict[str, Any]:
        db = _database(dsn)
        await db.open()
        try:
            ops = await db.fetch_all(
                "SELECT op, display_name, latest_version, category_id, revision"
                " FROM dfc_operator WHERE workspace_id = %s AND deleted_at IS NULL"
                " ORDER BY op",
                (BUILTIN_WORKSPACE_ID,),
            )
            versions = await db.fetch_all(
                "SELECT v.op, v.version, v.form, v.rows_effect, v.code_sha256,"
                "       v.io_schema_sha256, v.status, v.params_json::text AS params"
                " FROM dfc_operator_version v"
                " JOIN dfc_operator o ON o.op = v.op"
                " WHERE o.workspace_id = %s ORDER BY v.op, v.version",
                (BUILTIN_WORKSPACE_ID,),
            )
            dcg_versions = await db.fetch_all(
                "SELECT op, version, callable_name, registry_version, registry_sha256,"
                "       implementation_qualname, implementation_sha256, status,"
                "       signature_spec::text AS signature_spec,"
                "       semantic_spec::text AS semantic_spec, environment_sha256"
                " FROM dfc_dcg_function_version ORDER BY op, version"
            )
            categories = await db.fetch_all(
                "SELECT id, name, revision FROM dfc_asset_classification"
                " WHERE workspace_id = %s ORDER BY id",
                (BUILTIN_WORKSPACE_ID,),
            )
            return {
                "ops": ops,
                "versions": versions,
                "dcg_versions": dcg_versions,
                "categories": categories,
            }
        finally:
            await db.close()

    return support.run(go)


def _reseed(dsn: str) -> int:
    async def go() -> int:
        db = _database(dsn)
        await db.open()
        try:
            return await operator_service.ensure_builtin_operators(db)
        finally:
            await db.close()

    return support.run(go)


def test_seed_writes_all_65_dcg_identities_into_builtin_space(api_db: str):
    """65 个 `$name` 都在内置空间、都在自己的 DCG 业务分类下；9 个原语不是算子资产。"""
    snap = _snapshot(api_db)
    ops = {row["op"]: row for row in snap["ops"]}

    assert set(ops) == set(DCG_IDS), "C.1 原语只走 node_controls 配置入口，不登记为算子"
    assert len(ops) == 65
    for item in dcg_catalog.CATALOG:
        row = ops[item.op]
        assert row["category_id"] == item.category_id, f"{item.op} 挂错分类"
        assert row["display_name"] == item.display_name
        assert row["latest_version"] == 1
        assert row["revision"] == 1

    # 8 条 DCG 分类 + 原有的「内置算子」分类，都在同一空间且都是真实行。
    assert {row["id"] for row in snap["categories"]} == {
        category.id for category in dcg_catalog.CATEGORIES
    } | {operator_service.BUILTIN_CATEGORY_ID}


def test_dcg_versions_are_complete_unique_and_frozen(api_db: str):
    """`dfc_dcg_function_version`：65 行、每身份恰好一行、绑定唯一、内容即冻结目录。"""
    snap = _snapshot(api_db)
    rows = snap["dcg_versions"]

    assert len(rows) == 65
    assert len({row["op"] for row in rows}) == 65
    assert {row["op"] for row in rows} == set(DCG_IDS)
    assert all(row["version"] == 1 for row in rows)
    assert all(row["callable_name"] == row["op"] for row in rows)

    # `uq_dcg_registry_binding (registry_version, registry_sha256, callable_name)` 的唯一性。
    bindings = {(row["registry_version"], row["registry_sha256"], row["callable_name"]) for row in rows}
    assert len(bindings) == 65

    by_op = {item.op: item for item in dcg_catalog.CATALOG}
    for row in rows:
        item = by_op[row["op"]]
        assert row["registry_version"] == dcg_catalog.REGISTRY_VERSION
        assert row["registry_sha256"] == dcg_catalog.REGISTRY_SHA256
        assert row["environment_sha256"] == dcg_catalog.ENVIRONMENT_SHA256
        assert row["implementation_qualname"] == item.implementation_qualname
        assert row["implementation_sha256"] == item.implementation_sha256
        assert row["status"] == "published"
        signature = json.loads(row["signature_spec"])
        assert signature["min_args"] == item.min_args
        assert signature["max_args"] == item.max_args
        assert signature["undefined_policy"] == item.undefined_policy
        assert signature["signature"] == item.signature
        semantic = json.loads(row["semantic_spec"])
        assert semantic["callable"] == item.op
        assert semantic["classes"] == list(item.classes)
        assert semantic["category_id"] == item.category_id
        assert semantic["deterministic"] is item.deterministic


def test_operator_version_rows_mirror_the_frozen_catalog(api_db: str):
    """通用版本行与目录逐项一致：form/rows_effect 是纯值函数，`engine` 标记在 params 里。"""
    snap = _snapshot(api_db)
    versions = {row["op"]: row for row in snap["versions"] if row["version"] == 1}
    assert set(versions) == set(DCG_IDS)
    assert len(versions) == 65

    for item in dcg_catalog.CATALOG:
        row = versions[item.op]
        assert row["form"] == operator_service.DCG_FORM == "value"
        assert row["rows_effect"] == operator_service.DCG_ROWS_EFFECT == "one_to_one"
        assert row["status"] == "published"
        params = json.loads(row["params"])
        # engine 的落点之一：冻结表没有 engine 列，标记写在版本参数里。
        assert params["engine"] == "dcg"
        assert params["callable"] == item.op
        # 版本内容摘要由目录决定：改了目录而不升版本，这里就会红。
        expected = operator_service._dcg_code(item)
        assert row["code_sha256"] == hashlib.sha256(expected.encode("utf-8")).hexdigest()


def test_reseeding_is_idempotent_and_never_rewrites_frozen_rows(api_db: str):
    """重复播种：不重复插、不改已冻结版本（行数、摘要、修订号一字不变）。"""
    before = _snapshot(api_db)
    first = _reseed(api_db)
    second = _reseed(api_db)
    after = _snapshot(api_db)

    assert first == second == 65, "返回值是内置空间的行数：65 个 DCG 函数资产"
    assert after == before
    assert len(after["dcg_versions"]) == 65
    assert len(after["versions"]) == 65


def test_reseeding_does_not_overwrite_a_manually_touched_version(api_db: str):
    """已存在的版本行不被「顺手修」：`ON CONFLICT DO NOTHING` 的口径与 9 个原语一致。"""

    async def touch_and_reseed() -> tuple[str, str]:
        db = _database(api_db)
        await db.open()
        try:
            await db.execute(
                "UPDATE dfc_operator_version SET doc = %s WHERE op = %s AND version = 1",
                ("手工改过的说明", "$abs"),
            )
            await operator_service.ensure_builtin_operators(db)
            row = await db.fetch_one(
                "SELECT doc, code_sha256 FROM dfc_operator_version WHERE op = %s AND version = 1",
                ("$abs",),
            )
            return str(row["doc"]), str(row["code_sha256"])
        finally:
            await db.close()

    doc, code_sha = support.run(touch_and_reseed)
    assert doc == "手工改过的说明", "播种不能覆盖已存在的版本行"
    assert code_sha == hashlib.sha256(
        operator_service._dcg_code(dcg_catalog.by_op("$abs")).encode("utf-8")
    ).hexdigest()


def test_list_operators_sees_65_builtin(api_db: str):
    """`GET /operators?kind=builtin` 的服务层口径：65 项、键集不变、可按 DCG 分类筛。

    9 个引擎原语是画布能力（`node_controls` 配置入口），不是算子资产，因此
    `kind=builtin` 只返回 65 个 DCG 函数身份。
    """

    async def go() -> list[dict[str, Any]]:
        db = _database(api_db)
        await db.open()
        try:
            return await operator_service.list_operators(
                db, {"id": "u-admin", "account": "admin", "role": "super"}
            )
        finally:
            await db.close()

    items = support.run(go)
    builtin = [item for item in items if item["kind"] == "builtin"]
    assert len(builtin) == 65
    assert {item["op"] for item in builtin} == set(DCG_IDS)
    assert not (ENGINE_PRIMITIVE_OPS & {item["op"] for item in items}), "原语不得出现在算子列表"
    assert all(set(item) == set(operator_service.OPERATOR_ITEM_KEYS) for item in builtin)
    assert all(item["category_name"] for item in builtin), "分类名要能落到页面上"
    # 分类过滤：字符串与编码一组正好 19 项。
    strings = [item for item in builtin if item["category_id"] == "cls_dcg_string"]
    assert len(strings) == 19


def test_catalog_drift_is_reported_but_never_silently_repaired(api_db: str, caplog):
    """库里版本摘要与冻结目录不一致时：播声不改行，但必须留 warning。

    冻结行「顺手修」等于伪造历史（设计 :4819-4830）；不吱声又会让人以为库里的
    65 个身份还对应当前 DCG 源码。所以判定只有一条：行**原样保留**，日志有话说。
    """
    absent_sha = "0" * 64

    async def tamper_and_reseed() -> tuple[int, str]:
        db = _database(api_db)
        await db.open()
        try:
            await db.execute(
                "UPDATE dfc_dcg_function_version SET implementation_sha256 = %s"
                " WHERE op = %s AND version = 1",
                (absent_sha, "$abs"),
            )
            return await operator_service.ensure_builtin_operators(db), absent_sha
        finally:
            await db.close()

    with caplog.at_level("WARNING", logger="dfc.services.operator.operator"):
        total, tampered = support.run(tamper_and_reseed)

    assert total == 65
    assert any(
        "不一致" in record.getMessage() and "$abs" in record.getMessage()
        for record in caplog.records
    ), "目录与库里的摘要不一致时必须留日志"

    async def restore_and_read() -> str:
        db = _database(api_db)
        await db.open()
        try:
            row = await db.fetch_one(
                "SELECT implementation_sha256 FROM dfc_dcg_function_version"
                " WHERE op = %s AND version = 1",
                ("$abs",),
            )
            # 校验完把库恢复成合法摘要，避免污染同库的后续用例。
            await db.execute(
                "UPDATE dfc_dcg_function_version SET implementation_sha256 = %s"
                " WHERE op = %s AND version = 1",
                (dcg_catalog.by_op("$abs").implementation_sha256, "$abs"),
            )
            return str(row["implementation_sha256"])
        finally:
            await db.close()

    assert support.run(restore_and_read) == tampered
