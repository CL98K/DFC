"""返回 DTO 的键集必须能指到契约：精确闭集严格等键，非精确域只保证「文档必需 ⊆ 返回」且无凭据。

依据 `docs/impl/文档与实现差异.md:38`（D-200 定稿规则）：

- 契约写明的字段是**必需语义**：少一个就是缺字段，不是「客户端自己兜」。
- 敏感禁返字段不得出现，**任何形态**（明文、密文、哈希）都不行。
- 契约**未声明精确闭集**的响应允许带新增的非敏感字段，客户端忽略未知项 ⇒ 本文件只断言
  「必需键 ⊆ 返回键集」。既不许写「键集 == 一个超大元组」的死断言（加个非敏感字段就红），
  也不许放宽成「非空就算过」。
- 契约用「仅含 / 每项 …」把集合写死的地方是**精确闭集** ⇒ 严格等键集。

契约原文（`docs/design/接口契约.md`，revision 4d364345…，行号按当前版本）：

- 数据源列表对象 :745-749（示例 12 键）、:752「**不回传口令**，任何形态的凭据（明文、密文、哈希）
  都不进响应体」、:758 成功对象另含脱敏 config 与 capabilities ⇒ **非精确域**。
- 模型列表 :875（模型头 10 键，并明写「**不含 `nodes`/`edges`**」）⇒ 非精确域。
- 流程列表 :1016（9 键）⇒ 非精确域。
- 执行列表 :1161（14 键），status 闭集 :1160 ⇒ 非精确域。
- 算子列表 :931（9 键）、分类树 :944（`{categories:[{key,label}],assignments:[{category,count,
  items:[{op,kind}]}]}`，`count` 等于该分类对调用者可见的 `items` 数）⇒ **精确闭集**。

已由其它文件严格钉住、本文件不重复的精确闭集（覆盖清单见 D-200 文档）：

- 节点 DTO 列表 27 键：`tests/integration/test_node_api.py:638`（详情 34 键在 `:546`），
  契约 :1251。
- 模型边 5 键（含 0072 新增的 `kind`，且必须属于 stream/union/trigger/table 并与库列
  `dfc_model_edge.edge_type` 逐条一致）：`tests/integration/test_model_api.py::_scenario_detail`，
  架构 :3205。
- 文件输入列表每项 6 键：`tests/integration/test_meta_api.py:1316`，契约 :859。
- 算子列表每项 9 键：`tests/integration/test_operator_api.py:341`/`:462`，契约 :931。
- 执行列表每项 14 键：`tests/integration/test_exec_api.py:410`，契约 :1161。
"""

from __future__ import annotations

import psycopg

import support

#: 数据源列表对象（契约 :745-749 的示例字段）。不含 config/capabilities —— 那是详情 /
#: 新建成功响应的附加项（契约 :758），列表不带。
DATASOURCE_ITEM_KEYS = {
    "id",
    "name",
    "type",
    "type_label",
    "host",
    "port",
    "db_name",
    "user",
    "status",
    "table_count",
    "last_probe",
    "remark",
}

#: 模型列表项（契约 :875 模型头 10 键）。`nodes`/`edges` 明写不属于列表项。
MODEL_ITEM_KEYS = {
    "id",
    "name",
    "version",
    "current_version",
    "promoted_at",
    "publication_operation_id",
    "status",
    "owner",
    "updated_at",
    "desc",
}

#: 流程列表项（契约 :1016）。
FLOW_ITEM_KEYS = {
    "id",
    "name",
    "status",
    "release",
    "promoted_at",
    "publication_operation_id",
    "cron",
    "owner",
    "updated_at",
}

#: 执行列表项（契约 :1161）。
EXECUTION_ITEM_KEYS = {
    "id",
    "flow",
    "release",
    "run_id",
    "status",
    "trigger",
    "trigger_label",
    "started_at",
    "elapsed_ms",
    "blocks_done",
    "blocks_total",
    "rows_total",
    "steps_done",
    "steps_total",
}

#: 执行 status 闭集（契约 :1160）。
EXECUTION_STATUSES = {"running", "succeeded", "failed", "stopped"}

#: 算子列表项（契约 :931；engine 是 python/dcg 契约维度，contract_summary 按引擎给摘要）。
OPERATOR_ITEM_KEYS = {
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

#: 凭据语义的键名片段（D-200「敏感禁返字段不得出现」）。跨域通用，命中即失败。
SENSITIVE_KEY_PARTS = (
    "cipher",
    "key_id",
    "nonce",
    "password",
    "passwd",
    "secret",
    "dsn",
    "token",
    "credential",
)

SEED_STAMP = "2026-11-20 10:00:00"
SEED_MODEL_ID = "mdl_dto"
SEED_FLOW_ID = "flw_dto"
SEED_EXECUTION_ID = "exe_dto"
DS_PASSWORD = "s3cret-pw"
DS_CONFIG = {
    "host": "10.0.0.21",
    "port": 3306,
    "db_name": "orders",
    "user": "reader",
}


# --------------------------------------------------------------------------- #
# 断言工具
# --------------------------------------------------------------------------- #


def _walk_keys(payload: object, *, where: str = "$"):
    """递归产出 (路径, 键名)，用于检查任何层级都不许出现敏感键。"""
    if isinstance(payload, dict):
        for key, value in payload.items():
            path = f"{where}.{key}"
            yield path, str(key)
            yield from _walk_keys(value, where=path)
    elif isinstance(payload, list):
        for index, value in enumerate(payload):
            yield from _walk_keys(value, where=f"{where}[{index}]")


def _assert_required_subset(item: dict, required: set[str], *, what: str, design_ref: str) -> None:
    """非精确域的唯一合法断言：文档必需键必须都在，多出来的非敏感键允许（D-200 :38）。"""
    missing = required - set(item)
    assert not missing, f"{what} 少了契约字段 {sorted(missing)}（{design_ref}）"


def _assert_exact_keys(item: dict, expected: set[str], *, what: str, design_ref: str) -> None:
    """精确闭集：多一个少一个都算违约（契约把集合写死了）。"""
    assert set(item) == expected, (
        f"{what} 键集不符合精确闭集（{design_ref}）："
        f"少了 {sorted(expected - set(item))}，多了 {sorted(set(item) - expected)}"
    )


def _assert_no_credential_material(payload: object, response, *, what: str) -> None:
    """D-200 + 契约 :752：任何形态的凭据都不许出现在响应里，键名和值都查。"""
    leaked = [
        path
        for path, key in _walk_keys(payload)
        if any(part in key.lower() for part in SENSITIVE_KEY_PARTS)
    ]
    assert not leaked, f"{what} 出现了凭据形态的键：{leaked}"
    for marker in ("password", "cred_cipher", DS_PASSWORD, "v1:"):
        assert marker not in response.raw, f"{what} 的响应体里出现了凭据痕迹 {marker!r}"


# --------------------------------------------------------------------------- #
# 造数
# --------------------------------------------------------------------------- #


async def _seed(dsn: str) -> None:
    """造一条模型、一条流程、一条执行（列表 DTO 用例的唯一依赖）。"""
    statements = (
        (
            "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner, descr,"
            " created_at, updated_at, workspace_id, category_id)"
            " VALUES (%s, %s, 'v1', 1, 'draft', 'admin', 'DTO 模型', %s, %s, 'ws_test', 'cat_test')"
            " ON CONFLICT (id) DO NOTHING",
            (SEED_MODEL_ID, "DTO 模型", SEED_STAMP, SEED_STAMP),
        ),
        (
            "INSERT INTO dfc_flow (id, name, status, release, draft_revision, cron,"
            " retention_age_min, retention_bytes_gb, max_chain, owner, created_at, updated_at,"
            " workspace_id, category_id)"
            " VALUES (%s, %s, 'draft', NULL, 1, NULL, 30, 30, 5, 'admin', %s, %s, 'ws_test', 'cat_test')"
            " ON CONFLICT (id) DO NOTHING",
            (SEED_FLOW_ID, "DTO 流程", SEED_STAMP, SEED_STAMP),
        ),
        (
            "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind,"
            " trace_id, started_at, flow_owner, workspace_id)"
            " VALUES (%s, %s, 'v1', 'run_dto', 'succeeded', 'cron', 'trace-dto', %s,"
            " 'admin', 'ws_test') ON CONFLICT (id) DO NOTHING",
            (SEED_EXECUTION_ID, SEED_FLOW_ID, SEED_STAMP),
        ),
    )
    with psycopg.connect(dsn) as conn:
        for sql, params in statements:
            conn.execute(sql, params)
        conn.commit()


def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


# --------------------------------------------------------------------------- #
# 非精确域：文档必需键 ⊆ 返回键集 + 无凭据
# --------------------------------------------------------------------------- #


def test_datasource_list_dto_keeps_contract_fields_and_no_credentials(api_db: str) -> None:
    """契约 :745-749 的 12 个字段必须在；凭据任何形态都不许回传（:752）。"""
    _run(api_db, _scenario_datasource_list)

    # 反向确认「没有凭据」不是空转：口令确实进了库、且是以密文列存的（`v1:` 前缀）。
    with psycopg.connect(api_db) as conn:
        row = conn.execute(
            "SELECT cred_cipher FROM dfc_datasource WHERE name = %s", ("DTO 订单库",)
        ).fetchone()
    assert row is not None, "数据源没有落库"
    cipher = str(row[0] or "")
    assert cipher.startswith("v1:"), cipher
    assert DS_PASSWORD not in cipher


async def _scenario_datasource_list(api) -> None:
    token = await api.ready_token()
    created = await api.post(
        "/datasources",
        token=token,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, 
            "name": "DTO 订单库",
            "type": "postgresql",
            "config": dict(DS_CONFIG),
            "credentials": {"password": DS_PASSWORD},
        },
    )
    assert created.status == 201, created.raw

    listing = await api.get("/datasources", token=token)
    assert listing.status == 200, listing.raw
    assert isinstance(listing.data, list) and len(listing.data) == 1
    item = listing.data[0]
    _assert_required_subset(
        item, DATASOURCE_ITEM_KEYS, what="数据源列表项", design_ref="契约 :745-749"
    )
    # 非精确域：文档未声明闭集，允许新增非敏感字段（workspace_id/category_id/revision 等）
    # —— 这里不断言它们的值，只证明「必需键都在」且「没有凭据」。
    _assert_no_credential_material(item, listing, what="数据源列表项")

    detail = await api.get(f"/datasources/{created.data['id']}", token=token)
    assert detail.status == 200, detail.raw
    _assert_required_subset(
        detail.data, DATASOURCE_ITEM_KEYS, what="数据源详情", design_ref="契约 :745-749"
    )
    assert {"config", "capabilities"} <= set(detail.data), set(detail.data)
    _assert_no_credential_material(detail.data, detail, what="数据源详情")


def test_model_list_dto_keeps_contract_fields(api_db: str) -> None:
    """契约 :875：列表是模型头 10 键，且不含 nodes/edges（有界的列表响应）。"""
    support.run(lambda: _seed(api_db))
    _run(api_db, _scenario_model_list)


async def _scenario_model_list(api) -> None:
    token = await api.ready_token()
    listing = await api.get("/models", token=token)
    assert listing.status == 200, listing.raw
    items = {item["id"]: item for item in listing.data}
    assert SEED_MODEL_ID in items, sorted(items)
    item = items[SEED_MODEL_ID]
    _assert_required_subset(item, MODEL_ITEM_KEYS, what="模型列表项", design_ref="契约 :875")
    assert "nodes" not in item and "edges" not in item, "契约 :875 明写列表不含 nodes/edges"
    _assert_no_credential_material(item, listing, what="模型列表项")


def test_flow_list_dto_keeps_contract_fields(api_db: str) -> None:
    """契约 :1016：流程列表项 9 键。"""
    support.run(lambda: _seed(api_db))
    _run(api_db, _scenario_flow_list)


async def _scenario_flow_list(api) -> None:
    token = await api.ready_token()
    listing = await api.get("/flows", token=token)
    assert listing.status == 200, listing.raw
    items = {item["id"]: item for item in listing.data}
    assert SEED_FLOW_ID in items, sorted(items)
    _assert_required_subset(items[SEED_FLOW_ID], FLOW_ITEM_KEYS, what="流程列表项", design_ref="契约 :1016")
    _assert_no_credential_material(items[SEED_FLOW_ID], listing, what="流程列表项")


def test_execution_list_dto_keeps_contract_fields(api_db: str) -> None:
    """契约 :1161：执行列表项 14 键，status 只取 :1160 的四值。"""
    support.run(lambda: _seed(api_db))
    _run(api_db, _scenario_execution_list)


async def _scenario_execution_list(api) -> None:
    token = await api.ready_token()
    listing = await api.get("/executions", token=token)
    assert listing.status == 200, listing.raw
    # 列表是分页信封（契约 :1157 带 page/size 查询参数）
    assert {"items", "total", "page", "size"} <= set(listing.data), set(listing.data)
    items = {item["id"]: item for item in listing.data["items"]}
    assert SEED_EXECUTION_ID in items, sorted(items)
    item = items[SEED_EXECUTION_ID]
    _assert_required_subset(item, EXECUTION_ITEM_KEYS, what="执行列表项", design_ref="契约 :1161")
    assert item["status"] in EXECUTION_STATUSES, item["status"]
    _assert_no_credential_material(item, listing, what="执行列表项")


def test_sensitive_key_scan_catches_nested_leaks() -> None:
    """自检：敏感键扫描必须能抓到嵌套泄漏，否则上面几条断言等于恒真。"""
    payload = {"data": [{"id": "x", "conn": {"os_password_cipher": "v1:abc"}}]}
    leaked = [
        path
        for path, key in _walk_keys(payload)
        if any(part in key.lower() for part in SENSITIVE_KEY_PARTS)
    ]
    assert leaked == ["$.data[0].conn.os_password_cipher"], leaked


# --------------------------------------------------------------------------- #
# 精确闭集：算子列表 / 分类树
# --------------------------------------------------------------------------- #


def test_operator_list_dto_is_exact_key_set(api_db: str) -> None:
    """契约 :931：每项恰好 9 键（精确闭集，context 与 D-200 :38）。"""
    _run(api_db, _scenario_operator_list)


async def _scenario_operator_list(api) -> None:
    token = await api.ready_token()
    # 契约 §9.3.1：列表回 `{items,total,page,size}` 信封，DTO 闭集只看 `items`。
    listing = await api.get("/operators?size=200", token=token)
    assert listing.status == 200, listing.raw
    assert isinstance(listing.data["items"], list) and listing.data["items"]
    for item in listing.data["items"]:
        _assert_exact_keys(item, OPERATOR_ITEM_KEYS, what=f"算子列表项 {item.get('op')}", design_ref="契约 :931")
