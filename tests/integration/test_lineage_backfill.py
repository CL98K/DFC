"""字段级血缘回填集成测试（架构 §6.3.7 + 接口契约 §9.8）。

覆盖六件事：

1. `release 快照 + 包 manifest + 数据源列` → `dfc_lineage_field` 有行，且
   `out_field` / `src_table` / `src_field` / `kind` 对得上；
2. 静态解析不出来的算子只登记 `dfc_lineage_unknown`，`reason` 说得清为什么；
3. 重复回填幂等（先删后插 + `release` 范围，不会越跑越多，也不重复删）；
4. `GET /lineage?model=...` 的 `summary.fields` 从 0 变正、`fields[]` 非空；
5. `GET /lineage/tables` 不含平台自己的表（`dfc_*` / `task_state`）；
6. 构建成功后 `dfc_model` 的 `version` / `status` 已推进（`publish_package` 同事务回填）。

造数方式与 `tests/integration/test_lineage_api.py` 一致：全部 SQL 直插，只有第 6 条
真跑 `build_consumer.publish_package`。
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable

import psycopg

import dfc.web.routes as web_routes
from dfc.common import timeutil
import support
from dfc.runtime.worker import build_consumer, finalize
import functools
from rt_ports import PORTS

_finalize_execution = functools.partial(finalize.finalize_execution, ports=PORTS)
from dfc.services.lineage import writer
from dfc.services.publication import gate
from dfc.store.pg import Database
from dfc.web.handlers import lineage as lineage_handler
from dfc.web.handlers.ext import lineage_ops

FLOW_ID = "flw_bf"
RELEASE = "v1"
RELEASE_ID = f"{FLOW_ID}@{RELEASE}"
MODEL_ID = "mdl_bf"
MODEL_VERSION = "v1"
MODEL_REF = f"{MODEL_ID}@{MODEL_VERSION}"
DS_ID = "ds_erp"
DW_ID = "ds_dw"
EXEC_ID = "exe_bf_1"
NOW = "2026-11-20 09:00:00"


def _install_routes() -> None:
    """把血缘路由插到兜底规则之前（与 test_lineage_api.py 同样的桥接）。

    `dfc/web/routes.py` 已合并血缘 handler 时这段会自动跳过（模式已存在）。
    """
    existing = {pattern for pattern, _handler in web_routes.ROUTES}
    extra = [
        (pattern, handler)
        for pattern, handler in [*lineage_handler.ROUTES, *lineage_ops.ROUTES]
        if pattern not in existing
    ]
    if not extra:
        return
    index = len(web_routes.ROUTES)
    for position, (_pattern, handler) in enumerate(web_routes.ROUTES):
        if handler.__name__ == "ApiNotFoundHandler":
            index = position
            break
    web_routes.ROUTES[index:index] = extra


_install_routes()


# ---------------------------------------------------------------------------
# 造数
# ---------------------------------------------------------------------------
def _snapshot() -> dict:
    """冻结的 release 快照：extract → transform → load 三步。"""
    return {
        "release_id": RELEASE,
        "flow_id": FLOW_ID,
        "flow_name": "血缘回填流程",
        "snapshot_version": 1,
        "nodes": [
            {
                "step_id": "s1",
                "name": "抽取-订单",
                "kind": "extract",
                "read": {
                    "ds_id": DS_ID,
                    "table": "erp.orders",
                    "sql": "select order_no, amount from erp.orders",
                },
            },
            {
                "step_id": "s3",
                "name": "融合-订单宽表",
                "kind": "transform",
                "model_ref": MODEL_REF,
                "inputs": [{"from": "s1", "role": "stream"}],
            },
            {
                "step_id": "s5",
                "name": "装载-宽表",
                "kind": "load",
                "inputs": [{"from": "s3", "role": "stream"}],
                "write": {
                    "ds_id": DW_ID,
                    "table": "dwd.order_wide",
                    "mode": "append",
                    "mapping": {
                        "order_no": "order_no",
                        "amount": "amount",
                        "flag": "flag",
                        "customer_name": "customer_name",
                    },
                },
            },
        ],
        "edges": [
            {"from": "s1", "to": "s3", "role": "stream"},
            {"from": "s3", "to": "s5", "role": "stream"},
        ],
    }


def _manifest() -> dict:
    """包 manifest：direct 改名、lookup 关联维表、expr 派生、expand 展开（1:N）。"""
    return {
        "format": "dfc.dcg.frozen.v1",
        "model_id": MODEL_ID,
        "target_version": MODEL_VERSION,
        "steps": {
            "t1": {
                "step_id": "t1",
                "node_id": "op1",
                "node_type": "transform",
                "operators": [
                    {"op": "direct", "from": "order_no", "to": "order_no"},
                    {
                        "op": "lookup",
                        "to": "customer_name",
                        "base": "erp",
                        "table": "customers",
                        "key": "order_no",
                        "column": "name",
                        "type": "string(32)",
                    },
                    {"op": "expr", "to": "flag", "type": "string(8)", "expr": "$.order_no"},
                    {"op": "expand", "field": "amount"},
                ],
            }
        },
    }


def _seed(dsn: str) -> None:
    """一份最小但完整的业务数据：数据源 / 表列 / 模型 / 流程 / release 快照 / 包 / 执行。"""
    snapshot = json.dumps(_snapshot(), ensure_ascii=False, sort_keys=True)
    manifest = json.dumps(_manifest(), ensure_ascii=False, sort_keys=True)
    fp = "a" * 64
    statements: list[tuple[str, tuple]] = [
        (
            "INSERT INTO dfc_datasource (id, name, type, type_label, host, db_name, db_user,"
            " cred_cipher, status, table_count, last_probe, remark, created_at, updated_at, workspace_id, category_id)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, %s, %s, %s, 'ws_test', 'cat_test')",
            (
                DS_ID,
                "ERP 主库",
                "mysql",
                "MySQL",
                "10.0.0.1",
                "erp",
                "reader",
                "cipher",
                "connected",
                5,
                "",
                NOW,
                NOW,
            ),
        ),
        (
            "INSERT INTO dfc_datasource (id, name, type, type_label, host, db_name, db_user,"
            " cred_cipher, status, table_count, last_probe, remark, created_at, updated_at, workspace_id, category_id)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, %s, %s, %s, 'ws_test', 'cat_test')",
            (
                DW_ID,
                "数仓",
                "postgresql",
                "PostgreSQL",
                "10.0.0.2",
                "dw",
                "writer",
                "cipher",
                "connected",
                1,
                "",
                NOW,
                NOW,
            ),
        ),
    ]
    # 表清单：业务表 + 两张平台内部表（后者必须不出现在 /lineage/tables 里）
    for ds_id, table, schema, comment in (
        (DS_ID, "orders", "erp", "订单主表"),
        (DS_ID, "customers", "erp", "客户主表"),
        (DS_ID, "dfc_alert", "public", "平台告警"),
        (DS_ID, "task_state", "public", "分布式任务状态"),
        (DW_ID, "order_wide", "dwd", "订单宽表"),
    ):
        statements.append(
            (
                "INSERT INTO dfc_ds_table (ds_id, table_name, schema_name, comment, row_est,"
                " primary_key, probed_at) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                (ds_id, table, schema, comment, 1000, "", NOW),
            )
        )
    # 列清单：extract 的源表、lookup 的维表、load 的目标表
    for ds_id, schema, table, columns in (
        (DS_ID, "erp", "orders", (("order_no", "string(32)"), ("amount", "decimal(12,2)"), ("pay_time", "datetime"))),
        (DS_ID, "erp", "customers", (("customer_id", "string(32)"), ("name", "string(32)"))),
        (DW_ID, "dwd", "order_wide", (("order_no", "string(32)"), ("amount", "decimal(12,2)"), ("flag", "string(8)"), ("customer_name", "string(32)"))),
    ):
        for ordinal, (col, dtype) in enumerate(columns, start=1):
            statements.append(
                (
                    "INSERT INTO dfc_ds_column (ds_id, schema_name, table_name, ordinal,"
                    " col_name, data_type, nullable, key_kind, comment)"
                    " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    (ds_id, schema, table, ordinal, col, dtype, 1, "", ""),
                )
            )
    statements.extend(
        [
            (
                "INSERT INTO dfc_model (id, name, version, draft_revision, status, owner,"
                " descr, created_at, updated_at, workspace_id, category_id)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'ws_test', 'cat_test')",
                (MODEL_ID, "血缘回填模型", "v0", 1, "draft", "admin", "血缘回填", NOW, NOW),
            ),
            (
                "INSERT INTO dfc_model_version (model_id, version, status, owner, note,"
                " build_id, created_at, workspace_id) VALUES (%s, %s, %s, %s, %s, %s, %s, 'ws_test')",
                (MODEL_ID, MODEL_VERSION, "building", "pytest", "", "bld_seed", NOW),
            ),
            (
                "INSERT INTO dfc_flow (id, name, status, release, cron, owner, created_at,"
                " updated_at, workspace_id, category_id) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'ws_test', 'cat_test')",
                (FLOW_ID, "血缘回填流程", "published", RELEASE, "0 2 * * *", "admin", NOW, NOW),
            ),
            (
                "INSERT INTO dfc_flow_step (flow_id, step_id, name, kind, model_ref, x, y, w, h)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (FLOW_ID, "s1", "抽取-订单", "extract", None, 100, 100, 200, 100),
            ),
            (
                "INSERT INTO dfc_flow_step (flow_id, step_id, name, kind, model_ref, x, y, w, h)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (FLOW_ID, "s3", "融合-订单宽表", "transform", MODEL_REF, 300, 100, 200, 100),
            ),
            (
                "INSERT INTO dfc_flow_step (flow_id, step_id, name, kind, model_ref, x, y, w, h)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (FLOW_ID, "s5", "装载-宽表", "load", None, 500, 100, 200, 100),
            ),
            (
                "INSERT INTO dfc_flow_edge (flow_id, edge_id, from_step, to_step, role)"
                " VALUES (%s, %s, %s, %s, %s)",
                (FLOW_ID, "e1", "s1", "s3", "stream"),
            ),
            (
                "INSERT INTO dfc_flow_edge (flow_id, edge_id, from_step, to_step, role)"
                " VALUES (%s, %s, %s, %s, %s)",
                (FLOW_ID, "e2", "s3", "s5", "stream"),
            ),
            (
                "INSERT INTO dfc_flow_step_input (flow_id, step_id, from_step, role)"
                " VALUES (%s, %s, %s, %s)",
                (FLOW_ID, "s3", "s1", "stream"),
            ),
            (
                "INSERT INTO dfc_flow_step_input (flow_id, step_id, from_step, role)"
                " VALUES (%s, %s, %s, %s)",
                (FLOW_ID, "s5", "s3", "stream"),
            ),
            (
                "INSERT INTO dfc_flow_release (flow_id, release, status, owner, snapshot_json,"
                " created_at, workspace_id) VALUES (%s, %s, %s, %s, %s, %s, 'ws_test')",
                (FLOW_ID, RELEASE, "published", "admin", snapshot, NOW),
            ),
            (
                "INSERT INTO dfc_package (model_id, version, status, package_ref, manifest_json,"
                " fp_source, fp_package, fp_env, built_at, built_by)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    MODEL_ID,
                    MODEL_VERSION,
                    "built",
                    f"{MODEL_ID}/{MODEL_VERSION}",
                    manifest,
                    fp,
                    fp,
                    fp,
                    NOW,
                    "pytest",
                ),
            ),
            (
                "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind,"
                " trace_id, started_at, flow_owner, workspace_id)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'ws_test')",
                (EXEC_ID, FLOW_ID, RELEASE, "run_bf_1", "running", "cron", "trace-bf", NOW, "admin"),
            ),
        ]
    )
    with psycopg.connect(dsn) as conn:
        for sql, params in statements:
            conn.execute(sql, params)
        conn.commit()


# ---------------------------------------------------------------------------
# 辅助
# ---------------------------------------------------------------------------
def _fetch(dsn: str, sql: str, params: tuple = ()) -> list[tuple]:
    with psycopg.connect(dsn) as conn:
        return conn.execute(sql, params).fetchall()


def _count(dsn: str, table: str) -> int:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(f"SELECT count(*) FROM {table}").fetchone()
    return int(row[0])


def _backfill(dsn: str, *, by_execution: bool = False) -> dict:
    async def wrapper() -> dict:
        db = Database(dsn, name="lineage-backfill", min_size=1, max_size=2)
        await db.open()
        try:
            if by_execution:
                return await writer.backfill_for_execution(db, EXEC_ID)
            return await writer.backfill_release(db, flow_id=FLOW_ID, release=RELEASE)
        finally:
            await db.close()

    return support.run(wrapper)


def _api(api_db: str, scenario: Callable[[support.Api], Awaitable[None]]) -> None:
    """起真实 HTTP 服务跑一段 scenario。

    `ready_token()` 会强制改密（口令只对第一次登录有效），所以一个用例里的所有请求
    必须落在同一个会话里，不能每次请求都重新起服务。
    """

    async def main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(main)


class _Compiled:
    """`publish_package` 只用到这三个成员；这里给最小替身，避免拉起整条构建链。"""

    def __init__(self) -> None:
        self.package_id = "pkg_bf_v1"
        self.fingerprints = {
            "fp_source": "a" * 64,
            "fp_package": "b" * 64,
            "fp_env": "c" * 64,
        }

    def to_json(self) -> dict:
        return {
            "format": "dfc.dcg.frozen.v1",
            "model_id": MODEL_ID,
            "target_version": MODEL_VERSION,
            "steps": {},
        }


# ---------------------------------------------------------------------------
# 1. 血缘落库
# ---------------------------------------------------------------------------
def test_backfill_release_writes_field_rows(api_db: str) -> None:
    _seed(api_db)
    stats = _backfill(api_db)

    assert stats["release_id"] == RELEASE_ID
    assert stats["steps"] == 3
    assert stats["fields"] == 8
    assert stats["unknown"] == 2

    rows = _fetch(
        api_db,
        "SELECT step_id, out_field, source_kind, src_ds_id, src_table, src_field, expr, kind"
        " FROM dfc_lineage_field WHERE release_id = %s ORDER BY step_id ASC, out_field ASC",
        (RELEASE_ID,),
    )
    index = {(row[0], row[1]): row for row in rows}

    extract = index[("s1", "s1.order_no")]
    assert extract[2] == "field"
    assert extract[3] == DS_ID
    assert extract[4] == "erp.orders"
    assert extract[5] == "order_no"
    assert extract[7] == "direct"

    # 中间 step 往上游 step 的标签上挂，靠 `src_table.src_field` 与上游 `out_field` 对齐
    transform = index[("s3", "s3.order_no")]
    assert transform[4] == "s1"
    assert transform[5] == "order_no"

    lookup = index[("s3", "s3.customer_name")]
    assert lookup[3] == DS_ID
    assert lookup[4] == "erp.customers"
    assert lookup[5] == "name"
    assert lookup[7] == "lookup"

    load = index[("s5", "dwd.order_wide.order_no")]
    assert load[4] == "s3"
    assert load[5] == "order_no"
    assert load[7] == "direct"

    # 纪律：宁可少一条线，不能多一条错线——expand 打散的字段不产 field 行
    outs = {row[1] for row in rows}
    assert "s3.amount" not in outs
    assert "dwd.order_wide.amount" not in outs


def test_backfill_records_unknown_with_reason(api_db: str) -> None:
    _seed(api_db)
    _backfill(api_db)

    rows = _fetch(
        api_db,
        "SELECT step_id, field_name, reason FROM dfc_lineage_unknown"
        " WHERE release_id = %s ORDER BY step_id ASC, field_name ASC",
        (RELEASE_ID,),
    )
    assert [(row[0], row[1]) for row in rows] == [("s3", "amount"), ("s5", "amount")]
    for _step, _field, reason in rows:
        assert reason and reason.strip()
        assert reason == writer.REASON_EXPAND


def test_unknown_operator_is_recorded_not_guessed() -> None:
    """静态解析不了的算子：只登记 unknown，不编一条假线。"""
    manifest = {
        "steps": {
            "t1": {
                "step_id": "t1",
                "operators": [{"op": "python_udf", "code": "def transform(row): ..."}],
            }
        }
    }
    columns = [
        {
            "ds_id": DS_ID,
            "schema_name": "erp",
            "table_name": "orders",
            "col_name": "order_no",
            "ordinal": 1,
        },
        {
            "ds_id": DS_ID,
            "schema_name": "erp",
            "table_name": "orders",
            "col_name": "amount",
            "ordinal": 2,
        },
    ]
    rows, unknown = writer.plan_release(
        snapshot=_snapshot(),
        manifests={MODEL_REF: manifest},
        columns=columns,
        base_ds={},
    )

    # extract 那一步还是能解析出来的
    assert sorted(row["out_field"] for row in rows) == ["s1.amount", "s1.order_no"]
    reasons = {
        item["field_name"]: item["reason"] for item in unknown if item["step_id"] == "s3"
    }
    assert set(reasons) == {"order_no", "amount"}
    for reason in reasons.values():
        assert "静态无法解析" in reason
        assert "python_udf" in reason


# ---------------------------------------------------------------------------
# 3. 幂等
# ---------------------------------------------------------------------------
def test_backfill_release_is_idempotent(api_db: str) -> None:
    _seed(api_db)
    first = _backfill(api_db)
    counts_after_first = (_count(api_db, "dfc_lineage_field"), _count(api_db, "dfc_lineage_unknown"))

    # 第二次走执行入口（finalize 用的就是它），行数必须不变
    second = _backfill(api_db, by_execution=True)
    counts_after_second = (
        _count(api_db, "dfc_lineage_field"),
        _count(api_db, "dfc_lineage_unknown"),
    )

    assert first == second
    assert counts_after_first == (8, 2)
    assert counts_after_second == counts_after_first


# ---------------------------------------------------------------------------
# 4. 接口：/lineage 从 0 变正
# ---------------------------------------------------------------------------
def test_lineage_graph_comes_from_backfill(api_db: str) -> None:
    _seed(api_db)
    path = f"/lineage?model={MODEL_ID}"

    async def scenario(api: support.Api) -> None:
        token = await api.ready_token()

        before = await api.get(path, token=token)
        assert before.status == 200, before.raw
        assert before.data["summary"]["fields"] == 0
        assert before.data["fields"] == []

        db = Database(api_db, name="lineage-graph", min_size=1, max_size=2)
        await db.open()
        try:
            await writer.backfill_release(db, flow_id=FLOW_ID, release=RELEASE)
        finally:
            await db.close()

        response = await api.get(path, token=token)
        assert response.status == 200, response.raw
        data = response.data
        assert data["model"] == MODEL_ID
        assert data["model_name"] == "血缘回填模型"
        assert data["release"] == RELEASE
        assert data["execution_id"] == EXEC_ID
        assert data["summary"]["fields"] == 8
        assert data["summary"]["steps"] == 3
        assert data["summary"]["sources"] == 4
        assert data["summary"]["unknown"] == 1

        fields = {item["out"]: item for item in data["fields"]}
        assert fields, data["fields"]
        assert fields["dwd.order_wide.order_no"]["src"] == "erp.orders.order_no"
        assert fields["dwd.order_wide.order_no"]["steps"] == "s1 → s3 → s5"
        assert fields["dwd.order_wide.order_no"]["kind"] == "direct"
        assert fields["dwd.order_wide.customer_name"]["src"] == "erp.customers.name"
        assert fields["dwd.order_wide.customer_name"]["kind"] == "lookup"
        assert data["unknown"] == [{"field": "amount", "reason": "expand 展开"}]
        assert [node["step"] for node in data["chain"]] == ["s1", "s3", "s5"]

    _api(api_db, scenario)


# ---------------------------------------------------------------------------
# 5. 接口：/lineage/tables 过滤平台表
# ---------------------------------------------------------------------------
def test_lineage_tables_skips_platform_tables(api_db: str) -> None:
    _seed(api_db)

    async def scenario(api: support.Api) -> None:
        token = await api.ready_token()
        response = await api.get("/lineage/tables", token=token)
        assert response.status == 200, response.raw
        assert response.data == ["dwd.order_wide", "erp.customers", "erp.orders"]
        for label in response.data:
            table = label.split(".")[-1]
            assert not table.startswith("dfc_"), label
            assert table != "task_state", label

    _api(api_db, scenario)


# ---------------------------------------------------------------------------
# 6. 构建成功后模型头版本回填
# ---------------------------------------------------------------------------
def test_publish_package_advances_model_head(api_db: str) -> None:
    _seed(api_db)
    assert _fetch(
        api_db, "SELECT version, status FROM dfc_model WHERE id = %s", (MODEL_ID,)
    ) == [("v0", "draft")]

    stamp = "2026-11-21 10:00:00"

    async def wrapper() -> None:
        db = Database(api_db, name="lineage-publish", min_size=1, max_size=2)
        await db.open()
        try:
            await build_consumer.publish_package(
                db,
                model_id=MODEL_ID,
                version=MODEL_VERSION,
                compiled=_Compiled(),
                package_ref=f"{MODEL_ID}/{MODEL_VERSION}",
                built_by="pytest",
                when=stamp,
            )
        finally:
            await db.close()

    support.run(wrapper)

    # 构建只推进「最近构建版本」；`status` 与线上指针归 promote（契约 §8.3 `:847`）
    assert [
        (version, status, timeutil.fmt(updated_at))
        for version, status, updated_at in _fetch(
            api_db, "SELECT version, status, updated_at FROM dfc_model WHERE id = %s", (MODEL_ID,)
        )
    ] == [("v1", "draft", stamp)]
    assert _fetch(
        api_db,
        "SELECT status, package_ref FROM dfc_model_version WHERE model_id = %s AND version = %s",
        (MODEL_ID, MODEL_VERSION),
    ) == [("built", f"{MODEL_ID}/{MODEL_VERSION}")]
    assert _fetch(
        api_db, "SELECT status FROM dfc_package WHERE model_id = %s AND version = %s",
        (MODEL_ID, MODEL_VERSION),
    ) == [("built",)]

    # 用户可见面：列表接口不该再显示 v0
    async def scenario(api: support.Api) -> None:
        token = await api.ready_token()
        response = await api.get("/lineage/models", token=token)
        assert response.status == 200, response.raw
        assert response.data == [{"id": MODEL_ID, "name": "血缘回填模型", "version": "v1"}]

    _api(api_db, scenario)

# ---------------------------------------------------------------------------
# 7. 挂点：执行成功后收尾自动回填；未成功/回填出错都不能影响收尾
# ---------------------------------------------------------------------------
def _finalize(dsn: str, *, step_status: str, snapshot: str | None = None) -> dict:
    async def wrapper() -> dict:
        db = Database(dsn, name="lineage-finalize", min_size=1, max_size=2)
        await db.open()
        try:
            if snapshot is not None:
                await db.execute(
                    "UPDATE dfc_flow_release SET snapshot_json = %s"
                    " WHERE flow_id = %s AND release = %s",
                    (snapshot, FLOW_ID, RELEASE),
                )
            await db.execute(
                "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, epoch, attempt)"
                " VALUES (%s, %s, %s, %s, 0, 1)",
                (EXEC_ID, "s1", "抽取-订单", step_status),
            )
            return await _finalize_execution(db, EXEC_ID)
        finally:
            await db.close()

    return support.run(wrapper)


def test_finalize_success_backfills_lineage(api_db: str) -> None:
    _seed(api_db)
    assert _count(api_db, "dfc_lineage_field") == 0

    summary = _finalize(api_db, step_status="succeeded")

    assert summary["status"] == "succeeded"
    assert _fetch(
        api_db, "SELECT status FROM dfc_execution WHERE id = %s", (EXEC_ID,)
    ) == [("succeeded",)]
    # 收尾顺手把血缘算出来了：3 个 step、8 条字段行、2 条 unknown（amount 被 expand 打断）
    assert _count(api_db, "dfc_lineage_field") == 8
    assert _count(api_db, "dfc_lineage_unknown") == 2


def test_finalize_failure_does_not_backfill(api_db: str) -> None:
    _seed(api_db)

    summary = _finalize(api_db, step_status="failed")

    assert summary["status"] == "failed"
    assert _count(api_db, "dfc_lineage_field") == 0
    assert _count(api_db, "dfc_lineage_unknown") == 0


def test_finalize_survives_broken_snapshot(api_db: str) -> None:
    """血缘是旁路产物：快照坏掉也只能少线，不能把执行收尾带崩。"""
    _seed(api_db)

    summary = _finalize(api_db, step_status="succeeded", snapshot="{不是 JSON")

    assert summary["status"] == "succeeded"
    assert summary["finalized"] is True
    assert _count(api_db, "dfc_lineage_field") == 0


# ---------------------------------------------------------------------------
# 发布后回填（item 7）
# ---------------------------------------------------------------------------
def _publish_backfill(api_db: str, *, flow_id: str = FLOW_ID, release: str = RELEASE):
    """模拟「release 发布成功之后」那一步：`gate.backfill_flow_lineage`。"""

    async def wrapper():
        db = Database(api_db, name="lineage-publish", min_size=1, max_size=2)
        await db.open()
        try:
            return await gate.backfill_flow_lineage(db, flow_id=flow_id, release=release)
        finally:
            await db.close()

    return support.run(wrapper)


def test_publish_backfills_lineage(api_db: str) -> None:
    """发布一版就把这版的血缘落库，不必等下一次执行收尾。"""
    _seed(api_db)
    assert _count(api_db, "dfc_lineage_field") == 0

    stats = _publish_backfill(api_db)

    assert stats is not None
    assert stats["release_id"] == RELEASE_ID
    assert stats["fields"] == 8
    assert stats["unknown"] == 2
    assert _count(api_db, "dfc_lineage_field") == 8
    assert _count(api_db, "dfc_lineage_unknown") == 2

    # 幂等：重复发布/重放不会把行数翻倍
    again = _publish_backfill(api_db)
    assert again["fields"] == 8
    assert _count(api_db, "dfc_lineage_field") == 8
    assert _count(api_db, "dfc_lineage_unknown") == 2


def test_publish_backfill_never_breaks_publish(api_db: str) -> None:
    """回填是发布后的副产品：这里喂一个不存在的 release，只能安静返回空结果。"""
    _seed(api_db)

    stats = _publish_backfill(api_db, flow_id="flw_nope", release="v9")

    # 要么返回 None，要么返回一份零计数——两种都算「没把发布带崩」
    if stats is not None:
        assert stats["fields"] == 0
        assert stats["unknown"] == 0
    assert _count(api_db, "dfc_lineage_field") == 0


# ---------------------------------------------------------------------------
# 发布后回填失败：库内留可重放的待办意图（审计 B22）
# ---------------------------------------------------------------------------
def _retry_pending(dsn: str) -> dict:
    """跑一次「待办重放」：把库里未完成的回填意图补掉。"""

    async def wrapper() -> dict:
        db = Database(dsn, name="lineage-retry", min_size=1, max_size=2)
        await db.open()
        try:
            return await gate.retry_pending_lineage_backfills(db)
        finally:
            await db.close()

    return support.run(wrapper)


def _pending_events(dsn: str, event_code: str) -> int:
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            "SELECT count(*) FROM dfc_ops_event WHERE event_code = %s", (event_code,)
        ).fetchone()
    return int(row[0])


def test_failed_backfill_leaves_durable_intent(api_db: str, monkeypatch) -> None:
    """回填失败不能只留一行进程日志：库里要有可重放的待办意图。"""
    _seed(api_db)

    def _boom(db, *, flow_id, release):
        raise RuntimeError("解析器崩了")

    monkeypatch.setattr(writer, "backfill_release", _boom)

    assert _publish_backfill(api_db) is None
    assert _count(api_db, "dfc_lineage_field") == 0
    assert _pending_events(api_db, gate.LINEAGE_PENDING_EVENT) == 1


def test_pending_backfill_can_be_retried(api_db: str, monkeypatch) -> None:
    """待办重放一次就把血缘补上；补过之后不再重复出现在待办里。"""
    _seed(api_db)

    def _boom(db, *, flow_id, release):
        raise RuntimeError("解析器崩了")

    monkeypatch.setattr(writer, "backfill_release", _boom)
    assert _publish_backfill(api_db) is None
    monkeypatch.undo()

    assert _retry_pending(api_db) == {"pending": 1, "succeeded": 1, "failed": 0}
    assert _count(api_db, "dfc_lineage_field") == 8
    assert _pending_events(api_db, gate.LINEAGE_DONE_EVENT) == 1
    assert _retry_pending(api_db)["pending"] == 0
