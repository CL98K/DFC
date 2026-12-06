"""A4：数据源域端到端（真实 PG + 真实 HTTP）。

覆盖契约 §8.2 路由表、§9.2 数据源逐接口、§9.2.1 首发 FILE、§9.6.5 数据级归属：
数据源 CRUD 与凭据只进不出、驱动白名单与地址校验、真实连接探测（成功/失败都 200）、
表结构缓存、表预览（columns/rows/truncated/order_by/limit 夹取/stable_order）、
FILE 状态机（staging→uploaded→ready / failed / deleted）与幂等键、审计留痕。

说明：`dfc/web/routes.py` 不在本域写域内，尚未挂载本域路由；这里在测试内把本域
`ROUTES` 插到 `/api/v1/.*` 兜底之前（幂等），保证真实 HTTP 打到真实 handler。
"""

from __future__ import annotations

import asyncio
import hashlib
import importlib.machinery
import importlib.util
import json
import os
import sys
import time
import types
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
import support

from dfc import config
from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.auth import perm
from dfc.services import crypto as crypto_service
from dfc.services.meta import datasource as datasource_service
from dfc.services.meta import drivers
from dfc.services.meta import file_input as file_input_service
from dfc.services.meta import probe as probe_service
from dfc.store.pg import Database
from dfc.web.handlers import file_input as file_input_handlers
from dfc.web.handlers import meta as meta_handlers
from dfc.web.handlers.ext import table_preview as preview_handlers

# --------------------------------------------------------------------------- #
# 夹具辅助：挂载本域路由（routes.py 由 Lead 维护，不在本域写域）
# --------------------------------------------------------------------------- #
DOMAIN_ROUTES = (
    list(meta_handlers.ROUTES)
    + list(file_input_handlers.ROUTES)
    + list(preview_handlers.ROUTES)
)

KEYRING = config.SecretKeyring("k1", bytes(range(32)))

#: `GET /datasources` 的项字段（契约 §9.2：列表、详情、创建/更新回显**共用**目标形状；
#: 不含任何形态的凭据）。
#: `workspace_id`/`category_id`/`revision` 是目录组织的增量键（front 空间切换器 + 统一目录树），
#: 其中 `revision` 就是 `POST /assets/move` 的 `expected_revision` 取值。
#: 契约 §9.2 第 822 行明确「现有扁平 SQL 列表、详情缺 source_class 或列表不含
#: config/capabilities 是待改实现与目标合同的差异」——所以 `source_class`/`config`/
#: `capabilities` 必须在列表项里，不能只在详情里有。
LIST_FIELDS = {
    "id",
    "name",
    "type",
    "type_label",
    "source_class",
    "host",
    "port",
    "db_name",
    "user",
    "status",
    "table_count",
    "last_probe",
    "remark",
    # 回归（列清单「创建时间」）：列表项必须回传创建时间，前端不再自己拼
    "created_at",
    "workspace_id",
    "category_id",
    "category_name",
    "revision",
    "config",
    "capabilities",
}

OBJECT_FIELDS = LIST_FIELDS | {"config", "capabilities"}

PG_CONFIG = {
    "host": "10.0.0.21",
    "port": 3306,
    "db_name": "orders",
    "user": "reader",
    "password": "s3cret-pw",
}


def _mount_routes(monkeypatch) -> None:
    """把本域路由插到 `/api/v1/.*` 兜底之前（重复调用幂等）。"""
    import dfc.app as app_module

    merged = list(DOMAIN_ROUTES)
    for pattern, handler in app_module.ROUTES:
        if (pattern, handler) not in merged:
            merged.append((pattern, handler))
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)
    # 回环白名单是部署项（`DFC_ALLOW_LOOPBACK_TARGETS`）：这里先归零，让「未批准的回环
    # 一律 400」这条断言与跑测试的机器环境无关。需要真连本机库的用例随后用
    # `_allow_loopback` 单独放开（它直接替换策略函数，不受此影响）。
    monkeypatch.setattr(config, "ALLOW_LOOPBACK_TARGETS", (), raising=False)


def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db, keyring=KEYRING) as api:
            await scenario(api, api_db)

    support.run(_main)


def _pg_body(name: str = "订单库", **overrides: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "name": name,
        "type": "postgresql",
        "workspace_id": support.TEST_WORKSPACE_ID,
        "category_id": support.TEST_CATEGORY_ID,
        "config": dict(PG_CONFIG),
        "remark": "只读账号",
    }
    body.update(overrides)
    return body


def _kafka_body(name: str = "事件流") -> dict[str, Any]:
    return {
        "name": name,
        "type": "kafka",
        "workspace_id": support.TEST_WORKSPACE_ID,
        "category_id": support.TEST_CATEGORY_ID,
        "config": {"bootstrap_servers": ["10.0.0.31:9092"], "security_protocol": "PLAINTEXT"},
    }


def _local_pg_config() -> dict[str, Any]:
    """指向本机测试库（用于真连成功的探测 / 预览）。"""
    return {
        "host": "127.0.0.1",
        "port": int(os.environ.get("DFC_PGPORT", "5432")),
        # 必须与 tests/support.py::test_dsn() 指向同一个库，否则预览读的是另一个库（0 行）
        "db_name": os.environ.get("DFC_TEST_DB", "dfc_test"),
        "user": os.environ.get("DFC_PGUSER", "postgres"),
        "password": os.environ["DFC_PGPW"],
    }


def _allow_loopback(monkeypatch) -> None:
    """测试库在 127.0.0.1：放开目标地址白名单（该策略本身另有 400 用例单独断言）。"""
    monkeypatch.setattr(drivers, "assert_allowed_target", lambda host, port=None: None)


def _pin_driver_missing(monkeypatch, *ds_types: str) -> None:
    """把指定类型的「驱动已安装」钉成 False（走「驱动缺失」分支）。

    `drivers.driver_installed` 用 `importlib.util.find_spec` 真探测 site-packages，
    结论随机器漂移（本机为打通 Kafka/MySQL 装过 kafka/redis/pymysql，探测就翻真）。
    用例要验的是「驱动缺失」这条分支的文案与 `ok:false`，不能靠机器恰好没装驱动，
    所以这里替换判定函数；未列出的类型（如 PostgreSQL 的 psycopg，生产硬依赖）仍走
    真实探测，保证同一用例里的「真实连接失败」分支不会被一起改掉。
    """
    forced = {item.strip().lower() for item in ds_types}
    real = drivers.driver_installed
    monkeypatch.setattr(
        drivers, "driver_installed", lambda spec: False if spec.key in forced else real(spec)
    )


def _pin_driver_installed(monkeypatch, *ds_types: str) -> None:
    """把指定类型的「驱动已安装」钉成 True（走真实连接分支，不出「驱动缺失」文案）。"""
    forced = {item.strip().lower() for item in ds_types}
    real = drivers.driver_installed
    monkeypatch.setattr(
        drivers, "driver_installed", lambda spec: True if spec.key in forced else real(spec)
    )


def _install_fake_kafka(monkeypatch) -> None:
    """在当前进程里伪造一个已装的 `kafka` 模块（只为验证正向分支，不连任何东西）。

    `_pin_driver_installed` 只改 `drivers.driver_installed` 的判定，驱动探测判定通过后
    真正干活的是 connector：`dfc/runtime/connectors/kafka.py:38 _kafka_module()` 会自己
    `import kafka`，本机没装 kafka-python 时这里仍会抛 driver_missing——于是「已安装」
    正向分支永远测不到。用 sys.modules 造一个模块（先例：
    tests/integration/test_node_windows_chain.py:86-97 的 `_install_fake_winrm`），
    让 `KafkaAdminClient` 构造时抛一个不含目标地址的普通异常：探测结果仍是
    `ok:false` + 「连接失败：」前缀，但失败原因来自上游而不是「未安装驱动」。
    """

    class _FakeKafkaAdminClient:
        def __init__(self, **kwargs: Any) -> None:
            raise RuntimeError("NoBrokersAvailable: 无法连接任何一个 broker")

    module = types.ModuleType("kafka")
    module.__spec__ = importlib.machinery.ModuleSpec("kafka", loader=None)
    module.KafkaAdminClient = _FakeKafkaAdminClient  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "kafka", module)


async def _fetch_all(dsn: str, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    db = Database(dsn, name="dfc-test-meta", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.fetch_all(sql, params)
    finally:
        await db.close()


async def _fetch_one(dsn: str, sql: str, params: tuple = ()) -> dict[str, Any] | None:
    rows = await _fetch_all(dsn, sql, params)
    return rows[0] if rows else None


async def _stored_credentials(dsn: str, ds_id: str) -> dict[str, str]:
    """读出落库密文并解密（AES-GCM 每次重打包 nonce 不同，只能比对明文）。"""
    row = await _fetch_one(dsn, "SELECT cred_cipher FROM dfc_datasource WHERE id = %s", (ds_id,))
    assert row is not None
    return crypto_service.unpack_credentials(KEYRING, ds_id, row["cred_cipher"])


async def _execute(dsn: str, sql: str, params: tuple = ()) -> None:
    db = Database(dsn, name="dfc-test-meta", min_size=1, max_size=2)
    await db.open()
    try:
        await db.execute(sql, params)
    finally:
        await db.close()


async def _execute_rowcount(dsn: str, sql: str, params: tuple = ()) -> int:
    """执行写语句并返回受影响行数 —— 迁移回填的「重复执行不再改动」断言要用。"""
    db = Database(dsn, name="dfc-test-meta", min_size=1, max_size=2)
    await db.open()
    try:
        return await db.execute(sql, params)
    finally:
        await db.close()


async def _upload(api: support.Api, path: str, data: bytes, token: str) -> tuple[int, Any]:
    """PUT 原始字节（`support.Api.request` 只发 JSON，这里直接走底层 client）。"""
    url = api.base_url + "/api/v1" + path
    resp = await api._client.fetch(
        url,
        method="PUT",
        body=data,
        headers={
            "Accept": "application/json",
            "Content-Type": "application/octet-stream",
            "Authorization": "Bearer " + token,
        },
        raise_error=False,
    )
    raw = resp.body.decode("utf-8", "replace") if resp.body else ""
    return resp.code, (json.loads(raw) if raw else None)


async def _wait_state(
    api: support.Api, path: str, token: str, wanted: str, *, timeout: float = 60.0
) -> dict[str, Any]:
    """按 `status_url` 轮询到目标状态。

    `complete` / 删除都是「202 受理 + 后台推进」（契约 §9.2.1），结果只能轮询取；
    这里真的等待后台任务跑完，而不是假定它在请求内已完成。
    """
    deadline = time.monotonic() + timeout
    while True:
        resp = await api.get(path, token=token)
        assert resp.status == 200, resp.raw
        if resp.data["state"] == wanted:
            return resp.data
        assert time.monotonic() < deadline, f"{path} 未在 {timeout}s 内到达 {wanted}：{resp.data}"
        await asyncio.sleep(0.02)


# --------------------------------------------------------------------------- #
# 1. 权限归属 + CRUD + 凭据只进不出
# --------------------------------------------------------------------------- #
async def _scenario_crud(api: support.Api, dsn: str) -> None:
    anonymous = await api.get("/datasources")
    assert anonymous.status == 401, anonymous.raw
    assert anonymous.err == "auth.required"

    admin = await api.ready_token()
    created = await api.post("/datasources", token=admin, body=_pg_body())
    assert created.status == 201, created.raw
    ds = created.data
    assert OBJECT_FIELDS <= set(ds), set(ds)
    assert ds["name"] == "订单库" and ds["type"] == "postgresql"
    assert isinstance(ds["type_label"], str) and ds["type_label"]
    assert ds["host"] == "10.0.0.21" and ds["port"] == 3306
    assert ds["db_name"] == "orders" and ds["user"] == "reader"
    assert ds["status"] == "unknown" and ds["table_count"] == 0
    assert ds["remark"] == "只读账号"
    # 凭据只进不出：连「已设置」都不提示
    for forbidden in ("credentials", "cred_cipher", "password"):
        assert forbidden not in ds, forbidden
    assert "s3cret-pw" not in created.raw
    caps = ds["capabilities"]
    assert caps["driver_installed"] is True
    assert caps["can_read"] is True and caps["can_write"] is True
    assert caps["stable_order"] is True
    assert caps["checkpoint_kind"] == "key"
    assert caps["block_atomic"] is True
    ds_id = ds["id"]

    # 0034：(workspace_id, name) 在未删除行上唯一（ux_datasource_workspace_name_live）
    dup_name = await api.post("/datasources", token=admin, body=_pg_body())
    assert dup_name.status == 409, dup_name.raw
    assert dup_name.err == "datasource.name_taken", "同空间重名数据源必须 409，不能 500"

    listing = await api.get("/datasources", token=admin)
    assert listing.status == 200
    assert isinstance(listing.data, list) and len(listing.data) == 1
    item = listing.data[0]
    assert set(item) == LIST_FIELDS, set(item) ^ LIST_FIELDS
    assert item["id"] == ds_id and item["host"] == "10.0.0.21" and item["port"] == 3306
    # 契约 §9.2：列表项也走目标形状——类别由驱动登记派生（不从旧 SQL 字段猜），
    # config 是脱敏配置，capabilities 固定六键且「能力未知不能报 true」。
    # 取值大小写以驱动登记常量（`sql`）为准：`/probe`、工作区导入同口径；
    # 契约示例里写的是展示名 "SQL"，属文档口径待裁决，不在此处改代码迎合。
    assert item["source_class"] == drivers.SOURCE_CLASS_SQL, item["source_class"]
    assert item["config"]["host"] == "10.0.0.21" and item["config"]["db_name"] == "orders"
    assert item["config"].get("password") in (None, "******"), item["config"]
    assert set(item["capabilities"]) == {
        "can_read",
        "can_write",
        "stable_order",
        "checkpoint_kind",
        "block_atomic",
        "driver_installed",
    }, item["capabilities"]
    # 新库创建的项必然有创建时间；响应是墙钟串（可被 timeutil.parse 回读），不是 null
    assert isinstance(item["created_at"], str) and item["created_at"], item["created_at"]
    assert item["created_at"] == timeutil.fmt(timeutil.parse(item["created_at"]))
    assert "s3cret-pw" not in listing.raw and "credentials" not in listing.raw

    detail = await api.get(f"/datasources/{ds_id}", token=admin)
    assert detail.status == 200, detail.raw
    assert detail.data["tables"] == []
    # 详情与列表共用目标形状：source_class 不能只在列表里有
    assert detail.data["source_class"] == drivers.SOURCE_CLASS_SQL, detail.data.get("source_class")
    assert set(detail.data) >= OBJECT_FIELDS, sorted(OBJECT_FIELDS - set(detail.data))
    assert detail.data["config"].get("password") in (None, "******")
    assert "s3cret-pw" not in detail.raw

    missing = await api.get("/datasources/ds_not_there", token=admin)
    assert missing.status == 404 and missing.err == "datasource.not_found"

    # 空间成员是第二道门（契约 §8.2「数据源」+ §9.9.1 统一 404）：normal 不是
    # ws_test 成员 → 列表为空，按 id 取/改/删一律 404 datasource.not_found。
    # 这里必须是 404 而不是 403：403 本身就泄露了「这个 id 存在」（§9.9.1）。
    await api.create_user(admin, "meta_normal", role="normal", password="Normal#2026aa")
    normal = await api.login_token("meta_normal", "Normal#2026aa")
    normal_list = await api.get("/datasources", token=normal)
    assert normal_list.status == 200 and normal_list.data == [], normal_list.raw
    normal_detail = await api.get(f"/datasources/{ds_id}", token=normal)
    assert normal_detail.status == 404, normal_detail.raw
    assert normal_detail.err == "datasource.not_found"
    # 写路径同样先过模块门（normal 出厂持有 `datasource` 模块，模块级不再分动作档），
    # 再在服务层撞成员门：非成员看不到这个空间，于是统一 404 `datasource.not_found`
    # （§9.9.1 不可见按不存在隐藏，403 会泄露这个 id 存在）。
    for rejected in (
        await api.put(f"/datasources/{ds_id}", token=normal, body={"remark": "越权"}),
        await api.delete(f"/datasources/{ds_id}", token=normal),
    ):
        assert rejected.status == 404, rejected.raw
        assert rejected.err == "datasource.not_found"
    # 不可见的空间也不能被确认存在：显式按 workspace_id 过滤同样 404
    normal_ws = await api.get("/datasources?workspace_id=ws_test", token=normal)
    assert normal_ws.status == 404, normal_ws.raw
    assert normal_ws.err == "workspace.not_found"

    # 加入 ws_test 后模块门与成员门都过：GET 200、写也放行（新模型里角色只授
    # `datasource` 一个布尔，不再有「新建 / 修改连接」这类动作档位；动作在空间层
    # 由成员 module_actions 决定，这里直接用 active 成员写库模拟已授权成员）。
    normal_id = (await _fetch_one(dsn, "SELECT id FROM dfc_user WHERE account = %s", ("meta_normal",)))[
        "id"
    ]
    # 成员接口要 S + If-Match 成员集合 + 幂等键，这里只测数据源可见性，直接写库更聚焦
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, revision, added_by,"
        " added_at, module_actions) VALUES ('ws_test', %s, 'active', 1, 'system', now(),"
        " %s::jsonb)"
        " ON CONFLICT (workspace_id, user_id) DO UPDATE SET status = 'active', removed_at = NULL,"
        " module_actions = EXCLUDED.module_actions",
        (normal_id, json.dumps({"datasource": ["read", "create", "update", "delete", "probe"]})),
    )
    # 直写成员行不 bump permission_revision，进程内 perm.gate() 仍持旧快照，需显式失效
    perm.gate().reset()
    member_list = await api.get("/datasources", token=normal)
    assert member_list.status == 200 and len(member_list.data) == 1, member_list.raw
    assert member_list.data[0]["id"] == ds_id
    assert (await api.get(f"/datasources/{ds_id}", token=normal)).status == 200
    # 写入放行：POST 建一个（201）、PUT 改 remark（200）、DELETE 删掉刚建的那个（200）。
    # 这里不删 ds_id —— 后面的探测/审计断言还要用它。
    created_by_member = await api.post("/datasources", token=normal, body=_pg_body("越权库"))
    assert created_by_member.status == 201, created_by_member.raw
    updated_by_member = await api.put(
        f"/datasources/{ds_id}", token=normal, body={"remark": "越权"}
    )
    assert updated_by_member.status == 200, updated_by_member.raw
    assert updated_by_member.data["remark"] == "越权"
    deleted_by_member = await api.delete(
        f"/datasources/{created_by_member.data['id']}", token=normal
    )
    assert deleted_by_member.status == 200, deleted_by_member.raw

    # auditor：契约 §9.9.1 里 AUDITOR 固定只有 `audit` 模块，数据源读写都没有例外，
    # 模块门就先 403（不是「只读放行」的旧角色模型）。
    await api.create_user(admin, "meta_auditor", role="auditor", password="Auditor#2026aa")
    auditor = await api.login_token("meta_auditor", "Auditor#2026aa")
    auditor_read = await api.get("/datasources", token=auditor)
    assert auditor_read.status == 403 and auditor_read.err == "auth.forbidden", auditor_read.raw
    assert auditor_read.data["module_id"] == "datasource", auditor_read.data
    auditor_write = await api.post("/datasources", token=auditor, body=_pg_body("审计库"))
    assert auditor_write.status == 403, auditor_write.raw

    # 测试连接真的会向客户系统发起外部连接（契约 :745 intent=maintenance level=full）：
    # auditor 恒 403 auth.forbidden，且必须在打开连接之前被拒（零外部 I/O、零状态刷新）。
    before_probe = await _fetch_all(dsn, "SELECT id, last_probe, status FROM dfc_datasource")
    auditor_probe = await api.post(f"/datasources/{ds_id}/test", token=auditor)
    assert auditor_probe.status == 403, auditor_probe.raw
    assert auditor_probe.err == "auth.forbidden"
    after_probe = await _fetch_all(dsn, "SELECT id, last_probe, status FROM dfc_datasource")
    assert after_probe == before_probe, (before_probe, after_probe)
    # normal 的「连接 / 探测结构」是 full，可以发起探测（限制在权限矩阵，不在接口）
    assert (await api.post(f"/datasources/{ds_id}/test", token=normal)).status == 200


# --------------------------------------------------------------------------- #
# 2. 创建校验：名称/驱动白名单/地址/必填/跨类字段
# --------------------------------------------------------------------------- #
async def _scenario_validation(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()

    no_name = await api.post(
        "/datasources", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "type": "postgresql", "config": dict(PG_CONFIG)}
    )
    assert no_name.status == 400 and no_name.err == "datasource.name_required"

    blank_name = await api.post(
        "/datasources", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "   ", "type": "postgresql", "config": dict(PG_CONFIG)}
    )
    assert blank_name.status == 400 and blank_name.err == "datasource.name_required"

    bad_type = await api.post(
        "/datasources", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "x", "type": "sqlserver", "config": {}}
    )
    assert bad_type.status == 400 and bad_type.err == "datasource.unsupported_type"

    loopback = await api.post(
        "/datasources",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "本机", "type": "postgresql", "config": {**PG_CONFIG, "host": "127.0.0.1"}},
    )
    assert loopback.status == 400, loopback.raw
    assert loopback.err == "common.bad_param"

    missing_field = await api.post(
        "/datasources",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, 
            "name": "缺库名",
            "type": "postgresql",
            "config": {k: v for k, v in PG_CONFIG.items() if k != "db_name"},
        },
    )
    assert missing_field.status == 400 and missing_field.err == "common.bad_param"

    cross_class = await api.post(
        "/datasources",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, 
            "name": "跨类字段",
            "type": "postgresql",
            "config": {**PG_CONFIG, "bootstrap_servers": ["10.0.0.31:9092"]},
        },
    )
    assert cross_class.status == 400 and cross_class.err == "common.bad_param"

    # 旧版平铺字段仍然兼容
    legacy = await api.post(
        "/datasources",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, 
            "name": "旧版入口",
            "type": "postgresql",
            "config": {"db_name": "orders", "user": "reader"},
            "host": "10.0.0.44",
            "port": 5433,
        },
    )
    assert legacy.status == 201, legacy.raw
    assert legacy.data["host"] == "10.0.0.44" and legacy.data["port"] == 5433

    # 驱动缺失的 MQ 类型仍可登记，但 capabilities 如实反映
    # （「缺失」由用例函数的 `_pin_driver_missing` 钉死，不依赖本机装没装 kafka）
    kafka = await api.post("/datasources", token=admin, body=_kafka_body())
    assert kafka.status == 201, kafka.raw
    assert kafka.data["capabilities"]["driver_installed"] is False
    assert kafka.data["capabilities"]["checkpoint_kind"] == "offset"
    assert kafka.data["host"] == "10.0.0.31" and kafka.data["port"] == 9092
    assert "sasl_password" not in kafka.raw


# --------------------------------------------------------------------------- #
# 3. 修改（保留凭据 / 跨类拒绝）+ 删除（404 / in_use）
# --------------------------------------------------------------------------- #
async def _scenario_update_delete(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    created = await api.post("/datasources", token=admin, body=_pg_body())
    assert created.status == 201, created.raw
    ds_id = created.data["id"]

    before = await _fetch_one(dsn, "SELECT cred_cipher, config FROM dfc_datasource WHERE id = %s", (ds_id,))
    assert before is not None and str(before["cred_cipher"]).startswith("v1:")
    assert crypto_service.unpack_credentials(KEYRING, ds_id, before["cred_cipher"]) == {
        "password": "s3cret-pw"
    }

    renamed = await api.put(
        f"/datasources/{ds_id}", token=admin, body={"name": "订单主库", "remark": "改名"}
    )
    assert renamed.status == 200, renamed.raw
    assert renamed.data["name"] == "订单主库" and renamed.data["remark"] == "改名"
    assert "s3cret-pw" not in renamed.raw
    # 0034：改名撞同空间已有名字 → 409（UPDATE 路径也要落到 datasource.name_taken）
    other = await api.post("/datasources", token=admin, body=_pg_body("占位库"))
    assert other.status == 201, other.raw
    clash = await api.put(f"/datasources/{ds_id}", token=admin, body={"name": "占位库"})
    assert clash.status == 409, clash.raw
    assert clash.err == "datasource.name_taken"
    after_clash = await api.get(f"/datasources/{ds_id}", token=admin)
    assert after_clash.data["name"] == "订单主库", "改名失败不得落库"
    assert (await api.delete(f"/datasources/{other.data['id']}", token=admin)).status == 200
    # 省略 credentials → 保留原凭据（明文不变）
    assert await _stored_credentials(dsn, ds_id) == {"password": "s3cret-pw"}

    kept = await api.put(f"/datasources/{ds_id}", token=admin, body={"credentials": ""})
    assert kept.status == 200, kept.raw
    assert await _stored_credentials(dsn, ds_id) == {"password": "s3cret-pw"}

    merged = await api.put(
        f"/datasources/{ds_id}", token=admin, body={"config": {"db_name": "orders_v2"}}
    )
    assert merged.status == 200, merged.raw
    assert merged.data["db_name"] == "orders_v2"
    assert merged.data["host"] == "10.0.0.21" and merged.data["port"] == 3306
    assert merged.data["status"] == "unknown"

    cross = await api.put(f"/datasources/{ds_id}", token=admin, body={"type": "file"})
    assert cross.status == 400 and cross.err == "common.bad_param"

    missing = await api.put("/datasources/ds_missing", token=admin, body={"remark": "x"})
    assert missing.status == 404 and missing.err == "datasource.not_found"

    removed = await api.delete(f"/datasources/{ds_id}", token=admin)
    assert removed.status == 200 and removed.data is None
    again = await api.delete(f"/datasources/{ds_id}", token=admin)
    assert again.status == 404 and again.err == "datasource.not_found"

    # in_use：被 FILE 输入引用时不允许删除
    holder = await api.post(
        "/datasources", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "被引用库", "type": "postgresql", "config": dict(PG_CONFIG)}
    )
    assert holder.status == 201, holder.raw
    holder_id = holder.data["id"]
    await _execute(
        dsn,
        "INSERT INTO dfc_file_input"
        " (id, ds_id, owner, filename, state, byte_size, sha256, format, compression,"
        "  parse_options, parser_version, storage_ref, created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, %s, %s, 'staging', 3, %s, 'csv', 'none', '{}'::jsonb, 'p', 'ref',"
        "         now(), now(), 'ws_test', 'cat_test')",
        ("fi_blocker", holder_id, "u1", "a.csv", hashlib.sha256(b"abc").hexdigest()),
    )
    blocked = await api.delete(f"/datasources/{holder_id}", token=admin)
    assert blocked.status == 409, blocked.raw
    assert blocked.err == "datasource.in_use"

    # 备份引用也要算（契约 §9.2：恢复/备份引用不隐式级联）：pin 表里 holder_kind='backup'
    await _execute(
        dsn,
        "INSERT INTO dfc_file_input_pin (input_id, holder_kind, holder_id, created_at)"
        " VALUES (%s, 'backup', 'backup_1', now())",
        ("fi_blocker",),
    )
    # 输入已软删 → 不再算「挂着的文件输入」，只剩备份这一条理由，仍然不许删数据源
    await _execute(
        dsn, "UPDATE dfc_file_input SET state = 'deleted' WHERE id = %s", ("fi_blocker",)
    )
    backup_blocked = await api.delete(f"/datasources/{holder_id}", token=admin)
    assert backup_blocked.status == 409 and backup_blocked.err == "datasource.in_use", backup_blocked.raw
    assert "备份" in str(backup_blocked.message), backup_blocked.raw
    assert "文件输入" not in str(backup_blocked.message), backup_blocked.raw

    await _execute(dsn, "DELETE FROM dfc_file_input_pin WHERE input_id = %s", ("fi_blocker",))
    await _execute(dsn, "DELETE FROM dfc_file_input WHERE id = %s", ("fi_blocker",))
    assert (await api.delete(f"/datasources/{holder_id}", token=admin)).status == 200


# --------------------------------------------------------------------------- #
# 3b. 凭据 clear 标志 + expected_revision CAS（契约 §9.2「PUT /datasources/{id}」）
# --------------------------------------------------------------------------- #
async def _scenario_clear_and_cas(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    created = await api.post("/datasources", token=admin, body=_pg_body())
    assert created.status == 201, created.raw
    ds_id = created.data["id"]
    assert created.data["revision"] == 1, created.raw
    assert await _stored_credentials(dsn, ds_id) == {"password": "s3cret-pw"}

    # 1) 省略 credentials / 空串 / clear=false / clear=[] 都**保留**已存口令
    for body in ({"remark": "保留"}, {"credentials": ""}, {"clear": False}, {"clear": []}):
        kept = await api.put(f"/datasources/{ds_id}", token=admin, body=body)
        assert kept.status == 200, kept.raw
        assert await _stored_credentials(dsn, ds_id) == {"password": "s3cret-pw"}, body

    # 2) clear 与 credentials 同时给出 → 400（不允许「清完又设」的含糊语义）
    both = await api.put(
        f"/datasources/{ds_id}",
        token=admin,
        body={"clear": True, "credentials": {"password": "other"}},
    )
    assert both.status == 400 and both.err == "common.bad_param", both.raw

    # 3) 显式 clear=true 真的清空：密文列落成 NULL，不是「空串密文」
    cleared = await api.put(f"/datasources/{ds_id}", token=admin, body={"clear": True})
    assert cleared.status == 200, cleared.raw
    assert "s3cret-pw" not in cleared.raw
    assert (await _fetch_one(dsn, "SELECT cred_cipher FROM dfc_datasource WHERE id = %s", (ds_id,)))[
        "cred_cipher"
    ] is None

    # 清空后仍能重新设置
    reset = await api.put(
        f"/datasources/{ds_id}", token=admin, body={"credentials": {"password": "n3w-pw"}}
    )
    assert reset.status == 200, reset.raw
    assert await _stored_credentials(dsn, ds_id) == {"password": "n3w-pw"}

    # 4) clear 也支持「凭据键数组」形式，语义同为清空已存口令
    listed = await api.put(f"/datasources/{ds_id}", token=admin, body={"clear": ["password"]})
    assert listed.status == 200, listed.raw
    assert await _stored_credentials(dsn, ds_id) == {}
    bad_clear = await api.put(f"/datasources/{ds_id}", token=admin, body={"clear": "yes"})
    assert bad_clear.status == 400 and bad_clear.err == "common.bad_param", bad_clear.raw

    # 5) expected_revision：命中 → 200 且版本 +1；陈旧 → 409 asset.version_conflict 且整笔回滚
    current = (await api.get(f"/datasources/{ds_id}", token=admin)).data["revision"]
    hit = await api.put(
        f"/datasources/{ds_id}",
        token=admin,
        body={"remark": "CAS 命中", "expected_revision": current},
    )
    assert hit.status == 200, hit.raw
    assert hit.data["revision"] == current + 1 and hit.data["remark"] == "CAS 命中"
    stale = await api.put(
        f"/datasources/{ds_id}",
        token=admin,
        body={"remark": "陈旧写入", "expected_revision": current},
    )
    assert stale.status == 409, stale.raw
    assert stale.err == "asset.version_conflict"
    after = (await api.get(f"/datasources/{ds_id}", token=admin)).data
    assert after["remark"] == "CAS 命中" and after["revision"] == current + 1
    # 不给 expected_revision 时仍按旧语义更新，版本单调递增
    bumped = await api.put(f"/datasources/{ds_id}", token=admin, body={"remark": "无 CAS"})
    assert bumped.status == 200 and bumped.data["revision"] == current + 2, bumped.raw

    # 6) expected_revision 形状非法 → 400（不静默忽略）
    for bad in ("abc", -1, True, 1.5):
        invalid = await api.put(f"/datasources/{ds_id}", token=admin, body={"expected_revision": bad})
        assert invalid.status == 400 and invalid.err == "common.bad_param", (bad, invalid.raw)

    # 7) 写路径的空间成员门（权限矩阵里 normal 没有「新建 / 修改连接」，HTTP 层会
    #    先被判 403，所以这里直接打服务层，才能单独验证「非成员 → 404」这一条）
    await api.create_user(admin, "meta_outsider", role="normal", password="Outsider#2026aa")
    outsider = await _fetch_one(dsn, "SELECT id, account, role FROM dfc_user WHERE account = %s", ("meta_outsider",))
    db = Database(dsn, name="dfc-test-meta-authz", min_size=1, max_size=2)
    await db.open()
    try:
        with pytest.raises(ApiError) as invisible:
            await datasource_service.update(
                db, keyring=KEYRING, user=dict(outsider), ds_id=ds_id, body={"remark": "越权"}
            )
        assert invisible.value.err == "datasource.not_found"
        with pytest.raises(ApiError) as invisible_delete:
            await datasource_service.delete(db, user=dict(outsider), ds_id=ds_id)
        assert invisible_delete.value.err == "datasource.not_found"
        assert await datasource_service.list_all(db, user=dict(outsider)) == []
        # 成员之后同一调用不再 404（读得到、改得动）
        await db.execute(
            "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, revision, added_by,"
            " added_at, module_actions) VALUES ('ws_test', %s, 'active', 1, 'system', now(),"
            " %s::jsonb)"
            " ON CONFLICT (workspace_id, user_id) DO UPDATE SET status = 'active', removed_at = NULL,"
            " module_actions = EXCLUDED.module_actions",
            (outsider["id"], json.dumps({"datasource": ["read", "update"]})),
        )
        # 这里走服务层直调（不经过 handler 的 ensure_fresh），需手动让进程内快照重载
        await perm.gate().ensure_fresh(db)
        assert len(await datasource_service.list_all(db, user=dict(outsider))) == 1
        touched = await datasource_service.update(
            db, keyring=KEYRING, user=dict(outsider), ds_id=ds_id, body={"remark": "成员可改"}
        )
        assert touched["remark"] == "成员可改"
    finally:
        await db.close()


# --------------------------------------------------------------------------- #
# 4. 探测失败路径：驱动缺失 / 不可达目标 —— 一律 200 + ok:false
# --------------------------------------------------------------------------- #
async def _scenario_probe_failures(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()

    kafka = await api.post("/datasources", token=admin, body=_kafka_body())
    assert kafka.status == 201, kafka.raw
    result = await api.post(f"/datasources/{kafka.data['id']}/test", token=admin)
    assert result.status == 200, result.raw
    assert result.data["ok"] is False
    assert result.data["latency_ms"] is None
    assert result.data["server_version"] is None
    # 「驱动缺失」分支：讲的是没装驱动，不是连接失败（两者必须能区分开）
    assert "驱动" in result.data["message"]
    assert "未安装" in result.data["message"]
    assert not result.data["message"].startswith("连接失败：")
    assert "kafka" in result.data["message"]

    mongo = await api.post(
        "/datasources",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, 
            "name": "文档库",
            "type": "mongodb",
            "config": {"endpoints": ["10.0.0.32:27017"], "database": "doc", "auth_mode": "none"},
        },
    )
    assert mongo.status == 201, mongo.raw
    redis = await api.post(
        "/datasources",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "缓存", "type": "redis", "config": {"endpoints": ["10.0.0.33:6379"], "auth_mode": "none"}},
    )
    assert redis.status == 201, redis.raw
    for created in (mongo, redis):
        failed = await api.post(f"/datasources/{created.data['id']}/test", token=admin)
        assert failed.status == 200, failed.raw
        assert failed.data["ok"] is False and failed.data["latency_ms"] is None
        assert "驱动" in failed.data["message"]
        assert "未安装" in failed.data["message"]

    # 不可达的 SQL 目标：短超时 + 安全文案（不回显 DSN / 主机 / 异常类名）
    unreachable = await api.post(
        "/datasources",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, 
            "name": "不可达库",
            "type": "postgresql",
            "config": {"host": "10.255.255.1", "port": 5432, "db_name": "ghost", "user": "ghost"},
        },
    )
    assert unreachable.status == 201, unreachable.raw
    probe_failed = await api.post(f"/datasources/{unreachable.data['id']}/test", token=admin)
    assert probe_failed.status == 200, probe_failed.raw
    assert probe_failed.data["ok"] is False
    assert probe_failed.data["latency_ms"] is None
    assert probe_failed.data["message"].startswith("连接失败：")
    # PostgreSQL 的 psycopg 是生产硬依赖，这条分支走的是**真实连接失败**，
    # 不能被「驱动缺失」文案冒充（否则两条失败路径就分不清了）
    assert "驱动" not in probe_failed.data["message"]
    for leak in ("Traceback", "psycopg", "OperationalError", "10.255.255.1", "ghost"):
        assert leak not in probe_failed.data["message"], leak

    detail = await api.get(f"/datasources/{unreachable.data['id']}", token=admin)
    assert detail.data["status"] == "error"

    audits = await _fetch_all(
        dsn, "SELECT action, result FROM dfc_audit WHERE action = %s", ("测试连接",)
    )
    assert len(audits) >= 4, audits
    assert {row["result"] for row in audits} == {"error"}


# --------------------------------------------------------------------------- #
# 4b. 驱动已安装的正向分支：capabilities 如实为 True，探测去真连客户源
# --------------------------------------------------------------------------- #
async def _scenario_probe_driver_installed(api: support.Api, dsn: str) -> None:
    """「驱动已安装」必须与「驱动缺失」可区分。

    同一个 Kafka 登记项，在驱动可用时 `capabilities.driver_installed` 为 True，
    且 `POST /test` 走真实连接路径——失败文案来自上游（「连接失败：…」），
    不是「服务端未安装 … 驱动」。这样两条失败路径的文案不会互相冒充。
    """
    admin = await api.ready_token()

    kafka = await api.post("/datasources", token=admin, body=_kafka_body())
    assert kafka.status == 201, kafka.raw
    caps = kafka.data["capabilities"]
    assert caps["driver_installed"] is True, caps
    # 能力项其余部分与「装没装驱动」无关，装了驱动也不该变
    assert caps["checkpoint_kind"] == "offset"
    assert caps["block_atomic"] is False

    pg = await api.post("/datasources", token=admin, body=_pg_body("正库"))
    assert pg.status == 201, pg.raw
    assert pg.data["capabilities"]["driver_installed"] is True, pg.data["capabilities"]

    # 目标不存在：探测失败，但失败原因必须是「连不上」，不是「没装驱动」
    result = await api.post(f"/datasources/{kafka.data['id']}/test", token=admin)
    assert result.status == 200, result.raw
    assert result.data["ok"] is False
    assert result.data["latency_ms"] is None
    assert result.data["message"].startswith("连接失败："), result.data["message"]
    assert "未安装" not in result.data["message"]
    for leak in ("Traceback", "10.0.0.31"):
        assert leak not in result.data["message"], leak

    detail = await api.get(f"/datasources/{kafka.data['id']}", token=admin)
    assert detail.data["status"] == "error"

    auditors = await _fetch_all(
        dsn, "SELECT result FROM dfc_audit WHERE action = %s", ("测试连接",)
    )
    assert {row["result"] for row in auditors} == {"error"}


# --------------------------------------------------------------------------- #
# 5. 真连成功：探测 + 表结构入库（本机测试库，放开 loopback）
# --------------------------------------------------------------------------- #
async def _scenario_probe_success(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    # 业务表：平台自建表（`dfc_*` / `task_state`）一律不登记、不展示（用户裁决 2026-11-22），
    # 所以要断言「能看到表」必须先有一张真正的业务表。
    await _execute(dsn, "DROP TABLE IF EXISTS public.src_probe_biz CASCADE")
    await _execute(
        dsn,
        "CREATE TABLE public.src_probe_biz (id integer PRIMARY KEY, note text)",
    )
    created = await api.post(
        "/datasources",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "本地库", "type": "postgresql", "config": _local_pg_config()},
    )
    assert created.status == 201, created.raw
    ds_id = created.data["id"]

    result = await api.post(f"/datasources/{ds_id}/test", token=admin)
    assert result.status == 200, result.raw
    assert result.data["ok"] is True, result.raw
    assert isinstance(result.data["latency_ms"], int) and result.data["latency_ms"] >= 0
    # SHOW server_version 的原始值（如 "17.2"），断言拿到版本号即可
    version = result.data["server_version"] or ""
    assert version and version[0].isdigit()
    assert result.data["checked_at"]

    detail = await api.get(f"/datasources/{ds_id}", token=admin)
    assert detail.status == 200, detail.raw
    assert detail.data["status"] == "connected"
    assert detail.data["last_probe"] == result.data["checked_at"]
    # 0034：last_probe 落库为 timestamptz，响应仍必须是墙钟串（无 T/Z，可被 timeutil.parse 回读）
    assert detail.data["last_probe"] == timeutil.fmt(timeutil.parse(detail.data["last_probe"]))
    assert detail.data["table_count"] > 0
    tables = detail.data["tables"]
    assert tables, detail.data
    named = {table["name"]: table for table in tables}
    # 平台自建表被过滤：本库里的表几乎全是 `dfc_*`，它们必须一个都不出现
    leaked = [name for name in named if name.startswith("dfc_") or name == "task_state"]
    assert not leaked, leaked
    assert "src_probe_biz" in named, sorted(named)[:10]
    sample = named["src_probe_biz"]
    assert set(sample) == {"name", "comment", "row_est", "primary_key", "columns"}
    assert sample["primary_key"] == "id"
    column_names = [column["name"] for column in sample["columns"]]
    assert column_names[0] == "id"
    pk_columns = [column for column in sample["columns"] if column["key"] == "pk"]
    assert [column["name"] for column in pk_columns] == ["id"]
    assert all(column["key"] in {"pk", "uk", "idx", ""} for column in sample["columns"])
    # `table_count` 与列表口径一致（缓存里剩几张就报几张）
    assert detail.data["table_count"] == len(tables)

    audit = await _fetch_one(
        dsn, "SELECT result, target FROM dfc_audit WHERE action = %s ORDER BY id DESC LIMIT 1", ("测试连接",)
    )
    assert audit is not None and audit["result"] == "ok"
    assert "s3cret" not in str(audit["target"])


# --------------------------------------------------------------------------- #
# 6. 表预览：字段形状 / 稳定顺序 / limit 夹取 / 400 / 404 / 500 / 审计
# --------------------------------------------------------------------------- #
async def _scenario_preview(api: support.Api, dsn: str, monkeypatch) -> None:
    admin = await api.ready_token()

    await _execute(dsn, "DROP TABLE IF EXISTS public.src_preview CASCADE")
    await _execute(dsn, "DROP TABLE IF EXISTS public.src_nopk CASCADE")
    await _execute(
        dsn,
        "CREATE TABLE public.src_preview ("
        " id integer PRIMARY KEY,"
        " amount numeric(12,2),"
        " created_at timestamp without time zone,"
        " payload bytea,"
        " note text)",
    )
    await _execute(
        dsn,
        "INSERT INTO public.src_preview (id, amount, created_at, payload, note) VALUES"
        " (%s, %s, %s, %s, %s), (%s, %s, %s, %s, %s), (%s, %s, %s, %s, %s)",
        (
            1,
            "12.50",
            "2026-01-02 03:04:05",
            b"\x00\xff",
            "首行",
            2,
            None,
            None,
            None,
            None,
            3,
            "8.00",
            "2026-02-02 03:04:05",
            None,
            "第三行",
        ),
    )
    await _execute(dsn, "CREATE TABLE public.src_nopk (a integer, b text)")
    await _execute(dsn, "INSERT INTO public.src_nopk (a, b) VALUES (1, 'x'), (2, 'y')")

    created = await api.post(
        "/datasources",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "预览源", "type": "postgresql", "config": _local_pg_config()},
    )
    assert created.status == 201, created.raw
    ds_id = created.data["id"]
    probed = await api.post(f"/datasources/{ds_id}/test", token=admin)
    assert probed.status == 200 and probed.data["ok"] is True, probed.raw

    base = f"/datasources/{ds_id}/tables/src_preview/preview"
    resp = await api.get(base, token=admin)
    assert resp.status == 200, resp.raw
    data = resp.data
    assert set(data) == {"columns", "rows", "row_count", "truncated", "order_by", "ms", "stable_order"}
    assert [column["name"] for column in data["columns"]] == [
        "id",
        "amount",
        "created_at",
        "payload",
        "note",
    ]
    assert set(data["columns"][0]) == {"name", "type", "nullable"}
    assert data["columns"][0]["type"] == "integer"
    assert data["columns"][0]["nullable"] is False
    assert data["columns"][4]["nullable"] is True
    assert data["row_count"] == 3 and data["truncated"] is False
    assert data["order_by"] == ["id"] and data["stable_order"] is True
    assert "note" not in data
    assert isinstance(data["ms"], int) and data["ms"] >= 0
    assert len(data["rows"]) == 3
    for row in data["rows"]:
        assert isinstance(row, list) and len(row) == len(data["columns"])
    first = data["rows"][0]
    assert first[0] == 1
    assert first[1] == "12.50"
    assert first[2] == "2026-01-02T03:04:05.000000"
    assert first[3] == {"$binary": "AP8=", "bytes": 2}
    assert first[4] == "首行"
    assert data["rows"][1][1] is None

    limited = await api.get(base + "?limit=2", token=admin)
    assert limited.status == 200, limited.raw
    assert limited.data["row_count"] == 2 and limited.data["truncated"] is True
    assert len(limited.data["rows"]) == 2

    clamped = await api.get(base + "?limit=9999", token=admin)
    assert clamped.status == 200 and clamped.data["row_count"] == 3
    assert clamped.data["truncated"] is False

    floored = await api.get(base + "?limit=0", token=admin)
    assert floored.status == 200 and floored.data["row_count"] == 1

    bad_limit = await api.get(base + "?limit=abc", token=admin)
    assert bad_limit.status == 400 and bad_limit.err == "common.bad_param"

    ordered = await api.get(base + "?order_by=amount&limit=2", token=admin)
    assert ordered.status == 200, ordered.raw
    assert ordered.data["order_by"] == ["amount", "id"]
    assert ordered.data["stable_order"] is True

    bad_order = await api.get(base + "?order_by=missing_col", token=admin)
    assert bad_order.status == 400 and bad_order.err == "common.bad_param"

    no_pk = await api.get(f"/datasources/{ds_id}/tables/src_nopk/preview", token=admin)
    assert no_pk.status == 200, no_pk.raw
    assert no_pk.data["stable_order"] is False
    assert no_pk.data["order_by"] == []
    assert isinstance(no_pk.data.get("note"), str) and no_pk.data["note"]

    unknown_table = await api.get(f"/datasources/{ds_id}/tables/nope/preview", token=admin)
    assert unknown_table.status == 404 and unknown_table.err == "datasource.table_not_found"

    preview_audits = await _fetch_all(
        dsn, "SELECT target FROM dfc_audit WHERE action = %s", ("查看数据",)
    )
    assert preview_audits, "预览必须留审计"
    assert any("src_preview" in str(row["target"]) for row in preview_audits)
    assert any("行" in str(row["target"]) for row in preview_audits)

    # 上游失败 → 500 datasource.upstream_error，文案不回显异常内容
    def _boom(*args, **kwargs):
        raise RuntimeError("boom-secret-dsn")

    monkeypatch.setattr(probe_service, "_preview_sync", _boom)
    upstream = await api.get(base, token=admin)
    assert upstream.status == 500, upstream.raw
    assert upstream.err == "datasource.upstream_error"
    assert "boom-secret-dsn" not in upstream.raw

    # 清掉本用例在测试库里造的源表，免得污染同一库的其他用例
    await _execute(dsn, "DROP TABLE IF EXISTS public.src_preview CASCADE")
    await _execute(dsn, "DROP TABLE IF EXISTS public.src_nopk CASCADE")


# --------------------------------------------------------------------------- #
# 7. FILE 文件输入状态机 + 幂等 + 边界
# --------------------------------------------------------------------------- #
async def _scenario_file_input(api: support.Api, dsn: str) -> None:
    admin = await api.ready_token()
    ds = await api.post(
        "/datasources",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "上传目录", "type": "file", "config": {}, "remark": "FILE"},
    )
    assert ds.status == 201, ds.raw
    ds_id = ds.data["id"]
    assert ds.data["capabilities"]["can_write"] is False
    assert ds.data["capabilities"]["checkpoint_kind"] == "row_index"

    csv_bytes = "id,name,amount\n1,铅笔,12.50\n2,笔记本,8.00\n".encode("utf-8")
    digest = hashlib.sha256(csv_bytes).hexdigest()
    base_body = {
        "filename": "orders.csv",
        "byte_size": len(csv_bytes),
        "sha256": digest,
        "format": "csv",
        "compression": "none",
        "parse_options": {},
    }
    create_path = f"/datasources/{ds_id}/file-inputs"

    # 幂等键必需
    no_key = await api.post(create_path, token=admin, body=base_body)
    assert no_key.status == 400 and no_key.err == "common.bad_param"

    key = str(uuid.uuid4())
    created = await api.post(create_path, token=admin, body=base_body, headers={"Idempotency-Key": key})
    assert created.status == 201, created.raw
    obj = created.data
    assert obj["state"] == "staging", obj
    assert obj["input_id"].startswith("fi_")
    assert obj["byte_size"] == len(csv_bytes) and obj["sha256"] == digest
    assert obj["format"] == "csv" and obj["compression"] == "none"
    assert obj["receipts"] == {"total": 0, "ready": 0, "failed": 0, "pending": 0}
    assert "storage_ref" not in obj and "file_inputs/" not in created.raw
    input_id = obj["input_id"]

    # 同键同体 → 重放，不新建
    replayed = await api.post(create_path, token=admin, body=base_body, headers={"Idempotency-Key": key})
    assert replayed.status == 201, replayed.raw
    assert replayed.data["input_id"] == input_id
    assert len(await _fetch_all(dsn, "SELECT id FROM dfc_file_input")) == 1

    # 原始字节上传
    status, up = await _upload(api, f"{create_path}/{input_id}/content", csv_bytes, admin)
    assert status == 200, up
    assert up["data"]["state"] == "uploaded"

    fetched = await api.get(f"{create_path}/{input_id}", token=admin)
    assert fetched.status == 200, fetched.raw
    assert fetched.data["state"] == "uploaded"
    assert "storage_ref" not in fetched.data
    assert "content.bin" not in fetched.raw

    # 契约 §9.2.1：complete 只受理（202 + validating + 轮询地址），有界解析在后台
    detail_path = f"{create_path}/{input_id}"
    complete_key = str(uuid.uuid4())
    completed = await api.post(
        f"{detail_path}/complete", token=admin, headers={"Idempotency-Key": complete_key}
    )
    assert completed.status == 202, completed.raw
    assert completed.data["state"] == "validating", completed.data
    assert completed.data["schema"] is None
    assert completed.data["status_url"] == "/api/v1" + detail_path, completed.data

    ready = await _wait_state(api, detail_path, admin, "ready")
    assert ready["parser_version"] == "dfc-file-parser/1"
    assert len(ready["manifest_hash"]) == 64
    assert ready["last_error"] is None
    schema = ready["schema"]
    assert [column["name"] for column in schema["columns"]] == ["id", "name", "amount"]
    assert schema["row_count"] == 2
    assert [column["type"] for column in schema["columns"]] == ["integer", "string", "number"]
    # 解析成功后原始字节先原子固化只读（Windows 上表现为清掉写位）
    frozen = file_input_service.content_path(input_id)
    assert frozen.is_file()
    assert os.stat(frozen).st_mode & 0o222 == 0, "ready 后原始字节必须固化只读"

    # 契约 §9.2/:821：FILE 源只能绑定本数据源下 ready 的文件输入 —— 建源时直接带 input_id 一律拒绝
    seed = await api.post(
        "/datasources",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "上传目录-先带输入", "type": "file", "config": {"input_id": "fi_seed"}, "remark": "FILE"},
    )
    assert seed.status == 400 and seed.err == "common.bad_param", seed.raw

    pending = await api.post(
        create_path, token=admin, body=base_body, headers={"Idempotency-Key": str(uuid.uuid4())}
    )
    assert pending.status == 201, pending.raw
    pending_id = pending.data["input_id"]
    not_ready = await api.put(
        f"/datasources/{ds_id}",
        token=admin,
        body={"name": "上传目录", "config": {"input_id": pending_id}, "remark": "FILE"},
    )
    assert not_ready.status == 409, not_ready.raw
    assert not_ready.err == "file_input.state_conflict", not_ready.raw
    assert "校验" in str(not_ready.message), not_ready.raw

    other = await api.post(
        "/datasources",
        token=admin,
        body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "上传目录二", "type": "file", "config": {}, "remark": "FILE"},
    )
    assert other.status == 201, other.raw
    foreign = await api.put(
        f"/datasources/{other.data['id']}",
        token=admin,
        body={"name": "上传目录二", "config": {"input_id": pending_id}, "remark": "FILE"},
    )
    assert foreign.status == 400 and foreign.err == "common.bad_param", foreign.raw
    assert "不在这个数据源" in str(foreign.message), foreign.raw

    bound = await api.put(
        f"/datasources/{ds_id}",
        token=admin,
        body={"name": "上传目录", "config": {"input_id": input_id}, "remark": "FILE"},
    )
    assert bound.status == 200, bound.raw
    assert bound.data["config"]["input_id"] == input_id

    again = await api.post(f"{create_path}/{input_id}/complete", token=admin, headers={"Idempotency-Key": str(uuid.uuid4())})
    assert again.status == 200 and again.data["state"] == "ready"

    # 摘要 / 长度不一致 → 409
    mismatch_body = dict(base_body, sha256=hashlib.sha256(b"other").hexdigest())
    mismatched = await api.post(
        create_path, token=admin, body=mismatch_body, headers={"Idempotency-Key": str(uuid.uuid4())}
    )
    assert mismatched.status == 201, mismatched.raw
    mismatch_id = mismatched.data["input_id"]
    status, bad_upload = await _upload(api, f"{create_path}/{mismatch_id}/content", csv_bytes, admin)
    assert status == 409, bad_upload
    assert bad_upload["err"] == "file_input.state_conflict"

    # 415：未知格式 / gzip 配 parquet
    bad_format = await api.post(
        create_path,
        token=admin,
        body=dict(base_body, format="xls"),
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert bad_format.status == 415 and bad_format.err == "file_input.unsupported_format"
    bad_gzip = await api.post(
        create_path,
        token=admin,
        body=dict(base_body, format="parquet", compression="gzip"),
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert bad_gzip.status == 415 and bad_gzip.err == "file_input.unsupported_format"

    # 413：超过上传上限
    too_large = await api.post(
        create_path,
        token=admin,
        body=dict(base_body, byte_size=300 * 1024 * 1024),
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert too_large.status == 413 and too_large.err == "file_input.too_large"

    # 422：校验失败 → failed + 安全 error，且失败状态已提交
    broken_bytes = "id,name\n1,a,b\n2,c\n".encode("utf-8")
    broken_body = {
        "filename": "broken.csv",
        "byte_size": len(broken_bytes),
        "sha256": hashlib.sha256(broken_bytes).hexdigest(),
        "format": "csv",
        "compression": "none",
        "parse_options": {},
    }
    broken = await api.post(
        create_path, token=admin, body=broken_body, headers={"Idempotency-Key": str(uuid.uuid4())}
    )
    assert broken.status == 201, broken.raw
    broken_id = broken.data["input_id"]
    status, uploaded = await _upload(api, f"{create_path}/{broken_id}/content", broken_bytes, admin)
    assert status == 200, uploaded
    broken_path = f"{create_path}/{broken_id}"

    # 契约 :99 / :821：请求内已能判定内容不合规（列数与表头不一致）→ 当场 422，不排队到后台
    rejected = await api.post(
        f"{broken_path}/complete", token=admin, headers={"Idempotency-Key": str(uuid.uuid4())}
    )
    assert rejected.status == 422, rejected.raw
    assert rejected.err == "file_input.validation_failed", rejected.raw
    message = str(rejected.message)
    assert "422" not in message and "file_input" not in message and "row" not in message, message
    assert "重新上传" in message, rejected.raw
    # 同步拒绝不留副作用：仍是 uploaded、无 last_error，同一内容可换内容后重试
    after_reject = await api.get(broken_path, token=admin)
    assert after_reject.status == 200, after_reject.raw
    assert after_reject.data["state"] == "uploaded", after_reject.data
    assert after_reject.data["last_error"] is None, after_reject.data

    # 异步阶段不变：请求内判不了的（校验入口关闭）仍 202 + validating，后台转 failed 并留安全错误
    previous_limit = file_input_service.MAX_VALIDATE_BYTES
    file_input_service.MAX_VALIDATE_BYTES = 0
    try:
        accepted = await api.post(
            f"{broken_path}/complete", token=admin, headers={"Idempotency-Key": str(uuid.uuid4())}
        )
    finally:
        file_input_service.MAX_VALIDATE_BYTES = previous_limit
    assert accepted.status == 202 and accepted.data["state"] == "validating", accepted.raw
    broken_state = await _wait_state(api, broken_path, admin, "failed")
    assert broken_state["last_error"]["code"] == "file_input.validation_failed"
    assert broken_state["schema"] is None and broken_state["manifest_hash"] is None

    # 删除：幂等键必需 / pin 引用 409 / 正常 202 并落到 deleted
    no_key_delete = await api.delete(f"{create_path}/{broken_id}", token=admin)
    assert no_key_delete.status == 400 and no_key_delete.err == "common.bad_param"
    await _execute(
        dsn,
        "INSERT INTO dfc_file_input_pin (input_id, holder_kind, holder_id, created_at)"
        " VALUES (%s, 'draft', 'draft_1', now())",
        (input_id,),
    )
    pinned = await api.delete(
        f"{create_path}/{input_id}", token=admin, headers={"Idempotency-Key": str(uuid.uuid4())}
    )
    assert pinned.status == 409 and pinned.err == "file_input.in_use"
    await _execute(dsn, "DELETE FROM dfc_file_input_pin WHERE input_id = %s", (input_id,))

    # D-157：数据源配置里还指着它（上面 PUT 了 config.input_id）→ 同样 409，不能留悬空绑定
    still_bound = await api.delete(
        f"{create_path}/{input_id}", token=admin, headers={"Idempotency-Key": str(uuid.uuid4())}
    )
    assert still_bound.status == 409, still_bound.raw
    assert still_bound.err == "file_input.in_use", still_bound.raw
    assert "数据源" in str(still_bound.message), still_bound.raw
    assert "解除绑定" in str(still_bound.message), still_bound.raw
    still_ready = await api.get(detail_path, token=admin)
    assert still_ready.data["state"] == "ready", still_ready.data

    # 解绑（数据源不再指向这个文件）后即可删除
    unbound = await api.put(
        f"/datasources/{ds_id}",
        token=admin,
        body={"name": "上传目录", "config": {"input_id": ""}, "remark": "FILE"},
    )
    assert unbound.status == 200, unbound.raw
    assert "input_id" not in unbound.data["config"], unbound.data

    removed = await api.delete(
        f"{create_path}/{input_id}", token=admin, headers={"Idempotency-Key": str(uuid.uuid4())}
    )
    assert removed.status == 202, removed.raw
    assert removed.data["state"] == "deleting", removed.data
    # 202 只是进入可审计删除流程；后台核销副本与清单后才是 deleted
    await _wait_state(api, detail_path, admin, "deleted")
    assert not file_input_service.content_path(input_id).exists()
    assert not file_input_service.input_dir(input_id).exists()
    marked = await _fetch_one(dsn, "SELECT deleted_at FROM dfc_file_input WHERE id = %s", (input_id,))
    assert marked["deleted_at"] is not None
    removed_again = await api.delete(
        f"{create_path}/{input_id}", token=admin, headers={"Idempotency-Key": str(uuid.uuid4())}
    )
    # 契约 §9.2.1：已 deleted 的同身份请求返回 200
    assert removed_again.status == 200 and removed_again.data["state"] == "deleted"

    # 非 file 类型的数据源不接受文件输入
    pg = await api.post("/datasources", token=admin, body=_pg_body("非文件源"))
    assert pg.status == 201, pg.raw
    wrong_ds = await api.post(
        f"/datasources/{pg.data['id']}/file-inputs",
        token=admin,
        body=base_body,
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert wrong_ds.status == 400 and wrong_ds.err == "common.bad_param"

    # 未知 input → 404
    unknown = await api.get(f"{create_path}/fi_not_there", token=admin)
    assert unknown.status == 404 and unknown.err == "file_input.not_found"

    create_audits = await _fetch_all(
        dsn,
        "SELECT action FROM dfc_audit WHERE action IN"
        " ('创建文件输入','确认文件输入','删除文件输入','完成删除文件输入')",
    )
    assert create_audits, "FILE 生命周期必须留审计"


# --------------------------------------------------------------------------- #
# 9.2.1 文件输入列表（GET /datasources/{id}/file-inputs）
# --------------------------------------------------------------------------- #
LIST_ITEM_FIELDS = {"input_id", "state", "byte_size", "sha256", "created_at", "expires_at"}


async def _insert_input(
    dsn: str,
    ds_id: str,
    input_id: str,
    *,
    created_at: datetime,
    state: str = "uploaded",
    deleted_at: datetime | None = None,
    workspace_id: str = "ws_test",
    category_id: str = "cat_test",
) -> None:
    """直插一行文件输入：列表接口只读，不需要跑完整上传 / 校验流程。"""
    await _execute(
        dsn,
        "INSERT INTO dfc_file_input"
        " (id, ds_id, owner, filename, state, byte_size, sha256, format, compression,"
        "  parse_options, parser_version, storage_ref, created_at, updated_at, workspace_id,"
        "  deleted_at, category_id)"
        " VALUES (%s, %s, 'admin', %s, %s, 3, %s, 'csv', 'none', '{}'::jsonb, 'p', %s,"
        "         %s, %s, %s, %s, %s)",
        (
            input_id,
            ds_id,
            f"{input_id}.csv",
            state,
            hashlib.sha256(input_id.encode("utf-8")).hexdigest(),
            f"file_inputs/{input_id}/content.bin",
            created_at,
            created_at,
            workspace_id,
            deleted_at,
            category_id,
        ),
    )


async def _scenario_file_input_list(api: support.Api, dsn: str) -> None:
    """列表：固定六字段、创建时间倒序、limit 夹取、cursor 严格校验、跨空间 404。"""
    admin = await api.ready_token()
    ds = await api.post(
        "/datasources", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "输入列表", "type": "file", "config": {}}
    )
    assert ds.status == 201, ds.raw
    ds_id = ds.data["id"]
    list_path = f"/datasources/{ds_id}/file-inputs"

    base = datetime.now(timezone.utc).replace(microsecond=0)
    for n in range(25):
        await _insert_input(dsn, ds_id, f"fi_page_{n:02d}", created_at=base + timedelta(seconds=n))
    # 已软删的行不出现（即使它的创建时间最新）
    await _insert_input(
        dsn,
        ds_id,
        "fi_page_deleted",
        created_at=base + timedelta(seconds=30),
        state="deleted",
        deleted_at=base + timedelta(seconds=31),
    )

    # 默认 20：倒序取最新 20 条，且带 next_cursor
    first = await api.get(list_path, token=admin)
    assert first.status == 200 and first.code == 0, first.raw
    assert set(first.data) == {"items", "next_cursor"}, set(first.data)
    items = first.data["items"]
    assert len(items) == 20, len(items)
    for item in items:
        assert set(item) == LIST_ITEM_FIELDS, set(item)
        assert item["expires_at"] is None
    expected_first = [f"fi_page_{n:02d}" for n in range(24, 4, -1)]
    assert [item["input_id"] for item in items] == expected_first
    # 不泄露内部路径 / 凭据 / 其他内部列；文件名也不在固定字段里
    for forbidden in ("storage_ref", "content.bin", "file_inputs/", "filename", "workspace_id", "ds_id"):
        assert forbidden not in first.raw, forbidden
    assert "fi_page_deleted" not in first.raw

    # 第二页：剩余 5 条，没有 next_cursor
    second = await api.get(f"{list_path}?cursor={first.data['next_cursor']}", token=admin)
    assert second.status == 200, second.raw
    assert "next_cursor" not in second.data
    expected_second = [f"fi_page_{n:02d}" for n in range(4, -1, -1)]
    assert [item["input_id"] for item in second.data["items"]] == expected_second
    assert {item["input_id"] for item in items + second.data["items"]} == {
        f"fi_page_{n:02d}" for n in range(25)
    }

    # limit：调小、上限夹取到 100（这里 25 条全给）、空值回落默认
    small = await api.get(f"{list_path}?limit=3", token=admin)
    assert small.status == 200 and len(small.data["items"]) == 3, small.raw
    assert "next_cursor" in small.data
    capped = await api.get(f"{list_path}?limit=999", token=admin)
    assert capped.status == 200 and len(capped.data["items"]) == 25, capped.raw
    assert "next_cursor" not in capped.data
    defaulted = await api.get(f"{list_path}?limit=", token=admin)
    assert defaulted.status == 200 and len(defaulted.data["items"]) == 20, defaulted.raw

    # 非法 limit → 400 common.bad_param，客户文案不出现字段名 / 状态码
    for bad_limit in ("0", "-1", "abc", "1.5"):
        bad = await api.get(f"{list_path}?limit={bad_limit}", token=admin)
        assert bad.status == 400 and bad.err == "common.bad_param", (bad_limit, bad.raw)
        assert "limit" not in str(bad.message) and "400" not in str(bad.message), bad.message
        assert "请" in str(bad.message), bad.message

    # 非法 cursor：乱码 / 篡改 / 别的数据源的游标 → 400（不静默当第一页）
    for bad_cursor in ("not-a-cursor", first.data["next_cursor"] + "x"):
        bad = await api.get(f"{list_path}?cursor={bad_cursor}", token=admin)
        assert bad.status == 400 and bad.err == "common.bad_param", (bad_cursor, bad.raw)
        assert "cursor" not in str(bad.message).lower(), bad.message
        assert "400" not in str(bad.message), bad.message

    other = await api.post(
        "/datasources", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "另一个输入列表", "type": "file", "config": {}}
    )
    other_id = other.data["id"]
    for n in range(2):
        await _insert_input(dsn, other_id, f"fi_other_{n:02d}", created_at=base + timedelta(seconds=n))
    other_first = await api.get(f"/datasources/{other_id}/file-inputs?limit=1", token=admin)
    assert other_first.status == 200 and other_first.data["next_cursor"]
    crossed = await api.get(
        f"{list_path}?cursor={other_first.data['next_cursor']}", token=admin
    )
    assert crossed.status == 400 and crossed.err == "common.bad_param", crossed.raw

    # 不可见空间：普通账号不是 ws_test 成员 → 该空间的数据源及其输入都不存在（404，
    # 不是 403：403 会泄露 id 存在）。成员关系在服务层判定，前端无法绕过。
    await api.create_user(admin, "fi_list_normal", role="normal", password="Normal#2026aa")
    normal = await api.login_token("fi_list_normal", "Normal#2026aa")
    invisible = await api.get(list_path, token=normal)
    assert invisible.status == 404 and invisible.err == "datasource.not_found", invisible.raw
    assert "404" not in str(invisible.message), invisible.message

    # 隐藏空间的数据源：管理员（全局可见）能列出，普通账号 404，加入空间后才可见
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at, direction, module_type)"
        " VALUES ('ws_fi_hidden', '隐藏空间', 'active', 1, 'admin', now(), 'datasource', 'business')",
    )
    # 资产头的外键是 (workspace_id, category_id) → 分类必须落在同一个空间里
    await _execute(
        dsn,
        "INSERT INTO dfc_asset_classification"
        " (id, workspace_id, name, shared, revision, created_by, created_at)"
        " VALUES ('cat_fi_hidden', 'ws_fi_hidden', '隐藏分类', false, 1, 'system', now())",
    )
    hidden = await api.post(
        "/datasources", token=admin, body={ "workspace_id": support.TEST_WORKSPACE_ID, "category_id": support.TEST_CATEGORY_ID, "name": "隐藏库", "type": "file", "config": {}}
    )
    hidden_id = hidden.data["id"]
    await _execute(
        dsn,
        "UPDATE dfc_datasource SET workspace_id = 'ws_fi_hidden', category_id = 'cat_fi_hidden'"
        " WHERE id = %s",
        (hidden_id,),
    )
    await _insert_input(
        dsn, hidden_id, "fi_hidden_00", created_at=base,
        workspace_id="ws_fi_hidden", category_id="cat_fi_hidden",
    )
    hidden_path = f"/datasources/{hidden_id}/file-inputs"
    assert (await api.get(hidden_path, token=admin)).status == 200
    assert len((await api.get(hidden_path, token=admin)).data["items"]) == 1
    assert (await api.get(hidden_path, token=normal)).status == 404

    normal_id = (
        await _fetch_one(dsn, "SELECT id FROM dfc_user WHERE account = %s", ("fi_list_normal",))
    )["id"]
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, revision, added_by,"
        " added_at, module_actions) VALUES ('ws_test', %s, 'active', 1, 'system', now(),"
        " %s::jsonb)",
        (normal_id, json.dumps({"datasource": ["read"]})),
    )
    perm.gate().reset()
    joined = await api.get(list_path, token=normal)
    assert joined.status == 200 and len(joined.data["items"]) == 20, joined.raw
    # 只有 ws_test：隐藏空间仍然不可见
    assert (await api.get(hidden_path, token=normal)).status == 404
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, revision, added_by,"
        " added_at, module_actions) VALUES ('ws_fi_hidden', %s, 'active', 1, 'system', now(),"
        " %s::jsonb)",
        (normal_id, json.dumps({"datasource": ["read"]})),
    )
    perm.gate().reset()
    assert (await api.get(hidden_path, token=normal)).status == 200

    # 建输入也走同一条可见性口径：跨空间建 → 404（不是 403，403 会泄露这个 id 存在）。
    # normal 没有「新建 / 修改连接」，会在权限层先被拒；这里造一个「有维护权限、但不在隐藏空间」的角色。
    role = await api.post(
        "/roles",
        token=admin,
        body={
            "key": "fi_ops",
            "name": "文件运维",
            "copy_from": "normal",
            "expected_permission_revision": await api.permission_revision(admin),
        },
    )
    assert role.status == 201, role.raw
    granted = await api.put(
        "/permissions/fi_ops",
        token=admin,
        body={
            # 契约 §9.7/§9.9.1：请求体只认整份 17 项 modules。旧「新建 / 修改连接」
            # (connection.manage)、「连接 / 探测结构」(read + probe) 在
            # `perm.resolve_module` 里全部收敛到 `datasource` 位。
            # identity 与 service_log 均为 SUPER 保留位（service_log 见 §9.17.1：
            # 角色矩阵写 true 是保留动作，整批 403 perm.reserved_action），故置 False。
            "modules": {
                module_id: module_id not in ("identity", "service_log")
                for module_id in perm.MODULE_IDS
            },
            "expected_permission_revision": await api.permission_revision(admin),
        },
    )
    assert granted.status == 200, granted.raw
    await api.create_user(admin, "fi_list_ops", role="fi_ops", password="Ops#2026aa")
    ops = await api.login_token("fi_list_ops", "Ops#2026aa")

    def _create_body(name: str) -> dict[str, Any]:
        return {
            "filename": name,
            "byte_size": 3,
            "sha256": hashlib.sha256(b"abc").hexdigest(),
            "format": "csv",
            "compression": "none",
            "parse_options": {},
        }

    denied = await api.post(
        hidden_path,
        token=ops,
        body=_create_body("跨空间.csv"),
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert denied.status == 404 and denied.err == "datasource.not_found", denied.raw
    absent = await api.post(
        "/datasources/ds_not_there/file-inputs",
        token=ops,
        body=_create_body("不存在.csv"),
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert absent.status == 404 and absent.err == "datasource.not_found", absent.raw
    # 逐字一致：不告诉调用方「存在但你看不到」
    assert absent.message == denied.message, (absent.message, denied.message)
    assert "404" not in str(denied.message) and "workspace" not in str(denied.message).lower()

    # 加入 ws_test 之后可以建，且空间归属跟着数据源走（不是落成默认值）
    ops_id = (await _fetch_one(dsn, "SELECT id FROM dfc_user WHERE account = %s", ("fi_list_ops",)))[
        "id"
    ]
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, revision, added_by,"
        " added_at, module_actions) VALUES ('ws_test', %s, 'active', 1, 'system', now(),"
        " %s::jsonb)",
        (ops_id, json.dumps({"datasource": ["read", "create", "update"]})),
    )
    perm.gate().reset()
    made = await api.post(
        list_path,
        token=ops,
        body=_create_body("可见空间.csv"),
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert made.status == 201, made.raw
    made_row = await _fetch_one(
        dsn, "SELECT workspace_id FROM dfc_file_input WHERE id = %s", (made.data["input_id"],)
    )
    assert made_row["workspace_id"] == "ws_test", made_row
    # 有权限但仍不在隐藏空间：依旧 404（按空间判定，不按权限判定）
    still_hidden = await api.post(
        hidden_path,
        token=ops,
        body=_create_body("还是不可见.csv"),
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert still_hidden.status == 404 and still_hidden.err == "datasource.not_found", still_hidden.raw

    made_hidden = await api.post(
        hidden_path,
        token=admin,
        body=_create_body("隐藏空间.csv"),
        headers={"Idempotency-Key": str(uuid.uuid4())},
    )
    assert made_hidden.status == 201, made_hidden.raw
    hidden_row = await _fetch_one(
        dsn,
        "SELECT workspace_id FROM dfc_file_input WHERE id = %s",
        (made_hidden.data["input_id"],),
    )
    assert hidden_row["workspace_id"] == "ws_fi_hidden", hidden_row

    # 数据源不存在 → 沿用 datasource.not_found
    missing = await api.get("/datasources/ds_not_there/file-inputs", token=admin)
    assert missing.status == 404 and missing.err == "datasource.not_found", missing.raw


# --------------------------------------------------------------------------- #
# 空间 / 目录过滤（GET /datasources?workspace_id=&category_id=）
# --------------------------------------------------------------------------- #
async def _scenario_list_filters(api: support.Api, dsn: str) -> None:
    """不带参数时形状不变；`workspace_id`/`category_id` 是纯增量过滤。

    业务分类必填且外键是复合的 `(workspace_id, category_id)`，所以造跨空间样本时要
    先建好目标空间与它的分类，再成对改这两列。
    """
    admin = await api.ready_token()
    await _execute(
        dsn,
        "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at,"
        " direction, module_type)"
        " VALUES ('ws_meta_other', '空间乙', 'active', 1, 'admin', now(), 'datasource', 'business')",
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_asset_classification"
        " (id, workspace_id, name, revision, created_by, created_at)"
        " VALUES ('cat_meta', 'ws_test', '订单分类', 1, 'admin', now())",
    )
    await _execute(
        dsn,
        "INSERT INTO dfc_asset_classification"
        " (id, workspace_id, name, revision, created_by, created_at)"
        " VALUES ('cat_meta_other', 'ws_meta_other', '空间乙分类', 1, 'admin', now())",
    )

    root_ds = (await api.post("/datasources", token=admin, body=_pg_body("根库"))).data
    filed_ds = (await api.post("/datasources", token=admin, body=_pg_body("分类库"))).data
    other_ds = (await api.post("/datasources", token=admin, body=_pg_body("他空间库"))).data

    await _execute(
        dsn,
        "UPDATE dfc_datasource SET category_id = 'cat_meta' WHERE id = %s",
        (filed_ds["id"],),
    )
    await _execute(
        dsn,
        "UPDATE dfc_datasource SET workspace_id = 'ws_meta_other', category_id ="
        " 'cat_meta_other' WHERE id = %s",
        (other_ds["id"],),
    )
    # 直改后 revision 加一，验证列表暴露的 revision 与库里一致（move 的 expected_revision）
    await _execute(
        dsn,
        "UPDATE dfc_datasource SET revision = revision + 1 WHERE id = %s",
        (filed_ds["id"],),
    )

    listing = await api.get("/datasources", token=admin)
    assert listing.status == 200, listing.raw
    assert len(listing.data) == 3, listing.raw
    for item in listing.data:
        assert set(item) == LIST_FIELDS, set(item) ^ LIST_FIELDS
    by_id = {item["id"]: item for item in listing.data}
    assert by_id[root_ds["id"]]["workspace_id"] == "ws_test"
    assert by_id[root_ds["id"]]["category_id"] == "cat_test"
    assert by_id[root_ds["id"]]["category_name"] == "默认分类"
    assert by_id[filed_ds["id"]]["category_id"] == "cat_meta"
    assert by_id[filed_ds["id"]]["category_name"] == "订单分类"
    assert by_id[other_ds["id"]]["workspace_id"] == "ws_meta_other"
    assert by_id[other_ds["id"]]["category_id"] == "cat_meta_other"
    assert all(isinstance(item["revision"], int) for item in listing.data)
    stored = await _fetch_one(
        dsn, "SELECT revision FROM dfc_datasource WHERE id = %s", (filed_ds["id"],)
    )
    assert stored is not None and by_id[filed_ds["id"]]["revision"] == int(stored["revision"])

    by_workspace = await api.get("/datasources?workspace_id=ws_test", token=admin)
    assert by_workspace.status == 200, by_workspace.raw
    assert {item["id"] for item in by_workspace.data} == {root_ds["id"], filed_ds["id"]}

    in_category = await api.get("/datasources?category_id=cat_meta", token=admin)
    assert in_category.status == 200, in_category.raw
    assert [item["id"] for item in in_category.data] == [filed_ds["id"]]

    combined = await api.get(
        "/datasources?workspace_id=ws_test&category_id=cat_meta", token=admin
    )
    assert [item["id"] for item in combined.data] == [filed_ds["id"]]
    combined_miss = await api.get(
        "/datasources?workspace_id=ws_meta_other&category_id=cat_meta", token=admin
    )
    assert combined_miss.status == 200 and combined_miss.data == [], combined_miss.raw

    unknown_category = await api.get("/datasources?category_id=cat_not_there", token=admin)
    assert unknown_category.status == 200 and unknown_category.data == [], unknown_category.raw

    # 空串归一成 None：等同「该参数没给」，不能被当成一个 ID 去过过滤
    empty_workspace = await api.get("/datasources?workspace_id=", token=admin)
    assert {item["id"] for item in empty_workspace.data} == set(by_id)
    empty_category = await api.get("/datasources?category_id=", token=admin)
    assert {item["id"] for item in empty_category.data} == set(by_id)


# --------------------------------------------------------------------------- #
# pytest 入口
# --------------------------------------------------------------------------- #
def test_datasource_crud_and_permissions(api_db: str, monkeypatch) -> None:
    _mount_routes(monkeypatch)
    _run(api_db, _scenario_crud)


def test_datasource_create_validation(api_db: str, monkeypatch) -> None:
    _mount_routes(monkeypatch)
    # 前提钉死：MQ 驱动「未安装」，不随本机 site-packages 变化
    _pin_driver_missing(monkeypatch, "kafka")
    _run(api_db, _scenario_validation)


def test_datasource_update_and_delete(api_db: str, monkeypatch) -> None:
    _mount_routes(monkeypatch)
    _run(api_db, _scenario_update_delete)


def test_datasource_credentials_clear_and_cas(api_db: str, monkeypatch) -> None:
    _mount_routes(monkeypatch)
    _run(api_db, _scenario_clear_and_cas)


def test_datasource_probe_failures(api_db: str, monkeypatch) -> None:
    _mount_routes(monkeypatch)
    # 前提钉死：Kafka/MongoDB/Redis 驱动「未安装」；PostgreSQL(psycopg) 仍走真实探测，
    # 保证同一条用例里的「驱动缺失」与「真实连接失败」两条分支都由用例控制而不是环境控制
    _pin_driver_missing(monkeypatch, "kafka", "mongodb", "redis")
    _run(api_db, _scenario_probe_failures)


def test_datasource_probe_driver_installed(api_db: str, monkeypatch) -> None:
    """正向分支：驱动已安装 → 真去连，失败文案是「连接失败：」而不是「未安装驱动」。"""
    _mount_routes(monkeypatch)
    # psycopg 是生产硬依赖（本套用例连测试库也用它）：缺失即环境错误，先断言不变式
    assert importlib.util.find_spec("psycopg") is not None, "psycopg 缺失：环境不完整"
    _install_fake_kafka(monkeypatch)
    _pin_driver_installed(monkeypatch, "kafka", "postgresql")
    _run(api_db, _scenario_probe_driver_installed)


def test_datasource_probe_success(api_db: str, monkeypatch) -> None:
    _mount_routes(monkeypatch)
    _allow_loopback(monkeypatch)

    async def _scenario(api: support.Api, dsn: str) -> None:
        await _scenario_probe_success(api, dsn)

    _run(api_db, _scenario)


def test_table_preview(api_db: str, monkeypatch) -> None:
    _mount_routes(monkeypatch)
    _allow_loopback(monkeypatch)
    _run(api_db, lambda api, dsn: _scenario_preview(api, dsn, monkeypatch))


def test_file_input_lifecycle(api_db: str, monkeypatch) -> None:
    _mount_routes(monkeypatch)
    _run(api_db, _scenario_file_input)


def test_file_input_list(api_db: str, monkeypatch) -> None:
    _mount_routes(monkeypatch)
    _run(api_db, _scenario_file_input_list)


def test_datasource_list_workspace_category_filters(api_db: str, monkeypatch) -> None:
    _mount_routes(monkeypatch)
    _run(api_db, _scenario_list_filters)