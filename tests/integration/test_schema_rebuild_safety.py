"""P1 目标 schema 安全重建门：6 个真实 PostgreSQL 场景（架构 §10.5.2）。

设计依据（逐条）：
- `docs/design/部署与运维.md:333`：每次启动校验冻结 manifest；结构不一致默认拒绝，
  **不执行任何 DDL**；仅显式 dev/test + 专用 DFC schema + manifest 归属 + 无未知对象 +
  无外部依赖才允许重建；禁止 `DROP SCHEMA public CASCADE`。
- `docs/design/部署与运维.md:347`：生产与未声明环境（默认 production）结构不一致
  直接拒绝，权限/归属/依赖存疑时不重建、不就绪。
- `docs/impl/文档与实现差异.md:92`：按前缀批量删对象、`public` 全量重建是 P1 必修。

因此这里的断言口径是「行为 + 零副作用」：拒绝时目标 schema 的对象 OID 与 manifest 行
完全不变（真正的零 DDL），放行时只重建 manifest 对象且同库其他 schema 的数据原样保留。

隔离：每个用例建一次性沙盒库（`dfc_rebuild_sbx_<随机>`）并在结束时删除，因此不读写
conftest 的 `DFC_TEST_DB`，也不依赖库的既有状态；环境变量用 `monkeypatch` 现设现还原，
因为 `schema_env()`/`rebuild_allowed()` 在调用时读环境（不能依赖 import 期常量）。
"""

from __future__ import annotations

import uuid
from typing import Iterator

import psycopg
import pytest
import support

from dfc.store import schema as db_schema

#: 沙盒库名前缀；随机后缀保证并行执行也不撞名（不复用固定库名）。
SANDBOX_PREFIX = "dfc_rebuild_sbx_"


# ----------------------------------------------------------------------
# 沙盒库与零 DDL 快照
# ----------------------------------------------------------------------
def _dsn_for(database: str) -> str:
    """同一实例上任意数据库的 DSN（复用 support 的 host/port/user/password 约定）。"""
    return support.test_dsn().rsplit("/", 1)[0] + "/" + database


def _admin(sql_text: str) -> None:
    """在 `postgres` 维护库上执行建/删库语句（不能出现在事务里）。"""
    with psycopg.connect(support.server_dsn(), autocommit=True) as conn:
        conn.execute(sql_text)


def _exec(dsn: str, sql_text: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(sql_text)


def _fetch(dsn: str, sql_text: str) -> list[tuple]:
    with psycopg.connect(dsn, autocommit=True) as conn:
        return conn.execute(sql_text).fetchall()


@pytest.fixture()
def sandbox_dsn() -> Iterator[str]:
    """一次性沙盒库：全新、空 public schema；用例结束（含失败）即删除。"""
    if support.pg_password() is None:
        pytest.skip("缺少 DFC_PGPW 环境变量，跳过需要真实 PostgreSQL 的测试")
    database = f"{SANDBOX_PREFIX}{uuid.uuid4().hex[:12]}"
    _admin(f'CREATE DATABASE "{database}"')
    try:
        yield _dsn_for(database)
    finally:
        _admin(f'DROP DATABASE IF EXISTS "{database}" WITH (FORCE)')


def _public_snapshot(dsn: str) -> list[tuple[str, int]]:
    """`public` 内关系对象及 OID：重建会换 OID，因此等值即证明 DDL 未发生。"""
    return _fetch(
        dsn,
        "SELECT c.relname, c.oid FROM pg_class c"
        " JOIN pg_namespace n ON n.oid = c.relnamespace"
        " WHERE n.nspname = 'public' ORDER BY 1",
    )


def _manifest_row(dsn: str) -> list[tuple[str, object]]:
    return _fetch(
        dsn,
        "SELECT checksum, applied_at FROM public.dfc_schema_version"
        " WHERE version = 1 AND name = 'target_schema'",
    )


def _snapshot(dsn: str) -> tuple[list[tuple[str, int]], list[tuple[str, object]]]:
    """拒绝路径的零 DDL 证据：对象集合/OID + manifest 行的摘要与时间戳。"""
    return (_public_snapshot(dsn), _manifest_row(dsn))


def _initialise(dsn: str) -> None:
    """先把沙盒库初始化成与 manifest 一致的状态（全新库在任何环境都允许初始化）。"""
    assert db_schema.apply_schema(dsn) == "initialized"


def _drift_manifest(dsn: str) -> None:
    """模拟代码发布的 manifest 变更：库内摘要落后，需重建才能收敛。"""
    _exec(
        dsn,
        "UPDATE public.dfc_schema_version SET checksum = 'drifted-manifest'"
        " WHERE version = 1 AND name = 'target_schema'",
    )


def _registered(dsn: str) -> str | None:
    rows = _fetch(
        dsn,
        "SELECT checksum FROM public.dfc_schema_version"
        " WHERE version = 1 AND name = 'target_schema'",
    )
    return None if not rows else str(rows[0][0])


# ----------------------------------------------------------------------
# ① 生产 / 未声明环境：即使 rebuild=True 也拒绝，且零 DDL
# ----------------------------------------------------------------------
def test_production_and_undeclared_env_refuse_rebuild_without_ddl(
    sandbox_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    _initialise(sandbox_dsn)
    _drift_manifest(sandbox_dsn)
    _exec(sandbox_dsn, "CREATE TABLE public.app_notes (id integer)")
    before = _snapshot(sandbox_dsn)

    monkeypatch.setenv("DFC_ENV", "production")
    monkeypatch.setenv("DFC_SCHEMA_REBUILD", "1")  # 显式授权也不能越权
    with pytest.raises(db_schema.SchemaError) as raised:
        db_schema.apply_schema(sandbox_dsn, rebuild=True)
    assert "production" in str(raised.value)
    assert _snapshot(sandbox_dsn) == before, "production 环境拒绝重建时必须零 DDL"

    # 未声明 DFC_ENV 时按 production 处理：同样拒绝，同样不动库。
    monkeypatch.delenv("DFC_ENV")
    assert db_schema.schema_env() == "production"
    with pytest.raises(db_schema.SchemaError) as raised:
        db_schema.apply_schema(sandbox_dsn, rebuild=True)
    assert "DFC_ENV=production" in str(raised.value)
    assert _snapshot(sandbox_dsn) == before, "未声明环境拒绝重建时必须零 DDL"


# ----------------------------------------------------------------------
# ② 显式 dev/test + 授权：放行重建，且同库其他 schema 的对象与数据原样保留
# ----------------------------------------------------------------------
@pytest.mark.parametrize("env", ["dev", "test"])
def test_dev_or_test_env_rebuilds_and_preserves_other_schema(
    sandbox_dsn: str, monkeypatch: pytest.MonkeyPatch, env: str
) -> None:
    checksum = db_schema.manifest_checksum()
    _initialise(sandbox_dsn)
    _drift_manifest(sandbox_dsn)
    _exec(
        sandbox_dsn,
        "CREATE SCHEMA app_side;"
        " CREATE TABLE app_side.app_data (id integer PRIMARY KEY, note text);"
        " INSERT INTO app_side.app_data VALUES (7, '同行其他应用的数据');",
    )

    monkeypatch.setenv("DFC_ENV", env)
    monkeypatch.setenv("DFC_SCHEMA_REBUILD", "1")
    logs: list[str] = []
    assert db_schema.apply_schema(sandbox_dsn, rebuild=True, log=logs.append) == "rebuilt"
    assert any("重建" in message for message in logs)

    # 重建只在本 schema 内逐对象进行：其他 schema 的对象与数据必须原样可读
    assert _fetch(sandbox_dsn, "SELECT id, note FROM app_side.app_data") == [
        (7, "同行其他应用的数据")
    ]
    # 目标结构真的重建了，manifest 收敛且可复核（摘要取本用例开始时的代码 manifest，
    # 避免仓库内 SQL 被并发改动时出现「同一用例内两次计算不一致」的假失败）
    assert _registered(sandbox_dsn) == checksum
    db_schema.verify_schema(sandbox_dsn)
    assert _fetch(sandbox_dsn, "SELECT to_regclass('public.dfc_user') IS NOT NULL") == [(True,)]
    # 收敛后再启动只做只读复核，不再重建
    assert db_schema.apply_schema(sandbox_dsn) == "ready"


# ----------------------------------------------------------------------
# ③ 目标 schema 内出现 manifest 未描述的对象：拒绝，对象保留
# ----------------------------------------------------------------------
def test_unknown_object_in_target_schema_refuses(
    sandbox_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    _initialise(sandbox_dsn)
    _drift_manifest(sandbox_dsn)
    _exec(sandbox_dsn, "CREATE TABLE public.app_notes (id integer)")
    before = _snapshot(sandbox_dsn)

    monkeypatch.setenv("DFC_ENV", "test")
    monkeypatch.setenv("DFC_SCHEMA_REBUILD", "1")
    with pytest.raises(db_schema.SchemaError) as raised:
        db_schema.apply_schema(sandbox_dsn, rebuild=True)
    assert "public.app_notes" in str(raised.value)
    assert "拒绝重建" in str(raised.value)
    assert _snapshot(sandbox_dsn) == before, "归属核验失败时必须零 DDL"
    assert _fetch(sandbox_dsn, "SELECT to_regclass('public.app_notes') IS NOT NULL") == [(True,)]


# ----------------------------------------------------------------------
# ④ 目标对象被其他 schema 依赖（视图 / 外键）：拒绝，依赖方保留
# ----------------------------------------------------------------------
def test_external_dependency_refuses(
    sandbox_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    _initialise(sandbox_dsn)
    _drift_manifest(sandbox_dsn)
    _exec(
        sandbox_dsn,
        "CREATE SCHEMA other_app;"
        " CREATE VIEW other_app.user_view AS SELECT id FROM public.dfc_user;"
        " CREATE TABLE other_app.child ("
        "   id text PRIMARY KEY,"
        "   user_id text REFERENCES public.dfc_user(id));",
    )
    before = _snapshot(sandbox_dsn)

    monkeypatch.setenv("DFC_ENV", "test")
    monkeypatch.setenv("DFC_SCHEMA_REBUILD", "1")
    with pytest.raises(db_schema.SchemaError) as raised:
        db_schema.apply_schema(sandbox_dsn, rebuild=True)
    message = str(raised.value)
    assert "外部对象依赖" in message
    assert "other_app.user_view" in message and "other_app.child" in message
    assert _snapshot(sandbox_dsn) == before, "存在外部依赖时必须零 DDL"
    assert _fetch(sandbox_dsn, "SELECT to_regclass('other_app.user_view') IS NOT NULL") == [(True,)]


# ----------------------------------------------------------------------
# ⑤ manifest 一致：返回 ready，零 DDL（不重建）
# ----------------------------------------------------------------------
def test_manifest_match_returns_ready_without_rebuild(
    sandbox_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    _initialise(sandbox_dsn)
    before = _snapshot(sandbox_dsn)

    monkeypatch.setenv("DFC_ENV", "production")
    monkeypatch.delenv("DFC_SCHEMA_REBUILD", raising=False)
    logs: list[str] = []
    assert db_schema.apply_schema(sandbox_dsn, log=logs.append) == "ready"
    assert logs == [], "结构已一致时不应产生任何动作日志"
    assert _snapshot(sandbox_dsn) == before, "ready 路径必须零 DDL"
    db_schema.verify_schema(sandbox_dsn)


# ----------------------------------------------------------------------
# ⑥ 全新库：初始化（不是重建），manifest 登记完成即可复核
# ----------------------------------------------------------------------
def test_fresh_database_initialises(sandbox_dsn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DFC_ENV", "production")  # 首次初始化不属于重建，生产环境同样允许
    checksum = db_schema.manifest_checksum()
    logs: list[str] = []
    assert db_schema.apply_schema(sandbox_dsn, log=logs.append) == "initialized"
    assert _registered(sandbox_dsn) == checksum
    db_schema.verify_schema(sandbox_dsn)

    with psycopg.connect(sandbox_dsn, autocommit=True) as conn:
        present = db_schema._schema_objects(conn)
    # manifest_objects 已扣除 delta.sql 的 DROP：声明对象必须全部落地，
    # 被 build-then-drop 的 dfc_perm / dfc_asset_folder 则必须缺席且不算未知。
    expected = db_schema.manifest_objects()
    retired = db_schema.manifest_retired_objects()
    assert retired == {("table", "dfc_perm"), ("table", "dfc_asset_folder")}
    assert len(present) >= 90, f"目标结构未建全：只有 {len(present)} 个对象"
    assert set(present) <= db_schema.manifest_owned_objects(), "初始化后不应存在 manifest 之外的对象"
    missing = sorted(set(expected) - set(present))
    assert missing == [], f"manifest 声明对象必须全部落地，实际缺席 {missing}"
    assert not (set(present) & retired), f"delta.sql 删除的对象不应残留：{sorted(set(present) & retired)}"

    # 二次启动只做只读复核
    assert db_schema.apply_schema(sandbox_dsn) == "ready"
