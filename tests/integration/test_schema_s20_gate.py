"""设计 §20 W-SCHEMA-* 验收：启动结构门禁的真实 PostgreSQL 场景。

对应条目（`docs/design/测试与验收.md:411-415`）：
- W-SCHEMA-MANIFEST：每次启动核 manifest；缺对象/未知对象不就绪，摘要冲突不就绪。
- W-SCHEMA-MISSING-CREATE：仅缺表且归属已证时由唯一初始化器受控补建并复核，
  不回填历史数据、不半初始化。
- W-SCHEMA-DEVTEST-REBUILD：`DFC_ENV` 闭集 + `DFC_SCHEMA_REBUILD` 双条件；
  非法环境值配置失败；只有开关不放行。
- W-SCHEMA-PRODUCTION-GUARD：生产/未声明环境结构不一致直接拒绝，库与审计证据不变。
- W-SCHEMA-INITIALIZER-LOCK：单 PG 初始化锁；等锁有界，超时/持锁异常不就绪；
  并发启动不重复 DDL、不重复 bootstrap。

隔离：每个用例一次性沙盒库（`dfc_s20_sbx_<随机>`），结束即删；不读写 conftest 的
`DFC_TEST_DB`。环境变量用 `monkeypatch` 现设现还原——`schema_env()`/`rebuild_allowed()`
都在调用时读环境，不能依赖 import 期常量。
"""

from __future__ import annotations

import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Iterator

import psycopg
import pytest
import support

from dfc import config as dfc_config
from dfc.store import schema as db_schema

#: 沙盒库名前缀；随机后缀保证并行执行也不撞名。
SANDBOX_PREFIX = "dfc_s20_sbx_"


# ----------------------------------------------------------------------
# 沙盒库、只读快照与运维小工具
# ----------------------------------------------------------------------
def _dsn_for(database: str) -> str:
    """同一实例上任意数据库的 DSN（复用 support 的 host/port/user/password 约定）。"""
    return support.test_dsn().rsplit("/", 1)[0] + "/" + database


def _admin(sql_text: str) -> None:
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
    """`public` 内关系对象及 OID：任何 DDL（含重建）都会换 OID，等值即零 DDL 证据。"""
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
    """全新库在任何环境都允许初始化（生产也允许首建，不允许「重建」）。"""
    assert db_schema.apply_schema(dsn) == "initialized"


def _drift_manifest(dsn: str) -> None:
    """模拟代码发布带来新 manifest：库内摘要落后，只有重建才能收敛。"""
    _exec(
        dsn,
        "UPDATE public.dfc_schema_version SET checksum = 'drifted-manifest'"
        " WHERE version = 1 AND name = 'target_schema'",
    )


def _relation_exists(dsn: str, name: str) -> bool:
    with psycopg.connect(dsn, autocommit=True) as conn:
        row = conn.execute("SELECT to_regclass(%s) IS NOT NULL", (f"public.{name}",)).fetchone()
    return bool(row and row[0])


# ----------------------------------------------------------------------
# W-SCHEMA-MANIFEST：全新库的 deep 校验不得被 manifest 自己的 DROP 误伤
# ----------------------------------------------------------------------
def test_fresh_database_deep_verify_passes(sandbox_dsn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """回归：`delta.sql` 删掉的 dfc_perm/dfc_asset_folder 不得算缺失对象。"""
    monkeypatch.setenv("DFC_ENV", "production")
    monkeypatch.delenv(db_schema.REBUILD_FLAG, raising=False)

    assert db_schema.apply_schema(sandbox_dsn) == "initialized"
    db_schema.verify_schema(sandbox_dsn, deep=True)

    expected = db_schema.manifest_objects()
    assert ("table", "dfc_perm") not in expected
    assert ("table", "dfc_asset_folder") not in expected
    assert _relation_exists(sandbox_dsn, "dfc_role_module")
    # 第二次启动零 DDL 只读放行。
    assert db_schema.apply_schema(sandbox_dsn) == "ready"


def test_deep_verify_rejects_unknown_object(sandbox_dsn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """manifest 未描述的对象 → deep 校验不就绪（§20 W-SCHEMA-MANIFEST）。"""
    monkeypatch.setenv("DFC_ENV", "production")
    _initialise(sandbox_dsn)
    _exec(sandbox_dsn, "CREATE TABLE public.app_notes (id integer PRIMARY KEY, body text)")

    with pytest.raises(db_schema.SchemaError) as excinfo:
        db_schema.verify_schema(sandbox_dsn, deep=True)
    message = str(excinfo.value)
    assert "public.app_notes" in message
    assert "未描述" in message

    _exec(sandbox_dsn, "DROP TABLE public.app_notes")
    db_schema.verify_schema(sandbox_dsn, deep=True)


# ----------------------------------------------------------------------
# W-SCHEMA-MISSING-CREATE：只补不删、不回填历史数据
# ----------------------------------------------------------------------
def test_missing_table_is_repaired_without_data_loss(
    sandbox_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DFC_ENV", "production")
    _initialise(sandbox_dsn)
    # 另造一行「历史数据」，补建不得清空或重写任何既有表。
    _exec(
        sandbox_dsn,
        "INSERT INTO public.dfc_schema_version(version, name, checksum, applied_at)"
        " VALUES (42, 'legacy-probe', 'keep-me', now())",
    )
    _exec(sandbox_dsn, "DROP TABLE public.dfc_node CASCADE")
    assert not _relation_exists(sandbox_dsn, "dfc_node")

    logs: list[str] = []
    assert db_schema.apply_schema(sandbox_dsn, log=logs.append) == "repaired"

    assert _relation_exists(sandbox_dsn, "dfc_node")
    db_schema.verify_schema(sandbox_dsn, deep=True)
    kept = _fetch(
        sandbox_dsn,
        "SELECT checksum FROM public.dfc_schema_version WHERE version = 42",
    )
    assert kept == [("keep-me",)]
    assert any("受控补建" in line for line in logs)
    # 补齐后再启动回到只读 ready。
    assert db_schema.apply_schema(sandbox_dsn) == "ready"


def test_unknown_object_blocks_repair(sandbox_dsn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """归属未证（public 里有非 manifest 对象）时不得补建，零 DDL。"""
    monkeypatch.setenv("DFC_ENV", "production")
    _initialise(sandbox_dsn)
    _exec(sandbox_dsn, "CREATE TABLE public.app_notes (id integer PRIMARY KEY)")
    _exec(sandbox_dsn, "DROP TABLE public.dfc_node CASCADE")
    before = _snapshot(sandbox_dsn)

    with pytest.raises(db_schema.SchemaError) as excinfo:
        db_schema.apply_schema(sandbox_dsn)

    message = str(excinfo.value)
    assert "未描述" in message
    assert "本次未执行任何 DDL" in message
    assert _snapshot(sandbox_dsn) == before
    assert not _relation_exists(sandbox_dsn, "dfc_node")


# ----------------------------------------------------------------------
# W-SCHEMA-PRODUCTION-GUARD：生产/未声明环境结构不一致直接拒绝
# ----------------------------------------------------------------------
def test_production_refuses_manifest_drift_without_ddl(
    sandbox_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DFC_ENV", "production")
    monkeypatch.setenv(db_schema.REBUILD_FLAG, "1")
    # 旧的「生产库名旁路」已删除：某个历史开关即使被置位，也不能打开生产重建。
    monkeypatch.setenv("DFC_ALLOW_PROD_REBUILD", "1")
    _initialise(sandbox_dsn)
    _drift_manifest(sandbox_dsn)
    before = _snapshot(sandbox_dsn)

    with pytest.raises(db_schema.SchemaError) as excinfo:
        db_schema.apply_schema(sandbox_dsn, rebuild=True)
    message = str(excinfo.value)
    assert "DFC_ENV=production" in message
    assert "本次未执行任何 DDL" in message
    assert _snapshot(sandbox_dsn) == before

    # 未声明 DFC_ENV 同样按 production 处理。
    monkeypatch.delenv("DFC_ENV", raising=False)
    assert db_schema.schema_env() == "production"
    with pytest.raises(db_schema.SchemaError):
        db_schema.apply_schema(sandbox_dsn, rebuild=True)
    assert _snapshot(sandbox_dsn) == before


def test_illegal_env_value_fails_configuration(
    sandbox_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`development` 之类拼错值必须配置失败，绝不归一成 dev 让重建闸门误开。"""
    monkeypatch.setenv(db_schema.REBUILD_FLAG, "1")
    _initialise(sandbox_dsn)
    _drift_manifest(sandbox_dsn)
    before = _snapshot(sandbox_dsn)

    monkeypatch.setenv("DFC_ENV", "development")
    with pytest.raises(dfc_config.ConfigError):
        db_schema.apply_schema(sandbox_dsn, rebuild=True)
    assert _snapshot(sandbox_dsn) == before


# ----------------------------------------------------------------------
# W-SCHEMA-DEVTEST-REBUILD：双条件；重建不碰同库其他 schema
# ----------------------------------------------------------------------
def test_dev_rebuild_needs_flag_and_keeps_other_schema(
    sandbox_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DFC_ENV", "dev")
    monkeypatch.delenv(db_schema.REBUILD_FLAG, raising=False)
    _initialise(sandbox_dsn)
    _drift_manifest(sandbox_dsn)
    _exec(sandbox_dsn, "CREATE SCHEMA app_side")
    _exec(
        sandbox_dsn,
        "CREATE TABLE app_side.app_data (id integer PRIMARY KEY, note text)",
    )
    _exec(sandbox_dsn, "INSERT INTO app_side.app_data(id, note) VALUES (7, '同行其他应用的数据')")
    before = _snapshot(sandbox_dsn)

    # 只有 dev/test 环境、没有显式授权：仍然拒绝且零 DDL。
    with pytest.raises(db_schema.SchemaError) as excinfo:
        db_schema.apply_schema(sandbox_dsn, rebuild=False)
    assert "本次未执行任何 DDL" in str(excinfo.value)
    assert _snapshot(sandbox_dsn) == before

    # 双条件齐备才逐对象重建；其他 schema 的数据原样保留。
    monkeypatch.setenv(db_schema.REBUILD_FLAG, "1")
    logs: list[str] = []
    assert db_schema.apply_schema(sandbox_dsn, rebuild=True, log=logs.append) == "rebuilt"
    db_schema.verify_schema(sandbox_dsn, deep=True)
    assert _fetch(sandbox_dsn, "SELECT note FROM app_side.app_data WHERE id = 7") == [
        ("同行其他应用的数据",)
    ]
    assert any("逐对象重建" in line for line in logs)
    assert db_schema.apply_schema(sandbox_dsn, rebuild=True) == "ready"


# ----------------------------------------------------------------------
# W-SCHEMA-INITIALIZER-LOCK：有界等锁 + 并发不重复 DDL
# ----------------------------------------------------------------------
def test_lock_timeout_refuses_without_ddl(sandbox_dsn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DFC_ENV", "production")
    _initialise(sandbox_dsn)
    before = _snapshot(sandbox_dsn)

    holder = psycopg.connect(sandbox_dsn, autocommit=True)
    try:
        holder.execute("SELECT pg_advisory_lock(%s)", (db_schema.ADVISORY_LOCK_KEY,))
        monkeypatch.setenv(db_schema.LOCK_TIMEOUT_ENV, "0")
        with pytest.raises(db_schema.SchemaError) as excinfo:
            db_schema.apply_schema(sandbox_dsn)
    finally:
        holder.execute("SELECT pg_advisory_unlock(%s)", (db_schema.ADVISORY_LOCK_KEY,))
        holder.close()

    message = str(excinfo.value)
    assert "锁超时" in message or "未获得锁" in message
    assert "未执行任何 DDL" in message
    assert _snapshot(sandbox_dsn) == before

    # 锁释放后同一进程可正常回到只读 ready。
    monkeypatch.delenv(db_schema.LOCK_TIMEOUT_ENV, raising=False)
    assert db_schema.apply_schema(sandbox_dsn) == "ready"


def test_concurrent_startups_do_not_duplicate_ddl(
    sandbox_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """两个进程同时启动：只有一个初始化，另一个等锁后只读复核为 ready。"""
    monkeypatch.setenv("DFC_ENV", "test")
    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(
            pool.map(lambda _: db_schema.apply_schema(sandbox_dsn), range(2))
        )

    assert sorted(outcomes) == ["initialized", "ready"]
    db_schema.verify_schema(sandbox_dsn, deep=True)
    rows = _fetch(
        sandbox_dsn,
        "SELECT count(*) FROM public.dfc_schema_version WHERE version = 1 AND name = 'target_schema'",
    )
    assert rows == [(1,)]
    assert db_schema.apply_schema(sandbox_dsn) == "ready"
