"""pytest 夹具：真实 PostgreSQL 测试库的准备与每测试清场。

设计取舍：
- 测试库与开发库分开（默认 `dfc_test`），避免清表误伤 `dfc`；
- 每个测试前 TRUNCATE 全部业务表（保留 `dfc_schema_version` 免重跑迁移），
  再跑一次 `bootstrap`（内置角色 + 12×N 权限矩阵 + 引导超管），保证用例互不影响；
- 权限矩阵是进程内缓存（`perm.gate()`），清库后必须显式失效，否则会读到上一个用例的旧值。
"""

from __future__ import annotations

import asyncio
import logging
import os
import sys

import psycopg
import pytest

#: 让 `import support`（同目录测试辅助模块）在任意 pytest 调用方式下都可用
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# 目标 schema 安全重建门（架构 §10.5.2）：测试库是专用 DFC 库，显式声明
# dev/test 环境 + 显式重建授权；生产或未声明环境仍默认拒绝。
os.environ.setdefault("DFC_ENV", "test")
os.environ.setdefault("DFC_SCHEMA_REBUILD", "1")

# 临时目录口径：pytest 的 basetemp、`tmp_path` 与用例里未显式传 `dir=` 的
# `tempfile` 调用一律落 `<项目>/TEMP/pytest/`，不写工程外的系统临时目录。
# 必须在 pytest 建 basetemp 之前生效，所以放在 conftest 导入期。
from dfc.common import tempdir  # noqa: E402  （必须晚于 DFC_ENV 设置）

tempdir.configure(child="pytest")

# Windows 下的 pytest 临时目录兼容层（D-211）。
# 本机（Windows + 受限令牌/宿主 ACL）用 mode 0700 建出来的目录**连创建者自己都
# 进不去**：`os.mkdir(mode=0o700)` 成功，随后 `listdir`/建文件一律 WinError 5。
# 产品代码早就绕开了这个坑（`dfc/services/resource/tabular.py` 的 D-211 注释），
# 但 pytest 把 0700 硬编码在 `_pytest.tmpdir` 里（`getbasetemp` 的 `mkdir(mode=0o700)`
# 与 `mktemp` 的 `make_numbered_dir(..., mode=0o700)`），于是所有 `tmp_path` 用例在
# setup 阶段就 PermissionError——那不是用例失败，是脚手架建不出目录。
# 这里只在 Windows 上把这两个入口的目录权限位放宽到 0777：只影响**测试**脚手架目录，
# 不改产品语义，也不动任何断言。
if os.name == "nt":  # pragma: no cover - 平台相关，Linux CI 走原生 0700
    import tempfile as _tempfile
    from pathlib import Path as _Path

    from _pytest import pathlib as _pytest_pathlib
    from _pytest import tmpdir as _pytest_tmpdir

    _make_numbered_dir = _pytest_pathlib.make_numbered_dir

    def _make_numbered_dir_open(*args, mode: int = 0o700, **kwargs):  # noqa: ANN001
        return _make_numbered_dir(*args, mode=0o777, **kwargs)

    _pytest_tmpdir.make_numbered_dir = _make_numbered_dir_open

    def _getbasetemp(self):  # noqa: ANN001
        if self._basetemp is not None:
            return self._basetemp
        if self._given_basetemp is not None:
            given = self._given_basetemp
            given.mkdir(parents=True, exist_ok=True)
            self._basetemp = given.resolve()
            return self._basetemp
        root = _Path(
            os.environ.get("PYTEST_DEBUG_TEMPROOT") or _tempfile.gettempdir()
        ).resolve()
        user = _pytest_tmpdir.get_user() or "unknown"
        # 目录名加 `-open` 后缀：历史上（无本兼容层时）建出的 `pytest-of-<user>`
        # 是 0700 的、连创建者都进不去且删不掉，不能复用它，否则会一直撞
        # `listdir` 的 WinError 5。
        rootdir = root.joinpath(f"pytest-of-{user}-open")
        rootdir.mkdir(exist_ok=True)
        self._basetemp = _make_numbered_dir_open(rootdir, "pytest-", mode=0o777)
        return self._basetemp

    _pytest_tmpdir.TempPathFactory.getbasetemp = _getbasetemp

from dfc import config
from dfc.services.auth import bootstrap as bootstrap_service
from dfc.services.auth import perm
from dfc.store import schema as db_schema
from dfc.store.pg import Database

import support

log = logging.getLogger("dfc.tests")


def _require_password() -> None:
    """数据库验收守卫（§9.49）：显式配置了测试库就必须报错，不能静默跳过。"""
    gap = support.pg_acceptance_gap()
    if gap is None:
        return
    if gap:
        raise pytest.UsageError(gap)
    pytest.skip("缺少 DFC_PGPW 环境变量，跳过需要真实 PostgreSQL 的测试")


def _ensure_database() -> None:
    """测试库不存在则创建（`CREATE DATABASE` 不能跑在事务里）。"""
    database = support.test_dsn().rsplit("/", 1)[-1]
    with psycopg.connect(support.server_dsn(), autocommit=True) as conn:
        exists = conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (database,)).fetchone()
        if not exists:
            conn.execute(f'CREATE DATABASE "{database}"')


def _drop_undeclared_public_tables(dsn: str) -> list[str]:
    """清掉测试库里 manifest 未声明的残留表（测试自己建的探针/脚手架表）。

    这些表来自用例中途创建、失败时没走到清理的路径（rt_*/z215_*/src_* 等）。
    `apply_schema(rebuild=True)` 会因「存在未声明对象」拒绝重建，导致后续所有
    依赖 `migrated_dsn` 的用例整片报错——这是顺序依赖，不是被测代码的缺陷。
    只对 `support.test_dsn()` 生效（生产库名已在 `test_dsn` 里被拒）。
    """
    declared = {name for kind, name in db_schema.manifest_objects() if kind == "table"}
    with psycopg.connect(dsn, autocommit=True) as conn:
        rows = conn.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'public'"
        ).fetchall()
        extra = sorted(row[0] for row in rows if row[0] not in declared)
        if extra:
            names = ", ".join(f'public."{name}"' for name in extra)
            conn.execute(f"DROP TABLE IF EXISTS {names} CASCADE")
        return extra


def _truncate_all(dsn: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        rows = conn.execute(
            "SELECT tablename FROM pg_tables"
            " WHERE schemaname = 'public' AND tablename <> 'dfc_schema_version'"
        ).fetchall()
        if not rows:
            return
        names = ", ".join(f'"{row[0]}"' for row in rows)
        conn.execute(f"TRUNCATE {names} RESTART IDENTITY CASCADE")


async def _seed_builtin_operators(dsn: str) -> None:
    """补回内置算子的参考数据（迁移 `0083_operator_builtin_seed.sql` 播种的那 9 行）。

    清场把业务表全部 TRUNCATE 掉，迁移播种的数据也随之消失；而内置算子现在是
    真实的库行（服务层不再用常量合成），所以清场后必须按同一口径补回，否则
    每个用例都会看到「算子库是空的」这种与生产不一致的假象。
    """
    from dfc.services.operator import operator as operator_service

    db = Database(dsn, name="dfc-tests-operator-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await operator_service.ensure_builtin_operators(db)
    finally:
        await db.close()


async def _seed_test_workspace(dsn: str) -> None:
    db = Database(dsn, name="dfc-tests-workspace-seed", min_size=1, max_size=2)
    await db.open()
    try:
        await support.seed_test_workspace(db)
    finally:
        await db.close()


async def _bootstrap(dsn: str) -> None:
    db = Database(dsn, name="dfc-bootstrap", min_size=1, max_size=2)
    await db.open()
    try:
        await bootstrap_service.bootstrap(db, None, log)
    finally:
        await db.close()


@pytest.fixture(scope="session")
def migrated_dsn() -> str:
    """迁移已应用到最新版本的测试库 DSN（A2 每次跑测试都会重放一遍一致性校验）。"""
    _require_password()
    _ensure_database()
    dsn = support.test_dsn()
    dropped = _drop_undeclared_public_tables(dsn)
    if dropped:
        log.warning("清掉测试库未声明的残留表：%s", ", ".join(dropped))
    outcome = db_schema.apply_schema(dsn, rebuild=True, log=log.info)
    log.info("测试库目标 schema 就绪：%s", outcome)
    db_schema.verify_schema(dsn)
    return dsn


@pytest.fixture(autouse=True)
def _import_scratch(tmp_path, monkeypatch: pytest.MonkeyPatch) -> None:
    """给文件导入一个可用的暂存目录（D-136）。

    生产口径是「暂存目录未配置即拒绝文件导入」，所以测试必须显式给一个；
    这里统一指到本用例自己的临时目录，避免污染开发机，也避免用例之间互相看见探针文件。
    需要验证「未配置即拒绝」的用例自己 `delenv` 覆盖即可。
    """
    from dfc.services.resource import tabular

    scratch = tmp_path / "import-scratch"
    scratch.mkdir(exist_ok=True)
    monkeypatch.setenv(tabular._ENV_PREFIX + "SCRATCH_DIR", str(scratch))
    monkeypatch.setattr(tabular, "_warned", set())
    monkeypatch.setattr(tabular, "_gate_in_flight", 0)


@pytest.fixture()
def api_db(migrated_dsn: str, monkeypatch: pytest.MonkeyPatch) -> str:
    """清场后的测试库 DSN，且已重新引导超管（口令固定为 `support.ADMIN_PASSWORD`）。"""
    monkeypatch.setattr(config, "BOOTSTRAP_ACCOUNT", support.ADMIN_ACCOUNT)
    monkeypatch.setattr(config, "BOOTSTRAP_NAME", "超级管理员")
    monkeypatch.setattr(config, "BOOTSTRAP_PASSWORD", support.ADMIN_PASSWORD)

    _truncate_all(migrated_dsn)
    # 内置算子是 bootstrap 播种的真实库行，清场会一并清掉 → 按同一口径补回。
    support.run(lambda: _seed_builtin_operators(migrated_dsn))
    # 清库后进程内权限缓存必须失效，否则会读到上一个用例的旧矩阵
    perm.gate().reset()

    support.run(lambda: _bootstrap(migrated_dsn))
    # 设计没有默认空间（架构 §A.1.R）：每用例显式准备测试业务空间与默认分类，
    # 资产的 workspace_id/category_id 都指向它们。
    support.run(lambda: _seed_test_workspace(migrated_dsn))
    return migrated_dsn
