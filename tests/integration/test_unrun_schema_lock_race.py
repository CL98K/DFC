"""R12 `W-SCHEMA-INIT-LOCK` 补测：初始化锁的真实竞争（多实例同启 / 锁被占 / 中途释放）。

设计 `docs/design/测试与验收.md`（§20 W-SCHEMA-*）与 `dfc/store/schema.py:392 _acquire_lock`：

- 有界等待（`DFC_SCHEMA_LOCK_TIMEOUT`，默认 30s），拿不到锁即拒绝就绪，**本次零 DDL**；
- 唯一初始化者在锁内创建结构；并发启动的其他实例拿到锁后看到摘要与对象都一致，
  只读放行 `ready`，不重复 DDL；
- 持锁进程异常释放（会话级 advisory 锁随会话消失）后，等待方仍能在超时内接手并完成。

三个场景各用**独立空库**（本卡自建的 `dfc_test_unrun_lock_*`），不去碰 `dfc_test_unrun`
既有结构，也不与其它子代理的库竞争。
"""

from __future__ import annotations

import os
import threading
import time
from urllib.parse import urlsplit, urlunsplit

import psycopg
import pytest

import support
from dfc.store.schema import ADVISORY_LOCK_KEY, SchemaError, apply_schema

pytestmark = pytest.mark.skipif(
    not os.environ.get("DFC_PGPW"), reason="缺少 DFC_PGPW 环境变量，需要真实 PostgreSQL"
)


def _dsn_for(database: str) -> str:
    """把测试 DSN 的库名换成指定库（凭据/主机/端口沿用 support 的解析）。"""
    parts = urlsplit(support.test_dsn())
    return urlunsplit((parts.scheme, parts.netloc, "/" + database, parts.query, parts.fragment))


def _recreate_database(database: str) -> str:
    """重建一个干净的空库，返回它的 DSN。"""
    with psycopg.connect(support.server_dsn(), connect_timeout=10, autocommit=True) as conn:
        conn.execute(
            f'DROP DATABASE IF EXISTS "{database}" WITH (FORCE)'
        )
        conn.execute(f'CREATE DATABASE "{database}"')
    return _dsn_for(database)


def _business_tables(dsn: str) -> int:
    """库内已建成的 DFC 业务表数量（用于证明「拒绝就绪时零 DDL」）。"""
    with psycopg.connect(dsn, connect_timeout=10, autocommit=True) as conn:
        row = conn.execute(
            "SELECT count(*) FROM information_schema.tables"
            " WHERE table_schema = 'public' AND table_name LIKE 'dfc\\_%'"
        ).fetchone()
    return int(row[0])


def test_lock_held_by_another_instance_times_out_with_zero_ddl(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """另一个会话占着初始化锁：等待有界、超时拒绝就绪、且一条 DDL 都没执行。"""
    dsn = _recreate_database("dfc_test_unrun_lock_a")
    monkeypatch.setenv("DFC_SCHEMA_LOCK_TIMEOUT", "1")
    monkeypatch.setenv("DFC_ENV", "test")

    holder = psycopg.connect(dsn, connect_timeout=10, autocommit=True)
    try:
        got = holder.execute(
            "SELECT pg_try_advisory_lock(%s)", (ADVISORY_LOCK_KEY,)
        ).fetchone()
        assert got is not None and got[0], "测试自己没能占住初始化锁"

        started = time.monotonic()
        with pytest.raises(SchemaError) as excinfo:
            apply_schema(dsn, rebuild=False)
        elapsed = time.monotonic() - started

        message = str(excinfo.value)
        assert "等待 schema 初始化锁超时" in message, message
        assert "拒绝就绪" in message, message
        assert "本次未执行任何 DDL" in message, message
        assert 0.8 <= elapsed < 10, f"等待应约 1s 有界，实际 {elapsed:.2f}s"
        assert _business_tables(dsn) == 0, "拿不到锁时不得留下任何结构"
    finally:
        holder.close()

    # 锁随会话释放：同一个库此时可以正常初始化，证明超时不是永久放弃。
    assert apply_schema(dsn, rebuild=False) == "initialized"
    assert _business_tables(dsn) > 0


def test_waiter_takes_over_after_holder_releases(monkeypatch: pytest.MonkeyPatch) -> None:
    """持锁方在等待窗口内释放：等待方接手完成初始化，返回 initialized。"""
    dsn = _recreate_database("dfc_test_unrun_lock_b")
    monkeypatch.setenv("DFC_SCHEMA_LOCK_TIMEOUT", "60")
    monkeypatch.setenv("DFC_ENV", "test")

    holder = psycopg.connect(dsn, connect_timeout=10, autocommit=True)
    got = holder.execute("SELECT pg_try_advisory_lock(%s)", (ADVISORY_LOCK_KEY,)).fetchone()
    assert got is not None and got[0]

    released = threading.Event()

    def _release_later() -> None:
        time.sleep(1.0)
        holder.execute("SELECT pg_advisory_unlock(%s)", (ADVISORY_LOCK_KEY,))
        released.set()

    releaser = threading.Thread(target=_release_later, daemon=True)
    started = time.monotonic()
    try:
        releaser.start()
        assert apply_schema(dsn, rebuild=False) == "initialized"
        elapsed = time.monotonic() - started
        assert released.is_set(), "等待方应先被锁挡住，等释放后再接手"
        assert elapsed >= 0.9, f"应在锁释放后才完成，实际 {elapsed:.2f}s"
        assert _business_tables(dsn) > 0
    finally:
        releaser.join(timeout=5)
        holder.close()


def test_two_instances_starting_together_elect_one_initializer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """两个实例同时对空库初始化：恰一个 initialized，另一个只读放行 ready，无异常。"""
    dsn = _recreate_database("dfc_test_unrun_lock_c")
    monkeypatch.setenv("DFC_SCHEMA_LOCK_TIMEOUT", "120")
    monkeypatch.setenv("DFC_ENV", "test")

    results: dict[str, str] = {}
    errors: dict[str, BaseException] = {}
    barrier = threading.Barrier(2)

    def _run(tag: str) -> None:
        try:
            barrier.wait(timeout=30)
            results[tag] = apply_schema(dsn, rebuild=False)
        except BaseException as exc:  # noqa: BLE001 - 记录后由主线程断言
            errors[tag] = exc

    threads = [threading.Thread(target=_run, args=(tag,), daemon=True) for tag in ("a", "b")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=180)

    assert not errors, f"并发初始化不应报错：{errors}"
    assert sorted(results.values()) == ["initialized", "ready"], results
    assert _business_tables(dsn) > 0

    # 结构已就绪后，第三个实例只能只读放行（零 DDL）。
    assert apply_schema(dsn, rebuild=False) == "ready"
