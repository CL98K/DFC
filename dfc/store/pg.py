"""PostgreSQL 连接池（psycopg 3 异步 + psycopg_pool）。

架构设计 §10.3：连接池是**进程内对象**，每个进程一个池直接 `execute`，不需要
写队列；多行原子变更用显式事务。禁止在元库事务里做 NATS / 客户源库网络 IO。

本模块只负责「拿连接、开事务、跑语句」，不含任何业务语义。
"""

from __future__ import annotations

import contextlib
from typing import Any, AsyncIterator, Sequence

from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

from dfc.store.dsn_policy import enforce_tls


class Database:
    """读写池封装。所有方法都是协程，异常向上冒泡，不做吞异常。"""

    def __init__(
        self,
        dsn: str,
        *,
        name: str = "dfc-api",
        min_size: int = 1,
        max_size: int = 8,
        wait_timeout: float = 15.0,
        statement_timeout_ms: int = 15000,
        require_tls: bool | None = None,
        sslrootcert: str | None = None,
    ) -> None:
        self.name = name
        self._wait_timeout = wait_timeout
        # TLS 策略在建池前求值：不安全/不完整的 DSN 直接抛 config.ConfigError 拒启，
        # 不把「连接可以建立」误当成「部署达标」（部署与运维 `:193`/`:194`）。
        self._conninfo = enforce_tls(dsn, required=require_tls, sslrootcert=sslrootcert)
        self._pool = AsyncConnectionPool(
            conninfo=self._conninfo,
            min_size=min_size,
            max_size=max_size,
            name=name,
            timeout=wait_timeout,
            open=False,
            kwargs={
                "row_factory": dict_row,
                "application_name": name,
                # 会话时区固定 UTC（D-092）：库内绝对时间已统一为 TIMESTAMPTZ，会话时区只影响
                # 「取出来给谁看」。固定 UTC 后，直接连库排查（psql / 只读账号）看到的是标准瞬时，
                # 不会被连接参数悄悄偏移 8 小时；对外文案照样由 timeutil.fmt 显式转 Asia/Shanghai。
                "options": (
                    f"-c statement_timeout={int(statement_timeout_ms)} "
                    "-c timezone=UTC "
                    "-c idle_in_transaction_session_timeout=30000"
                ),
            },
        )

    # ---- 生命周期 -------------------------------------------------------
    async def open(self, *, wait: bool = True, timeout: float | None = None) -> None:
        await self._pool.open(wait=wait, timeout=self._wait_timeout if timeout is None else timeout)

    async def close(self) -> None:
        await self._pool.close()

    async def __aenter__(self) -> "Database":
        await self.open()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        await self.close()

    # ---- 连接与事务 -----------------------------------------------------
    @contextlib.asynccontextmanager
    async def connection(self) -> AsyncIterator[Any]:
        """借出一个连接；退出时提交（只读语句也走同一路径）。"""
        async with self._pool.connection() as conn:
            yield conn

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[Any]:
        """显式事务：异常时回滚，正常退出提交。"""
        async with self._pool.connection() as conn:
            async with conn.transaction():
                yield conn

    # ---- 常用快捷方法 ---------------------------------------------------
    async def fetch_all(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        async with self.connection() as conn:
            cursor = await conn.execute(sql, params)
            return list(await cursor.fetchall())

    async def fetch_one(self, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
        async with self.connection() as conn:
            cursor = await conn.execute(sql, params)
            return await cursor.fetchone()

    async def fetch_value(self, sql: str, params: Sequence[Any] = ()) -> Any:
        row = await self.fetch_one(sql, params)
        if row is None:
            return None
        return next(iter(row.values()))

    async def execute(self, sql: str, params: Sequence[Any] = ()) -> int:
        """执行写语句（自带事务），返回受影响行数。"""
        async with self.transaction() as conn:
            cursor = await conn.execute(sql, params)
            return cursor.rowcount

    async def executemany(self, sql: str, params_seq: Sequence[Sequence[Any]]) -> int:
        """批量执行同一条写语句（**同一个事务**），返回受影响行数。

        整批要么全成功要么全回滚；空序列直接返回 0，不借用连接。
        psycopg 3 的 `executemany` 在游标上（连接没有这个方法）。
        """
        if not params_seq:
            return 0
        async with self.transaction() as conn:
            async with conn.cursor() as cursor:
                await cursor.executemany(sql, params_seq)
                return cursor.rowcount

    async def ping(self) -> bool:
        try:
            await self.fetch_value("SELECT 1")
            return True
        except Exception:  # 健康检查只回答「通不通」
            return False

    @property
    def stats(self) -> dict[str, int]:
        data = self._pool.get_stats()
        return {
            "pool_min": int(data.get("pool_min", 0)),
            "pool_max": int(data.get("pool_max", 0)),
            "pool_size": int(data.get("pool_size", 0)),
            "pool_available": int(data.get("pool_available", 0)),
            "requests_waiting": int(data.get("requests_waiting", 0)),
        }
