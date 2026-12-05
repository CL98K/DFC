"""设置页的「PostgreSQL 归档（只读）」区：`GET /readiness` 的 `pg_archive` 块。

口径（设计侧已确认的边界）：

1. 归档状态是**观测量**，不是就绪判据。放在 `/readiness` payload 顶层与
   `dependencies` 同级追加（契约 §11 允许追加非敏感字段），不改 `dependencies`
   里已逐项列名的键，也不进 `ready` / `blocked_reasons`——归档读不到不该让
   整个就绪视图 503。
2. 读不到就是 `quality="unknown"` + `quality_reason`（异常类名），**不许 500、
   不许拿 0/空串冒充**。`archived_count=0`（真没归档过）与「读不到」必须可区分。
3. `archive_command` 里若有口令（`PGPASSWORD=` / `password=` / `user:pass@`），
   输出前脱敏成 `***`：设置页要能看到「配了什么命令」，但不该看到口令。
4. 页面不得出现任何写入口（结构守卫在 `web/.tmp/verify/check_s220_archive.mjs`，
   本文件只管服务端）。
"""

from __future__ import annotations

from typing import Any

import pytest

import support
from dfc.services.system import ops as ops_service
from dfc.store.pg import Database


def _run(api_db: str, scenario) -> None:
    support.run(lambda: scenario(api_db))


# --------------------------------------------------------------------------- #
# 1. 真库：五个参数 + 七列统计都读得到，且读不到就是 unknown
# --------------------------------------------------------------------------- #
def test_pg_archive_status_reads_live_settings(api_db: str, monkeypatch) -> None:
    monkeypatch.delenv("DFC_PG_ARCHIVE_DIR", raising=False)

    async def scenario(dsn: str) -> None:
        async with Database(dsn, name="dfc-test-archive", min_size=1, max_size=2) as db:
            status = await ops_service.pg_archive_status(db)

        assert status["quality"] == "fresh", status
        assert status["quality_reason"] is None, status
        assert status["sampled_at"], status
        # 没配环境变量就是 None，不是空串、不是编造的目录
        assert status["target_dir"] is None, status

        settings = status["settings"]
        for name in ("archive_mode", "archive_command", "archive_timeout", "wal_level"):
            assert name in settings, settings
            assert "value" in settings[name], settings[name]
            assert "pending_restart" in settings[name], settings[name]
        # 归档开着才谈得上「有没有在归档」（关着也不是错误，如实报 off）
        assert settings["archive_mode"]["value"] in ("on", "off", "always"), settings
        assert settings["wal_level"]["value"] in ("minimal", "replica", "logical"), settings
        assert settings["archive_timeout"]["value"].isdigit(), settings

        archiver = status["archiver"]
        assert archiver is not None, status
        for name in (
            "archived_count",
            "failed_count",
            "last_archived_wal",
            "last_archived_time",
            "last_failed_wal",
            "last_failed_time",
            "stats_reset",
        ):
            assert name in archiver, archiver
        # 计数是整数（可以为 0，但类型不许是 None/字符串）
        assert isinstance(archiver["archived_count"], int), archiver
        assert isinstance(archiver["failed_count"], int), archiver
        # 没有失败过就是 None：不是 0，也不是空串
        if archiver["failed_count"] == 0:
            assert archiver["last_failed_wal"] is None, archiver
            assert archiver["last_failed_time"] is None, archiver

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 2. 读不到 → unknown + reason，绝不抛、绝不填 0
# --------------------------------------------------------------------------- #
class _BrokenDb:
    """只实现 `fetch_all` 并必然失败：模拟权限/连接/视图缺失。"""

    def __init__(self, exc: BaseException) -> None:
        self._exc = exc
        self.calls = 0

    async def fetch_all(self, sql: str, params: Any = None) -> Any:
        self.calls += 1
        raise self._exc


def test_unreadable_archive_is_unknown_not_zero() -> None:
    async def scenario() -> None:
        status = await ops_service.pg_archive_status(_BrokenDb(RuntimeError("boom")))
        assert status["quality"] == "unknown", status
        # 原因只给异常类名：不带 DSN、不带 SQL、不带路径
        assert status["quality_reason"] == "RuntimeError", status
        assert "boom" not in str(status), status
        # 不许拿 0 或空容器冒充「读到了」
        assert status["settings"] == {}, status
        assert status["archiver"] is None, status
        assert status["sampled_at"], status

    support.run(scenario)


def test_second_query_failure_also_degrades() -> None:
    """第二次查询（pg_stat_archiver）失败也要整体降级，不留半份数据。"""

    class _HalfDb:
        def __init__(self) -> None:
            self.calls = 0

        async def fetch_all(self, sql: str, params: Any = None) -> Any:
            self.calls += 1
            if self.calls == 1:
                return [
                    {"name": "archive_mode", "setting": "on", "pending_restart": False},
                ]
            raise PermissionError("denied")

    async def scenario() -> None:
        status = await ops_service.pg_archive_status(_HalfDb())
        assert status["quality"] == "unknown", status
        assert status["quality_reason"] == "PermissionError", status
        assert status["settings"] == {}, status
        assert status["archiver"] is None, status

    support.run(scenario)


# --------------------------------------------------------------------------- #
# 3. 归档目录：环境变量兜底，显式参数优先
# --------------------------------------------------------------------------- #
def test_target_dir_env_and_argument(monkeypatch) -> None:
    class _EmptyDb:
        async def fetch_all(self, sql: str, params: Any = None) -> Any:
            return [] if "pg_settings" in sql else []

    async def scenario() -> None:
        db = _EmptyDb()
        monkeypatch.delenv("DFC_PG_ARCHIVE_DIR", raising=False)
        assert (await ops_service.pg_archive_status(db))["target_dir"] is None

        monkeypatch.setenv("DFC_PG_ARCHIVE_DIR", "/srv/pgwal")
        assert (await ops_service.pg_archive_status(db))["target_dir"] == "/srv/pgwal"

        # 显式参数优先于环境变量
        status = await ops_service.pg_archive_status(db, target_dir="/explicit")
        assert status["target_dir"] == "/explicit", status

        # 环境变量是空串时按未配置处理（不是把空串当目录）
        monkeypatch.setenv("DFC_PG_ARCHIVE_DIR", "")
        assert (await ops_service.pg_archive_status(db))["target_dir"] is None

        # 两次查询都返回空：参数缺失如实留空，但整条仍是 ok（没报错）
        status = await ops_service.pg_archive_status(db)
        assert status["quality"] == "fresh", status
        assert status["archiver"] is None, status
        assert status["settings"] == {}, status

    support.run(scenario)


# --------------------------------------------------------------------------- #
# 4. 口令脱敏
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(
    "command, expected",
    [
        ("/usr/bin/pg_basebackup --password=topsecret", "/usr/bin/pg_basebackup --password=***"),
        (
            "PGPASSWORD='p@ss word' rsync %p /wal/%f",
            "PGPASSWORD=*** rsync %p /wal/%f",
        ),
        (
            "curl --fail postgres://backup:hunter2@wal.example/db -T %p",
            "curl --fail postgres://backup:***@wal.example/db -T %p",
        ),
        ("copy /Y %p D:/pgwal/%f", "copy /Y %p D:/pgwal/%f"),
        (None, None),
    ],
)
def test_archive_command_masking(command: Any, expected: Any) -> None:
    assert ops_service._mask_command(command) == expected


# --------------------------------------------------------------------------- #
# 5. GET /readiness 追加 pg_archive：既有键一个不动、只读、权限不变
# --------------------------------------------------------------------------- #
def test_readiness_payload_appends_pg_archive(api_db: str, monkeypatch) -> None:
    monkeypatch.delenv("DFC_PG_ARCHIVE_DIR", raising=False)

    async def scenario(api: support.Api) -> None:
        admin = await api.ready_token()
        resp = await api.get("/readiness", token=admin)
        assert resp.status in (200, 503), resp.raw
        data = resp.data

        # 既有顶层键一个都不许少（本卡只做追加）
        for name in ("sampled_at", "roles", "checks", "dependencies", "ready", "blocked_reasons"):
            assert name in data, (name, data)

        assert "pg_archive" in data, data
        archive = data["pg_archive"]
        assert archive["quality"] == "fresh", archive
        assert archive["settings"]["archive_mode"]["value"] in ("on", "off", "always"), archive
        # 归档块不塞进 dependencies（那里的键已在契约里逐项列名）
        assert "pg_archive" not in data["dependencies"], data["dependencies"]

        # 归档不可观测不进 blocked_reasons：把原因伪装成故障会让 503 变成噪音
        assert all("archive" not in str(reason) for reason in data["blocked_reasons"]), data

        # 只读：GET 不改变归档配置，也不触发任何写
        again = await api.get("/readiness", token=admin)
        assert again.status == resp.status, again.raw
        assert again.data["pg_archive"]["quality"] == "fresh", again.data["pg_archive"]

        # 权限沿用 settings 模块的只读政策：`normal` 出厂持有 settings（16 模块里除
        # identity 外全开），因此能读到 200/503；审计角色出厂只开 audit，读不到 403
        # （契约 §9.16 readiness 行、架构 §2967「AUDITOR 不由审计身份获得此权限」）。
        password = "Passw0rd#2026"
        created = await api.create_user(admin, "archive_auditor1", role="auditor", password=password)
        assert created.status == 201, created.raw
        plain = await api.login_token("archive_auditor1", password)
        denied = await api.get("/readiness", token=plain)
        assert denied.status == 403, denied.raw
        assert denied.err == "auth.forbidden", denied.raw

    support.run(lambda: _scenario_api(api_db, scenario))


async def _scenario_api(dsn: str, scenario) -> None:
    async with support.running_api(dsn) as api:
        await scenario(api)
