"""保留期清理（设计 §10.6、契约 §9.8）：配置键、硬下限、二次确认、归档、分批删除。

覆盖：
1. 六个保留期键的默认值已入库，`GET /settings` 能读到 25 业务键 + 2 元数据键；
2. 低于硬下限 → 400 `setting.retention_below_min`；
3. 缩短保留期未确认 → 409 `setting.retention_shorten_confirm`（四个影响面字段齐全）；
4. 带 `confirm_retention_shorten=true` → 200 且新值生效；
5. 加长保留期不需要确认 → 200；
6. 6000 条过期 + 100 条未过期的 `dfc_exec_log` → 按 5000 一批删掉 6000 条、留下 100 条；
7. `dfc_audit` 先归档到 `data/archive/*.jsonl` 再删，归档行数 == 删除行数；
8. 每轮清理写一条 `action="retention.run"` 的审计；
9. `idempotency.cleanup_expired` 只删过期且 `completed` 的行。
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from typing import Any, Awaitable, Callable

import pytest
import support
from dfc.common import timeutil
from dfc.services import idempotency, retention
from dfc.services.setting import BUSINESS_KEYS, CONCURRENCY_KEYS, META_KEYS
from dfc.store.pg import Database

ROOT = Path(__file__).resolve().parents[2]

#: 六个保留期键的出厂默认值（设计 §10.6.1）
DEFAULT_DAYS = {
    "retention_exec_chunk_days": 7,
    "retention_exec_log_days": 7,
    "retention_execution_days": 90,
    "retention_alert_days": 90,
    "retention_audit_days": 180,
    "retention_login_attempt_days": 30,
}

Scenario = Callable[..., Awaitable[None]]


def _run_plain(api_db: str, scenario: Scenario) -> None:
    """只给数据库连接（不需要 HTTP 服务）的场景。"""

    async def _main() -> None:
        db = Database(api_db, name="test-retention", min_size=1, max_size=2)
        await db.open()
        try:
            await scenario(db)
        finally:
            await db.close()

    support.run(_main)


def _run_with_api(api_db: str, scenario: Scenario) -> None:
    """给数据库连接 + 真实 HTTP 服务的场景。"""

    async def _main() -> None:
        db = Database(api_db, name="test-retention", min_size=1, max_size=2)
        await db.open()
        try:
            async with support.running_api(api_db) as api:
                await scenario(db, api)
        finally:
            await db.close()

    support.run(_main)


async def _setting_text(db: Database, key: str) -> Any:
    return await db.fetch_value("SELECT value FROM dfc_setting WHERE key = %s", (key,))


async def _put_settings(api, token: str, body: dict):
    """带 If-Match 的 `PUT /settings`。

    契约 §9.16（`:1641`）要求写设置必须先读版本，缺 `If-Match` 是 428
    `common.precondition_required`——比业务校验更早返回，所以每个写入用例
    都得先把当前 etag 拿到手。
    """
    current = await api.get("/settings", token=token)
    assert current.status == 200, current.raw
    return await api.put(
        "/settings",
        token=token,
        body=body,
        headers={"If-Match": current.data["etag"]},
    )


# ---------------------------------------------------------------------------
# 1) 默认值与 GET /settings
# ---------------------------------------------------------------------------
def test_retention_defaults_present(api_db: str) -> None:
    """六个键的默认值已由 bootstrap 写入，`GET /settings` 扁平读出 30 键。"""

    async def _scenario(db: Database, api) -> None:
        rows = await db.fetch_all(
            "SELECT key, value FROM dfc_setting WHERE key = ANY(%s)",
            (list(BUSINESS_KEYS),),
        )
        stored = {row["key"]: row["value"] for row in rows}
        # bootstrap 现登记全部 25 个业务键（原有 17 项 + 8 项运行参数，见
        # `bootstrap.SETTING_DEFAULTS` 与 `setting.FULL_DEFAULTS` 逐键同值）。
        assert len(stored) == 25, stored.keys()
        for key, days in DEFAULT_DAYS.items():
            assert stored[key] == str(days), (key, stored.get(key))

        token = await api.ready_token()
        resp = await api.get("/settings", token=token)
        assert resp.status == 200, resp.raw
        data = resp.data
        assert set(data) == set(BUSINESS_KEYS) | set(META_KEYS) | set(CONCURRENCY_KEYS), sorted(data)
        assert len(data) == 30, "25 个业务键 + updated_at/updated_by + revision/etag/effective_at"
        for key, days in DEFAULT_DAYS.items():
            assert data[key] == days, (key, data[key])

    _run_with_api(api_db, _scenario)


# ---------------------------------------------------------------------------
# 2) 低于硬下限
# ---------------------------------------------------------------------------
def test_retention_below_min_rejected(api_db: str) -> None:
    """审计日志的硬下限是 90 天（合规），填 30 天必须 400 且不改库。"""

    async def _scenario(db: Database, api) -> None:
        token = await api.ready_token()
        resp = await _put_settings(api, token, {"retention_audit_days": 30})
        assert resp.status == 400, resp.raw
        assert resp.err == "setting.retention_below_min", resp.raw
        assert await _setting_text(db, "retention_audit_days") == "180"

        # 同一份规则对每个键都成立：执行记录的硬下限是 7 天
        resp = await _put_settings(api, token, {"retention_execution_days": 3})
        assert resp.status == 400, resp.raw
        assert resp.err == "setting.retention_below_min", resp.raw

    _run_with_api(api_db, _scenario)


# ---------------------------------------------------------------------------
# 3) 缩短保留期要二次确认
# ---------------------------------------------------------------------------
def test_retention_shorten_requires_confirm(api_db: str) -> None:
    """缩短保留期先给 409 + 影响面（表/起止天数/待删行数/保留截止点）。"""

    async def _scenario(db: Database, api) -> None:
        moment = timeutil.now()
        ancient = timeutil.fmt(moment - timedelta(days=200))
        for index in range(4):
            await db.execute(
                "INSERT INTO dfc_audit (ts, account, name, role, action, target, result)"
                " VALUES (%s, 'archivist', '归档', 'normal', '登录', %s, 'ok')",
                (ancient, f"old-{index}"),
            )
        token = await api.ready_token()
        resp = await _put_settings(api, token, {"retention_audit_days": 90})
        assert resp.status == 409, resp.raw
        assert resp.err == "setting.retention_shorten_confirm", resp.raw

        impact = resp.data
        assert isinstance(impact, dict), resp.raw
        assert set(impact) == {"table", "from", "to", "will_delete_rows", "oldest_kept"}, impact
        assert impact["table"] == "dfc_audit"
        assert impact["from"] == 180
        assert impact["to"] == 90
        assert isinstance(impact["will_delete_rows"], str), impact
        # 影响面必须和独立数出来的行数一致（4 条 200 天前的审计行）
        cutoff = timeutil.fmt(timeutil.now() - timedelta(days=90))
        expected = await db.fetch_value(
            "SELECT count(*) FROM dfc_audit WHERE ts::timestamp < %s::timestamp", (cutoff,)
        )
        assert int(expected) >= 4
        assert impact["will_delete_rows"] == str(expected), impact

        # oldest_kept = now - 新值天数，格式 YYYY-MM-DD HH:MM:SS
        oldest = impact["oldest_kept"]
        assert isinstance(oldest, str) and len(oldest) == 19, oldest
        parsed = timeutil.parse(oldest)
        delta = timeutil.now() - parsed
        assert timedelta(days=89) < delta < timedelta(days=91), delta

        # 未确认 → 值不变
        assert await _setting_text(db, "retention_audit_days") == "180"

    _run_with_api(api_db, _scenario)


# ---------------------------------------------------------------------------
# 4) 带确认标记就落库
# ---------------------------------------------------------------------------
def test_retention_shorten_with_confirm_applied(api_db: str) -> None:
    """带 `confirm_retention_shorten=true` 后 200，新值生效且标记不落库。"""

    async def _scenario(db: Database, api) -> None:
        token = await api.ready_token()
        resp = await _put_settings(
            api, token, {"retention_audit_days": 90, "confirm_retention_shorten": True}
        )
        assert resp.status == 200, resp.raw
        assert resp.data["retention_audit_days"] == 90
        assert await _setting_text(db, "retention_audit_days") == "90"
        # 确认标记是请求级参数，不能变成设置项
        assert await _setting_text(db, "confirm_retention_shorten") is None

    _run_with_api(api_db, _scenario)


# ---------------------------------------------------------------------------
# 5) 加长不需要确认
# ---------------------------------------------------------------------------
def test_retention_lengthen_needs_no_confirm(api_db: str) -> None:
    """加长保留期不会删数据，直接 200。"""

    async def _scenario(db: Database, api) -> None:
        token = await api.ready_token()
        resp = await _put_settings(api, token, {"retention_exec_log_days": 30})
        assert resp.status == 200, resp.raw
        assert resp.data["retention_exec_log_days"] == 30
        assert await _setting_text(db, "retention_exec_log_days") == "30"

    _run_with_api(api_db, _scenario)


# ---------------------------------------------------------------------------
# 6) 分批删除（5000 一批）
# ---------------------------------------------------------------------------
def test_run_once_deletes_exec_log_in_batches(api_db: str) -> None:
    """6000 条过期 + 100 条未过期 → 删掉 6000、留下 100（跨两批）。"""

    async def _scenario(db: Database) -> None:
        moment = timeutil.now()
        expired = moment - timedelta(days=20)
        fresh = moment
        await db.execute(
            "INSERT INTO dfc_exec_log (execution_id, step_id, ts, level, msg, workspace_id)"
            " SELECT 'exec-retention', 'step-1', %s, 'INFO', 'expired-' || g, %s"
            " FROM generate_series(1, %s) AS g",
            (expired, support.TEST_WORKSPACE_ID, 6000),
        )
        await db.execute(
            "INSERT INTO dfc_exec_log (execution_id, step_id, ts, level, msg, workspace_id)"
            " SELECT 'exec-retention', 'step-1', %s, 'INFO', 'fresh-' || g, %s"
            " FROM generate_series(1, %s) AS g",
            (fresh, support.TEST_WORKSPACE_ID, 100),
        )

        counts = await retention.run_once(db, now=moment)
        assert counts["dfc_exec_log"] == 6000, counts
        assert await db.fetch_value("SELECT count(*) FROM dfc_exec_log") == 100

        # 幂等：再跑一轮不再删（没有过期行了）
        again = await retention.run_once(db, now=moment)
        assert again["dfc_exec_log"] == 0, again

    _run_plain(api_db, _scenario)


# ---------------------------------------------------------------------------
# 7) 审计表先归档再删
# ---------------------------------------------------------------------------
def test_run_once_archives_audit_before_delete(api_db: str) -> None:
    """`dfc_audit` 过期行先落到 `data/archive/<table>-YYYYMMDD.jsonl` 再删。"""

    async def _scenario(db: Database) -> None:
        moment = timeutil.now()
        # D-092：dfc_audit.ts 在 0037 后是 TIMESTAMPTZ，插入要给瞬时；
        # 给 fmt() 的墙钟串会被会话时区 UTC 解释，整体偏早 8 小时。
        ancient = moment - timedelta(days=200)
        fresh = moment
        for index in range(5):
            await db.execute(
                "INSERT INTO dfc_audit (ts, account, name, role, action, target, result)"
                " VALUES (%s, 'archivist', '归档', 'normal', '登录', %s, 'ok')",
                (ancient, f"old-{index}"),
            )
        await db.execute(
            "INSERT INTO dfc_audit (ts, account, name, role, action, target, result)"
            " VALUES (%s, 'archivist', '归档', 'normal', '登录', 'kept', 'ok')",
            (fresh,),
        )

        path = retention._archive_path("dfc_audit", moment)
        before = len(path.read_text(encoding="utf-8").splitlines()) if path.exists() else 0

        counts = await retention.run_once(db, now=moment)
        assert counts["dfc_audit"] == 5, counts

        assert path.exists(), path
        lines = path.read_text(encoding="utf-8").splitlines()
        assert len(lines) - before == counts["dfc_audit"]
        # 归档内容是可解析的 JSONL，字段与审计表一致
        archived = [json.loads(line) for line in lines[before:]]
        assert {row["target"] for row in archived} == {f"old-{i}" for i in range(5)}
        for row in archived:
            assert set(row) >= {"id", "ts", "account", "action", "result"}, row

        # 只剩未过期的那一条（外加本轮写的 retention.run 审计）
        remaining = await db.fetch_all("SELECT ts, action FROM dfc_audit")
        assert len(remaining) == 2, remaining
        assert any(row["action"] == "retention.run" for row in remaining)
        # 迁移 0037（D-112）后 dfc_audit.ts 是 TIMESTAMPTZ，读回是 datetime，
        # 比较前先还原成契约时间串。
        assert any(timeutil.fmt(row["ts"]) == timeutil.fmt(fresh) for row in remaining)

        # 归档是追加写，把文件复原到本轮之前的样子，免得反复跑测试越滚越大
        if before:
            path.write_text("\n".join(lines[:before]) + "\n", encoding="utf-8")
        else:
            path.unlink()

    _run_plain(api_db, _scenario)


# ---------------------------------------------------------------------------
# 7b) 归档失败就不删（§10.6.3-3「有归档的删除」）
# ---------------------------------------------------------------------------
def test_run_once_keeps_audit_when_archive_fails(api_db: str, monkeypatch, tmp_path: Path) -> None:
    """导出失败时 `dfc_audit` 的过期行必须原地留着，等下一轮再试。

    审计 SYS11（`dfc/services/retention.py:551-562`）：这一轮**不能**被记成成功——修前它
    把失败降级成 `counts["dfc_audit"] = 0` 继续走完，于是 `run_once` 不累加失败轮数、
    不发 P2 告警，还照样写一条 `RESULT_OK` 的 `retention.run` 审计。现在整轮按失败上报
    （`RetentionPassIncomplete`），成功审计不写。
    """

    # 让归档路径落在一个「文件」下面，`mkdir(parents=True)` 必然失败
    blocked = tmp_path / "blocked"
    blocked.write_text("not a directory", encoding="utf-8")
    monkeypatch.setattr(
        retention,
        "_archive_path",
        lambda table, now: blocked / f"{table}-{now:%Y%m%d}.jsonl",
    )

    async def _scenario(db: Database) -> None:
        moment = timeutil.now()
        ancient = timeutil.fmt(moment - timedelta(days=200))
        for index in range(3):
            await db.execute(
                "INSERT INTO dfc_audit (ts, account, name, role, action, target, result)"
                " VALUES (%s, 'archivist', '归档', 'normal', '登录', %s, 'ok')",
                (ancient, f"stuck-{index}"),
            )

        with pytest.raises(retention.RetentionPassIncomplete) as caught:
            await retention.run_once(db, now=moment)
        reported = caught.value
        assert [key for key, _exc in reported.failures] == ["dfc_audit"]
        assert "dfc_audit" not in reported.counts
        # 一行都没删掉，也没写「retention.run 成功」这条审计：只剩最初那 3 条。
        assert await db.fetch_value("SELECT count(*) FROM dfc_audit") == 3

    _run_plain(api_db, _scenario)


# ---------------------------------------------------------------------------
# 8) 每轮写一条 retention.run 审计
# ---------------------------------------------------------------------------
def test_run_once_writes_retention_audit(api_db: str) -> None:
    """每轮清理写一条 `action="retention.run"` 的审计，target 带每表行数。"""

    async def _scenario(db: Database) -> None:
        moment = timeutil.now()
        expired = moment - timedelta(days=400)
        await db.execute(
            "INSERT INTO dfc_login_attempt (account, ip, ts, ok) VALUES ('legacy', '127.0.0.1', %s, 0)",
            (expired,),
        )

        counts = await retention.run_once(db, actor="dfc-sched@test", now=moment)
        assert counts["dfc_login_attempt"] == 1, counts

        rows = await db.fetch_all(
            "SELECT account, name, role, target, result FROM dfc_audit"
            " WHERE action = 'retention.run'"
        )
        assert len(rows) == 1, rows
        row = rows[0]
        assert row["account"] == "dfc-sched@test"
        assert row["role"] == "system"
        assert row["result"] == "ok"
        for table in ("dfc_exec_log", "dfc_alert", "dfc_login_attempt", "dfc_exec_chunk",
                      "dfc_audit", "dfc_execution"):
            assert f"{table}=" in row["target"], (table, row["target"])

    _run_plain(api_db, _scenario)


# ---------------------------------------------------------------------------
# 9) 幂等缓存清理（dfc/app.py 的 _cleanup_loop 调用）
# ---------------------------------------------------------------------------
def test_idempotency_cleanup_expired(api_db: str) -> None:
    """只删过期且 `completed` 的行：未过期、`in_progress` 都留下。"""

    async def _scenario(db: Database) -> None:
        user_id = await db.fetch_value("SELECT id FROM dfc_user WHERE role = 'super'")
        assert user_id
        moment = timeutil.now()
        rows = [
            ("idem-expired", "completed", moment - timedelta(hours=2), moment - timedelta(hours=1)),
            ("idem-fresh", "completed", moment, moment + timedelta(hours=1)),
            ("idem-running", "in_progress", moment - timedelta(hours=2), moment - timedelta(hours=1)),
        ]
        for key, state, created_at, expires_at in rows:
            await db.execute(
                "INSERT INTO dfc_idempotency"
                " (user_id, method, canonical_path, key, request_hash, state,"
                "  response_status, response_json, created_at, expires_at)"
                " VALUES (%s, 'POST', '/api/v1/flows', %s, 'hash', %s, 200, '{}', %s, %s)",
                (user_id, key, state, created_at, expires_at),
            )

        removed = await idempotency.cleanup_expired(db)
        assert removed == 1, removed
        left = await db.fetch_all("SELECT key, state FROM dfc_idempotency ORDER BY key")
        assert [(row["key"], row["state"]) for row in left] == [
            ("idem-fresh", "completed"),
            ("idem-running", "in_progress"),
        ], left

    _run_plain(api_db, _scenario)


# ---------------------------------------------------------------------------
# 11) 保留键缺失/非法 → 409 `setting.config_not_ready`，该类别清理暂停
# ---------------------------------------------------------------------------
def test_missing_retention_key_raises_config_not_ready(api_db: str) -> None:
    """契约 §9.16：缺键不得静默回默认值（GET 409 + 该类别暂停 + 告警），S 仍能改回来。"""

    async def _scenario(db: Database, api) -> None:
        token = await api.ready_token()
        moment = timeutil.now()
        expired = moment - timedelta(days=20)
        await db.execute(
            "INSERT INTO dfc_exec_log (execution_id, step_id, ts, level, msg, workspace_id)"
            " SELECT 'exec-missing-key', 'step-1', %s, 'INFO', 'expired-' || g, %s"
            " FROM generate_series(1, %s) AS g",
            (expired, support.TEST_WORKSPACE_ID, 3),
        )

        # 删键前先记住版本：删完 GET 会 409（契约要求不得伪造默认值），
        # 但 S 修回来时仍然必须能带上正确的 If-Match。
        before = await api.get("/settings", token=token)
        assert before.status == 200, before.raw
        etag = before.data["etag"]

        await db.execute(
            "DELETE FROM dfc_setting WHERE key = %s", ("retention_exec_log_days",)
        )

        # 1) GET 不得伪造默认值：必须 409 并点名缺哪个键
        resp = await api.get("/settings", token=token)
        assert resp.status == 409, resp.raw
        assert resp.err == "setting.config_not_ready"
        payload = resp.data or {}
        assert "retention_exec_log_days" in payload.get("keys", []), payload
        assert payload.get("problems", {}).get("retention_exec_log_days"), payload

        # 2) 清理：该类别暂停（过期行不动），其余类别照常跑，并发一条告警
        counts = await retention.run_once(db, now=moment)
        assert "dfc_exec_log" not in counts, counts
        assert (
            await db.fetch_value(
                "SELECT count(*) FROM dfc_exec_log WHERE execution_id = 'exec-missing-key'"
            )
            == 3
        )
        alert = await db.fetch_one(
            "SELECT type, scope, safe_message FROM dfc_alert WHERE type = %s",
            (retention.ALERT_TYPE_CONFIG,),
        )
        assert alert is not None, "保留配置未就绪必须告警"
        assert alert["scope"] == "platform", alert
        assert "retention_exec_log_days" in alert["safe_message"], alert

        # 3) S 修回来时不能被 409 卡住，修完下一次 GET 正常、下一轮恢复清理
        put = await api.put(
            "/settings",
            token=token,
            body={"retention_exec_log_days": 7},
            headers={"If-Match": etag},
        )
        assert put.status == 200, put.raw
        assert put.data["retention_exec_log_days"] == 7
        again = await api.get("/settings", token=token)
        assert again.status == 200, again.raw
        retry = await retention.run_once(db, now=moment)
        assert retry["dfc_exec_log"] == 3, retry
        assert (
            await db.fetch_value(
                "SELECT count(*) FROM dfc_exec_log WHERE execution_id = 'exec-missing-key'"
            )
            == 0
        )

    _run_with_api(api_db, _scenario)


# ---------------------------------------------------------------------------
# 10) 调度器接线：每小时一轮，`--once` 默认不跑，显式 `--retention` 才跑
# ---------------------------------------------------------------------------
def _scheduler(api_db: str, *extra: str) -> list[dict]:
    """真跑一次 `dfc-sched --once`，返回 stdout 里的结构化事件。"""
    env = dict(os.environ)
    parts = [str(ROOT / ".venv" / "Lib" / "site-packages"), str(ROOT / "tests")]
    existing = env.get("PYTHONPATH")
    if existing:
        parts.append(existing)
    env["PYTHONPATH"] = ";".join(parts)
    env["PYTHONIOENCODING"] = "utf-8"
    result = subprocess.run(
        [sys.executable, "-m", "dfc.cli.scheduler", "--dsn", api_db, "--once", "--no-build", *extra],
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=120.0,
    )
    assert result.returncode == 0, result.stderr
    events = []
    for line in result.stdout.splitlines():
        line = line.strip()
        if line.startswith("{"):
            events.append(json.loads(line))
    return events


def test_scheduler_retention_wiring(api_db: str) -> None:
    """`--once` 默认不跑清理（避免自检变慢），加 `--retention` 才跑并 emit 事件。"""

    plain = [item["event"] for item in _scheduler(api_db)]
    assert "tick" in plain, plain
    assert "retention" not in plain, "`--once` 默认不该跑保留期清理"

    events = _scheduler(api_db, "--retention")
    run = next(item for item in events if item["event"] == "retention")
    assert run["operator"], run
    assert "error" not in run, run
    assert isinstance(run["deleted"], dict), run
    # 六个受管表每轮都要出现在摘要里（没删的记 0）
    assert set(run["deleted"]) == {
        "dfc_exec_log",
        "dfc_alert",
        "dfc_login_attempt",
        "dfc_exec_chunk",
        "dfc_audit",
        "dfc_execution",
    }, run["deleted"]