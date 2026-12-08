"""D-130「按 `refresh_schedule` 落刷新意图」的集成测试。

对应契约 §9.10：资源自己带 `refresh_schedule`（cron/timezone/misfire_policy/
concurrency_policy），调度按它算到期时点落刷新意图，两条策略要真生效：

- `misfire_policy=coalesce_latest`：停机期间的多个时点合并成最新一次；
- `misfire_policy=run_all`：遗漏时点按时间顺序逐个补跑（受单资源单活跃回执约束）；
- `concurrency_policy=skip`：有未结束刷新时写一条终态 skipped（既有用例已覆盖）；
- `concurrency_policy=queue`：有未结束刷新时**不写回执**、不吞掉时点，等它结束后下一拍补；
- `dfc/cli/scheduler.py` 的 tick 用 `role='resource'` 租约驱动同一套刷新，租约被别人
  持有时只记 `refresh_lease_held`、不抛错打断其它 tick。

需要 `DFC_PGPW`；缺省时由 `tests/conftest.py` 的 `api_db` fixture 整文件跳过。
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import uuid
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import support

from dfc.cli import scheduler as scheduler_mod
from dfc.common import timeutil
from dfc.runtime.resources import refresh as refresh_mod
import functools
from rt_ports import PORTS

_refresh_due = functools.partial(refresh_mod.refresh_due, ports=PORTS)
_scheduler_tick = functools.partial(scheduler_mod._tick, ports=PORTS)
from dfc.runtime.resources import store as store_mod
from dfc.services.resource import receipts as receipts_service
from dfc.store.pg import Database
from dfc.web.handlers.ext import resources as resource_handlers

DOMAIN_ROUTES = list(resource_handlers.ROUTES)

DEFAULT_WORKSPACE = "ws_test"
DATA_SOURCE_ID = "ds_res_sched"
FILE_INPUT_ID = "fi_res_sched"

SHANGHAI = ZoneInfo("Asia/Shanghai")


def _schema() -> dict[str, Any]:
    return {
        "fields": [
            {"field_id": "sku", "name": "SKU", "type": "string", "nullable": False},
            {"field_id": "title", "name": "标题", "type": "string", "nullable": False},
            {
                "field_id": "qty",
                "name": "数量",
                "type": "int64",
                "nullable": True,
                "default": {"present": True, "value": 0},
            },
            {"field_id": "note", "name": "备注", "type": "string", "nullable": True},
        ],
        "codec_version": 1,
    }


def _mount_routes(monkeypatch) -> None:
    import dfc.app as app_module

    patterns = {pattern for pattern, _ in app_module.ROUTES}
    merged = [(pattern, handler) for pattern, handler in DOMAIN_ROUTES if pattern not in patterns]
    merged.extend(app_module.ROUTES)
    monkeypatch.setattr(app_module, "ROUTES", merged, raising=False)


def _run(api_db: str, monkeypatch, scenario) -> None:
    _mount_routes(monkeypatch)

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api, api_db)

    support.run(_main)


def _key() -> str:
    return str(uuid.uuid4())


def _write_headers() -> dict[str, str]:
    return {"Idempotency-Key": _key()}


class _Db:
    """种数据与断言用的连接；`raw` 给服务层（要 `fetch_all` / `transaction`）。"""

    def __init__(self, dsn: str) -> None:
        self._db = Database(dsn, name="dfc-test-res-sched", min_size=1, max_size=2)

    async def __aenter__(self) -> "_Db":
        await self._db.open()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self._db.close()

    @property
    def raw(self) -> Any:
        return self._db

    async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> int:
        return await self._db.execute(sql, params)

    async def one(self, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
        found = await self._db.fetch_one(sql, params)
        return dict(found) if found is not None else None

    async def value(self, sql: str, params: tuple[Any, ...] = ()) -> Any:
        return await self._db.fetch_value(sql, params)

    async def all(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        return [dict(item) for item in await self._db.fetch_all(sql, params)]


async def _seed_admin_id(db: _Db) -> str:
    found = await db.value("SELECT id FROM dfc_user WHERE account = 'admin'")
    assert found, "admin 用户不存在（bootstrap 应已创建）"
    return str(found)


async def _seed_datasource(db: _Db, admin_id: str) -> None:
    stamp = timeutil.fmt()
    await db.execute(
        "INSERT INTO dfc_datasource (id, name, type, type_label, host, db_name, db_user,"
        " status, table_count, created_at, updated_at, source_class, config, created_by,"
        " workspace_id, revision, category_id)"
        " VALUES (%s, %s, 'mysql', 'MySQL', '10.0.0.9', 'shop', 'reader', 'connected', 1,"
        "         %s, %s, 'sql', '{}'::jsonb, %s, %s, 1, 'cat_test')"
        " ON CONFLICT (id) DO NOTHING",
        (DATA_SOURCE_ID, "资源来源数据源", stamp, stamp, admin_id, DEFAULT_WORKSPACE),
    )


async def _seed_file_input(db: _Db, admin_id: str, *, content: bytes | None = None) -> None:
    from dfc import config

    payload = content if content is not None else "sku,title,note\nA001,一号,\nA002,二号,\n".encode("utf-8")
    stamp = timeutil.fmt()
    await db.execute(
        "INSERT INTO dfc_file_input (id, ds_id, owner, filename, state, byte_size, sha256,"
        " format, compression, parse_options, schema_json, parser_version, storage_ref,"
        " manifest_hash, generation, rev, created_at, updated_at, workspace_id, revision, category_id)"
        " VALUES (%s, %s, %s, 'items.csv', 'ready', %s, %s, 'csv', 'none', '{}'::jsonb,"
        "         %s::jsonb, '1', %s, %s, 0, 0, now(), now(), %s, 1, 'cat_test')"
        " ON CONFLICT (id) DO NOTHING",
        (
            FILE_INPUT_ID,
            DATA_SOURCE_ID,
            admin_id,
            len(payload),
            hashlib.sha256(payload).hexdigest(),
            json.dumps(_schema()),
            f"file_inputs/{FILE_INPUT_ID}/content.bin",
            hashlib.sha256(b"manifest").hexdigest(),
            DEFAULT_WORKSPACE,
        ),
    )
    directory = Path(config.DATA_DIR) / "file_inputs" / FILE_INPUT_ID
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "content.bin").write_bytes(payload)


def _source() -> dict[str, Any]:
    return {"datasource_id": DATA_SOURCE_ID, "input_id": FILE_INPUT_ID}


def _schedule(**overrides: Any) -> dict[str, Any]:
    plan: dict[str, Any] = {
        "enabled": True,
        "cron": "0 3 * * *",
        "timezone": "Asia/Shanghai",
        "misfire_policy": "coalesce_latest",
        "concurrency_policy": "skip",
    }
    plan.update(overrides)
    return plan


async def _create(api: Any, token: str, name: str, schedule: dict[str, Any]) -> str:
    body = {
        "workspace_id": DEFAULT_WORKSPACE,
        "category_id": support.TEST_CATEGORY_ID,
        "name": name,
        "source_kind": "upload",
        "source": _source(),
        "unique_key": ["sku"],
        "schema": _schema(),
        "refresh_schedule": schedule,
    }
    resp = await api.post("/resources", token=token, headers=_write_headers(), body=body)
    assert resp.status == 201, resp.raw
    assert resp.data["refresh_schedule"]["cron"] == schedule["cron"]
    return str(resp.data["id"])


async def _seed_ready(api: Any, api_db: str, schedule: dict[str, Any], name: str) -> tuple[str, str, str]:
    """建好 admin/数据源/文件输入，再建一个带计划的 upload 资源并置成「两天前刷过」。"""

    token = await api.ready_token()
    async with _Db(api_db) as db:
        admin_id = await _seed_admin_id(db)
        await _seed_datasource(db, admin_id)
        await _seed_file_input(db, admin_id)
    rid = await _create(api, token, name, schedule)
    return token, rid, admin_id


async def _make_due(api_db: str, rid: str, *, days: int = 2) -> None:
    async with _Db(api_db) as db:
        await db.execute(
            "UPDATE dfc_resource SET last_checked_at = now() - make_interval(days => %s)"
            " WHERE id = %s",
            (days, rid),
        )


async def _receipts(api_db: str, rid: str, *, trigger: str | None = None) -> list[dict[str, Any]]:
    async with _Db(api_db) as db:
        if trigger is None:
            return await db.all(
                "SELECT id, trigger, state, attempt, scheduled_at_utc, safe_error_code"
                "  FROM dfc_resource_refresh WHERE resource_id = %s"
                " ORDER BY created_at, id",
                (rid,),
            )
        return await db.all(
            "SELECT id, trigger, state, attempt, scheduled_at_utc, safe_error_code"
            "  FROM dfc_resource_refresh WHERE resource_id = %s AND trigger = %s"
            " ORDER BY created_at, id",
            (rid, trigger),
        )


# --------------------------------------------------------------------------- #
# misfire：run_all 与 coalesce_latest
# --------------------------------------------------------------------------- #
async def _scenario_run_all_catches_up(api: Any, api_db: str) -> None:
    _token, rid, _admin = await _seed_ready(
        api, api_db, _schedule(misfire_policy="run_all"), "补跑计划资源"
    )
    await _make_due(api_db, rid)

    async with _Db(api_db) as db:
        now = timeutil.now()
        outcomes = await _refresh_due(db.raw, limit=10, now=now)

    mine = [outcome for outcome in outcomes if outcome.resource_id == rid]
    assert [outcome.status for outcome in mine] == ["refreshed", "unchanged"], [
        (outcome.status, outcome.detail) for outcome in mine
    ]

    scheduled = await _receipts(api_db, rid, trigger="scheduled")
    assert len(scheduled) == 2, scheduled
    assert all(row["state"] == "succeeded" for row in scheduled), scheduled
    slots = [row["scheduled_at_utc"] for row in scheduled]
    assert slots == sorted(slots) and slots[0] < slots[1], slots
    local = [slot.astimezone(SHANGHAI) for slot in slots]
    assert all(item.hour == 3 and item.minute == 0 for item in local), local


async def _scenario_coalesce_latest_only_latest(api: Any, api_db: str) -> None:
    _token, rid, _admin = await _seed_ready(
        api, api_db, _schedule(misfire_policy="coalesce_latest"), "合并计划资源"
    )
    await _make_due(api_db, rid)

    async with _Db(api_db) as db:
        now = timeutil.now()
        outcomes = await _refresh_due(db.raw, limit=10, now=now)

    mine = [outcome for outcome in outcomes if outcome.resource_id == rid]
    assert [outcome.status for outcome in mine] == ["refreshed"], [o.status for o in mine]

    scheduled = await _receipts(api_db, rid, trigger="scheduled")
    assert len(scheduled) == 1, scheduled
    only = scheduled[0]
    row = {"refresh_schedule": _schedule(), "refresh_cron": "0 3 * * *"}
    slots, _dropped, _clamped = refresh_mod.due_slots(
        row, ports=PORTS, cursor=now - dt.timedelta(days=2), now=now
    )
    assert len(slots) >= 2, slots
    assert only["scheduled_at_utc"] == slots[-1]


# --------------------------------------------------------------------------- #
# concurrency：queue 不写回执、结束后续拍补上
# --------------------------------------------------------------------------- #
async def _scenario_queue_waits_for_active(api: Any, api_db: str) -> None:
    _token, rid, admin_id = await _seed_ready(
        api, api_db, _schedule(concurrency_policy="queue"), "排队计划资源"
    )
    await _make_due(api_db, rid)

    async with _Db(api_db) as db:
        async with db.raw.transaction() as conn:
            await receipts_service.open_receipt(
                conn,
                resource_id=rid,
                source_revision=1,
                trigger="manual",
                source_snapshot={"kind": "upload"},
                request_sha256="0" * 64,
                refresh_id="rf_queue_manual",
                requested_by=admin_id,
                permission_revision=None,
            )
        now = timeutil.now()
        outcomes = await _refresh_due(db.raw, limit=10, now=now)

    mine = [outcome for outcome in outcomes if outcome.resource_id == rid]
    assert len(mine) == 1, [o.status for o in mine]
    assert mine[0].status == "skipped"
    assert mine[0].detail == refresh_mod.REFRESH_QUEUED_DETAIL
    # 排队策略下不写回执：时点没被吞掉，游标也就不会前进
    assert await _receipts(api_db, rid, trigger="scheduled") == []

    async with _Db(api_db) as db:
        await db.execute(
            "UPDATE dfc_resource_refresh SET state = 'failed', finished_at = now()"
            " WHERE id = 'rf_queue_manual'"
        )
        now = timeutil.now()
        again = await _refresh_due(db.raw, limit=10, now=now)

    mine = [outcome for outcome in again if outcome.resource_id == rid]
    assert [outcome.status for outcome in mine] == ["refreshed"], [o.status for o in mine]
    scheduled = await _receipts(api_db, rid, trigger="scheduled")
    assert len(scheduled) == 1, scheduled
    assert scheduled[0]["state"] == "succeeded"
    assert scheduled[0]["attempt"] == 1


# --------------------------------------------------------------------------- #
# scheduler 接线：同一套刷新 + 单活租约
# --------------------------------------------------------------------------- #
async def _scenario_scheduler_tick(api: Any, api_db: str) -> None:
    token, rid, _admin = await _seed_ready(api, api_db, _schedule(), "调度器计划资源")
    await _make_due(api_db, rid)

    async with _Db(api_db) as db:
        scheduler_mod._next_resource_refresh_at = 0.0
        summary = await _scheduler_tick(
            db.raw,
            owner="test-scheduler",
            batch=10,
            do_build=False,
            seen_due=set(),
            keyring=None,
            do_refresh=True,
        )
        assert summary["refreshed"] == 1, summary
        assert summary["refresh_lease_held"] == 0, summary
        assert await _receipts(api_db, rid, trigger="scheduled")

        # 另一个进程占着 resource/schedule 租约：本轮只记一笔，不抛错
        await db.execute(
            "INSERT INTO dfc_role_lease (role, scope, owner_instance_id, epoch, lease_until)"
            " VALUES ('resource', 'schedule', 'other-instance', 1, now() + interval '10 minutes')"
            " ON CONFLICT (role, scope) DO UPDATE SET"
            "   owner_instance_id = EXCLUDED.owner_instance_id,"
            "   lease_until = EXCLUDED.lease_until"
        )
        rid2 = await _create(api, token, "租约被占资源", _schedule())
        await _make_due(api_db, rid2)

        scheduler_mod._next_resource_refresh_at = 0.0
        held = await _scheduler_tick(
            db.raw,
            owner="test-scheduler",
            batch=10,
            do_build=False,
            seen_due=set(),
            keyring=None,
            do_refresh=True,
        )
        assert held["refresh_lease_held"] == 1, held
        assert held["refreshed"] == 0, held
        assert await _receipts(api_db, rid2, trigger="scheduled") == []

        # --no-resource-refresh：整段不跑
        await db.execute(
            "DELETE FROM dfc_role_lease WHERE role = 'resource' AND scope = 'schedule'"
        )
        await _make_due(api_db, rid2)
        scheduler_mod._next_resource_refresh_at = 0.0
        off = await _scheduler_tick(
            db.raw,
            owner="test-scheduler",
            batch=10,
            do_build=False,
            seen_due=set(),
            keyring=None,
            do_refresh=False,
        )
        assert off["refreshed"] == 0, off
        assert await _receipts(api_db, rid2, trigger="scheduled") == []


async def _scenario_columns_and_processed_through(api: Any, api_db: str) -> None:
    """D-215：刷新成功要推进 `refresh_processed_through`，版本行同时冻结三列契约。

    三条断言对应架构 :4207/:4209/:4225 的三列，缺一条就等于「列建了但没人写」。
    """
    _token, rid, _admin = await _seed_ready(api, api_db, _schedule(), "列契约资源")
    await _make_due(api_db, rid)
    from dfc import config
    from dfc.common import jsonx

    before = timeutil.now()
    async with _Db(api_db) as db:
        outcomes = await _refresh_due(db.raw, limit=10, now=before)
    mine = [outcome for outcome in outcomes if outcome.resource_id == rid]
    assert [outcome.status for outcome in mine] == ["refreshed"], [o.status for o in mine]

    async with _Db(api_db) as db:
        head = await db.one(
            "SELECT refresh_processed_through, current_version_id FROM dfc_resource WHERE id = %s",
            (rid,),
        )
        version = await db.one(
            "SELECT id, columns, schema_contract, schema_sha256, source_snapshot"
            "  FROM dfc_resource_version WHERE resource_id = %s"
            " ORDER BY version_no DESC, created_at DESC LIMIT 1",
            (rid,),
        )
    assert head is not None and head["refresh_processed_through"] is not None, head
    processed = head["refresh_processed_through"]
    # 「已处理到的时刻」不早于本次刷新发起时刻：刷新成功就必须往前走。
    assert processed >= before, (processed, before)
    assert version is not None and str(version["id"]) == str(head["current_version_id"]), version

    contract = version["schema_contract"]
    assert isinstance(contract, dict), contract
    # 契约里的列名必须与版本行自己的列名一致（同一条 INSERT 同源写入）。
    # 定时刷新这条路线的列名来自源文件表头（种子内容 `sku,title,note`）。
    version_columns = json.loads(version["columns"]) if isinstance(version["columns"], str) else version["columns"]
    assert contract.get("columns") == list(version_columns), (contract, version_columns)
    assert contract.get("columns") == ["sku", "title", "note"], contract
    assert contract.get("codec_version") == 1, contract
    assert isinstance(contract.get("schema_digest"), str) and contract["schema_digest"], contract

    sha = version["schema_sha256"]
    assert isinstance(sha, str) and len(sha) == 64, sha
    assert sha == sha.lower(), sha
    # 摘要必须就是这份契约的规范 JSON sha256（不能是别处另算的一套）。
    assert sha == jsonx.canonical_digest(contract), (sha, contract)

    meta = version["source_snapshot"]
    assert isinstance(meta, dict), meta
    assert set(meta) == {"sha256", "row_count", "size_bytes"}, meta
    assert len(str(meta["sha256"])) == 64 and int(meta["row_count"]) >= 1, meta
    assert int(meta["size_bytes"]) >= 1, meta

    # 内容没变：仍算一次「处理到了」，但时刻绝不能回退。
    async with _Db(api_db) as db:
        again = await refresh_mod.refresh_resource(
            db.raw, rid, ports=PORTS, when=timeutil.now()
        )
        unchanged_through = await db.value(
            "SELECT refresh_processed_through FROM dfc_resource WHERE id = %s", (rid,)
        )
    assert again.status == "unchanged", again.status
    assert unchanged_through is not None and unchanged_through >= processed, (
        unchanged_through,
        processed,
    )

    # 读源失败：失败不是「处理到了」，这一列不许动。
    content = Path(config.DATA_DIR) / "file_inputs" / FILE_INPUT_ID / "content.bin"
    assert content.exists(), content
    content.unlink()
    raised = False
    try:
        async with _Db(api_db) as db:
            try:
                broken = await refresh_mod.refresh_resource(
                    db.raw, rid, ports=PORTS, when=timeutil.now()
                )
            except store_mod.ResourceError:
                # 读不到来源文件时这条链路是直接抛错；抛错同样不能算「处理到了」。
                raised = True
            after_failed = await db.value(
                "SELECT refresh_processed_through FROM dfc_resource WHERE id = %s", (rid,)
            )
    finally:
        content.write_bytes("sku,title,note\nA001,一号,\nA002,二号,\n".encode("utf-8"))
    if not raised:
        assert broken.status in {"failed", "stale"}, broken.status
    assert after_failed == unchanged_through, (after_failed, unchanged_through)


# --------------------------------------------------------------------------- #
# 入口
# --------------------------------------------------------------------------- #
def test_refresh_run_all_catches_up(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_run_all_catches_up)


def test_refresh_records_columns_and_processed_through(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_columns_and_processed_through)


def test_refresh_coalesce_latest_only_latest(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_coalesce_latest_only_latest)


def test_refresh_queue_waits_for_active(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_queue_waits_for_active)


def test_scheduler_tick_drives_resource_refresh(api_db, monkeypatch) -> None:
    _run(api_db, monkeypatch, _scenario_scheduler_tick)
