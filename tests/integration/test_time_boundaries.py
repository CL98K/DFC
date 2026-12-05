"""D-092 时间边界：TIMESTAMPTZ 落库/读回、DST、非法串与筛选时区口径（真实 PG + 真实 HTTP）。

判据（`docs/impl/acceptance-map.json` 的时间类验收行）逐条对应：

1. **有偏移**（`test_aware_offset_roundtrips_to_the_same_instant`）：aware `+08:00` 写进
   TIMESTAMPTZ，读回 `tzinfo` 变 UTC 但瞬时不变；`AT TIME ZONE` 两个方向都对得上。
2. **naive**（`test_naive_datetime_is_silently_taken_as_utc`）：无时区 datetime 直写时 PG 按
   **会话时区**解释，而平台的连接池固定 `timezone=UTC`（`dfc/store/pg.py:44-52`，D-092 的
   落地方式），所以 naive 被静默当 UTC 落库——同一面墙钟的上海用户看到的是「晚 8 小时」。
   正确入口是 `timeutil.parse()`（补 `Asia/Shanghai` 固定 +08:00）。这是**现状缺陷面**，
   用例如实钉住并注明：若实现侧改成拒绝 naive 或按 +08 解释，此例应当红并更新。
3. **非法串**（`test_time_bound_rejects_invalid_string`、
   `test_http_time_bound_rejects_invalid_string_with_400`）：`_time_bound` 先做格式校验——非法串
   一律 400 `common.bad_param`，绝不把 PG 的类型错误暴露成 500——再把合法串解析成
   `Asia/Shanghai` 的 aware `datetime`（`test_time_bound_returns_shanghai_aware_datetime`）
   （`dfc/services/system/alerts.py:681`、`dfc/services/auth/audit.py:469`）。HTTP 侧
   `dfc/web/handlers/ext/alerts.py:51-55 _arg()` 把空串归一成「不筛选」，与卡面「`""`/`None`
   也 400」不同，单独钉住。
4. **DST**（`test_dst_fold_and_missing_hour`）：`America/New_York` 的重复小时用 `fold` 区分
   （-04:00 / -05:00，落库后仍是两个不同瞬时）；不存在的墙钟时刻被 zoneinfo 推到 EDT 一侧
   （`02:30` → `03:30-04:00`），不抛错。
5. **NULL / 越界 / 微秒**（`test_null_extreme_years_and_microseconds_roundtrip`）：
   NULL 仍是 NULL，`0001-01-01` 与 `9999-12-31 23:59:59.999999` 原样往返，微秒不丢。

另有一条**跨端点口径**（`test_alerts_and_audits_agree_on_wall_clock_bounds`）：同一个
`YYYY-MM-DD HH:MM:SS` 串在 `/alerts` 与 `/audits` 上必须是同一个窗口。契约
`docs/design/接口契约.md:1852` 把 `/alerts` 的 `from`/`to` 定成不带偏移的墙钟串（含起止端点）、
`:404` 规定控制面展示时间一律 Asia/Shanghai ⇒ 页面里选的 09:00 就是 09:00+08:00。task-113 前
`dfc/services/system/alerts.py` 的 `_time_bound` 校验后原样返回字符串，被会话时区（UTC）解释，
于是比 `dfc/services/auth/audit.py` 早 8 小时（「告警中心没数据」的成因之一）；修复后两边都返回
`timeutil.parse(...)` 的 +08 aware `datetime`，本用例从「钉住 8 小时差异」翻成正向一致断言。
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

import pytest

import support
from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.services.auth import audit as audit_service
from dfc.services.system import alerts as alerts_service
from dfc.store.pg import Database

UTC = timezone.utc
SHANGHAI = timeutil.TZ
NEW_YORK = ZoneInfo("America/New_York")

#: 契约 §7.2 的控制面展示/筛选时间格式（`docs/design/接口契约.md:404`、`:1852`）
WALL_FORMAT = "%Y-%m-%d %H:%M:%S"

#: 一条只用于本文件的时间载体告警：`ts` 是待测的 TIMESTAMPTZ，`acked_at` 用来测 NULL。
ALERT_INSERT = (
    "INSERT INTO dfc_alert (id, level, type, title, ts, scope, acked_at)"
    " VALUES (%s, 'info', 'node_offline', %s, %s, 'platform', %s)"
)

AUDIT_INSERT = (
    "INSERT INTO dfc_audit (id, ts, account, name, role, action, result)"
    " VALUES (%s, %s, %s, %s, 'super', 'time_boundary_probe', 'ok')"
)

#: `_time_bound` 明确拒绝的形态：TypeError 之外的错格式、只有日期、ISO 里带 `T`、纯文本，
#: 以及空串 / None（服务层直调时它们是 400，HTTP 侧被 `_arg()` 归一成「不筛选」）。
INVALID_TIME_STRINGS: tuple[Any, ...] = (
    "2026-13-45T99:99:99Z",
    "2026-03-01",
    "2026-03-01T10:00:00",
    "2026/03/01 10:00:00",
    "not-a-time",
    "",
    None,
)


def _run_db(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with Database(
            api_db, name="dfc-test-time-boundaries", min_size=1, max_size=2
        ) as db:
            await scenario(db)

    support.run(_main)


def _run_http(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


async def _insert_alert(
    db: Database,
    alert_id: str,
    ts: datetime | None,
    *,
    acked_at: datetime | None = None,
) -> None:
    await db.execute(ALERT_INSERT, (alert_id, alert_id, ts, acked_at))


async def _stored(db: Database, alert_id: str) -> dict[str, Any]:
    row = await db.fetch_one(
        "SELECT ts, ts AT TIME ZONE 'UTC' AS utc_wall,"
        " ts AT TIME ZONE 'Asia/Shanghai' AS shanghai_wall"
        " FROM dfc_alert WHERE id = %s",
        (alert_id,),
    )
    assert row is not None, f"告警 {alert_id} 没有落库"
    return row


async def _stored_ts(db: Database, alert_id: str) -> datetime:
    """只读裸 `ts`。

    越界年份那一行必须用它：`9999-12-31 23:59:59.999999+00` 换成 Asia/Shanghai 是
    10000-01-01，超出 Python `datetime` 的年份上限，psycopg 读回直接报
    `timestamp too large (after year 10K)`。库内存得下，展示层装不下（见下面对
    `timeutil.fmt` 的固定）。
    """

    row = await db.fetch_one("SELECT ts FROM dfc_alert WHERE id = %s", (alert_id,))
    assert row is not None, f"告警 {alert_id} 没有落库"
    return row["ts"]


# ---------------------------------------------------------------- 行 1：有偏移


def test_aware_offset_roundtrips_to_the_same_instant(api_db: str) -> None:
    """写 `+08:00` 的 aware datetime，读回是同一 UTC 瞬时（只有 tzinfo 变了）。"""

    written = datetime(2026, 3, 1, 10, 0, tzinfo=SHANGHAI)

    async def _scenario(db: Database) -> None:
        await _insert_alert(db, "al_aware", written)
        row = await _stored(db, "al_aware")

        assert row["ts"] == written, "读回的瞬时必须与写入的 +08:00 完全相等"
        assert row["ts"] == datetime(2026, 3, 1, 2, 0, tzinfo=UTC)
        assert row["ts"].utcoffset() == timedelta(0), "会话时区 UTC ⇒ 读回 tzinfo 是 +00:00"
        # 两个方向的墙钟读数都对得上：UTC 侧 02:00、上海侧 10:00
        assert row["utc_wall"] == datetime(2026, 3, 1, 2, 0)
        assert row["shanghai_wall"] == datetime(2026, 3, 1, 10, 0)
        # 展示入口（`timeutil.fmt`）产出的正是契约 :404 的格式与墙钟
        assert timeutil.fmt(row["ts"]) == "2026-03-01 10:00:00"
        assert timeutil.fmt(row["ts"]) == written.strftime(WALL_FORMAT)

    _run_db(api_db, _scenario)


# ---------------------------------------------------------------- 行 2：naive


def test_naive_datetime_is_silently_taken_as_utc(api_db: str) -> None:
    """无时区 datetime 直写会被会话时区（UTC）接手，而不是按 Asia/Shanghai 解释。

    平台连接池固定 `timezone=UTC`（`dfc/store/pg.py:44-52`），因此"上海 10:00"这种意图
    写进去会变成 `10:00Z`＝上海 18:00，晚 8 小时。这是**现状**，验收口径要求如实记录：
    正确入口是 `timeutil.parse()`（naive 补 `+08:00`），它给出的是 02:00Z。
    """

    naive = datetime(2026, 3, 1, 10, 0)

    async def _scenario(db: Database) -> None:
        await _insert_alert(db, "al_naive", naive)
        row = await _stored(db, "al_naive")

        assert row["ts"] == datetime(2026, 3, 1, 10, 0, tzinfo=UTC), (
            "现状：naive 值被会话时区 UTC 解释（这就是缺陷面，不是期望语义）"
        )
        assert row["utc_wall"] == datetime(2026, 3, 1, 10, 0)
        assert row["shanghai_wall"] == datetime(2026, 3, 1, 18, 0), (
            "同一面墙钟的上海读者看到 18:00，比写入意图晚 8 小时"
        )
        # 正确入口：`timeutil.parse` 把 naive 当 Asia/Shanghai，落库是 02:00Z
        parsed = timeutil.parse(naive)
        assert parsed == datetime(2026, 3, 1, 10, 0, tzinfo=SHANGHAI)
        assert parsed.utcoffset() == timedelta(hours=8)
        assert parsed != row["ts"], "两个入口相差 8 小时——这条断言就是缺陷的量化证据"

        await _insert_alert(db, "al_naive_parsed", parsed)
        fixed = await _stored(db, "al_naive_parsed")
        assert fixed["ts"] == datetime(2026, 3, 1, 2, 0, tzinfo=UTC)
        assert fixed["shanghai_wall"] == datetime(2026, 3, 1, 10, 0)
        assert fixed["ts"] != row["ts"]

    _run_db(api_db, _scenario)


# ---------------------------------------------------------------- 行 3：非法串


@pytest.mark.parametrize("bad", INVALID_TIME_STRINGS)
def test_time_bound_rejects_invalid_string(bad: Any) -> None:
    """两个服务层的 `_time_bound` 都在进数据库之前把非法串拦成 400，永远不是 500。"""

    for module, bound in (
        ("alerts", alerts_service._time_bound),
        ("audit", audit_service._time_bound),
    ):
        with pytest.raises(ApiError) as exc_info:
            bound(bad, "from")
        assert exc_info.value.err == "common.bad_param", f"{module} 对 {bad!r} 的错误码不对"
        assert exc_info.value.http_status == 400, f"{module} 对 {bad!r} 必须是 400"
        assert "YYYY-MM-DD HH:MM:SS" in str(exc_info.value.message)


def test_time_bound_returns_shanghai_aware_datetime() -> None:
    """契约里的墙钟串必须解析成 Asia/Shanghai 的 aware `datetime`（不是裸字符串）。

    `docs/design/接口契约.md:1852` 给的格式不带偏移、`:404` 规定控制面展示时间一律
    Asia/Shanghai，所以 `2026-03-01 09:00:00` 只能是 `09:00+08:00`（＝`01:00Z`）。
    两个服务层都要这样——`alerts` 侧原先只校验格式后原样返回 str，会被会话时区的
    UTC 解释，于是比 `audit` 早 8 小时（task-113）。
    """

    for module, bound in (
        ("alerts", alerts_service._time_bound),
        ("audit", audit_service._time_bound),
    ):
        parsed = bound("2026-03-01 09:00:00", "from")
        assert isinstance(parsed, datetime), f"{module} 必须返回 datetime"
        assert parsed.utcoffset() == timedelta(hours=8), f"{module} 必须是 +08:00"
        assert parsed == datetime(2026, 3, 1, 1, 0, tzinfo=UTC), (
            f"{module} 的 09:00 墙钟应等于 01:00Z"
        )


def test_http_time_bound_rejects_invalid_string_with_400(api_db: str) -> None:
    """HTTP 侧同样是 400（不是 500），而空串被 `_arg()` 归一成「不筛选」。"""

    async def _scenario(api: support.Api) -> None:
        token = await api.ready_token()

        bad = await api.get("/alerts?from=2026-13-45T99%3A99%3A99Z", token=token)
        assert bad.status == 400, bad.raw
        assert bad.err == "common.bad_param", bad.raw
        assert "YYYY-MM-DD HH:MM:SS" in bad.message

        bad_audit = await api.get("/audits?from=2026-13-45T99%3A99%3A99Z", token=token)
        assert bad_audit.status == 400, bad_audit.raw
        assert bad_audit.err == "common.bad_param", bad_audit.raw

        # 现状：`_arg()`（`dfc/web/handlers/ext/alerts.py:51-55`）与 `get_argument("from","") or None`
        # （`dfc/web/handlers/auth.py:166-167`）都把空串当「没有这个筛选」，于是 200 而不是 400。
        blank = await api.get("/alerts?from=", token=token)
        assert blank.status == 200, blank.raw
        assert blank.data["total"] == 0
        blank_audit = await api.get("/audits?from=", token=token)
        assert blank_audit.status == 200, blank_audit.raw

    _run_http(api_db, _scenario)


# ---------------------------------------------------------------- 行 4：DST


def test_dst_fold_and_missing_hour(api_db: str) -> None:
    """重复小时靠 `fold` 区分，落库后仍是两个瞬时；不存在的墙钟被推到 EDT 一侧。"""

    ambiguous_early = datetime(2026, 11, 1, 1, 30, tzinfo=NEW_YORK, fold=0)
    ambiguous_late = datetime(2026, 11, 1, 1, 30, tzinfo=NEW_YORK, fold=1)
    missing = datetime(2026, 3, 8, 2, 30, tzinfo=NEW_YORK)

    # 纯 Python 侧先钉住 zoneinfo 的语义（本机 zoneinfo 数据可用，无 tzdata 依赖）
    assert ambiguous_early.utcoffset() == timedelta(hours=-4), "fold=0 取夏令时 EDT"
    assert ambiguous_late.utcoffset() == timedelta(hours=-5), "fold=1 取标准时 EST"
    assert ambiguous_early.astimezone(UTC) == datetime(2026, 11, 1, 5, 30, tzinfo=UTC)
    assert ambiguous_late.astimezone(UTC) == datetime(2026, 11, 1, 6, 30, tzinfo=UTC)
    assert ambiguous_early.astimezone(UTC) != ambiguous_late.astimezone(UTC)

    assert missing.utcoffset() == timedelta(hours=-5), "不存在的 02:30 被当成 EST 一侧"
    assert missing.astimezone(UTC) == datetime(2026, 3, 8, 7, 30, tzinfo=UTC)
    # 注意 `astimezone(同一个 tzinfo 对象)` 会直接返回 self、不做归一（CPython 行为），
    # 因此"回到本地时区"必须过一趟 UTC，才能看到 zoneinfo 对不存在时刻的处理。
    back = missing.astimezone(UTC).astimezone(NEW_YORK)
    assert (back.year, back.month, back.day, back.hour, back.minute) == (2026, 3, 8, 3, 30), (
        "zoneinfo 把不存在的 02:30 推到 EDT 侧的 03:30，而不是抛错"
    )
    assert back.utcoffset() == timedelta(hours=-4)
    # 重复小时过 UTC 往返后 fold 仍能区分
    assert ambiguous_early.astimezone(UTC).astimezone(NEW_YORK).fold == 0
    assert ambiguous_late.astimezone(UTC).astimezone(NEW_YORK).fold == 1

    async def _scenario(db: Database) -> None:
        await _insert_alert(db, "al_dst_early", ambiguous_early)
        await _insert_alert(db, "al_dst_late", ambiguous_late)
        await _insert_alert(db, "al_dst_missing", missing)

        early = await _stored(db, "al_dst_early")
        late = await _stored(db, "al_dst_late")
        absent = await _stored(db, "al_dst_missing")

        assert early["ts"] == datetime(2026, 11, 1, 5, 30, tzinfo=UTC)
        assert late["ts"] == datetime(2026, 11, 1, 6, 30, tzinfo=UTC)
        assert early["ts"] != late["ts"], "重复小时落库后必须是两个不同瞬时"
        assert late["ts"] - early["ts"] == timedelta(hours=1)
        assert absent["ts"] == datetime(2026, 3, 8, 7, 30, tzinfo=UTC)

    _run_db(api_db, _scenario)


# ------------------------------------------------- 行 5：NULL / 越界年份 / 微秒


def test_null_extreme_years_and_microseconds_roundtrip(api_db: str) -> None:
    """NULL 仍是 NULL；0001 与 9999 都装得下；微秒精度不丢。"""

    earliest = datetime(1, 1, 1, 0, 0, tzinfo=UTC)
    latest = datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=UTC)
    precise = datetime(2026, 1, 2, 3, 4, 5, 123456, tzinfo=UTC)
    acked = datetime(2026, 3, 1, 10, 0, tzinfo=SHANGHAI)

    async def _scenario(db: Database) -> None:
        # `dfc_alert.ts` 是 NOT NULL，所以 NULL 的可空时间列用 `acked_at` 测
        await _insert_alert(db, "al_null", precise, acked_at=None)
        await _insert_alert(db, "al_acked", precise, acked_at=acked)
        await _insert_alert(db, "al_earliest", earliest)
        await _insert_alert(db, "al_latest", latest)
        await _insert_alert(db, "al_precise", precise)

        null_row = await db.fetch_one("SELECT ts, acked_at FROM dfc_alert WHERE id = 'al_null'")
        assert null_row is not None
        assert null_row["acked_at"] is None, "NULL 写进可空 TIMESTAMPTZ 必须还是 NULL（不是 1970）"
        assert null_row["ts"] == precise

        acked_row = await db.fetch_one("SELECT acked_at FROM dfc_alert WHERE id = 'al_acked'")
        assert acked_row is not None
        assert acked_row["acked_at"] == acked, "可空列有值时同样保持同一瞬时"

        assert await _stored_ts(db, "al_earliest") == earliest
        assert await _stored_ts(db, "al_latest") == latest

        got = (await _stored(db, "al_precise"))["ts"]
        assert got == precise
        assert got.microsecond == 123456, "微秒不能在往返中丢"
        assert timeutil.fmt(got) == "2026-01-02 11:04:05", "展示按 Asia/Shanghai 且截到秒"

    _run_db(api_db, _scenario)

    # 展示层的年份上界：`timeutil.fmt` 先 `astimezone(+08)`，9999-12-31 23:59:59.999999Z
    # 因此变成 10000-01-01，Python `datetime` 装不下 → OverflowError。
    # 库内能存能取（上面已断言往返相等），这是现状边界，随这条一起固定下来。
    assert timeutil.fmt(earliest) == "0001-01-01 08:00:00"
    with pytest.raises(OverflowError):
        timeutil.fmt(latest)


# ------------------------ 跨端点：同一墙钟串在 /alerts 与 /audits 必须落在同一窗口


def test_alerts_and_audits_agree_on_wall_clock_bounds(api_db: str) -> None:
    """同一 `YYYY-MM-DD HH:MM:SS` 串，两个端点必须解释成同一个窗口（Asia/Shanghai）。

    裁定依据：`docs/design/接口契约.md:1852`（`/alerts` 的 `from`/`to` 是不带偏移的
    墙钟串，含起止端点）+ `:404`（控制面展示时间一律 `%Y-%m-%d %H:%M:%S`，Asia/Shanghai）
    ⇒ 页面日期控件里选的 09:00 就是 09:00+08:00。

    本轮修复（task-113）：`dfc/services/system/alerts.py` 的 `_time_bound` 原先只校验格式、
    原样返回字符串，SQL 的 `ts >= %s::timestamptz` 于是由会话时区（UTC）解释，比
    `dfc/services/auth/audit.py` 的同名函数早 8 小时；现在两边都返回
    `timeutil.parse(...)` 的 +08 aware `datetime`。本用例从「钉住 8 小时差异」改成
    「两端点一致」的正向断言。
    """

    instant = datetime(2026, 3, 1, 10, 0, tzinfo=SHANGHAI)
    window_shanghai = "from=2026-03-01%2009%3A00%3A00&to=2026-03-01%2011%3A00%3A00"
    window_utc = "from=2026-03-01%2001%3A00%3A00&to=2026-03-01%2003%3A00%3A00"

    async def _scenario(api: support.Api) -> None:
        token = await api.ready_token()
        async with Database(
            api_db, name="dfc-test-time-boundaries", min_size=1, max_size=2
        ) as db:
            await _insert_alert(db, "al_agree", instant)
            await db.execute(AUDIT_INSERT, (9900001, instant, "probe_agree", "probe_agree"))
            stored = await _stored(db, "al_agree")
            assert stored["ts"] == datetime(2026, 3, 1, 2, 0, tzinfo=UTC)
            assert timeutil.fmt(stored["ts"]) == "2026-03-01 10:00:00"

        sh_audits = await api.get(f"/audits?{window_shanghai}", token=token)
        assert sh_audits.status == 200, sh_audits.raw
        assert sh_audits.data["total"] == 1, "审计按 +08:00 解释：09:00–11:00 命中 10:00 这条"

        sh_alerts = await api.get(f"/alerts?{window_shanghai}", token=token)
        assert sh_alerts.status == 200, sh_alerts.raw
        assert sh_alerts.data["total"] == 1, (
            "告警也必须按 +08:00 解释：照展示墙钟选 09:00–11:00 要能命中 10:00 这条"
        )

        utc_audits = await api.get(f"/audits?{window_utc}", token=token)
        assert utc_audits.status == 200, utc_audits.raw
        assert utc_audits.data["total"] == 0, "01:00Z–03:00Z 不是这条的上海窗口，不应命中"

        utc_alerts = await api.get(f"/alerts?{window_utc}", token=token)
        assert utc_alerts.status == 200, utc_alerts.raw
        assert utc_alerts.data["total"] == 0, "两端点都不该把这个 UTC 窗口当成命中"

    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await _scenario(api)

    support.run(_main)
