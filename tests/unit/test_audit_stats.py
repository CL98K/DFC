"""审计统计聚合端点的用例（`GET /api/v1/audits/stats`）。

为什么必须用真库：桶连续补齐、`result` 过滤、Top 榜排序全部落在 SQL 的
`date_trunc` / `count(*) FILTER` / `GROUP BY … ORDER BY count(*) DESC, key ASC` 上，
假对象只能复述我自己写的逻辑，测不到「空桶是否真的补出来」「同次数是否按键升序」。

口径要点（与 `dfc/services/auth/audit.py` 的实现一一对应）：

1. 桶与 `[from, to]` 等长覆盖：首桶起、末桶止都按入参裁剪，所以
   `sum(buckets.count) == summary.total`，前端点柱子拿 `start`/`end` 可直接下钻回列表；
2. `result` 过滤接受表内枚举 ok / denied / error，外加派生口径 `fail`（= 非 ok），
   其它值一律 `common.bad_param`（400）；
3. 桶数上限 400：小时桶超限退到日桶并附 `coarsened`；日桶仍超限按整日倍数合并，
   合并不丢行——这几条都由「计数守恒」断言兜住。
"""

from __future__ import annotations

from datetime import datetime, timedelta
from urllib.parse import urlencode

import pytest

import support

from dfc.common import errors, timeutil
from dfc.services.auth import audit
from dfc.store.pg import Database
from dfc.web.handlers.auth import AUDIT_READ, AuditListHandler, AuditStatsHandler


def _run(dsn: str, body):
    """在真实 PG 上跑一段场景（`support.run` 已处理 Windows 事件循环）。"""

    async def wrapper():
        db = Database(dsn, name="dfc-test-audit-stats", min_size=1, max_size=2)
        await db.open()
        try:
            return await body(db)
        finally:
            await db.close()

    return support.run(lambda: wrapper())


async def _insert(
    db: Database,
    ts: datetime,
    *,
    action: str = "登录",
    result: str = audit.RESULT_OK,
    account: str = "admin",
    name: str = "管理员",
) -> None:
    """直接写一行审计：统计只读 `dfc_audit`，不需要走业务动作。"""
    await db.execute(
        "INSERT INTO dfc_audit(ts, account, name, role, action, result)"
        " VALUES (%s, %s, %s, %s, %s, %s)",
        (ts, account, name, "super", action, result),
    )


def _at(text: str) -> datetime:
    """测试时间一律用契约格式写，再经 `timeutil.parse` 变成带 +08 的 `datetime`。"""
    return timeutil.parse(text)


def test_empty_table_fills_continuous_zero_buckets(api_db: str) -> None:
    """空表也要把桶补齐（含空桶），且首末桶按入参裁剪。"""

    async def body(db: Database):
        return await audit.audit_stats(
            db,
            date_from="2026-03-01 00:30:00",
            date_to="2026-03-01 03:30:00",
            granularity="hour",
        )

    payload = _run(api_db, body)

    assert payload["granularity"] == "hour"
    assert "coarsened" not in payload, "未触发上限时不得出现 coarsened"
    assert payload["from"] == "2026-03-01 00:30:00"
    assert payload["to"] == "2026-03-01 03:30:00"
    assert set(payload) == {"from", "to", "granularity", "buckets", "summary", "generated_at"}

    buckets = payload["buckets"]
    assert [b["start"] for b in buckets] == [
        "2026-03-01 00:30:00",
        "2026-03-01 01:00:00",
        "2026-03-01 02:00:00",
        "2026-03-01 03:00:00",
    ]
    assert [b["end"] for b in buckets] == [
        "2026-03-01 01:00:00",
        "2026-03-01 02:00:00",
        "2026-03-01 03:00:00",
        "2026-03-01 03:30:00",
    ]
    # 连续：后一桶的起点就是前一桶的终点，没有缝也没有重叠。
    assert all(a["end"] == b["start"] for a, b in zip(buckets, buckets[1:]))
    assert all(b["count"] == b["success"] == b["fail"] == 0 for b in buckets)
    assert payload["summary"] == {
        "total": 0,
        "success": 0,
        "fail": 0,
        "distinct_accounts": 0,
        "top_actions": [],
        "top_accounts": [],
    }


def test_hour_and_day_buckets_count_rows_inside_window(api_db: str) -> None:
    """按小时 / 按天两种粒度都对得上行，窗口外的行不进统计。"""

    async def body(db: Database):
        await _insert(db, _at("2026-03-01 00:45:00"), action="登录", account="admin")
        await _insert(db, _at("2026-03-01 01:10:00"), action="新建账号", account="admin")
        await _insert(
            db,
            _at("2026-03-01 01:20:00"),
            action="新建账号",
            result=audit.RESULT_ERROR,
            account="ops",
            name="运维",
        )
        await _insert(
            db, _at("2026-03-01 02:00:00"), action="删除账号", result=audit.RESULT_DENIED, account="ops"
        )
        # 窗口外的两行：早于 from / 晚于 to，只验证「不被统计」。
        await _insert(db, _at("2026-03-01 00:29:59"), action="越界前")
        await _insert(db, _at("2026-03-01 03:30:01"), action="越界后")

        hour = await audit.audit_stats(
            db,
            date_from="2026-03-01 00:30:00",
            date_to="2026-03-01 03:30:00",
            granularity="hour",
        )
        day = await audit.audit_stats(
            db,
            date_from="2026-03-01 00:30:00",
            date_to="2026-03-01 03:30:00",
            granularity="day",
        )
        return hour, day

    hour, day = _run(api_db, body)

    counts = [(b["count"], b["success"], b["fail"]) for b in hour["buckets"]]
    assert counts == [(1, 1, 0), (2, 1, 1), (1, 0, 1), (0, 0, 0)]
    assert hour["summary"]["total"] == 4
    assert hour["summary"]["success"] == 2
    assert hour["summary"]["fail"] == 2
    assert hour["summary"]["distinct_accounts"] == 2
    assert sum(b["count"] for b in hour["buckets"]) == hour["summary"]["total"]

    # 日桶：同一自然日内只有一根柱子，首末贴住入参边界，计数与小时桶总和一致。
    assert [(b["start"], b["end"]) for b in day["buckets"]] == [
        ("2026-03-01 00:30:00", "2026-03-01 03:30:00")
    ]
    assert sum(b["count"] for b in day["buckets"]) == 4


def test_auto_granularity_switches_at_48_hours(api_db: str) -> None:
    """`auto`：短窗口按小时，长窗口按天；48 小时是分界点（含）。"""

    async def body(db: Database):
        short = await audit.audit_stats(
            db, date_from="2026-03-01 00:00:00", date_to="2026-03-02 00:00:00"
        )
        edge = await audit.audit_stats(
            db, date_from="2026-03-01 00:00:00", date_to="2026-03-03 00:00:00"
        )
        long = await audit.audit_stats(
            db, date_from="2026-03-01 00:00:00", date_to="2026-03-03 00:00:01"
        )
        return short, edge, long

    short, edge, long = _run(api_db, body)
    assert short["granularity"] == "hour" and len(short["buckets"]) == 24
    assert edge["granularity"] == "hour", "48 小时（含）仍按小时"
    assert long["granularity"] == "day"
    assert "coarsened" not in long, "auto 自己选粗粒度不算被上限强制变粗"


def test_result_filter_accepts_table_enum_and_fail(api_db: str) -> None:
    """`result` 过滤：ok / denied / error 精确匹配，`fail` 是「非 ok」派生口径。"""

    async def body(db: Database):
        await _insert(db, _at("2026-04-01 01:00:00"), action="登录", account="a")
        await _insert(db, _at("2026-04-01 02:00:00"), action="登录", result=audit.RESULT_DENIED, account="b")
        await _insert(db, _at("2026-04-01 03:00:00"), action="导出", result=audit.RESULT_ERROR, account="c")
        window = {"date_from": "2026-04-01 00:00:00", "date_to": "2026-04-02 00:00:00"}
        return {
            "all": await audit.audit_stats(db, **window),
            "ok": await audit.audit_stats(db, result="ok", **window),
            "denied": await audit.audit_stats(db, result="denied", **window),
            "error": await audit.audit_stats(db, result="error", **window),
            "fail": await audit.audit_stats(db, result="fail", **window),
        }

    got = _run(api_db, body)
    assert got["all"]["summary"]["total"] == 3
    assert got["ok"]["summary"]["total"] == 1 and got["ok"]["summary"]["fail"] == 0
    assert got["denied"]["summary"]["total"] == 1
    assert got["error"]["summary"]["total"] == 1
    # fail 覆盖 denied + error，且它的 success 恒为 0（过滤后表里只剩非 ok 行）。
    assert got["fail"]["summary"]["total"] == 2
    assert got["fail"]["summary"]["success"] == 0
    assert got["fail"]["summary"]["fail"] == 2
    assert sum(b["count"] for b in got["fail"]["buckets"]) == 2


def test_invalid_params_raise_bad_param(api_db: str) -> None:
    """非法 `result` / `granularity` / 倒置时间窗一律 400 `common.bad_param`，不是 500。"""

    async def body(db: Database):
        cases = [
            {"result": "bogus"},
            {"granularity": "minute"},
            {"date_from": "2026-03-02 00:00:00", "date_to": "2026-03-01 00:00:00"},
            {"date_from": "2026/03/01"},
        ]
        caught = []
        for kwargs in cases:
            with pytest.raises(errors.ApiError) as excinfo:
                await audit.audit_stats(db, **kwargs)
            caught.append(excinfo.value)
        return caught

    for exc in _run(api_db, body):
        assert exc.err == "common.bad_param", exc
        assert exc.http_status == 400


def test_top_actions_and_accounts_are_ranked_and_capped(api_db: str) -> None:
    """Top 榜：次数降序、同次数按键升序、各最多 8 条。"""

    async def body(db: Database):
        for index, action in enumerate(
            ["登录"] * 5 + ["新建账号"] * 3 + ["导出"] * 1 + [f"动作{i}" for i in range(10)]
        ):
            await _insert(
                db,
                _at("2026-05-01 00:00:00") + timedelta(minutes=index),
                action=action,
                account=f"u{index:02d}",
                name=f"用户{index:02d}",
            )
        # 同一账号多条：Top 账号按次数聚合，名字取该账号的非空值。
        # 这几条用「查询」动作，避免把「登录」的次数顶掉（本用例要断言动作榜首位）。
        for index in range(4):
            await _insert(
                db,
                _at("2026-05-01 02:00:00") + timedelta(minutes=index),
                action="查询",
                account="busy",
                name="忙碌账号",
            )
        return await audit.audit_stats(
            db, date_from="2026-05-01 00:00:00", date_to="2026-05-02 00:00:00", granularity="day"
        )

    payload = _run(api_db, body)
    summary = payload["summary"]

    assert summary["total"] == 23
    assert len(summary["top_actions"]) == 8
    assert summary["top_actions"][0] == {"action": "登录", "count": 5}
    assert summary["top_actions"][1] == {"action": "查询", "count": 4}
    assert summary["top_actions"][2] == {"action": "新建账号", "count": 3}
    # 同次数（1 次）时按动作名升序：「动作0」…「动作9」在「导出」前后的排序由字面量决定，
    # 这里只断言单调性，不锁中文排序规则。
    ties = summary["top_actions"][3:]
    assert [item["count"] for item in ties] == sorted((item["count"] for item in ties), reverse=True)
    assert [item["action"] for item in ties if item["count"] == 1] == sorted(
        item["action"] for item in ties if item["count"] == 1
    )

    assert len(summary["top_accounts"]) == 8
    assert summary["top_accounts"][0] == {"account": "busy", "name": "忙碌账号", "count": 4}
    assert sum(item["count"] for item in summary["top_accounts"]) <= summary["total"]


def test_hour_buckets_over_limit_fall_back_to_day_with_coarsened(api_db: str) -> None:
    """小时桶超 400 → 退到日桶并附 `coarsened`；行数守恒。"""

    async def body(db: Database):
        await _insert(db, _at("2026-06-01 10:00:00"), action="登录")
        await _insert(db, _at("2026-06-20 10:00:00"), action="登录")
        return await audit.audit_stats(
            db,
            date_from="2026-06-01 00:00:00",
            date_to="2026-06-21 20:00:00",  # 500 小时 → 501 个整点桶
            granularity="hour",
        )

    payload = _run(api_db, body)
    assert payload["granularity"] == "day"
    assert payload["coarsened"] is True
    assert len(payload["buckets"]) <= audit.BUCKET_LIMIT
    assert payload["summary"]["total"] == 2
    assert sum(b["count"] for b in payload["buckets"]) == 2


def test_day_buckets_over_limit_merge_whole_days_without_losing_rows(api_db: str) -> None:
    """日桶也超 400 时按整日倍数合并：桶数 ≤400、仍标 day、计数不丢。"""

    async def body(db: Database):
        await _insert(db, _at("2025-01-01 08:00:00"), action="登录")
        await _insert(db, _at("2026-06-01 08:00:00"), action="登录")
        return await audit.audit_stats(
            db,
            date_from="2025-01-01 00:00:00",
            date_to="2026-06-01 23:59:59",  # 517 天 > 400
            granularity="day",
        )

    payload = _run(api_db, body)
    assert payload["granularity"] == "day"
    assert payload["coarsened"] is True
    assert len(payload["buckets"]) <= audit.BUCKET_LIMIT
    assert payload["summary"]["total"] == 2
    assert sum(b["count"] for b in payload["buckets"]) == 2
    # 合并后每桶跨度 > 1 天，但首末桶仍贴着入参边界。
    assert payload["buckets"][0]["start"] == "2025-01-01 00:00:00"
    assert payload["buckets"][-1]["end"] == "2026-06-01 23:59:59"


def test_stats_handler_shares_the_list_permission() -> None:
    """权限与列表同一组动作：同 `AUDIT_READ`、同 GET 声明，没有另开口子。"""
    assert AuditStatsHandler.required_perms == {"GET": AUDIT_READ}
    assert AuditStatsHandler.required_perms == AuditListHandler.required_perms


def test_stats_endpoint_over_http(api_db: str) -> None:
    """HTTP 面：路由挂上、载荷字段齐全、非法过滤值 400（不是 500）。"""
    query = urlencode(
        {"from": "2026-07-01 00:00:00", "to": "2026-07-01 02:30:00", "granularity": "hour"}
    )

    async def body(db: Database):
        await _insert(db, _at("2026-07-01 00:30:00"), action="登录")
        await _insert(db, _at("2026-07-01 01:30:00"), action="导出", result=audit.RESULT_ERROR)

    _run(api_db, body)

    async def scenario():
        async with support.running_api(api_db) as api:
            token = await api.ready_token()
            ok = await api.get(f"/audits/stats?{query}", token=token)
            bad_result = await api.get("/audits/stats?result=bogus", token=token)
            bad_granularity = await api.get("/audits/stats?granularity=minute", token=token)
            return ok, bad_result, bad_granularity

    ok, bad_result, bad_granularity = support.run(scenario)

    assert ok.status == 200, ok.raw
    data = ok.json["data"]
    assert set(data) == {"from", "to", "granularity", "buckets", "summary", "generated_at"}
    assert data["granularity"] == "hour"
    assert len(data["buckets"]) == 3
    assert data["summary"]["total"] == 2
    assert sum(b["count"] for b in data["buckets"]) == 2

    assert bad_result.status == 400, bad_result.raw
    assert bad_result.json["err"] == "common.bad_param"
    assert bad_granularity.status == 400, bad_granularity.raw
    assert bad_granularity.json["err"] == "common.bad_param"


def test_keyword_matches_wildcards_literally(api_db: str) -> None:
    """契约 §9.8：keyword 的 `%`、`_` 按字面子串匹配，不当通配符。"""

    async def body(db: Database):
        await _insert(db, _at("2026-08-01 10:00:00"), action="导出100%覆盖")
        await _insert(db, _at("2026-08-01 10:01:00"), action="导出100X覆盖")
        await _insert(db, _at("2026-08-01 10:02:00"), action="a_b")
        await _insert(db, _at("2026-08-01 10:03:00"), action="axb")
        percent = await audit.list_audits(
            db, page=1, size=50, keyword="%"
        )
        underscore = await audit.list_audits(db, page=1, size=50, keyword="a_b")
        return percent, underscore

    percent, underscore = _run(api_db, body)
    assert percent["total"] == 1
    assert [item["action"] for item in percent["items"]] == ["导出100%覆盖"]
    assert underscore["total"] == 1
    assert [item["action"] for item in underscore["items"]] == ["a_b"]


def test_top_accounts_name_uses_latest_audit_not_max_name(api_db: str) -> None:
    """契约 §9.8：name 取该 account 在过滤集合内最新 (ts,id) 的展示名，不 max(name)。"""

    async def body(db: Database):
        # 先「新名」后「旧名」：按 max(name) 会选「旧名」（码点更大），按最新
        # (ts,id) 应选「新名」。
        await _insert(db, _at("2026-09-01 10:00:00"), action="登录", account="ren", name="新名")
        await _insert(
            db,
            _at("2026-09-01 10:00:00"),
            action="查询",
            account="ren",
            name="旧名",
        )
        return await audit.audit_stats(
            db, date_from="2026-09-01 00:00:00", date_to="2026-09-02 00:00:00", granularity="day"
        )

    payload = _run(api_db, body)
    top = payload["summary"]["top_accounts"]
    assert top and top[0]["account"] == "ren"
    assert top[0]["name"] == "旧名"


def test_record_exactly_at_boundary_end_counts_in_last_bucket(api_db: str) -> None:
    """末桶包含 end：`to` 恰在整点、记录也恰在该整点时不能漏计（桶和=total）。"""

    async def body(db: Database):
        await _insert(db, _at("2026-10-01 00:30:00"), action="登录")
        await _insert(db, _at("2026-10-01 03:00:00"), action="登录")
        return await audit.audit_stats(
            db,
            date_from="2026-10-01 00:00:00",
            date_to="2026-10-01 03:00:00",
            granularity="hour",
        )

    payload = _run(api_db, body)
    buckets = payload["buckets"]
    assert payload["summary"]["total"] == 2
    assert sum(item["count"] for item in buckets) == 2
    assert buckets[-1]["end"] == "2026-10-01 03:00:00"
    assert buckets[-1]["count"] == 1
