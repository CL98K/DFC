"""`GET /api/v1/alerts/stats` 的单元测试（纯 fake，不连库、不起 HTTP）。

端点位置：`dfc/web/handlers/ext/alerts.py::AlertStatsHandler` →
`dfc/services/system/alerts.py::stats`。趋势图（`web/src/views/prod/Alerts.vue:624`）
靠它画柱子，所以下面这些性质是硬约束而不是实现细节：

1. **授权不另造**：`assert_alert_read` 先判粗闸（`alert` 模块或
   `runtime_monitor.read`），可见范围一律来自列表那一份 `_visible_where`。无读权限
   必须 403，且**一条 SQL 都不许发**（先数后过滤等于越权泄露）。
2. **窗口必有界**：`from`/`to` 全缺省 = 最近 24h（`to` 取请求时刻），走 `_time_bound`；
   起止颠倒 400。
3. **粒度**：`auto` 跨度 ≤48h 出小时桶、否则天桶；显式 `granularity` 照给定；
   非法值 400（粒度决定横轴单位，静默降级会让调用方拿到一张对不上的图）。
4. **桶连续补齐**：区间内每个桶都在 `buckets` 里，空桶各项为 0；桶数上限 400，
   超过强制转 day 并 `coarsened=true`，day 仍超限才 400。
5. **一条 SQL**：一次 `GROUP BY date_trunc(...)` 拿回所有桶；`open = n - acked`、
   `active = n - resolved` 在服务端推导，`summary` 与桶合计同口径
   （`sum(buckets[].count) == summary.total`）。
6. **桶键按 Asia/Shanghai 对齐**：PG 会话时区是 UTC（`dfc/store/pg.py`），SQL 里的
   `ts AT TIME ZONE 'Asia/Shanghai'` 交回**上海墙钟的 naive datetime**，服务端必须把
   它当成本地墙钟去对齐，不能再按时区换算一次。
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

import pytest

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.common.timeutil import TZ
from dfc.services.system import alerts

#: 固定「现在」：缺省窗口与 `generated_at` 才有确定值（上海墙钟整点，便于对齐断言）
NOW = datetime(2026, 12, 5, 12, 0, 0, tzinfo=TZ)

#: 超管：契约 §9.15 里平台 `alert` 与业务 `runtime_monitor.read` 两半都能读
SUPER = {"id": "u_super", "account": "admin", "role": "super", "status": "active"}
#: 普通账号：只有业务半边（`runtime_monitor.read`），可见范围靠空间成员收窄
NORMAL = {"id": "u_normal", "account": "op", "role": "normal", "status": "active"}

BUCKET_KEYS = {
    "start",
    "end",
    "count",
    "open",
    "acknowledged",
    "acked",
    "active",
    "resolved",
    "critical",
    "warning",
    "info",
}
SUMMARY_KEYS = {
    "total",
    "open",
    "acknowledged",
    "acked",
    "active",
    "resolved",
    "critical",
    "warning",
    "info",
    "distinct_targets",
}
RESPONSE_KEYS = {
    "from",
    "to",
    "granularity",
    "coarsened",
    "buckets",
    "summary",
    "generated_at",
}


class FakeDb:
    """只实现 stats 用到的那一个方法：一次 `fetch_all` 就是一次分组查询。

    其它方法一律炸掉——真出现第二次查询（N+1 回归）用例必须失败，而不是被
    一个宽松的替身默默吸收。
    """

    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self.rows = list(rows or [])
        self.queries: list[tuple[str, tuple[Any, ...]]] = []

    async def fetch_all(self, sql: str, params: Any = ()) -> list[dict[str, Any]]:
        self.queries.append((sql, tuple(params)))
        return [dict(row) for row in self.rows]

    async def fetch_value(self, sql: str, params: Any = ()) -> Any:  # pragma: no cover
        raise AssertionError("stats 只允许一条分组查询，不该出现 fetch_value")

    async def fetch_one(self, sql: str, params: Any = ()) -> Any:  # pragma: no cover
        raise AssertionError("stats 只允许一条分组查询，不该出现 fetch_one")

    @property
    def sql(self) -> str:
        assert len(self.queries) == 1, f"期望恰好一条 SQL，实际 {len(self.queries)} 条"
        return self.queries[0][0]

    @property
    def params(self) -> tuple[Any, ...]:
        assert len(self.queries) == 1, f"期望恰好一条 SQL，实际 {len(self.queries)} 条"
        return self.queries[0][1]


def row(
    bucket: datetime | None,
    count: int = 0,
    *,
    acked: int = 0,
    resolved: int = 0,
    critical: int = 0,
    warning: int = 0,
    info: int = 0,
    targets: int = 0,
    is_total: int = 0,
) -> dict[str, Any]:
    """造一行分组结果（列名与 `stats` 的 SELECT 一致）。

    `is_total=1` 的那行来自 `GROUPING SETS ((), ...)` 的空分组集：`b` 为 `None`、
    只带整窗去重目标数，服务端不能拿它去补桶。
    """
    return {
        "b": bucket,
        "n": count,
        "acked": acked,
        "resolved": resolved,
        "critical": critical,
        "warning": warning,
        "info": info,
        "targets": targets,
        "is_total": is_total,
    }


def total_row(targets: int) -> dict[str, Any]:
    """`GROUPING SETS` 的空分组集行：整窗去重目标数（`b` 为 NULL）。"""
    return row(None, targets=targets, is_total=1)


@pytest.fixture(autouse=True)
def _clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """固定时钟：缺省窗口 = NOW-24h..NOW，`generated_at` = NOW。"""
    monkeypatch.setattr(timeutil, "now", lambda: NOW)


@pytest.fixture
def reads(monkeypatch: pytest.MonkeyPatch):
    """按需授予读模块：返回一个设置函数，默认两半都给（超管视角）。"""

    def grant(*, platform: bool = True, business: bool = True) -> None:
        monkeypatch.setattr(
            alerts.perm, "can_platform", lambda user, module_id: platform
        )
        monkeypatch.setattr(
            alerts.perm,
            "can",
            lambda user, group, action=None, intent="read": business,
        )

    grant()
    return grant


@pytest.fixture
def members(monkeypatch: pytest.MonkeyPatch):
    """业务半边的空间成员集合（`_visible_where` 的非全局分支才查一次）。"""
    calls: list[str] = []

    def install(workspace_ids: set[str] | None) -> list[str]:
        async def fake_member_workspace_ids(db: Any, user: Any) -> set[str] | None:
            calls.append("member_workspace_ids")
            return workspace_ids

        monkeypatch.setattr(
            alerts.workspace, "member_workspace_ids", fake_member_workspace_ids
        )
        return calls

    return install


def run(coro):
    """跑一个协程（`pytest.mark.asyncio` 之外的轻量入口，保持用例同步可读）。"""
    import asyncio

    return asyncio.run(coro)


# ------------------------------------------------------------------ 授权
def test_forbidden_without_any_read_module(reads, monkeypatch) -> None:
    """两半都没有：403，且**不允许**先发 SQL 再判权。"""
    reads(platform=False, business=False)
    db = FakeDb([row(datetime(2026, 12, 5, 11, 0))])
    with pytest.raises(ApiError) as excinfo:
        run(alerts.stats(db, user=NORMAL))
    assert excinfo.value.err == "auth.forbidden"
    assert excinfo.value.http_status == 403
    assert db.queries == [], "粗闸必须在任何查询之前"


def test_platform_and_business_branches_reused_from_list(reads) -> None:
    """可见范围就是列表那一份：平台半边 + 业务半边（或关系），不另造授权。"""
    db = FakeDb()
    data = run(alerts.stats(db, user=SUPER))
    sql = db.sql
    assert "lower(scope) = 'platform'" in sql
    assert "lower(scope) = 'workspace'" in sql
    assert "1 = 0" not in sql
    assert data["summary"]["total"] == 0


def test_member_branch_narrows_business_alerts(reads, members) -> None:
    """普通账号：业务半边按 `workspace_id = ANY(%s)` 收窄到成员空间。"""
    reads(platform=False, business=True)
    calls = members({"ws_a", "ws_b"})
    db = FakeDb()
    run(alerts.stats(db, user=NORMAL, scope_filter="workspace"))
    sql, params = db.sql, db.params
    assert calls == ["member_workspace_ids"]
    assert "workspace_id = ANY(%s)" in sql
    assert "lower(scope) = %s" in sql
    # 参数顺序按语句出现顺序：SELECT 的 acked 列表 → 成员集合 → scope → ts 上下界
    assert params[0] == list(alerts.ACKED_VALUES)
    assert params[1] == ["ws_a", "ws_b"]
    assert params[2] == "workspace"
    assert params[3] == NOW - timedelta(hours=24)
    assert params[4] == NOW


def test_workspace_id_filter_requires_visibility(reads, monkeypatch) -> None:
    """指定 `?workspace_id=` 先经 `visible_workspace_row`，不可见直接 404。"""
    seen: list[str] = []

    async def visible(db: Any, user: Any, workspace_id: str) -> dict[str, Any]:
        seen.append(workspace_id)
        return {"id": workspace_id}

    monkeypatch.setattr(alerts.workspace, "visible_workspace_row", visible)
    db = FakeDb()
    run(alerts.stats(db, user=SUPER, workspace_id="ws_a"))
    assert seen == ["ws_a"]
    assert "workspace_id = %s" in db.sql
    assert "ws_a" in db.params


# ------------------------------------------------------------------ 窗口与粒度
def test_default_window_is_last_24h_with_hour_buckets(reads) -> None:
    """`from`/`to` 全缺省：最近 24 小时、`auto`→hour、25 个连续整点桶。"""
    db = FakeDb()
    data = run(alerts.stats(db, user=SUPER))
    assert set(data) == RESPONSE_KEYS
    assert data["from"] == "2026-12-04 12:00:00"
    assert data["to"] == "2026-12-05 12:00:00"
    assert data["granularity"] == "hour"
    assert data["coarsened"] is False
    assert data["generated_at"] == "2026-12-05 12:00:00"
    assert len(data["buckets"]) == 25
    assert data["buckets"][0]["start"] == "2026-12-04 12:00:00"
    assert data["buckets"][-1]["start"] == "2026-12-05 12:00:00"
    # 末桶按粒度边界对齐，越过 to 是刻意的（只统计 ts <= to 的行）
    assert data["buckets"][-1]["end"] == "2026-12-05 13:00:00"
    assert "date_trunc('hour'" in db.sql
    assert "AT TIME ZONE 'Asia/Shanghai'" in db.sql


def test_auto_switches_to_day_beyond_48h(reads) -> None:
    """跨度 >48h：`auto` 出天桶。"""
    db = FakeDb()
    data = run(
        alerts.stats(
            db,
            user=SUPER,
            date_from="2026-12-01 00:00:00",
            date_to="2026-12-06 00:00:00",
        )
    )
    assert data["granularity"] == "day"
    assert data["coarsened"] is False
    assert len(data["buckets"]) == 6
    assert "date_trunc('day'" in db.sql


def test_explicit_day_granularity_matches_acceptance_window(reads) -> None:
    """显式 `granularity=day`：6 个连续天桶，起点/终点逐个对齐（验收用例的窗口）。"""
    db = FakeDb()
    data = run(
        alerts.stats(
            db,
            user=SUPER,
            date_from="2026-12-01 00:00:00",
            date_to="2026-12-06 00:00:00",
            granularity="day",
        )
    )
    starts = [bucket["start"] for bucket in data["buckets"]]
    assert starts == [
        "2026-12-01 00:00:00",
        "2026-12-02 00:00:00",
        "2026-12-03 00:00:00",
        "2026-12-04 00:00:00",
        "2026-12-05 00:00:00",
        "2026-12-06 00:00:00",
    ]
    for bucket in data["buckets"]:
        assert set(bucket) == BUCKET_KEYS
        start = timeutil.parse(bucket["start"])
        assert timeutil.parse(bucket["end"]) - start == timedelta(days=1)


def test_explicit_hour_under_limit_is_kept(reads) -> None:
    """显式 `hour` 且桶数未超限：照给定粒度，`coarsened=false`。"""
    db = FakeDb()
    data = run(
        alerts.stats(
            db,
            user=SUPER,
            date_from="2026-11-20 00:00:00",
            date_to="2026-12-01 12:00:00",  # 11d12h = 276h → 277 个桶
            granularity="hour",
        )
    )
    assert data["granularity"] == "hour"
    assert data["coarsened"] is False
    assert len(data["buckets"]) == 277


def test_over_limit_hour_is_coarsened_to_day(reads) -> None:
    """显式 `hour` 但桶数 >400：强制转 day 并置 `coarsened=true`。"""
    db = FakeDb()
    data = run(
        alerts.stats(
            db,
            user=SUPER,
            date_from="2026-09-01 00:00:00",
            date_to="2026-12-01 00:00:00",  # 约 2160h → 远超 400
            granularity="hour",
        )
    )
    assert data["granularity"] == "day"
    assert data["coarsened"] is True
    assert len(data["buckets"]) == 92
    assert len(data["buckets"]) <= alerts.MAX_STATS_BUCKETS
    assert "date_trunc('day'" in db.sql
    assert "date_trunc('hour'" not in db.sql


def test_day_over_limit_keeps_most_recent_buckets(reads) -> None:
    """已是最粗粒度仍超 400 桶：只留最近 400 天，且 `from` 跟着改成生效起点。

    契约只允许「桶数上限 400」，不能靠回 400 让调用方自己收窄——但也不能默默
    砍掉旧数据还报原来的窗口，所以 `from`、SQL 下界、首桶三者必须一致地前移。
    """
    db = FakeDb()
    data = run(
        alerts.stats(
            db,
            user=SUPER,
            date_from="2024-01-01 00:00:00",
            date_to="2026-12-01 00:00:00",  # 1065 天 → 按天 1066 个桶
            granularity="day",
        )
    )
    assert data["granularity"] == "day"
    assert data["coarsened"] is True
    assert len(data["buckets"]) == alerts.MAX_STATS_BUCKETS
    effective = datetime(2026, 12, 1, tzinfo=TZ) - timedelta(days=399)
    # `from` 原样回显入参窗口（不悄悄改写调用方传的值），被裁这件事由首桶与
    # `coarsened` 一起说明
    assert data["from"] == "2024-01-01 00:00:00"
    assert data["buckets"][0]["start"] == timeutil.fmt(effective)
    assert data["buckets"][0]["end"] == timeutil.fmt(effective + timedelta(days=1))
    assert data["buckets"][-1]["start"] == "2026-12-01 00:00:00"
    # 查询也必须从生效起点扫起，不能把丢掉的那两年读出来再扔
    assert db.params[-2] == effective
    assert db.params[-1] == datetime(2026, 12, 1, tzinfo=TZ)
    # 桶仍然逐格连续
    for earlier, later in zip(data["buckets"], data["buckets"][1:]):
        assert later["start"] == earlier["end"]
    assert "date_trunc('day'" in db.sql


def test_invalid_granularity_is_bad_param(reads) -> None:
    """非闭集粒度：400，不静默降级成 auto。"""
    db = FakeDb()
    with pytest.raises(ApiError) as excinfo:
        run(alerts.stats(db, user=SUPER, granularity="week"))
    assert excinfo.value.err == "common.bad_param"
    assert db.queries == []


def test_reversed_window_is_bad_param(reads) -> None:
    """起止颠倒：400（否则空结果会被当成「没有告警」）。"""
    db = FakeDb()
    with pytest.raises(ApiError) as excinfo:
        run(
            alerts.stats(
                db,
                user=SUPER,
                date_from="2026-12-05 00:00:00",
                date_to="2026-12-04 00:00:00",
            )
        )
    assert excinfo.value.err == "common.bad_param"


# ------------------------------------------------------------------ 桶与汇总
def test_buckets_are_continuous_and_empty_ones_are_zero(reads) -> None:
    """缺桶必须补 0：趋势图按 `start` 画柱，缺桶会被前端拉平连线。"""
    db = FakeDb(
        [
            row(
                datetime(2026, 12, 5, 1, 0),
                3,
                acked=1,
                critical=1,
                warning=2,
            ),
            row(datetime(2026, 12, 5, 3, 0), 2, acked=2, resolved=2, warning=2),
            total_row(2),
        ]
    )
    data = run(
        alerts.stats(
            db,
            user=SUPER,
            date_from="2026-12-05 00:00:00",
            date_to="2026-12-05 04:00:00",
        )
    )
    buckets = data["buckets"]
    assert [bucket["start"] for bucket in buckets] == [
        "2026-12-05 00:00:00",
        "2026-12-05 01:00:00",
        "2026-12-05 02:00:00",
        "2026-12-05 03:00:00",
        "2026-12-05 04:00:00",
    ]
    assert [bucket["count"] for bucket in buckets] == [0, 3, 0, 2, 0]
    # open = n - acked，active = n - resolved（两个维度正交）
    assert (buckets[1]["open"], buckets[1]["acknowledged"]) == (2, 1)
    assert (buckets[1]["active"], buckets[1]["resolved"]) == (3, 0)
    assert (buckets[3]["open"], buckets[3]["acknowledged"]) == (0, 2)
    assert (buckets[3]["active"], buckets[3]["resolved"]) == (0, 2)
    for empty in (buckets[0], buckets[2], buckets[4]):
        assert empty["count"] == 0
        assert empty["open"] == empty["acknowledged"] == 0
        assert empty["active"] == empty["resolved"] == 0
    # 汇总与桶同口径
    assert set(data["summary"]) == SUMMARY_KEYS
    assert data["summary"] == {
        "total": 5,
        "open": 2,
        "acknowledged": 3,
        "acked": 3,
        "active": 3,
        "resolved": 2,
        "critical": 1,
        "warning": 4,
        "info": 0,
        "distinct_targets": 2,
    }
    assert sum(bucket["count"] for bucket in buckets) == data["summary"]["total"]


def test_summary_equals_bucket_totals_across_day_buckets(reads) -> None:
    """多桶汇总：`sum(buckets[].count) == summary.total`，severity 分项来自同一趟查询。"""
    db = FakeDb(
        [
            row(datetime(2026, 12, 1, 0, 0), 4, acked=1, critical=2, info=2),
            row(datetime(2026, 12, 4, 0, 0), 6, acked=6, resolved=6, warning=6),
        ]
    )
    data = run(
        alerts.stats(
            db,
            user=SUPER,
            date_from="2026-12-01 00:00:00",
            date_to="2026-12-06 00:00:00",
        )
    )
    assert data["summary"] == {
        "total": 10,
        "open": 3,
        "acknowledged": 7,
        "acked": 7,
        "active": 4,
        "resolved": 6,
        "critical": 2,
        "warning": 6,
        "info": 2,
        "distinct_targets": 0,
    }
    assert sum(bucket["count"] for bucket in data["buckets"]) == 10
    assert [bucket["count"] for bucket in data["buckets"]] == [4, 0, 0, 6, 0, 0]
    # 逐桶等级分项与柱高同口径：三色堆叠 + 图例直接用这组字段
    assert [bucket["critical"] for bucket in data["buckets"]] == [2, 0, 0, 0, 0, 0]
    assert [bucket["warning"] for bucket in data["buckets"]] == [0, 0, 0, 6, 0, 0]
    assert [bucket["info"] for bucket in data["buckets"]] == [2, 0, 0, 0, 0, 0]
    for bucket in data["buckets"]:
        assert bucket["critical"] + bucket["warning"] + bucket["info"] == bucket["count"]


def test_bucket_key_treated_as_shanghai_wall_clock(reads) -> None:
    """SQL 交回的是**上海墙钟的 naive datetime**，不能再按时区换算一次。"""
    db = FakeDb([row(datetime(2026, 12, 3, 0, 0), 2, acked=0)])
    data = run(
        alerts.stats(
            db,
            user=SUPER,
            date_from="2026-12-01 00:00:00",
            date_to="2026-12-06 00:00:00",
        )
    )
    by_start = {bucket["start"]: bucket for bucket in data["buckets"]}
    assert by_start["2026-12-03 00:00:00"]["count"] == 2
    assert data["summary"]["total"] == 2
    assert data["buckets"][2]["count"] == 2


def test_single_grouped_sql_with_filters(reads) -> None:
    """一条分组 SQL：`count(*) FILTER (...)` 出全部计数 + 一次 `GROUPING SETS`。"""
    db = FakeDb()
    run(alerts.stats(db, user=SUPER))
    sql, params = db.sql, db.params
    assert db.queries.__len__() == 1, "整窗目标数也必须并进这条语句，不许第二条查询"
    assert sql.count("FROM dfc_alert") == 1
    assert "GROUP BY GROUPING SETS ((date_trunc('hour'" in sql
    assert "count(DISTINCT target) AS targets" in sql
    assert "count(*) FILTER (WHERE lower(status) = ANY(%s)) AS acked" in sql
    assert "count(*) FILTER (WHERE lower(condition_state) = 'resolved') AS resolved" in sql
    # 等级用 `severity_sql()` 归一（存量中文 严重/警告/提示 也要进对应桶）
    severity = alerts.severity_sql()
    assert f"count(*) FILTER (WHERE {severity} = 'critical') AS critical" in sql
    assert "ts >= %s::timestamptz" in sql
    assert "ts <= %s::timestamptz" in sql
    assert params[0] == list(alerts.ACKED_VALUES)


def test_acked_alias_and_distinct_targets_from_total_row(reads) -> None:
    """`acked` 与 `acknowledged` 同值（前端 KPI 读 `acked`）；整窗目标数只取 () 行。

    空分组集那一行的 `n`/`acked`/`resolved` 是**整窗合计**，若被当成一个桶累加，
    summary 会翻倍、桶总数也会多出一条不存在的桶。
    """
    db = FakeDb(
        [
            row(datetime(2026, 12, 1, 0, 0), 4, acked=1, targets=2),
            row(datetime(2026, 12, 2, 0, 0), 6, acked=5, targets=1),
            # 故意带上一整窗合计：服务端必须忽略它的计数列，只取 targets
            row(None, 10, acked=6, targets=3, is_total=1),
        ]
    )
    data = run(
        alerts.stats(
            db,
            user=SUPER,
            date_from="2026-12-01 00:00:00",
            date_to="2026-12-02 00:00:00",
            granularity="day",
        )
    )
    assert data["summary"]["total"] == 10
    assert data["summary"]["acknowledged"] == data["summary"]["acked"] == 6
    assert data["summary"]["distinct_targets"] == 3
    assert len(data["buckets"]) == 2
    for bucket in data["buckets"]:
        assert bucket["acked"] == bucket["acknowledged"]
    assert [bucket["count"] for bucket in data["buckets"]] == [4, 6]


def test_from_to_echo_the_caller_strings(reads) -> None:
    """`from`/`to` 传了参数就原样回显，缺省才回生效窗口（契约的时间回显）。"""
    db = FakeDb()
    data = run(
        alerts.stats(
            db,
            user=SUPER,
            date_from="2026-12-01 00:00:00",
            date_to="2026-12-06 00:00:00",
            granularity="day",
        )
    )
    assert (data["from"], data["to"]) == ("2026-12-01 00:00:00", "2026-12-06 00:00:00")
    # 只给一侧：另一侧仍是生效值
    db2 = FakeDb()
    half = run(alerts.stats(db2, user=SUPER, date_to="2026-12-05 12:00:00"))
    assert half["to"] == "2026-12-05 12:00:00"
    assert half["from"] == "2026-12-04 12:00:00"


def test_empty_result_still_returns_full_bucket_scaffold(reads) -> None:
    """一条告警都没有：结构照常返回（空桶 + 全零 summary），前端不需要特判。"""
    db = FakeDb()
    data = run(
        alerts.stats(
            db,
            user=SUPER,
            date_from="2026-12-05 08:00:00",
            date_to="2026-12-05 10:00:00",
            granularity="hour",
        )
    )
    assert len(data["buckets"]) == 3
    assert data["summary"] == dict.fromkeys(SUMMARY_KEYS, 0)
