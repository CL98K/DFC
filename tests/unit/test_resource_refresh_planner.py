"""D-130 资源刷新计划：到期时点推算与策略取值的单元测试。

覆盖契约 §9.10 的三条可观察规则：

- 计划是否生效只看 `refresh_schedule`（`enabled` 为真且 `cron` 非空）；
- 时点按计划自己的 `timezone` 解释，同一个 cron 在不同时区下是不同绝对时刻；
- 停机遗漏受 `MAX_LOOKBACK_HOURS` 夹取、补跑受 `MAX_CATCHUP` 截断，两者都从返回值
  里如实暴露（`dropped` / `clamped`），由调用方留痕。
"""

from __future__ import annotations

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from dfc.runtime.resources import refresh as refresh_mod
from dfc.services.resource import sources as sources_service
from dfc.services.schedule import schedule as schedule_mod
from rt_ports import PORTS

SHANGHAI = ZoneInfo("Asia/Shanghai")
UTC = ZoneInfo("UTC")



def due_slots(*args, **kwargs):
    return refresh_mod.due_slots(*args, ports=PORTS, **kwargs)

def _plan(**overrides: object) -> dict[str, object]:
    plan: dict[str, object] = {
        "enabled": True,
        "cron": "0 3 * * *",
        "timezone": "Asia/Shanghai",
        "misfire_policy": "coalesce_latest",
        "concurrency_policy": "skip",
    }
    plan.update(overrides)
    return plan


def _at(text: str) -> datetime:
    return datetime.strptime(text, "%Y-%m-%d %H:%M:%S").replace(tzinfo=SHANGHAI)


# --------------------------------------------------------------------------- #
# 计划取值
# --------------------------------------------------------------------------- #
def test_schedule_enabled_requires_flag_and_cron() -> None:
    assert sources_service.schedule_enabled({"refresh_schedule": _plan()}) is not None
    assert sources_service.schedule_enabled({"refresh_schedule": _plan(enabled=False)}) is None
    assert sources_service.schedule_enabled({"refresh_schedule": _plan(cron="  ")}) is None
    # 只有 `refresh_cron` 的老数据也照样认得出来（schedule_view 会还原一份计划）
    assert sources_service.schedule_enabled({"refresh_cron": "0 3 * * *"}) is not None
    assert sources_service.schedule_enabled({}) is None


def test_policy_of_falls_back_to_documented_default() -> None:
    assert sources_service.policy_of(_plan(), "misfire_policy") == "coalesce_latest"
    assert sources_service.policy_of(_plan(concurrency_policy="queue"), "concurrency_policy") == "queue"
    # 库里存了白名单以外的值（历史脏数据）时退回默认，不让它把调度带崩
    assert sources_service.policy_of(_plan(misfire_policy="nope"), "misfire_policy") == "coalesce_latest"
    assert sources_service.policy_of(_plan(concurrency_policy="nope"), "concurrency_policy") == "skip"
    assert sources_service.policy_of(None, "misfire_policy") == "coalesce_latest"


def test_timezone_of_rejects_unknown_zone() -> None:
    assert sources_service.timezone_of(_plan(timezone="UTC")) == UTC
    assert sources_service.timezone_of(_plan(timezone="Asia/Shanghai")) == SHANGHAI
    assert sources_service.timezone_of(_plan(timezone="Mars/Base")) == SHANGHAI
    assert sources_service.timezone_of(None) == SHANGHAI


def test_next_run_honours_explicit_timezone() -> None:
    spec = schedule_mod.parse_cron("0 3 * * *")
    after = datetime(2026, 3, 1, 12, 0, tzinfo=UTC)

    in_utc = schedule_mod.next_run(spec, after, tz=UTC)
    in_shanghai = schedule_mod.next_run(spec, after, tz=SHANGHAI)

    assert in_utc == datetime(2026, 3, 2, 3, 0, tzinfo=UTC)
    # 上海 03:00 == UTC 前一日 19:00，绝对时刻与 UTC 那一次不同
    assert in_shanghai.astimezone(UTC) == datetime(2026, 3, 1, 19, 0, tzinfo=UTC)
    assert in_utc.astimezone(UTC) != in_shanghai.astimezone(UTC)
    # 不传 tz 时行为与既有调用点一致（默认 Asia/Shanghai）
    assert schedule_mod.next_run(spec, after) == in_shanghai


# --------------------------------------------------------------------------- #
# 到期时点
# --------------------------------------------------------------------------- #
def test_due_slots_returns_every_slot_after_cursor() -> None:
    row = {"id": "res_1", "refresh_schedule": _plan()}
    slots, dropped, clamped = due_slots(
        row, cursor=_at("2026-03-01 02:00:00"), now=_at("2026-03-03 04:00:00")
    )
    assert [slot.astimezone(SHANGHAI).strftime("%m-%d %H:%M") for slot in slots] == [
        "03-01 03:00",
        "03-02 03:00",
        "03-03 03:00",
    ]
    assert (dropped, clamped) == (0, False)


def test_due_slots_without_cursor_starts_after_now() -> None:
    row = {"id": "res_1", "refresh_schedule": _plan()}
    slots, dropped, clamped = due_slots(row, now=_at("2026-03-03 02:59:00"))
    assert slots == []
    assert (dropped, clamped) == (0, False)


def test_due_slots_ignores_disabled_plan() -> None:
    row = {"id": "res_1", "refresh_schedule": _plan(enabled=False)}
    assert due_slots(row, cursor=_at("2026-02-01 00:00:00"), now=_at("2026-03-01 00:00:00")) == (
        [],
        0,
        False,
    )


def test_due_slots_clamps_lookback_window() -> None:
    now = _at("2026-03-03 04:00:00")
    row = {"id": "res_1", "refresh_schedule": _plan()}
    slots, dropped, clamped = due_slots(
        row, cursor=now - timedelta(days=40), now=now
    )
    assert clamped is True
    assert dropped == 0
    assert slots, "夹取之后仍应给出窗口内的时点"
    floor = now - timedelta(hours=refresh_mod.MAX_LOOKBACK_HOURS)
    assert slots[0] >= floor
    assert slots[-1] <= now


def test_due_slots_truncates_catchup_keeping_latest() -> None:
    now = _at("2026-03-03 04:00:00")
    row = {"id": "res_1", "refresh_schedule": _plan(cron="*/5 * * * *")}
    slots, dropped, clamped = due_slots(
        row, cursor=now - timedelta(hours=12), now=now
    )
    assert clamped is False
    assert len(slots) == refresh_mod.MAX_CATCHUP
    assert dropped == 12 * 12 - refresh_mod.MAX_CATCHUP
    # 只保留最近的时点：最后一个就是 now 之前最近的那一拍
    assert slots[-1] == datetime(2026, 3, 3, 4, 0, tzinfo=SHANGHAI)
    assert slots[-1] - slots[0] == timedelta(minutes=5 * (refresh_mod.MAX_CATCHUP - 1))


def test_due_slots_uses_plan_timezone() -> None:
    row = {"id": "res_1", "refresh_schedule": _plan(timezone="UTC")}
    slots, _dropped, _clamped = due_slots(
        row, cursor=_at("2026-03-01 02:00:00"), now=_at("2026-03-02 12:00:00")
    )
    # UTC 03:00 == 上海 11:00
    assert [slot.astimezone(SHANGHAI).hour for slot in slots] == [11, 11]


def test_due_slots_rejects_broken_cron() -> None:
    row = {"id": "res_1", "refresh_schedule": _plan(cron="not a cron")}
    with pytest.raises(Exception):
        due_slots(row, cursor=_at("2026-03-01 00:00:00"), now=_at("2026-03-02 00:00:00"))
