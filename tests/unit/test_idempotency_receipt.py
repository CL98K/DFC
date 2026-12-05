"""固定回执的时间形状（契约 §5.3 + §7.2）。

`committed_at` 以前用 `datetime.isoformat(timespec="seconds")`，产出
`2026-11-27T05:37:59+08:00`；契约 §7.2 要求控制面展示时间一律
`%Y-%m-%d %H:%M:%S`（Asia/Shanghai，不带时区），与 created_at/updated_at 一致。
前端不按 ISO 解析这个字段（`grep committed_at web/src` 无命中），所以改格式不破坏读侧。

用假连接替代真库：这里验的是「同一事务的数据库时钟 → 对外字符串」这一步的格式，
取值语义（`SELECT now()`）由 `tests/integration/test_idempotency*.py` 覆盖。
"""

from __future__ import annotations

import re
from datetime import datetime, timezone

import support

from dfc.common.timeutil import TIME_FORMAT, fmt
from dfc.services import idempotency

#: 契约 §7.2 的控制面时间形状
CONTRACT_TIME_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")


class _FakeCursor:
    def __init__(self, value: datetime) -> None:
        self._value = value

    async def __aenter__(self) -> "_FakeCursor":
        return self

    async def __aexit__(self, *exc: object) -> bool:
        return False

    async def execute(self, sql: str, params: object = None) -> None:
        self.sql = sql

    async def fetchone(self) -> dict:
        return {"now": self._value}


class _FakeConn:
    """只满足 `_db_now` 的 `async with conn.cursor()` + `SELECT now()`。"""

    def __init__(self, value: datetime) -> None:
        self._value = value

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self._value)


async def _cases() -> None:
    # 1) 库时钟给的是 UTC 瞬时：对外必须换成 Asia/Shanghai 的展示格式
    stamp = datetime(2026, 11, 27, 5, 37, 59, tzinfo=timezone.utc)
    receipt = await idempotency.make_receipt(
        _FakeConn(stamp), "user.create", "u_1", target_field="user_id"
    )
    assert receipt["committed_at"] == "2026-11-27 13:37:59"
    assert CONTRACT_TIME_RE.match(receipt["committed_at"]), receipt["committed_at"]
    assert "T" not in receipt["committed_at"], "不得再出现 ISO 的 T 分隔符"
    assert "+" not in receipt["committed_at"], "控制面时间不带时区后缀"

    # 2) 与 timeutil.fmt 完全同源（唯一时间格式出口）
    assert receipt["committed_at"] == fmt(stamp)

    # 3) 回执字段与目标字段没被这次格式改动波及
    assert set(receipt) == {"operation_id", "user_id", "committed_at", "secret_delivered_once"}
    assert receipt["operation_id"] == "user.create"
    assert receipt["user_id"] == "u_1"
    assert receipt["secret_delivered_once"] is True

    # 4) 可调用 target_id（新建账号这类「ID 要等业务做完才知道」）仍然工作
    receipt2 = await idempotency.make_receipt(
        _FakeConn(stamp), "user.create", lambda data: data["id"], {"id": "u_2"}, target_field="user_id"
    )
    assert receipt2["user_id"] == "u_2"
    assert CONTRACT_TIME_RE.match(receipt2["committed_at"])


def test_receipt_committed_at_uses_contract_time_format() -> None:
    support.run(_cases)
