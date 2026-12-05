"""时间约定（契约 §7.3）。

控制面时间统一 `%Y-%m-%d %H:%M:%S`（Asia/Shanghai，**不带时区后缀**）；
库内 TIMESTAMPTZ 列（幂等、构建 intent）用 `utcnow()` 并交 PG 存 UTC 瞬时。
中国自 1991 年起无夏令时，故用固定 +08:00 偏移，不引入 tzdata 依赖。
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

TZ = timezone(timedelta(hours=8), "Asia/Shanghai")

TIME_FORMAT = "%Y-%m-%d %H:%M:%S"

#: 会话绝对有效期 12 小时（不可延长）
SESSION_ABSOLUTE_TTL = timedelta(hours=12)
#: 空闲 30 分钟失效
SESSION_IDLE_TTL = timedelta(minutes=30)
#: `last_seen_at` 写库节流
SESSION_TOUCH_INTERVAL = timedelta(seconds=60)
#: 同账号最多保留的有效会话数
SESSION_MAX_PER_ACCOUNT = 5

#: 登录失败限速窗口与锁定时间
LOGIN_WINDOW = timedelta(minutes=5)
LOGIN_LOCK = timedelta(minutes=15)
LOGIN_MAX_PER_ACCOUNT = 5
LOGIN_MAX_PER_IP = 20


def now() -> datetime:
    """当前时间（Asia/Shanghai，带时区）。"""
    return datetime.now(TZ)


def utcnow() -> datetime:
    """当前 UTC 瞬时（写入 TIMESTAMPTZ 列）。"""
    return datetime.now(timezone.utc)


def fmt(dt: datetime | None = None) -> str:
    """格式化为控制面时间字符串。"""
    return (dt or now()).astimezone(TZ).strftime(TIME_FORMAT)


def parse(value: str | datetime) -> datetime:
    """解析控制面时间字符串，失败抛 `ValueError`。

    也接受 `datetime` 并原样归一成 Asia/Shanghai（naive 按本地时间补时区）：迁移 0037
    之后 `dfc_audit.ts` / `dfc_session.expires_at` / `dfc_user.created_at` 等列是
    TIMESTAMPTZ，驱动交回 `datetime`，而读方（如 `auth.service._session_invalid`）原本
    只处理字符串。让 `parse` 容错是**唯一**入口，避免每个调用点各写一份 `isinstance`。
    """
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=TZ)
        return value.astimezone(TZ)
    return datetime.strptime(value, TIME_FORMAT).replace(tzinfo=TZ)
