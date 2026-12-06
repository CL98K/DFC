"""会话生命周期与登录限速（架构设计 §9.4）。

会话是服务端状态：库内存 `sha256(token)`，token 本身只在客户端
（`localStorage.dfc_token`）与响应里出现，服务端从不落明文。

时限规则：绝对有效期 12 小时（不可延长）× 空闲 30 分钟，两者取先到者；
`last_seen_at` 写库节流 60 秒（ping 不续期）；同账号最多 5 个有效会话，超出静默
把最旧的标记为被顶掉（`revoke_reason=superseded`）。

两期时间分列存放（迁移 0035）：`absolute_expires_at` 只在签发时写一次，`idle_expires_at`
随 touch 推进，判定各用各的列——同一个 `expires_at` 塞两种语义会让「touch 续的是谁」
说不清（差异文档 D-093）。`created_at` / `expires_at` / `last_seen_at` 在迁移 0037
（差异文档 D-112）里也已从 TEXT 改成 TIMESTAMPTZ：库内一律写 `datetime`、按列直接比较，
只有出参（登录响应的 `expires_at`、`GET /auth/me` 的维护列）经 `timeutil.fmt` 还原成
契约要求的 `YYYY-MM-DD HH:MM:SS`。

撤销不再删行：写 `revoked_at` + `revoke_reason`（原因码见 `REVOKE_*`），
`revoke_reason_label()` 给出可读文案，撤销原因因此可查、可审计。
"""

from __future__ import annotations

import hashlib
import secrets
from datetime import datetime, timedelta
from typing import Any

from dfc.common import timeutil
from dfc.common.errors import ApiError

TOKEN_PREFIX = "tk_"

#: 撤销原因码（写进 `dfc_session.revoke_reason`，出口用 `revoke_reason_label()` 翻译）
REVOKE_LOGOUT = "logout"
REVOKE_IDLE_TIMEOUT = "idle_timeout"
REVOKE_ABSOLUTE_TIMEOUT = "absolute_timeout"
REVOKE_PASSWORD_CHANGED = "password_changed"
REVOKE_ADMIN = "admin_revoke"
REVOKE_ACCOUNT_DISABLED = "account_disabled"
REVOKE_SUPERSEDED = "superseded"

#: 撤销原因码 → 可读文案（未知码原样返回，宁可露出机器值也不编故事）
REVOKE_REASON_LABELS = {
    REVOKE_LOGOUT: "主动退出登录",
    REVOKE_IDLE_TIMEOUT: "空闲超时",
    REVOKE_ABSOLUTE_TIMEOUT: "绝对有效期到期",
    REVOKE_PASSWORD_CHANGED: "口令变更",
    REVOKE_ADMIN: "管理员撤销",
    REVOKE_ACCOUNT_DISABLED: "账号禁用或删除",
    REVOKE_SUPERSEDED: "超出同账号会话上限",
}

#: 撤销行保留期：过期后由 `cleanup_expired` 物理删除（审计窗口，不是会话有效期）
SESSION_REVOKED_RETENTION = timedelta(days=7)

#: 允许持有会话的账号状态（与 `dfc_user.status` 取值一致）
USER_STATUS_ACTIVE = "active"


def _rowcount(result: Any) -> int:
    """受影响行数：`Database.execute` 返回 int，事务内 `conn.execute` 返回游标。"""
    if isinstance(result, int):
        return result
    return int(getattr(result, "rowcount", 0) or 0)


def revoke_reason_label(reason: str | None) -> str | None:
    """撤销原因码的可读文案；空值返回 ``None``（= 从未撤销）。"""
    if not reason:
        return None
    return REVOKE_REASON_LABELS.get(reason, reason)


def _assert_reason(reason: str) -> None:
    """只允许既定原因码，防止拼写漂移让统计口径失效。"""
    if reason not in REVOKE_REASON_LABELS:
        raise ValueError(f"未知的会话撤销原因码：{reason}")


def _ts_text(value: Any) -> str:
    """把时间列的值转成契约要求的时间串（`YYYY-MM-DD HH:MM:SS`）。

    迁移 0037（差异文档 D-112）把 `created_at` / `expires_at` / `last_seen_at` 从 TEXT
    改成了 TIMESTAMPTZ，驱动交回 `datetime`；直接塞进响应会让 `json.dumps` 抛
    `TypeError: Object of type datetime is not JSON serializable`，调用方还会看到
    `2026-11-26T10:00:00+08:00` 这种带 `T` 的形状。口径与 `dfc/services/system/alerts.py`
    的 `_ts_text` 一致：`datetime` 走 `timeutil.fmt`，其余（存量字符串 / None）原样转串。
    """
    if isinstance(value, datetime):
        return timeutil.fmt(value)
    return str(value or "")


def _ts_nullable(value: Any) -> str | None:
    """可空时间列：空值保持 ``None``（契约 §9.7「资料为空按规范返回 null」）。"""
    return None if value is None else _ts_text(value)

#: 会话 JOIN 用户后返回的列（角色中文名来自 `dfc_role.name`）
USER_SELECT = (
    "u.id, u.account, u.name, u.role, u.dept, u.status, u.password_hash,"
    " u.must_change_password, u.employee_no, u.email, u.phone, u.title, u.remark,"
    " u.created_at, u.password_changed_at, u.last_login, u.last_login_ip,"
    " u.disabled_at, u.disabled_by, u.updated_at, u.updated_by, r.name AS role_title"
)


def digest_token(token: str) -> str:
    """库存里的会话主键。"""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _user_public(row: dict[str, Any]) -> dict[str, Any]:
    """`/auth/me` 与登录响应共用的 7 字段视图。"""
    return {
        "id": row["id"],
        "account": row["account"],
        "name": row["name"],
        "role": row["role"],
        "role_title": row.get("role_title") or row["role"],
        "dept": row.get("dept") or "",
        "must_change_password": bool(row["must_change_password"]),
    }


def _user_profile(row: dict[str, Any]) -> dict[str, Any]:
    """`GET /auth/me` 追加的本人只读资料与系统维护字段（契约 §9.7）。

    资料为空返回 ``None``（不推测历史）；不含口令哈希、状态判定列与会话 token。
    系统维护列（password_changed_at / last_login_ip / disabled_* / updated_*）只读，
    不接受客户端写入。
    """
    return {
        "employee_no": row.get("employee_no"),
        "email": row.get("email"),
        "phone": row.get("phone"),
        "title": row.get("title"),
        "remark": row.get("remark"),
        "created_at": _ts_text(row.get("created_at")),
        "password_changed_at": _ts_nullable(row.get("password_changed_at")),
        # D-116：last_login 自 0045 起是 TIMESTAMPTZ，驱动交回 datetime，必须经 _ts_text
        # 还原成契约时间串；从未登录仍是空串（前端按「—」显示），不要改成 null。
        "last_login": _ts_text(row.get("last_login")),
        "last_login_ip": row.get("last_login_ip"),
        "disabled_at": _ts_nullable(row.get("disabled_at")),
        "disabled_by": row.get("disabled_by"),
        "updated_at": _ts_nullable(row.get("updated_at")),
        "updated_by": row.get("updated_by"),
    }


def user_context(row: dict[str, Any]) -> dict[str, Any]:
    """鉴权上下文：公开字段 + 内部判定需要的 `status` / `password_hash`。

    另带 ``profile``：本人资料与系统维护字段，仅供 `GET /auth/me` 取用，
    登录响应与其它端点不消费它。
    """
    context = _user_public(row)
    context["status"] = row["status"]
    context["password_hash"] = row["password_hash"]
    context["profile"] = _user_profile(row)
    return context


async def issue(db, account: str, ip: str | None, ua: str | None) -> tuple[str, str]:
    """签发全新会话，返回 `(token, expires_at)`。

    `expires_at` 仍是控制面格式的绝对期限串（登录响应与旧读方用）；库内同时写
    `absolute_expires_at` / `idle_expires_at` 两列 TIMESTAMPTZ，签发时两期相同起点。

    账号状态在**同一条语句**里复核（审计 S01）：`status` 取自插入时的
    `dfc_user` 行，禁用事务若先提交，这里就插不进任何行；不再依赖调用方
    早先读到的那份状态，避免「已禁用账号在途登录仍签出会话」。
    """
    token = TOKEN_PREFIX + secrets.token_urlsafe(32)
    token_hash = digest_token(token)
    now = timeutil.now()
    created_at = now
    absolute_expires_at = now + timeutil.SESSION_ABSOLUTE_TTL
    idle_expires_at = now + timeutil.SESSION_IDLE_TTL
    idle_cutoff = now - timeutil.SESSION_IDLE_TTL
    async with db.transaction() as conn:
        # 顺手清掉本账号确实失效的行（绝对/空闲到期，或撤销已久），避免占满 5 个名额
        await conn.execute(
            "DELETE FROM dfc_session WHERE account = %s"
            " AND (expires_at <= %s OR last_seen_at <= %s"
            "      OR (revoked_at IS NOT NULL AND revoked_at <= %s))",
            (account, now, idle_cutoff, now - SESSION_REVOKED_RETENTION),
        )
        inserted = await conn.execute(
            "INSERT INTO dfc_session(token_hash, account, user_id, created_at, last_seen_at,"
            " expires_at, ip, ua, absolute_expires_at, idle_expires_at)"
            " SELECT %s, u.account, u.id, %s, %s, %s, %s, %s, %s, %s"
            "   FROM dfc_user u WHERE u.account = %s AND u.status = %s",
            (
                token_hash,
                created_at,
                created_at,
                absolute_expires_at,
                ip,
                (ua or "")[:400],
                absolute_expires_at,
                idle_expires_at,
                account,
                USER_STATUS_ACTIVE,
            ),
        )
        if _rowcount(inserted) != 1:
            # 没有可用的启用账号：禁用/删除已经提交，或账号根本不存在。
            raise ApiError("auth.account_disabled", "账号已禁用，请联系管理员")
        # 只保留最近 5 个有效会话；被挤掉的标记为 superseded 而不是删行（撤销原因可读）
        await conn.execute(
            "UPDATE dfc_session SET revoked_at = %s, revoke_reason = %s"
            " WHERE revoked_at IS NULL AND token_hash IN ("
            "  SELECT token_hash FROM dfc_session"
            "   WHERE account = %s AND revoked_at IS NULL"
            "   ORDER BY created_at DESC, token_hash DESC OFFSET %s)",
            (now, REVOKE_SUPERSEDED, account, timeutil.SESSION_MAX_PER_ACCOUNT),
        )
    return token, timeutil.fmt(absolute_expires_at)


async def resolve(db, token: str) -> dict[str, Any] | None:
    """校验 token 并返回鉴权上下文；失效即返回 None（顺手记下撤销原因）。"""
    if not token:
        return None
    token_hash = digest_token(token)
    row = await db.fetch_one(
        f"SELECT s.token_hash, s.last_seen_at, s.expires_at, s.absolute_expires_at,"
        f" s.idle_expires_at, s.revoked_at, {USER_SELECT}"
        " FROM dfc_session s JOIN dfc_user u ON u.account = s.account"
        " LEFT JOIN dfc_role r ON r.key = u.role WHERE s.token_hash = %s",
        (token_hash,),
    )
    if row is None:
        return None
    if row["revoked_at"] is not None:
        # 已撤销（退出、被顶掉、管理员撤销、口令变更）——不重复改写撤销瞬时
        return None
    if str(row["status"] or "") != USER_STATUS_ACTIVE:
        # 账号已禁用/删除，但撤销会话与在途请求竞争（审计 S01）：读到即失效，
        # 顺手按 `account_disabled` 留痕，供运维排查「禁用后仍有流量」。
        await revoke(db, token_hash, REVOKE_ACCOUNT_DISABLED)
        return None
    now = timeutil.now()
    # 新列为权威；旧行（0035 之前签发、未回填）回落到 TEXT 列的语义
    absolute = row["absolute_expires_at"] or timeutil.parse(row["expires_at"])
    if absolute <= now:
        await revoke(db, token_hash, REVOKE_ABSOLUTE_TIMEOUT)
        return None
    idle = row["idle_expires_at"] or (
        timeutil.parse(row["last_seen_at"]) + timeutil.SESSION_IDLE_TTL
    )
    if idle <= now:
        await revoke(db, token_hash, REVOKE_IDLE_TIMEOUT)
        return None
    if now - timeutil.parse(row["last_seen_at"]) >= timeutil.SESSION_TOUCH_INTERVAL:
        # 以库内已提交值为权威：只有确实更旧时才推进，避免并发回退。
        # 只推 idle_expires_at，绝对期限在签发时固定、任何请求都不得改写。
        stamp = now
        await db.execute(
            "UPDATE dfc_session SET last_seen_at = %s, idle_expires_at = %s"
            " WHERE token_hash = %s AND last_seen_at < %s",
            (stamp, now + timeutil.SESSION_IDLE_TTL, token_hash, stamp),
        )
    context = user_context(row)
    context["token_hash"] = token_hash
    context["expires_at"] = _ts_text(row["expires_at"])
    return context


async def session_state(db, token_hash: str) -> dict[str, Any] | None:
    """单个会话的两期时间与撤销留痕（运维排查与集成测试读用，不暴露 token）。"""
    row = await db.fetch_one(
        "SELECT token_hash, account, user_id, created_at, last_seen_at, expires_at,"
        " absolute_expires_at, idle_expires_at, revoked_at, revoke_reason, ip, ua"
        " FROM dfc_session WHERE token_hash = %s",
        (token_hash,),
    )
    if row is None:
        return None
    state = dict(row)
    # 契约面（`GET /auth/debug/session` 等）仍按时间串输出；两期新列保持 datetime，
    # 调用方要用它做「剩余多久」的算术。
    for key in ("created_at", "last_seen_at", "expires_at"):
        state[key] = _ts_text(state.get(key))
    state["revoke_reason_label"] = revoke_reason_label(row.get("revoke_reason"))
    return state


async def revoke(db, token_hash: str, reason: str = REVOKE_LOGOUT) -> None:
    """作废单个会话：写 `revoked_at` / `revoke_reason`，保留行供审计。"""
    _assert_reason(reason)
    await db.execute(
        "UPDATE dfc_session SET revoked_at = %s, revoke_reason = %s"
        " WHERE token_hash = %s AND revoked_at IS NULL",
        (timeutil.now(), reason, token_hash),
    )


async def revoke_others(
    db, account: str, keep_token_hash: str, reason: str = REVOKE_PASSWORD_CHANGED
) -> int:
    """撤销该账号除当前会话外的全部会话，返回撤销数量。"""
    if not account:
        return 0
    _assert_reason(reason)
    return await db.execute(
        "UPDATE dfc_session SET revoked_at = %s, revoke_reason = %s"
        " WHERE account = %s AND token_hash <> %s AND revoked_at IS NULL",
        (timeutil.now(), reason, account, keep_token_hash or ""),
    )


async def revoke_account(db, account: str, reason: str = REVOKE_ACCOUNT_DISABLED) -> int:
    """撤销该账号的全部会话（禁用/删除账号、口令重置）。"""
    _assert_reason(reason)
    return await db.execute(
        "UPDATE dfc_session SET revoked_at = %s, revoke_reason = %s"
        " WHERE account = %s AND revoked_at IS NULL",
        (timeutil.now(), reason, account),
    )


async def cleanup_expired(db) -> int:
    """清理已失效的会话行：绝对/空闲到期，或撤销超过保留期（每小时一次）。"""
    now = timeutil.now()
    return await db.execute(
        "DELETE FROM dfc_session WHERE expires_at <= %s OR last_seen_at <= %s"
        " OR (absolute_expires_at IS NOT NULL AND absolute_expires_at <= %s)"
        " OR (idle_expires_at IS NOT NULL AND idle_expires_at <= %s)"
        " OR (revoked_at IS NOT NULL AND revoked_at <= %s)",
        (
            now,
            now - timeutil.SESSION_IDLE_TTL,
            now,
            now,
            now - SESSION_REVOKED_RETENTION,
        ),
    )


# --------------------------------------------------------------------------
# 登录失败限速（库表 dfc_login_attempt，不存内存）
# --------------------------------------------------------------------------


async def _recent_failures(
    conn, column: str, value: str, limit: int, *, since: datetime
) -> list[dict[str, Any]]:
    """窗口内、且在该维度最近一次成功登录之后的失败记录（新的在前）。"""
    if column not in ("account", "ip"):  # 只允许内部常量，杜绝拼接注入
        raise RuntimeError(f"非法的限速列：{column}")
    # `dfc_login_attempt.ts` 自迁移 0081 起是 TIMESTAMPTZ：窗口下界必须传 aware
    # 瞬时（会话时区 UTC），不能再传 `timeutil.fmt` 的 +08 墙钟串。
    sql = (
        "SELECT ts FROM dfc_login_attempt WHERE ok = 0 AND " + column + " = %s"
        " AND ts >= %s"
        " AND id > COALESCE((SELECT max(id) FROM dfc_login_attempt WHERE ok = 1 AND " + column + " = %s), 0)"
        " ORDER BY id DESC LIMIT %s"
    )
    cursor = await conn.execute(sql, (value, since, value, limit))
    return list(await cursor.fetchall())


async def check_rate_limit(db, account: str, ip: str | None) -> None:
    """超过阈值抛 401 `auth.rate_limited`。

    契约 §9.9.2:1271 是**双维度滑窗**：同一账号 5 分钟内失败 5 次、同一 IP 5 分钟内
    失败 20 次，即锁定 15 分钟。计数口径 =「`LOGIN_LOCK`（15 分钟）内、且在该维度
    最近一次成功登录之后」的失败条数，再按「这批失败是否落在 `LOGIN_WINDOW`（5 分钟）
    之内」判定是否构成连击：

    * 取 15 分钟而不是 5 分钟，是为了让锁定期真的能持续 15 分钟（审计 S02：
      旧实现只取 5 分钟，那批失败滑出窗口后立刻再数不满阈值，锁定被提前解除）；
    * 触发阈值要求这 `limit` 条失败横跨的时间不超过 5 分钟 —— 契约说的是「5 分钟内
      连续 N 次失败」，分散在 15 分钟里的 N 次失败不构成连击；
    * `id > 最近一次成功` 让成功登录后重新起算（旧口径，保留以免刚登录成功的账号
      被历史失败连坐）。

    锁定期从「窗口内最近一次失败」起算 15 分钟：比按触发那条起算更严（不会因为
    继续失败把锁无限后推，因为每次只取 15 分钟内的失败），也保证锁定至少持续到
    「最后一次失败 + 15 分钟」。
    """
    now = timeutil.now()
    since = now - timeutil.LOGIN_LOCK
    checks = [("account", account, timeutil.LOGIN_MAX_PER_ACCOUNT)]
    if ip:
        checks.append(("ip", ip, timeutil.LOGIN_MAX_PER_IP))
    async with db.connection() as conn:
        for column, value, limit in checks:
            rows = await _recent_failures(conn, column, value, limit, since=since)
            if len(rows) < limit:
                continue
            stamps = [timeutil.parse(row["ts"]) for row in rows[:limit]]
            newest = max(stamps)
            if newest - min(stamps) > timeutil.LOGIN_WINDOW:
                continue  # 失败分散在 15 分钟里，没有形成 5 分钟内的连击
            if now < newest + timeutil.LOGIN_LOCK:
                raise ApiError("auth.rate_limited", "登录失败次数过多，请 15 分钟后再试")


async def record_attempt(db, account: str, ip: str | None, ok: bool, reason: str | None = None) -> None:
    await db.execute(
        "INSERT INTO dfc_login_attempt(account, ip, ts, ok, reason) VALUES (%s, %s, %s, %s, %s)",
        (account, ip or "", timeutil.now(), 1 if ok else 0, reason),
    )


async def cleanup_attempts(db) -> int:
    """按保留期（30 天，下限 1 天）清理登录尝试记录。"""
    cutoff = timeutil.now() - timeutil.timedelta(days=30)
    return await db.execute("DELETE FROM dfc_login_attempt WHERE ts < %s", (cutoff,))
