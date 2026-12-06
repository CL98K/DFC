"""鉴权服务门面：登录 / 登出 / 当前用户 / 修改口令（架构设计 §9.2–§9.5）。

handler 只允许调用本模块，不得直接访问 `dfc_user` / `dfc_session` 的 SQL。
"""

from __future__ import annotations

import logging
from typing import Any

from dfc.common import timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.services.auth import audit, password as passwords, session as sessions

log = logging.getLogger(__name__)


class _OldPasswordMismatch(Exception):
    """内部信号：锁内复核发现原口令不符（先在事务外写拒绝审计，再抛 400）。"""


def _credential(raw: Any, field: str) -> str:
    """口令/账号：只做类型检查，不 strip（口令内的空格是有效字符）。"""
    if not isinstance(raw, str) or raw == "":
        raise bad_param(field, "不能为空")
    return raw


async def _load_login_row(db, account: str) -> dict[str, Any] | None:
    return await db.fetch_one(
        "SELECT u.id, u.account, u.name, u.role, u.dept, u.status, u.password_hash,"
        " u.must_change_password, r.name AS role_title"
        " FROM dfc_user u LEFT JOIN dfc_role r ON r.key = u.role WHERE u.account = %s",
        (account,),
    )


async def _audit_login_failure(
    db, *, row: dict[str, Any] | None, account_text: str, ip: str | None
) -> None:
    """登录失败也要留痕（架构设计 §9.8：账号或口令错误、账号禁用分别记失败）。

    审计本身不可用时只记日志：本次判定已经成立，不能因为审计故障把 401 变成 500。
    """
    try:
        if row is None:
            await audit.record(
                db,
                account=account_text,
                name="",
                role="",
                action="登录",
                target=account_text,
                result=audit.RESULT_DENIED,
                ip=ip,
                user_id=None,
            )
            return
        await audit.record(
            db,
            user_id=row["id"],
            account=row["account"],
            name=row["name"],
            role=row["role"],
            action="登录",
            target=row["account"],
            result=audit.RESULT_DENIED,
            ip=ip,
        )
    except Exception:  # 审计故障不得改变鉴权结论
        log.exception("登录失败审计写入失败：account=%s", account_text)


async def login(db, *, account: Any, password: Any, ip: str | None, ua: str | None) -> dict[str, Any]:
    account_text = _credential(account, "account").strip()
    plain = _credential(password, "password")
    if not account_text:
        raise bad_param("account", "不能为空")

    # 先限速（避免对锁定账号继续消耗 scrypt 时间）
    await sessions.check_rate_limit(db, account_text, ip)

    row = await _load_login_row(db, account_text)
    if row is None:
        # 账号不存在也要跑一次哈希，抹平时间侧信道
        passwords.dummy_verify(plain)
        await sessions.record_attempt(db, account_text, ip, False, "bad_password")
        await _audit_login_failure(db, row=None, account_text=account_text, ip=ip)
        raise ApiError("auth.bad_credentials", "账号或口令错误")

    ok, needs_rehash = passwords.verify_password(plain, row["password_hash"])
    if not ok:
        await sessions.record_attempt(db, account_text, ip, False, "bad_password")
        await _audit_login_failure(db, row=row, account_text=account_text, ip=ip)
        raise ApiError("auth.bad_credentials", "账号或口令错误")

    # 必须先验口令再查状态，否则可枚举「账号存在但已禁用」
    if row["status"] != "active":
        await sessions.record_attempt(db, account_text, ip, False, "disabled")
        await _audit_login_failure(db, row=row, account_text=account_text, ip=ip)
        raise ApiError("auth.account_disabled", "账号已禁用，请联系管理员")

    if needs_rehash:
        await db.execute(
            "UPDATE dfc_user SET password_hash = %s WHERE id = %s",
            (passwords.hash_password(plain), row["id"]),
        )

    await db.execute(
        "UPDATE dfc_user SET last_login = %s, last_login_ip = %s WHERE id = %s",
        # D-116：last_login 是 TIMESTAMPTZ（0045），写瞬时而不是格式化串 —— 否则 PG 会把
        # 'YYYY-MM-DD HH:MM:SS' 按会话时区（UTC）再解释一次，凭空偏 8 小时。
        (timeutil.utcnow(), ip or None, row["id"]),
    )
    try:
        token, expires_at = await sessions.issue(db, account_text, ip, ua)
    except ApiError as err:
        # 签发侧会再次复核账号状态（审计 S01）：禁用事务若落在上面那次 status 读
        # 之后，这里就签不出会话。登录入口照旧留痕，再把同一条错误抛给调用方。
        if err.err == "auth.account_disabled":
            await sessions.record_attempt(db, account_text, ip, False, "disabled")
            await _audit_login_failure(db, row=row, account_text=account_text, ip=ip)
        raise
    await sessions.record_attempt(db, account_text, ip, True)
    await audit.record(
        db,
        user_id=row["id"],
        account=row["account"],
        name=row["name"],
        role=row["role"],
        action="登录",
        target=row["account"],
        result=audit.RESULT_OK,
        ip=ip,
    )
    return {
        "token": token,
        "expires_at": expires_at,
        "user": {
            "id": row["id"],
            "account": row["account"],
            "name": row["name"],
            "role": row["role"],
            "role_title": row.get("role_title") or row["role"],
            "dept": row.get("dept") or "",
            "must_change_password": bool(row["must_change_password"]),
        },
    }


async def logout(db, *, user: dict[str, Any] | None, ip: str | None) -> dict[str, Any]:
    """登出：无 token 也返回成功（幂等）。"""
    if user:
        await sessions.revoke(db, user["token_hash"])
        await audit.record(
            db,
            user_id=user.get("id"),
            account=user.get("account", ""),
            name=user.get("name", ""),
            role=user.get("role", ""),
            action="退出",
            target=user.get("account"),
            result=audit.RESULT_OK,
            ip=ip,
        )
    return {"ok": True}


def me(user: dict[str, Any]) -> dict[str, Any]:
    """`GET /auth/me`：基础 7 字段 + 本人只读资料与系统维护字段（契约 §9.7）。

    资料为空一律返回 null（不推测历史）；绝不返回口令哈希、口令、会话 token 或
    他人资料。登录响应仍保持 7 字段不变（契约 login 示例）。
    """
    data = {
        "id": user["id"],
        "account": user["account"],
        "name": user["name"],
        "role": user["role"],
        "role_title": user.get("role_title") or user["role"],
        "dept": user.get("dept") or "",
        "must_change_password": bool(user["must_change_password"]),
    }
    data.update(user.get("profile") or {})
    return data


async def _db_clock(conn) -> str:
    """同一事务内的库时钟（控制面时间格式），用于判定会话有效期。"""
    cursor = await conn.execute(
        "SELECT to_char(now() AT TIME ZONE 'Asia/Shanghai', 'YYYY-MM-DD HH24:MI:SS') AS ts"
    )
    row = await cursor.fetchone()
    return row["ts"]


async def _lock_user_row(conn, user_id: str) -> dict[str, Any] | None:
    cursor = await conn.execute(
        "SELECT id, account, name, role, status, password_hash"
        " FROM dfc_user WHERE id = %s FOR UPDATE",
        (user_id,),
    )
    return await cursor.fetchone()


async def _lock_session_row(conn, token_hash: str) -> dict[str, Any] | None:
    cursor = await conn.execute(
        "SELECT token_hash, last_seen_at, expires_at, revoked_at"
        " FROM dfc_session WHERE token_hash = %s FOR UPDATE",
        (token_hash,),
    )
    return await cursor.fetchone()


def _session_invalid(session_row: dict[str, Any], db_now: str) -> bool:
    """会话无效 = 已被撤销、过绝对有效期，或超过空闲阈值（与 `session.resolve` 同语义）。"""
    # A10：撤销只写 revoked_at、保留会话行供审计；锁内只看 expires_at/last_seen_at
    # 会把已撤销但时间戳仍有效的会话当成有效，从而在改密事务里复活它。
    if session_row.get("revoked_at") is not None:
        return True
    now = timeutil.parse(db_now)
    if timeutil.parse(session_row["expires_at"]) <= now:
        return True
    return timeutil.parse(session_row["last_seen_at"]) + timeutil.SESSION_IDLE_TTL <= now


async def change_password(
    db,
    *,
    user: dict[str, Any],
    old_password: Any,
    new_password: Any,
    ip: str | None,
) -> dict[str, Any]:
    old_plain = _credential(old_password, "old_password")
    new_plain = _credential(new_password, "new_password")
    token_hash = user["token_hash"]

    locked: dict[str, Any] | None = None
    try:
        # 契约 §9.4：同事务锁用户行与当前会话行，在锁内重新核对「现在的」口令哈希
        # 与会话有效性。若在事务外先读 password_hash 再校验，并发的「重置口令 / 禁用」
        # 可能在本请求校验之后落地，又被本请求按旧口令覆盖写成新哈希。
        async with db.transaction() as conn:
            locked = await _lock_user_row(conn, user["id"])
            if locked is None or locked["status"] != "active":
                raise ApiError("auth.required", "登录状态已失效，请重新登录")

            session_row = await _lock_session_row(conn, token_hash)
            if session_row is None or _session_invalid(session_row, await _db_clock(conn)):
                # 并发的重置/禁用已撤销当前会话：按契约 401，不再改口令
                raise ApiError("auth.required", "登录状态已失效，请重新登录")

            ok, _needs = passwords.verify_password(old_plain, locked["password_hash"])
            if not ok:
                raise _OldPasswordMismatch
            if new_plain == old_plain:
                raise ApiError("auth.password_policy", "新口令不能与当前口令相同")
            passwords.assert_policy(locked["account"], new_plain)

            # 迁移 0037（D-112）后 password_changed_at / updated_at 是 TIMESTAMPTZ，
            # 库内写 datetime；对外仍由读侧 `timeutil.fmt` 还原成契约时间串。
            stamped = timeutil.now()
            await conn.execute(
                "UPDATE dfc_user SET password_hash = %s, must_change_password = 0,"
                " password_changed_at = %s, updated_at = %s, updated_by = %s WHERE id = %s",
                (
                    passwords.hash_password(new_plain),
                    stamped,
                    stamped,
                    locked["account"],
                    locked["id"],
                ),
            )
            # 契约 §9.4：撤销其他全部会话，而不是删行；保留 revoked_at 供审计，
            # 且与 session.revoke_others 的 WHERE revoked_at IS NULL 口径一致。
            revoked = (
                await conn.execute(
                    "UPDATE dfc_session SET revoked_at = %s, revoke_reason = %s"
                    " WHERE account = %s AND token_hash <> %s AND revoked_at IS NULL",
                    (
                        stamped,
                        sessions.REVOKE_PASSWORD_CHANGED,
                        locked["account"],
                        token_hash,
                    ),
                )
            ).rowcount
            await audit.record(
                db,
                user_id=locked["id"],
                account=locked["account"],
                name=locked["name"],
                role=locked["role"],
                action="修改口令",
                target=locked["account"],
                result=audit.RESULT_OK,
                ip=ip,
                conn=conn,
            )
    except _OldPasswordMismatch:
        # 原口令错是「参数不对」而非「未认证」：仍返回 400，避免客户端清 token。
        # 拒绝审计必须写在事务外——锁内那一笔会随回滚一起消失，而契约仍要求留痕。
        if locked is not None:
            await audit.record(
                db,
                user_id=locked["id"],
                account=locked["account"],
                name=locked["name"],
                role=locked["role"],
                action="修改口令",
                target=locked["account"],
                result=audit.RESULT_DENIED,
                ip=ip,
            )
        raise ApiError("auth.old_password_mismatch", "原口令不正确") from None
    return {"must_change_password": False, "other_sessions_revoked": bool(revoked)}
