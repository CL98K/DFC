"""用户、角色、权限矩阵的业务规则与持久化（架构设计 §9.6 / §9.9）。

本模块是 `dfc_user` / `dfc_role` / `dfc_role_module` / `dfc_setting.permission_revision`
的唯一写入点；handler 只允许调用这里，不允许自己拼 SQL。
所有错误都抛 `ApiError`（对外错误码集合见 `dfc.common.errors`）。
"""

from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Sequence

import psycopg

from dfc.common import ids, timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.services.auth import audit as audit_service
from dfc.services.auth import password as passwords
from dfc.services.auth import perm, session as sessions

ROLE_KEY_RE = re.compile(r"^[a-z][a-z0-9_]{1,31}$")
ACCOUNT_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_.\-]{1,31}$")
#: 角色标识色的受控集合（契约 §9.7:1287「沿用既有安全色值……不另造不兼容枚举」）。
#: 与内置角色 `perm.BUILTIN_ROLES` 及前端 `Permissions.vue` 的下拉选项一致；
#: 另容忍历史数据里写入的十六进制色值（前端 `roleColor()` 同样兼容它们）。
#: 其余任意字符串——包括 CSS 片段、HTML、样式表达式——一律 400，不接受自由样式。
ROLE_COLOR_VALUES = ("primary", "info", "success", "warning", "danger")
_HEX_COLOR_RE = re.compile(r"^#(?:[0-9a-fA-F]{3}|[0-9a-fA-F]{6})$")

#: 「字段省略」与「显式 null」必须能区分（接口契约 §9.7 / §9.9.1）：
#: 省略 = 保持不变，null = 清除。调用方用这个哨兵表达「没传这个字段」。
OMIT: Any = object()

#: 账号可编辑资料字段 -> 最大字符数（接口契约 §9.7）。
PROFILE_LIMITS: dict[str, int] = {
    "employee_no": 64,
    "email": 254,
    "phone": 32,
    "title": 128,
    "remark": 1000,
}
PROFILE_FIELDS: tuple[str, ...] = tuple(PROFILE_LIMITS)

#: 既有 TEXT 列的写入长度上限：不改列类型（存量数据与其他模块依赖），改在写入处校验。
NAME_LIMIT = 128
DEPT_LIMIT = 128
ROLE_NAME_LIMIT = 128
ROLE_DESC_LIMIT = 1000
ROLE_REMARK_LIMIT = 1000

STATUS_ACTIVE = "active"
STATUS_DISABLED = "disabled"
STATUS_LABELS = {STATUS_ACTIVE: "启用", STATUS_DISABLED: "禁用"}
STATUS_VALUES = {
    "启用": STATUS_ACTIVE,
    "禁用": STATUS_DISABLED,
    STATUS_ACTIVE: STATUS_ACTIVE,
    STATUS_DISABLED: STATUS_DISABLED,
}


# 客户可见文案里的字段名：`bad_param(name, detail)` 会把第一个参数原样拼进
# 「参数 X 不合法：…」，所以传内部字段名等于把接口细节暴露给使用者
# （`docs/impl/handler-conventions.md` §5：不得出现字段名）。这里只做**文案映射**，
# 校验逻辑、字段名、请求参数一律不变。
FIELD_LABELS: dict[str, str] = {
    "account": "登录账号",
    "name": "真实姓名",
    "role": "角色",
    "dept": "部门",
    "employee_no": "工号",
    "email": "邮箱",
    "phone": "电话",
    "title": "职务",
    "remark": "备注",
    "password": "登录口令",
    "status": "状态",
    "key": "角色标识",
    "desc": "描述",
    "color": "颜色",
    "copy_from": "复制来源角色",
    "entries": "权限项",
    "group": "权限分组",
    "expected_permission_revision": "版本号",
}


def _label(field: str) -> str:
    """内部字段名 → 客户可见词；未登记的字段原样返回（只改文案，不影响校验）。"""
    return FIELD_LABELS.get(field, field)


def _status_value(raw: Any) -> str:
    """接受「启用 / 禁用」或库内机器值。"""
    if isinstance(raw, str):
        value = STATUS_VALUES.get(raw.strip())
        if value:
            return value
    raise bad_param(_label("status"), "只能是 启用 或 禁用")


def _require_text(raw: Any, field: str) -> str:
    if not isinstance(raw, str) or not raw.strip():
        raise bad_param(_label(field), "不能为空")
    return raw.strip()


def _bounded_text(raw: Any, field: str, limit: int) -> str:
    """必填文本 + 长度上限（超长返回 400，不落库等数据库报错）。"""
    text = _require_text(raw, field)
    if len(text) > limit:
        raise bad_param(_label(field), f"最多 {limit} 个字符（当前 {len(text)} 个字符）")
    return text


def _optional_text(raw: Any, field: str, limit: int) -> str | None:
    """可选文本：None / 空串 → None（显式清除）；超长 → 400 `common.bad_param`。"""
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise bad_param(_label(field), "必须是字符串或 null")
    text = raw.strip()
    if not text:
        return None
    if len(text) > limit:
        raise bad_param(_label(field), f"最多 {limit} 个字符（当前 {len(text)} 个字符）")
    return text


def _role_color(raw: Any) -> str:
    """角色标识色：None / 空串 = 不设色，其余必须是受控集合里的值或历史十六进制值。

    校验点从「只判类型」收紧到「只接受受控集合」（契约 §9.7:1287）：这个值会直接
    落到用户列表里角色标签的小圆点上，收任意字符串等于让调用方决定样式。
    """
    if raw is None:
        return ""
    if not isinstance(raw, str):
        raise bad_param(_label("color"), "必须是字符串，或从颜色列表里选一个")
    text = raw.strip()
    if not text:
        return ""
    if text in ROLE_COLOR_VALUES or _HEX_COLOR_RE.match(text):
        return text
    raise bad_param(
        _label("color"),
        "只能用预设的几种（蓝、灰、绿、橙、红），请从列表里选一个",
    )


def _ts_text(value: Any) -> str:
    """时间列统一转成契约串 ``YYYY-MM-DD HH:MM:SS``（Asia/Shanghai）。

    迁移 0037（D-112）把这几个列从 TEXT 改成 TIMESTAMPTZ，psycopg 交回的是
    ``datetime``；直接塞进出参会在 JSON 序列化时报
    ``TypeError: Object of type datetime is not JSON serializable``（幂等回执栏也一样），
    所以对外一律经 ``timeutil.fmt`` 还原成契约时间串，不进任何日期解析。
    与 ``dfc/services/system/alerts.py`` 的同名私有函数口径一致。
    """
    if isinstance(value, datetime):
        return timeutil.fmt(value)
    text = str(value or "")
    # 0049 之前 `dfc_role.updated_at` 仍是 TEXT，而写入端给的是带时区的瞬时
    # （`timeutil.now()`），驱动落库形如 `2026-11-27 10:31:04.123456+08:00`。
    # 读回后在这里统一还原成契约串，不让「库内列类型」泄漏到出参形状：
    # 带偏移/微秒的残值按它自己的偏移解析，干净串原样返回。
    if text and (text.endswith("Z") or "." in text or "+" in text[10:]):
        try:
            return timeutil.fmt(datetime.fromisoformat(text))
        except ValueError:
            return text
    return text


def _ts_nullable(value: Any) -> str | None:
    """可空时间列：空值保持 null（契约 §9.7：资料为空按规范返回 null），其余转契约串。"""
    return None if value is None else _ts_text(value)


def modules_of_role(role_key: str) -> dict[str, bool]:
    """某个角色的 17 个模块布尔（契约 §9.9.1 / §9.17.1）。

    SUPER 的放行先于矩阵判定（§9.6 判定顺序），因此展示层恒真，避免矩阵行被误删后
    界面显示成无权；其余角色取进程内快照里的 allowed 位。
    """
    if role_key == "super":
        return dict.fromkeys(perm.MODULE_IDS, True)
    allowed = perm.gate().modules_of(role_key)
    return {module_id: module_id in allowed for module_id in perm.MODULE_IDS}


def _role_row(row: dict[str, Any]) -> dict[str, Any]:
    item = {
        "key": row["key"],
        "name": row["name"],
        "desc": row.get("descr") or "",
        "remark": row.get("remark") or "",
        "color": row.get("color") or "",
        "builtin": bool(row["builtin"]),
        "user_count": int(row.get("user_count") or 0),
        "modules": modules_of_role(row["key"]),
        # 契约 §9.7 / D-109：创建、最近修改与复制来源都是服务端维护的只读溯源字段。
        # 历史数据没有这些值，按账号视图的既有口径留空（created_at 用 ""，其余 null）；
        # 内置角色由 bootstrap 直接落库，created_by 恒为 null，界面显示「内置」。
        "created_at": _ts_text(row.get("created_at")),
        "created_by": row.get("created_by"),
        "updated_at": _ts_nullable(row.get("updated_at")),
        "updated_by": row.get("updated_by"),
        "copy_from": row.get("copy_from"),
    }
    return item


def _user_row(row: dict[str, Any]) -> dict[str, Any]:
    """账号对外视图：基础字段 + 只读资料 / 系统维护字段（不含口令字段）。

    资料列为空时返回 null（契约 §9.7：不推测历史）；`status` 仍按界面中文标签。
    """
    item = {
        "id": row["id"],
        "account": row["account"],
        "name": row["name"],
        "role": row["role"],
        "role_title": row.get("role_title") or row["role"],
        "dept": row.get("dept") or "",
        "status": STATUS_LABELS.get(row["status"], row["status"]),
        # D-116：last_login 自 0045 起是 TIMESTAMPTZ，驱动交回 datetime，必须经 _ts_text
        # 还原成契约时间串；从未登录仍是空串（前端按「—」显示），不要改成 null。
        "last_login": _ts_text(row.get("last_login")),
    }
    for field in PROFILE_FIELDS:
        item[field] = row.get(field)
    item["created_at"] = _ts_text(row.get("created_at"))
    item["password_changed_at"] = _ts_nullable(row.get("password_changed_at"))
    item["last_login_ip"] = row.get("last_login_ip")
    item["disabled_at"] = _ts_nullable(row.get("disabled_at"))
    item["disabled_by"] = row.get("disabled_by")
    item["updated_by"] = row.get("updated_by")
    item["updated_at"] = _ts_nullable(row.get("updated_at"))
    # 契约 §9.9.1：账号视图带上所属角色的 17 个模块布尔（矩阵按角色求值）。
    item["modules"] = modules_of_role(row["role"])
    return item


# --------------------------------------------------------------------------
# 角色
# --------------------------------------------------------------------------


async def list_roles(db) -> list[dict[str, Any]]:
    rows = await db.fetch_all(
        "SELECT r.key, r.name, r.descr, r.remark, r.color, r.builtin,"
        " r.created_at, r.created_by, r.updated_at, r.updated_by, r.copy_from,"
        " (SELECT count(*) FROM dfc_user u WHERE u.role = r.key) AS user_count"
        # 契约 :1335：`GET /permissions` 的列序就取自这里的数组顺序，必须是 key 字典升序
        # （内置角色即 auditor → normal → super）。旧口径 `builtin DESC, created_at, key`
        # 会排成 super/auditor/normal，与契约的「key 字典升序」不符。
        " FROM dfc_role r ORDER BY r.key"
    )
    return [_role_row(row) for row in rows]


async def _count_custom_roles(conn) -> int:
    cursor = await conn.execute("SELECT count(*) AS c FROM dfc_role WHERE builtin = 0")
    row = await cursor.fetchone()
    return int(row["c"]) if row else 0


async def _permissions_payload(db) -> dict[str, Any]:
    """`GET /permissions` 的契约载荷（契约 §9.7）。

    形状固定为 ``{permission_revision, module_ids, roles}``，其中 ``roles`` 按 key
    字典升序、每项带 17 个模块布尔。旧的三态动作矩阵（``matrix``）、
    ``platform_policies``、``space_actions`` 都不在契约里，也不再返回：页面只认
    ``roles[].modules``，留着它们只会让客户端以为还有一套旧授权模型。
    """
    await perm.gate().reload(db)
    return {
        # 客户端从这里读当前权限版本，保存时回传 `expected_permission_revision`。
        "permission_revision": await perm.current_revision(db),
        "module_ids": list(perm.MODULE_IDS),
        "roles": await list_roles(db),
    }


async def get_permissions(db) -> dict[str, Any]:
    return await _permissions_payload(db)


async def _lock_permission_revision(conn, expected: Any, *, subject: str) -> int:
    """校验并锁定 PG 全局 ``permission_revision``（契约 §9.9.1）。

    权限/成员/归属变更必须带 ``expected_permission_revision``：缺失或非法 400
    ``common.bad_param``，与库里不一致 409 ``permission.version_conflict``，整次不写入
    （本函数在事务内抛出，调用方事务随之回滚）。``FOR UPDATE`` 让并发两次变更串行，
    后到的那个必然看到别人的新版本而 409，不会静默覆盖。

    ``subject``（"角色"/"账号"）只用于调用方的语义分组与后续日志，不进客户文案：
    §5 规定并发提示统一一句，不回显内部字段名与期望值。
    """
    if isinstance(expected, bool) or not isinstance(expected, int) or expected < 0:
        raise bad_param(
            _label("expected_permission_revision"),
            "必须是非负整数，取当前权限版本号（权限页读取到的那个号）",
        )
    cursor = await conn.execute(
        "SELECT value FROM dfc_setting WHERE key = %s FOR UPDATE", (perm.PERMISSION_REVISION_KEY,)
    )
    row = await cursor.fetchone()
    current = 0
    if row and row.get("value"):
        try:
            current = int(row["value"], 10)
        except (TypeError, ValueError):
            current = 0
    if current != expected:
        # §5：并发冲突统一一句「期间有人改过，请复核后重试」；不回显期望值与
        # `*_revision` 字段名。`data.current_revision` 让客户知道现在是什么版本号
        # （契约 §2.2:74-79 允许冲突回包带当前状态）。
        raise ApiError(
            "permission.version_conflict",
            "期间有人改过，请复核后重试",
            data={"current_revision": current},
        )
    return current


async def create_role(
    db,
    *,
    key: Any,
    name: Any,
    desc: Any = None,
    remark: Any = None,
    color: Any = None,
    copy_from: Any = None,
    expected_permission_revision: Any = None,
    actor: dict[str, Any] | None = None,
    ip: str | None = None,
) -> dict[str, Any]:
    role_key = _require_text(key, "key")
    if not ROLE_KEY_RE.match(role_key):
        raise bad_param(_label("key"), "只能由小写字母、数字和下划线组成，以字母开头，长度 2–32")
    role_name = _bounded_text(name, "name", ROLE_NAME_LIMIT)
    # 契约 §9.7：desc / remark 最多 1000 字；创建时省略即为空。
    desc_text = _optional_text(desc, "desc", ROLE_DESC_LIMIT) or ""
    remark_text = _optional_text(remark, "remark", ROLE_REMARK_LIMIT)
    # 契约 §9.7:1287：颜色走受控校验（受控集合 / 历史十六进制），不接受任意字符串。
    color_text = _role_color(color)

    source_role: str | None = None
    if copy_from not in (None, ""):
        source_role = _require_text(copy_from, "copy_from")
        exists = await db.fetch_value("SELECT 1 FROM dfc_role WHERE key = %s", (source_role,))
        if not exists:
            raise bad_param(_label("copy_from"), f"角色 {source_role} 不存在")

    # 契约 §9.9.1 / §9.17.1：新角色默认 17 位全 false（缺省不授权、无继承）。
    modules = dict.fromkeys(perm.MODULE_IDS, False)
    if source_role:
        # copy_from 是「快照复制」而非继承：只搬来源角色此刻的 17 个布尔位。
        if source_role == "super":
            raise ApiError(
                "perm.reserved_group",
                "不能从 SUPER 复制模块权限：SUPER 是全模块放行角色，请按需逐项配置",
            )
        await perm.gate().ensure_fresh(db)
        copied = perm.gate().modules_of(source_role)
        modules = {module_id: module_id in copied for module_id in perm.MODULE_IDS}
    # 契约 §9.9.1：identity（权限管理）全读写仅 SUPER，任何角色都拿不到该位。
    # service_log（展示名「系统状态」）不再是保留位：copy_from 与显式矩阵都保留其布尔快照。
    modules["identity"] = False

    try:
        async with db.transaction() as conn:
            await _lock_permission_revision(conn, expected_permission_revision, subject="角色")
            if await _count_custom_roles(conn) >= perm.MAX_CUSTOM_ROLES:
                raise ApiError(
                    "role.limit_exceeded",
                    f"自定义角色最多 {perm.MAX_CUSTOM_ROLES} 个，请先删除不再使用的角色",
                )
            exists = await conn.execute("SELECT 1 FROM dfc_role WHERE key = %s", (role_key,))
            if await exists.fetchone():
                raise ApiError("role.exists", f"角色标识 {role_key} 已被占用")
            await conn.execute(
                "INSERT INTO dfc_role(key, name, descr, remark, color, builtin, created_at,"
                " created_by, updated_at, updated_by, copy_from)"
                " VALUES (%s, %s, %s, %s, %s, 0, %s, %s, NULL, NULL, %s)",
                (
                    role_key,
                    role_name,
                    desc_text,
                    remark_text,
                    color_text,
                    timeutil.now(),
                    # 契约 §9.7 / D-109：创建人取本次操作者账号；updated_* 首次为空，
                    # copy_from 只落「创建时选择的来源角色 key 快照」，不建立继承。
                    str((actor or {}).get("account") or "") or None,
                    source_role or None,
                ),
            )
            async with conn.cursor() as cursor:
                await cursor.executemany(
                    "INSERT INTO dfc_role_module(role_key, module_id, allowed)"
                    " VALUES (%s, %s, %s)",
                    [(role_key, module_id, allowed) for module_id, allowed in modules.items()],
                )
            await perm.bump_revision(conn)
            if actor is not None:
                # 契约 §9.9.1：建角色与审计同一 PG 事务，审计写不进去就不该留下角色。
                await audit_service.record_for(
                    db, actor, "新建角色", f"{role_name}（{role_key}）", ip=ip, conn=conn
                )
    except psycopg.errors.UniqueViolation as exc:  # 并发下兜底
        raise ApiError("role.exists", f"角色标识 {role_key} 已被占用") from exc

    await perm.gate().reload(db)
    roles = await list_roles(db)
    created = next((role for role in roles if role["key"] == role_key), None)
    # 契约 §9.7：201 返回新建的角色对象本身（含 16 模块布尔），不再附旧动作矩阵。
    return created or {}


async def update_role(
    db,
    role_key: str,
    *,
    name: Any = None,
    desc: Any = None,
    remark: Any = OMIT,
    color: Any = None,
    expected_permission_revision: Any = None,
    key: Any = OMIT,
    actor: dict[str, Any] | None = None,
    ip: str | None = None,
) -> dict[str, Any]:
    # 契约 §9.7：PUT /roles/{key} 的请求体不接受 `key`（标识创建后不可改）。
    # 旧实现静默忽略并回成功，等于用户以为改了标识、实际没改；改为显式拒绝。
    if key is not OMIT:
        raise ApiError(
            "common.bad_param",
            "角色的标识创建后不能改，请只改名称、描述、备注和颜色",
        )
    row = await db.fetch_one("SELECT key, builtin FROM dfc_role WHERE key = %s", (role_key,))
    if row is None:
        raise ApiError("role.not_found", f"角色 {role_key} 不存在")
    # 契约 :1283/:1287 只锁内置角色的 `key` 与 `name`（key 是路径参数，天然不可改）；
    # `desc` / `remark` / `color` 是纯展示元数据，放开可改，否则内置角色的说明永远
    # 只能停在内置文案上。`name` 省略（None）不算修改，只有显式传了才拒绝。
    if row["builtin"] and name is not None:
        raise ApiError(
            "role.builtin_locked",
            "内置角色的名称不能改，描述、备注和颜色可以改",
        )

    fields: list[str] = []
    params: list[Any] = []
    if name is not None:
        fields.append("name = %s")
        params.append(_bounded_text(name, "name", ROLE_NAME_LIMIT))
    if desc is not None:
        fields.append("descr = %s")
        params.append(_optional_text(desc, "desc", ROLE_DESC_LIMIT) or "")
    # 省略 remark = 保持不变；显式 null / 空串 = 清空（契约 §9.7）。
    if remark is not OMIT:
        fields.append("remark = %s")
        params.append(_optional_text(remark, "remark", ROLE_REMARK_LIMIT))
    if color is not None:
        # 与 create_role 同一套受控校验：只接受受控集合或历史十六进制值。
        fields.append("color = %s")
        params.append(_role_color(color))
    # 契约 §9.7 / D-109：每次成功修改都刷新 updated_at / updated_by（服务端维护，
    # 不接受客户端传入）。空提交（没有任何可改字段）不算修改，不动溯源列。
    if fields:
        fields.append("updated_at = %s")
        params.append(timeutil.now())
        fields.append("updated_by = %s")
        params.append(str((actor or {}).get("account") or "") or None)
    async with db.transaction() as conn:
        await _lock_permission_revision(conn, expected_permission_revision, subject="角色")
        if fields:
            params.append(role_key)
            await conn.execute(f"UPDATE dfc_role SET {', '.join(fields)} WHERE key = %s", tuple(params))
        if actor is not None:
            # 目标文案与原 handler 一致（`名称（key）`），名称取事务内改后的值。
            shown = await _fetch_one_any(conn, "SELECT name FROM dfc_role WHERE key = %s", (role_key,))
            await audit_service.record_for(
                db,
                actor,
                "修改角色",
                f"{(shown or {}).get('name') or role_key}（{role_key}）",
                ip=ip,
                conn=conn,
            )
    row = await db.fetch_one(
        "SELECT r.key, r.name, r.descr, r.remark, r.color, r.builtin,"
        " r.created_at, r.created_by, r.updated_at, r.updated_by, r.copy_from,"
        " (SELECT count(*) FROM dfc_user u WHERE u.role = r.key) AS user_count"
        " FROM dfc_role r WHERE r.key = %s",
        (role_key,),
    )
    # 与 create_role 的形状对称：PUT 也返回修改后的角色对象本身（含 16 模块布尔）。
    return _role_row(row)


async def delete_role(
    db,
    role_key: str,
    *,
    expected_permission_revision: Any = None,
    actor: dict[str, Any] | None = None,
    ip: str | None = None,
) -> None:
    row = await db.fetch_one("SELECT key, builtin FROM dfc_role WHERE key = %s", (role_key,))
    if row is None:
        raise ApiError("role.not_found", f"角色 {role_key} 不存在")
    if row["builtin"]:
        raise ApiError("role.builtin_locked", "内置角色不可删除")
    async with db.transaction() as conn:
        await _lock_permission_revision(conn, expected_permission_revision, subject="角色")
        cursor = await conn.execute("SELECT count(*) AS c FROM dfc_user WHERE role = %s", (role_key,))
        count_row = await cursor.fetchone()
        if count_row and int(count_row["c"]) > 0:
            raise ApiError(
                "role.in_use",
                f"仍有 {int(count_row['c'])} 个账号使用该角色，请先调整这些账号的角色",
            )
        await conn.execute("DELETE FROM dfc_role WHERE key = %s", (role_key,))
        await perm.bump_revision(conn)
        if actor is not None:
            await audit_service.record_for(db, actor, "删除角色", role_key, ip=ip, conn=conn)
    await perm.gate().reload(db)


# --------------------------------------------------------------------------
# 用户
# --------------------------------------------------------------------------


async def list_users(db) -> list[dict[str, Any]]:
    # 账号视图要带角色的 16 模块布尔，先确保进程内权限快照与库内修订一致。
    await perm.gate().ensure_fresh(db)
    rows = await db.fetch_all(
        "SELECT u.id, u.account, u.name, u.role, u.dept, u.status, u.last_login,"
        " u.employee_no, u.email, u.phone, u.title, u.remark,"
        " u.created_at, u.password_changed_at, u.last_login_ip,"
        " u.disabled_at, u.disabled_by, u.updated_by, u.updated_at, r.name AS role_title"
        " FROM dfc_user u LEFT JOIN dfc_role r ON r.key = u.role"
        " ORDER BY u.created_at, u.id"
    )
    return [_user_row(row) for row in rows]


async def _fetch_one_any(conn_or_db, sql: str, params: Sequence[Any]) -> dict[str, Any] | None:
    """在 `Database` 或事务连接（psycopg `AsyncConnection`）上取一行。

    幂等端点要求「业务变更 + 审计 + 回执同一事务」，因此服务层函数要能在
    `db.transaction()` 的 conn 上跑；conn 没有 `fetch_one`，只有 `execute()` 游标。
    """
    fetch_one = getattr(conn_or_db, "fetch_one", None)
    if fetch_one is not None:
        return await fetch_one(sql, params)
    cursor = await conn_or_db.execute(sql, params)
    return await cursor.fetchone()


async def _fetch_all_any(conn_or_db, sql: str, params: Sequence[Any]) -> list[dict[str, Any]]:
    """在 `Database` 或事务连接上取多行（与 :func:`_fetch_one_any` 同口径）。"""
    fetch_all = getattr(conn_or_db, "fetch_all", None)
    if fetch_all is not None:
        return await fetch_all(sql, params)
    cursor = await conn_or_db.execute(sql, params)
    return await cursor.fetchall()


async def effective_space_actions(db, user: dict[str, Any]) -> dict[str, dict[str, list[str]]]:
    """账号在各业务空间里的有效动作：`{workspace_id: {module_id: [action, ...]}}`。

    契约 §9.9.1：空间内的有效动作 = 角色模块布尔 ∩ active 成员的 `module_actions`，
    与 `dfc/services/auth/perm.space_actions` 同一口径，这里只是按空间展开成清单。
    """
    await perm.gate().ensure_fresh(db)
    rows = await _fetch_all_any(
        db,
        "SELECT workspace_id FROM dfc_workspace_member"
        " WHERE user_id = %s AND status = 'active' ORDER BY workspace_id",
        (user["id"],),
    )
    result: dict[str, dict[str, list[str]]] = {}
    for row in rows:
        workspace_id = row["workspace_id"]
        per_module: dict[str, list[str]] = {}
        for module_id, vocabulary in perm.SPACE_ACTIONS.items():
            granted = perm.space_actions(user, workspace_id, module_id)
            actions = [action for action in vocabulary if action in granted]
            if actions:
                per_module[module_id] = actions
        if per_module:
            result[workspace_id] = per_module
    return result


async def _fetch_user(db, user_id: str) -> dict[str, Any]:
    """取单个账号的**对外形状**（与 `GET /users` 同形 + `must_change_password` 布尔）。"""
    row = await _fetch_one_any(
        db,
        "SELECT u.id, u.account, u.name, u.role, u.dept, u.status, u.last_login,"
        " u.must_change_password, u.employee_no, u.email, u.phone, u.title, u.remark,"
        " u.created_at, u.password_changed_at, u.last_login_ip,"
        " u.disabled_at, u.disabled_by, u.updated_by, u.updated_at, r.name AS role_title"
        " FROM dfc_user u LEFT JOIN dfc_role r ON r.key = u.role WHERE u.id = %s",
        (user_id,),
    )
    if row is None:
        raise ApiError("user.not_found", f"账号 {user_id} 不存在")
    user = _user_row(row)
    user["must_change_password"] = bool(row["must_change_password"])
    return user


async def get_user_detail(db, user_id: str) -> dict[str, Any]:
    """账号详情：对外形状 + 角色模块布尔（`modules`）+ 各空间有效动作。

    契约 §9.9.1：账号能做什么 = 所属角色的 16 模块布尔 + 每个空间里本人的
    `module_actions`，两者相交才是有效动作；这里把结论一次性给出，避免前端
    自己拼两次接口再求交集。
    """
    user = await _fetch_user(db, user_id)
    user["space_actions"] = await effective_space_actions(db, user)
    return user


async def _assert_role_exists(conn_or_db, role_key: str) -> None:
    exists = await _fetch_one_any(conn_or_db, "SELECT 1 FROM dfc_role WHERE key = %s", (role_key,))
    if not exists:
        raise bad_param(_label("role"), f"角色 {role_key} 不存在")


async def _assert_single_slot_free(conn, role_key: str, exclude_id: str | None = None) -> None:
    """super / auditor 只能有一个账号。"""
    if role_key not in perm.LOCKED_ROLE_KEYS:
        return
    sql = "SELECT account FROM dfc_user WHERE role = %s"
    params: list[Any] = [role_key]
    if exclude_id:
        sql += " AND id <> %s"
        params.append(exclude_id)
    cursor = await conn.execute(sql, tuple(params))
    row = await cursor.fetchone()
    if row:
        raise ApiError(
            "user.role_conflict",
            f"角色「{role_key}」只能有一个账号（当前为 {row['account']}），请先调整该账号的角色",
        )


async def create_user(
    db,
    *,
    account: Any,
    name: Any,
    role: Any = None,
    dept: Any = None,
    password: Any = None,
    employee_no: Any = None,
    email: Any = None,
    phone: Any = None,
    title: Any = None,
    remark: Any = None,
    conn=None,
    expected_permission_revision: Any = None,
    actor: dict[str, Any] | None = None,
) -> tuple[dict[str, Any], str | None]:
    """新建账号；返回 ``(账号对外形状, 明文初始口令或 None)``。

    ``conn`` 给了就在调用方已开启的事务里执行（幂等端点要求「建号 + 审计 + 回执」
    同一 PG 事务提交）；不给则自开事务，旧调用方行为不变。明文口令**只**作为返回值
    交给首次响应，库里只存 :func:`passwords.hash_password` 的哈希。

    可选资料列（契约 §9.7）：创建时省略即为空（null），长度超限 400。
    """
    account_text = account.strip() if isinstance(account, str) else ""
    name_text = name.strip() if isinstance(name, str) else ""
    missing = [field for field, value in (("account", account_text), ("name", name_text)) if not value]
    if missing:
        # 客户看到的必须是「登录账号 / 真实姓名」，不能是 account / name 这类字段名。
        raise ApiError(
            "user.fields_required",
            "登录账号和真实姓名都要填：还缺" + "、".join(_label(field) for field in missing),
        )
    if not ACCOUNT_RE.match(account_text):
        raise bad_param(
            _label("account"), "只能由字母、数字、下划线、点和短横线组成，以字母开头，长度 2–32"
        )
    if len(name_text) > NAME_LIMIT:
        raise bad_param(_label("name"), f"最多 {NAME_LIMIT} 个字符（当前 {len(name_text)} 个字符）")
    role_key = _require_text(role, "role") if role not in (None, "") else "normal"
    # 与其它资料列同一口径（`_optional_text`）：非字符串/超长一律 400，
    # 不能像旧实现那样「传数字就静默变成空部门」——那会让 200 的响应撒谎。
    dept_text = _optional_text(dept, "dept", DEPT_LIMIT) or ""
    profile: dict[str, Any] = {
        "employee_no": _optional_text(employee_no, "employee_no", PROFILE_LIMITS["employee_no"]),
        "email": _optional_text(email, "email", PROFILE_LIMITS["email"]),
        "phone": _optional_text(phone, "phone", PROFILE_LIMITS["phone"]),
        "title": _optional_text(title, "title", PROFILE_LIMITS["title"]),
        "remark": _optional_text(remark, "remark", PROFILE_LIMITS["remark"]),
    }
    executor = conn if conn is not None else db
    await _assert_role_exists(executor, role_key)

    generated: str | None = None
    if password in (None, ""):
        generated = passwords.random_password()
        plain = generated
    else:
        plain = _require_text(password, "password")
        passwords.assert_policy(account_text, plain)

    async def _insert(tx) -> str:
        await _lock_permission_revision(tx, expected_permission_revision, subject="账号")
        await _assert_single_slot_free(tx, role_key)
        exists = await tx.execute("SELECT 1 FROM dfc_user WHERE account = %s", (account_text,))
        if await exists.fetchone():
            raise ApiError("user.exists", f"账号 {account_text} 已存在")
        new_id = ids.new_id("u")
        stamp = timeutil.now()
        updated_by = str((actor or {}).get("account") or "") or None
        # 迁移 0080：`dfc_user.created_by` 是自引用 FK（指向 `dfc_user(id)`），记创建者；
        # 系统引导/无操作者场景留 NULL。只落库供安全摘要与审计追溯——`_user_row` 不输出，
        # DTO 键集保持不变（契约 §9.9 用户对象未含该键）。
        created_by = str((actor or {}).get("id") or "") or None
        await tx.execute(
            "INSERT INTO dfc_user(id, account, name, role, dept, status, password_hash,"
            " must_change_password, employee_no, email, phone, title, remark,"
            " created_at, password_changed_at, updated_at, updated_by, created_by)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                new_id,
                account_text,
                name_text,
                role_key,
                dept_text,
                STATUS_ACTIVE,
                passwords.hash_password(plain),
                1 if generated else 0,
                profile["employee_no"],
                profile["email"],
                profile["phone"],
                profile["title"],
                profile["remark"],
                stamp,
                # 初始口令就是此刻写入的，改密时间据此起算。
                stamp,
                stamp,
                updated_by,
                created_by,
            ),
        )
        # 契约 §9.9.1:1463：成功的安全变更必须在同一事务里推进全局权限版本。
        # 建号改变了「谁能看什么」（新账号按角色立刻获得权限），与改角色/删号一致。
        await perm.bump_revision(tx)
        return new_id

    try:
        if conn is not None:
            user_id: str = await _insert(conn)
        else:
            async with db.transaction() as tx:
                user_id = await _insert(tx)
    except psycopg.errors.UniqueViolation as exc:
        raise ApiError("user.exists", f"账号 {account_text} 已存在") from exc

    return await _fetch_user(executor, user_id), generated


async def _assert_offboarding_clear(db, user_id: str) -> None:
    """禁用 / 删除账号前必须过离职闭包检查（契约 §9.9.3 末段）。

    原文：既有 `PUT / DELETE users` 不得绕过闭包——禁用或删除「有负责资产或
    活动/unknown 效果」的账号要 409 `user.offboarding_required`，否则会留下
    「账号已禁用但资产还挂在它名下」这种中间态，正常离职移交路径就再也走不到。

    这里做**延迟 import**：`dfc.services.workspace.transfer` 依赖
    `dfc.services.auth.{audit,perm}`，模块级 import 会成环。
    """
    from dfc.services.workspace import transfer as transfer_service

    await transfer_service.assert_offboarding_clear(db, user_id)


async def update_user(
    db,
    user_id: str,
    *,
    name: Any = None,
    role: Any = None,
    dept: Any = None,
    status: Any = None,
    employee_no: Any = OMIT,
    email: Any = OMIT,
    phone: Any = OMIT,
    title: Any = OMIT,
    remark: Any = OMIT,
    expected_permission_revision: Any = None,
    actor: dict[str, Any] | None = None,
    ip: str | None = None,
    trace_id: str | None = None,
) -> dict[str, Any]:
    """修改账号。

    可选资料字段（``employee_no`` / ``email`` / ``phone`` / ``title`` / ``remark``）用
    :data:`OMIT` 区分「字段省略 = 保持不变」与「显式 null / 空串 = 清除」（契约 §9.7）；
    超长一律 400 ``common.bad_param``，不靠数据库截断/报错。
    """
    current = await _fetch_user(db, user_id)
    fields: list[str] = []
    params: list[Any] = []
    locked = current["role"] in perm.LOCKED_ROLE_KEYS
    updated_by = str((actor or {}).get("account") or "") or None
    # 审计只记「改了哪些字段」，值走白名单脱敏（不含口令/hash/DSN/请求体原文）。
    changed: dict[str, Any] = {}

    if name is not None:
        fields.append("name = %s")
        params.append(_bounded_text(name, "name", NAME_LIMIT))
        changed["name"] = True
    if dept is not None:
        fields.append("dept = %s")
        params.append(_optional_text(dept, "dept", DEPT_LIMIT) or "")
        changed["dept"] = True

    for field in PROFILE_FIELDS:
        value = {"employee_no": employee_no, "email": email, "phone": phone, "title": title, "remark": remark}[field]
        if value is OMIT:
            continue
        fields.append(f"{field} = %s")
        params.append(_optional_text(value, field, PROFILE_LIMITS[field]))
        changed[field] = True

    new_status: str | None = None
    if status is not None:
        new_status = _status_value(status)
        if new_status != current["status"] and locked and new_status == STATUS_DISABLED:
            raise ApiError(
                "user.role_locked",
                f"账号 {current['account']} 是内置角色「{current['role']}」，不可禁用",
            )
        if new_status != current["status"] and new_status == STATUS_DISABLED:
            await _assert_offboarding_clear(db, user_id)
        fields.append("status = %s")
        params.append(new_status)
        changed["status"] = new_status
        # 系统维护列（只读，不接受客户端传值）：禁用记时间与操作者，启用时清空。
        was_disabled = bool(current.get("disabled_at"))
        if new_status == STATUS_DISABLED and not was_disabled:
            fields.append("disabled_at = %s")
            params.append(timeutil.now())
            fields.append("disabled_by = %s")
            params.append(updated_by)
        elif new_status == STATUS_ACTIVE and was_disabled:
            fields.append("disabled_at = NULL")
            fields.append("disabled_by = NULL")

    new_role: str | None = None
    if role is not None:
        new_role = _require_text(role, "role")
        if new_role != current["role"]:
            if locked:
                raise ApiError(
                    "user.role_locked",
                    f"账号 {current['account']} 是内置角色「{current['role']}」，不可修改角色",
                )
            await _assert_role_exists(db, new_role)
            fields.append("role = %s")
            params.append(new_role)
            changed["role"] = new_role

    masked = audit_service.masked_summary(changed)

    if not fields:
        # 没有实际字段也要校验 CAS：端点契约要求该字段必带（§9.9.1）。
        async with db.transaction() as conn:
            await _lock_permission_revision(conn, expected_permission_revision, subject="账号")
            if actor is not None:
                await audit_service.record_for(
                    db,
                    actor,
                    "修改账号",
                    f"{current['account']}（{current['role']}）",
                    ip=ip,
                    conn=conn,
                    target_kind="user",
                    target_id=user_id,
                    masked_summary=masked,
                    trace_id=trace_id,
                )
        return await _fetch_user(db, user_id)

    if fields:
        # 任何实际改动都要留下「谁在什么时候改的」，与业务字段同一事务写入。
        fields.append("updated_at = %s")
        params.append(timeutil.now())
        fields.append("updated_by = %s")
        params.append(updated_by)
        try:
            async with db.transaction() as conn:
                await _lock_permission_revision(conn, expected_permission_revision, subject="账号")
                if new_role:
                    await _assert_single_slot_free(conn, new_role, exclude_id=user_id)
                params.append(user_id)
                await conn.execute(f"UPDATE dfc_user SET {', '.join(fields)} WHERE id = %s", tuple(params))
                # 改角色或启停都会改变该账号「能看什么」：同一事务递增权限版本，
                # 提交后由 WS 版本巡检（`dfc/web/handlers/ws.py:193` → `hub.revalidate`）
                # 撤销失去权限的 topic 订阅（契约 :1462、测试与验收 K-07）。
                if new_role is not None or new_status is not None:
                    await perm.bump_revision(conn)
                if actor is not None:
                    # 目标文案与原 handler 一致（`账号（角色）`），取事务内改后的值。
                    shown = await _fetch_one_any(
                        conn, "SELECT account, role FROM dfc_user WHERE id = %s", (user_id,)
                    )
                    await audit_service.record_for(
                        db,
                        actor,
                        "修改账号",
                        f"{shown['account']}（{shown['role']}）",
                        ip=ip,
                        conn=conn,
                        target_kind="user",
                        target_id=user_id,
                        masked_summary=masked,
                        trace_id=trace_id,
                    )
        except psycopg.errors.UniqueViolation as exc:
            raise ApiError(
                "user.role_conflict",
                f"角色「{new_role}」只能有一个账号，请先调整原账号的角色",
            ) from exc
        if new_status == STATUS_DISABLED:
            await sessions.revoke_account(db, current["account"])
    return await _fetch_user(db, user_id)


async def delete_user(
    db,
    user_id: str,
    current_user: dict[str, Any],
    *,
    expected_permission_revision: Any = None,
    ip: str | None = None,
) -> None:
    user = await _fetch_user(db, user_id)
    if current_user and user_id == current_user.get("id"):
        raise ApiError("auth.self_delete", "不能删除当前登录的账号")
    if user["role"] in perm.LOCKED_ROLE_KEYS:
        raise ApiError(
            "user.role_locked",
            f"账号 {user['account']} 是内置角色「{user['role']}」，不可删除",
        )
    await _assert_offboarding_clear(db, user_id)
    async with db.transaction() as conn:
        await _lock_permission_revision(conn, expected_permission_revision, subject="账号")
        await conn.execute("DELETE FROM dfc_user WHERE id = %s", (user_id,))
        # 删号改变「谁能看什么」，同事务推进全局权限版本（§9.9.1）。
        await perm.bump_revision(conn)
        if current_user is not None:
            # 审计与删号同一事务；`current_user` 就是操作者，文案与原 handler 一致。
            await audit_service.record_for(db, current_user, "删除账号", user_id, ip=ip, conn=conn)
    # 撤会话放在事务提交**之后**（与 update_user / reset_password 同序）：旧实现先踢会话
    # 再开事务，版本号 CAS 失败时权限没删成、会话却已经被踢掉——一次失败的操作产生了
    # 真实副作用。现在 409 时整笔回滚，会话原样保留。
    await sessions.revoke_account(db, user["account"])


async def reset_password(
    db, user_id: str, *, conn=None, actor: dict[str, Any] | None = None
) -> dict[str, Any]:
    """重置口令；返回 ``{account, password, note}``，明文**只**回给首次响应。

    ``conn`` 给了就在调用方事务里改哈希并吊销会话（幂等端点要求业务变更、审计、
    回执同一事务）；库里只存哈希，明文不落库、不进审计、不进日志。
    同时刷新 ``password_changed_at`` / ``updated_at`` / ``updated_by``（系统维护列，
    不接受客户端写入）。
    """
    executor = conn if conn is not None else db
    user = await _fetch_user(executor, user_id)
    plain = passwords.random_password()
    stamp = timeutil.now()
    update_sql = (
        "UPDATE dfc_user SET password_hash = %s, must_change_password = 1,"
        " password_changed_at = %s, updated_at = %s, updated_by = %s WHERE id = %s"
    )
    update_params = (
        passwords.hash_password(plain),
        stamp,
        stamp,
        str((actor or {}).get("account") or "") or None,
        user_id,
    )
    if conn is not None:
        await conn.execute(update_sql, update_params)
        # 与 `sessions.revoke_account` 同一条 SQL：这里必须复用调用方的事务连接，
        # 不能让吊销走另一条连接（否则口令已换、会话还在的窗口会被放大）。
        await conn.execute("DELETE FROM dfc_session WHERE account = %s", (user["account"],))
    else:
        await db.execute(update_sql, update_params)
        await sessions.revoke_account(db, user["account"])
    return {
        "account": user["account"],
        "password": plain,
        "note": "口令只显示这一次，请立即转交本人；该账号下次登录必须修改口令",
    }


# --------------------------------------------------------------------------
# 权限矩阵
# --------------------------------------------------------------------------


def _strict_modules(raw: Any) -> dict[str, bool]:
    """校验 `PUT /permissions/{role}` 的 `modules`（契约 §9.7）。

    契约要求「17 项完整替换」：缺一项、多一项、值不是布尔都算 `400 common.bad_param`。
    不做「缺的补 false」——补默认值会让客户端漏传时静默清空权限，这个坑在页面上表现为
    「保存成功但全员失权」，比直接报错危险得多。
    """
    if not isinstance(raw, dict):
        raise bad_param("modules", "必须是 17 个模块 ID 到布尔的映射")
    unknown = sorted(key for key in raw if key not in perm.MODULE_IDS)
    missing = sorted(key for key in perm.MODULE_IDS if key not in raw)
    if unknown or missing:
        raise bad_param(
            "modules",
            f"必须恰含 {len(perm.MODULE_IDS)} 个模块 ID（缺 {missing or '无'}，多 {unknown or '无'}）",
        )
    invalid = sorted(key for key, value in raw.items() if not isinstance(value, bool))
    if invalid:
        raise bad_param("modules", f"取值必须是布尔（{invalid}）")
    return {module_id: bool(raw[module_id]) for module_id in perm.MODULE_IDS}


async def set_role_permissions(
    db,
    role_key: str,
    entries: Any,
    *,
    expected_permission_revision: Any = None,
    actor: dict[str, Any] | None = None,
    ip: str | None = None,
) -> dict[str, Any]:
    """整体覆盖某个角色的 17 个模块布尔（契约 §9.9.1 / §9.17.1）。

    `entries` 是 `{module_id: bool}` 映射（沿用 admin handler 的 `entries` 参数名）：
    缺省模块按 false 落库，未知模块或非布尔值 400 `common.bad_param`。矩阵按
    「整体覆盖」处理——17 布尔全量下发是唯一可判定的语义，避免旧行残留让一次取消
    授权失效。
    """
    exists = await db.fetch_value("SELECT 1 FROM dfc_role WHERE key = %s", (role_key,))
    if not exists:
        raise ApiError("role.not_found", f"角色 {role_key} 不存在")
    perm.assert_role_editable(role_key)
    # 契约 §9.7：请求体只认整份 17 项 modules；旧的三态矩阵键已无兼容回退。
    modules = _strict_modules(entries)
    # 契约 §9.17.1：service_log（展示名「系统状态」）由管理员显式授予，矩阵写 true 直接落库。
    # 契约 §9.9.1：identity（权限管理）全读写仅 SUPER，任何角色都拿不到该位。
    modules["identity"] = False
    await perm.gate().ensure_fresh(db)
    current = perm.gate().modules_of(role_key)
    changed = any((module_id in current) != allowed for module_id, allowed in modules.items())

    async with db.transaction() as conn:
        await _lock_permission_revision(conn, expected_permission_revision, subject="角色")
        if changed:
            async with conn.cursor() as cursor:
                await cursor.executemany(
                    "INSERT INTO dfc_role_module(role_key, module_id, allowed)"
                    " VALUES (%s, %s, %s)"
                    " ON CONFLICT (role_key, module_id) DO UPDATE SET allowed = EXCLUDED.allowed",
                    [(role_key, module_id, allowed) for module_id, allowed in modules.items()],
                )
            revision = await perm.bump_revision(conn)
        else:
            # 没有实际改动就不递增版本，否则每次重复提交都会让全部 WS 连接重新校验。
            revision = await perm.current_revision(conn)
        if actor is not None:
            await audit_service.record_for(db, actor, "修改角色权限", role_key, ip=ip, conn=conn)
    await perm.gate().reload(db)
    roles = await list_roles(db)
    role = next((one for one in roles if one["key"] == role_key), None)
    # 契约 §9.7：PUT /permissions/{role} 成功返回 {role, modules, permission_revision}。
    return {
        "role": role,
        "modules": modules_of_role(role_key),
        "permission_revision": revision,
    }
