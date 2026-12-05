"""统一模块权限（架构设计 §9.6 / 接口契约 §9.9.1）。

授权只有两层，且都不来自「矩阵行」：

1. **角色 17 个模块布尔**（`dfc_role_module`）——决定能不能进这个模块；
2. **空间成员动作**（`dfc_workspace_member.module_actions`，jsonb：模块 → 动作数组）——
   决定在该业务空间里能对这个模块做哪些动作。

判定顺序（§9.6）：认证 → 校验模块/动作合法 → `super` / `auditor` 特判 → 普通账号查
角色布尔（false 即 403）→ 对象的 `workspace_id` 上有 active 成员身份且该模块动作含所求
动作（业务状态门禁在服务层）。对象不可见/不存在一律 404 `<entity>.not_found`；可见但
动作不足 403 `auth.forbidden`。

`permission_revision` 是全局限定的 CAS 版本：任何权限变更与 `bump_revision()` 同事务提交，
写请求体带 `expected_permission_revision`，缺失/非法 400 `common.bad_param`，过期 409
`permission.version_conflict`。

本模块同时保留两个旧名 `can()` / `assert_can()`：`dfc/web/handlers/node.py`、
`dfc/services/{workspace,system,resource,operator,exec,delivery,publication,realtime}` 与
`dfc/runtime/**` 里仍有 `(旧组, 旧动作, intent)` 形式的调用，按职责不在本次改动范围内，
因此这两个名字**按新语义实现**（只做模块级门禁 + 平台固定政策，不校验旧动作名）；
动作级判定必须走 `can_space()` / `assert_space()`。
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from dfc.common import timeutil
from dfc.common.errors import ApiError

# --------------------------------------------------------------------------
# 常量：角色、版本号
# --------------------------------------------------------------------------

#: `dfc_setting` 里存全局权限版本的键。
PERMISSION_REVISION_KEY = "permission_revision"

#: 自定义角色上限（架构设计 §9.6：超出 409 `role.limit_exceeded`）。
MAX_CUSTOM_ROLES = 20

#: 内置角色：`(key, 中文名, 颜色)`；`super` / `auditor` 各只允许一个实例。
BUILTIN_ROLES: tuple[tuple[str, str, str], ...] = (
    ("super", "超级用户", "danger"),
    ("auditor", "审计用户", "warning"),
    ("normal", "普通用户", "primary"),
)

BUILTIN_ROLE_KEYS: tuple[str, ...] = tuple(item[0] for item in BUILTIN_ROLES)

#: 内置角色里权限不可编辑的两个（super 全通过、auditor 仅 audit，都是服务端固定语义）。
LOCKED_ROLE_KEYS: tuple[str, ...] = ("super", "auditor")

#: 角色矩阵里唯一保留的模块（契约 §9.7 / §9.17.1）：自定义角色必须为 false，写 true 整批
#: 拒绝（`perm.reserved_action`），复制来源也不得继承。`service_log`（展示名「系统状态」）
#: 自 2026-12 设计更新起不再是保留模块——管理员可为 normal/自定义角色显式开启。
RESERVED_MODULES: frozenset[str] = frozenset({"identity"})


# --------------------------------------------------------------------------
# 17 个模块
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class Module:
    """一个模块。`module_id` 是 API 与存储键，`label` 只用于展示。"""

    module_id: str
    label: str
    module_type: str  # business | platform
    description: str


MODULES: tuple[Module, ...] = (
    # 业务 8 模块：除模块布尔外还要空间成员动作。
    Module("datasource", "数据源管理", "business", "数据源、连接与探活"),
    Module("model", "融合模型", "business", "融合模型草稿、测试与发布"),
    Module("operator", "算子库", "business", "算子定义、发布与离线"),
    Module("lineage", "血缘分析", "business", "血缘查询、导出与纠正"),
    Module("resource", "数据字典", "business", "资源（数据字典）、导入与刷新"),
    Module("flow", "流程编排", "business", "流程草稿、测试与发布"),
    Module("execution_log", "调度日志", "business", "执行记录查询与导出"),
    Module("runtime_monitor", "运行监控", "business", "运行时监控、控制与恢复"),
    # 平台 9 模块：只有模块布尔，能做什么由平台固定政策决定。
    Module("overview", "全局总览", "platform", "非敏感基础设施汇总"),
    Module("bus", "总线总览", "platform", "总线汇总与积压摘要"),
    Module("node", "节点管理", "platform", "节点摘要只读，注册/维护仅 SUPER"),
    Module("alert", "告警中心", "platform", "平台告警条件只读，处置仅 SUPER"),
    Module("workspace", "业务空间", "platform", "本人可见空间头与本人有效动作"),
    Module("identity", "权限管理", "platform", "账号与角色，全读写仅 SUPER"),
    Module("audit", "审计日志", "platform", "审计安全只读与导出"),
    Module("settings", "系统设置", "platform", "安全只读摘要，写入仅 SUPER"),
    Module("service_log", "系统状态", "platform", "系统状态与服务运行日志，管理员可显式开启"),
)

MODULE_IDS: tuple[str, ...] = tuple(item.module_id for item in MODULES)
MODULE_INDEX: dict[str, Module] = {item.module_id: item for item in MODULES}
BUSINESS_MODULES: tuple[str, ...] = tuple(
    item.module_id for item in MODULES if item.module_type == "business"
)
PLATFORM_MODULES: tuple[str, ...] = tuple(
    item.module_id for item in MODULES if item.module_type == "platform"
)


# --------------------------------------------------------------------------
# 空间动作词汇表（契约 §9.9.1）
# --------------------------------------------------------------------------

#: 8 个业务模块的动作短名；动作互不隐含（`publish` 不自动含 `read`）。
SPACE_ACTIONS: dict[str, tuple[str, ...]] = {
    "datasource": ("read", "create", "update", "delete", "probe", "category.manage"),
    "model": ("read", "create", "update", "delete", "test", "publish", "use", "category.manage"),
    "operator": (
        "read", "create", "update", "delete", "test", "publish", "offline", "use", "category.manage",
    ),
    "lineage": ("read", "export", "correct"),
    "resource": (
        "read", "create", "update", "delete", "test", "import", "publish", "refresh", "category.manage",
    ),
    "flow": ("read", "create", "update", "delete", "test", "publish", "use", "category.manage"),
    "execution_log": ("read", "export"),
    "runtime_monitor": ("read", "control", "recovery"),
}

#: 同一词汇表的集合形态，用于成员动作的快速求交。
ACTIONS_BY_MODULE: dict[str, frozenset[str]] = {
    module_id: frozenset(actions) for module_id, actions in SPACE_ACTIONS.items()
}

#: 平台固定政策（契约 §9.9.1「平台固定政策」）：平台模块允许的最大能力。
#:
#: `read` = 角色布尔为 true 即可读该模块的安全摘要（写/运维一律 SUPER）；
#: `super` = 该模块整体仅 SUPER（仅身份与权限管理 `identity`）。
PLATFORM_POLICY: dict[str, str] = {
    "overview": "read",
    "bus": "read",
    "node": "read",
    "alert": "read",
    "workspace": "read",
    "identity": "super",
    "audit": "read",
    "settings": "read",
    "service_log": "read",
}

#: 平台模块的**锁定动作**（契约 §9.9.1）：服务端操作标识，不是角色矩阵权限键。
#:
#: 声明空串表示「模块级」声明，按 `PLATFORM_POLICY` 判读；声明锁定动作表示该端点
#: 是写/运维动作，只有内置 SUPER 能持有，任何角色布尔或自定义角色都授不出去。
PLATFORM_LOCKED_ACTIONS: dict[str, frozenset[str]] = {
    "node": frozenset({"operate"}),
    "settings": frozenset({"write"}),
}


def module_label(module_id: str) -> str:
    """模块中文名；未知模块回退成 ID 本身（只用于文案）。"""
    module = MODULE_INDEX.get(module_id)
    return module.label if module is not None else module_id


def is_platform(module_id: str) -> bool:
    return module_id in PLATFORM_POLICY


def is_business(module_id: str) -> bool:
    return module_id in SPACE_ACTIONS


# --------------------------------------------------------------------------
# 参数校验
# --------------------------------------------------------------------------


def _bad_param(detail: str) -> ApiError:
    return ApiError("common.bad_param", f"模块动作配置不合法：{detail}")


def validate_module_actions(raw: Any) -> dict[str, list[str]]:
    """规范化并校验空间成员的动作配置（`module_actions` 请求体字段）。

    规则（契约 §9.9.1）：只接受 8 个业务模块 ID 作键，值必须是动作短名数组；
    缺键或空数组等于不授权；未知模块 / 未知动作 / 重复值 / 非字符串一律 400
    `common.bad_param`。返回按词汇表顺序排好的规范形态，直接可入库。
    """
    if not isinstance(raw, dict):
        raise _bad_param("必须是「模块 → 动作数组」的对象")
    normalized: dict[str, list[str]] = {}
    for module_id, actions in raw.items():
        if not isinstance(module_id, str) or module_id not in ACTIONS_BY_MODULE:
            raise _bad_param(f"未知模块 {module_id!r}")
        if not isinstance(actions, (list, tuple)):
            raise _bad_param(f"模块 {module_id} 的动作必须是数组")
        picked: set[str] = set()
        for action in actions:
            if not isinstance(action, str):
                raise _bad_param(f"模块 {module_id} 的动作名必须是字符串")
            if action not in ACTIONS_BY_MODULE[module_id]:
                raise _bad_param(f"模块 {module_id} 不支持动作 {action!r}")
            if action in picked:
                raise _bad_param(f"模块 {module_id} 的动作 {action!r} 重复")
            picked.add(action)
        if picked:
            normalized[module_id] = [item for item in SPACE_ACTIONS[module_id] if item in picked]
    return normalized


def _member_actions(raw: Any) -> dict[str, frozenset[str]]:
    """库里读出的 `module_actions` → `模块 -> 动作集合`（脏数据按 fail closed 丢弃）。"""
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return {}
    if not isinstance(raw, dict):
        return {}
    return {
        module_id: frozenset(action for action in actions if action in ACTIONS_BY_MODULE[module_id])
        for module_id, actions in raw.items()
        if module_id in ACTIONS_BY_MODULE and isinstance(actions, (list, tuple))
    }


# --------------------------------------------------------------------------
# 判定
# --------------------------------------------------------------------------


def _role_of(user: dict[str, Any] | None) -> str:
    return (user or {}).get("role") or ""


def _is_super(user: dict[str, Any] | None) -> bool:
    return _role_of(user) == "super"


def _is_auditor(user: dict[str, Any] | None) -> bool:
    return _role_of(user) == "auditor"


def is_super(user: dict[str, Any] | None) -> bool:
    """该账号是否是内置超级管理员（锁定动作的唯一合法主体）。"""
    return _is_super(user)


def role_modules(user: dict[str, Any] | None) -> frozenset[str]:
    """该账号角色配置的模块集合（未配置的模块不在集合里，等于 false）。"""
    role = _role_of(user)
    if not role:
        return frozenset()
    return gate().modules_of(role)


def can_platform(user: dict[str, Any] | None, module_id: str) -> bool:
    """平台模块的读能力：模块布尔 ∧ 平台固定政策（仅 `identity` 恒为 SUPER）。

    `service_log`（展示名「系统状态」）的政策是 `read`：normal/自定义角色只要矩阵
    布尔为 true 即可读，不再要求 SUPER；AUDITOR 仍只放行 `audit`。
    

    只回答「能不能进这个模块」。平台模块的写/运维动作一律仅 SUPER，由各服务层
    按 `PLATFORM_POLICY` 再判；未知或业务模块在这里恒为 False（业务模块走 `can_space`）。
    """
    if not user or not is_platform(module_id):
        return False
    if _is_super(user):
        return True
    if _is_auditor(user):
        return module_id == "audit"
    if PLATFORM_POLICY[module_id] == "super":
        return False
    return module_id in role_modules(user)


def space_actions(user: dict[str, Any] | None, workspace_id: Any, module_id: str) -> frozenset[str]:
    """该账号在某个业务空间里对该模块的有效动作集合。

    `super` 返回该模块全部动作；普通账号取「角色布尔 ∧ active 成员 ∧ 成员动作配置」。
    返回值只反映配置，不反映对象当前业务状态（状态门禁在服务层）。
    """
    if not user or workspace_id is None or module_id not in ACTIONS_BY_MODULE:
        return frozenset()
    if _is_super(user):
        return ACTIONS_BY_MODULE[module_id]
    if _is_auditor(user):
        return frozenset()
    if module_id not in role_modules(user):
        return frozenset()
    membership = gate().member_actions(user.get("id"), workspace_id)
    if membership is None:
        return frozenset()
    return membership.get(module_id, frozenset())


def can_space(
    user: dict[str, Any] | None, workspace_id: Any, module_id: str, action: str
) -> bool:
    """是否能在该业务空间对该模块执行该动作；未知模块/动作恒为 False。"""
    if action not in ACTIONS_BY_MODULE.get(module_id, frozenset()):
        return False
    return action in space_actions(user, workspace_id, module_id)


def assert_space(
    user: dict[str, Any] | None, workspace_id: Any, module_id: str, action: str
) -> None:
    """空间动作门禁：不满足即 403 `auth.forbidden`（可见性 404 由服务层先判）。"""
    if can_space(user, workspace_id, module_id, action):
        return
    raise ApiError(
        "auth.forbidden",
        f"当前账号在该业务空间没有「{module_label(module_id)}」的「{action}」动作权限",
        data={"module_id": module_id, "action": action, "workspace_id": str(workspace_id or "")},
    )


# --------------------------------------------------------------------------
# 旧名兼容：模块级门禁（见模块 docstring 末尾的说明）
# --------------------------------------------------------------------------

#: 旧权限组 → 新模块 ID。旧组名多数与模块同名，差异在 `runtime`（旧「运行与恢复」组
#: 同时承载执行日志与运行监控两件事，按动作前缀再拆）。
_LEGACY_GROUPS: dict[str, str] = {
    "datasource": "datasource",
    "model": "model",
    "operator": "operator",
    "lineage": "lineage",
    "resource": "resource",
    "flow": "flow",
    "execution_log": "execution_log",
    "runtime_monitor": "runtime_monitor",
    "overview": "overview",
    "bus": "bus",
    "node": "node",
    "alert": "alert",
    "workspace": "workspace",
    "identity": "identity",
    "audit": "audit",
    "settings": "settings",
}

#: 旧 `runtime` 组里属于运行监控的动作（其余如 `execution.read` 归执行日志）。
_LEGACY_RUNTIME_ACTIONS = {"execution.control": "runtime_monitor", "execution.recovery": "runtime_monitor"}


def resolve_module(group: str, action: str | None = None) -> str | None:
    """旧 `(组, 动作)` 声明 → 新模块 ID；无法判定返回 None（调用方按拒绝处理）。"""
    if group in MODULE_INDEX:
        return group
    if group == "runtime":
        return _LEGACY_RUNTIME_ACTIONS.get(action or "", "execution_log")
    mapped = _LEGACY_GROUPS.get(group)
    if mapped is not None:
        return mapped
    prefix = (action or "").split(".", 1)[0]
    return _LEGACY_GROUPS.get(prefix)


def can(
    user: dict[str, Any] | None, group: str, action: str | None = None, intent: str = "read"
) -> bool:
    """旧签名的模块级门禁（新语义）。

    只判「账号能不能进这个模块」：平台模块按 `PLATFORM_POLICY`（`read` 意图要求模块
    布尔，`maintenance` 意图要求 SUPER），业务模块只看角色模块布尔、不看 intent——
    空间动作必须由服务层用 `can_space()` 针对具体 `workspace_id` 判定，这里没有对象
    上下文，凭声明里的 intent 猜动作只会误判。
    """
    module_id = resolve_module(group, action)
    if module_id is None or not user:
        return False
    if _is_super(user):
        return True
    if is_platform(module_id):
        # 平台模块只有 `read` 意图看模块布尔与固定政策；写 / 锁定意图（`maintenance`、
        # `write`）非 SUPER 一律拒绝。动作 ID 本身（如 auditor 的 `audit.read_export`）
        # 不参与这里判定——它只是声明来源，是否可执行由各服务层按 `PLATFORM_POLICY` 判。
        return intent == "read" and can_platform(user, module_id)
    if is_business(module_id):
        # 业务模块这里只回答「能不能进这个模块」，动作与 intent 交给服务层
        # `assert_space(user, workspace_id, module_id, action)` 按对象空间判定。
        return module_id in role_modules(user)
    return False


def assert_can(
    user: dict[str, Any] | None, group: str, action: str | None = None, intent: str = "read"
) -> None:
    """`can()` 的断言形态：不满足即 403 `auth.forbidden`。"""
    if can(user, group, action, intent):
        return
    module_id = resolve_module(group, action)
    label = module_label(module_id) if module_id else group
    raise ApiError(
        "auth.forbidden",
        f"当前账号没有「{label}」模块的权限",
        data={"module_id": module_id or group, "intent": intent},
    )


def assert_role_editable(role_key: str) -> None:
    """内置 super / auditor 的模块布尔不可编辑（服务端固定语义）。"""
    if role_key in LOCKED_ROLE_KEYS:
        raise ApiError("perm.role_builtin_locked", "超级用户与审计用户的权限不可修改")


def normalise_modules(raw: Any) -> dict[str, bool]:
    """角色 `modules` 请求体 → 17 个模块的完整布尔表（缺省 false，未知模块 400）。"""
    if raw is None:
        return {module_id: False for module_id in MODULE_IDS}
    if not isinstance(raw, dict):
        raise ApiError("common.bad_param", "模块访问配置必须是「模块 → 布尔」的对象")
    table = {module_id: False for module_id in MODULE_IDS}
    for module_id, allowed in raw.items():
        if module_id not in MODULE_INDEX:
            raise ApiError("common.bad_param", f"模块访问配置里有未知模块 {module_id!r}")
        if not isinstance(allowed, bool):
            raise ApiError("common.bad_param", f"模块 {module_id} 的访问值必须是布尔")
        table[module_id] = allowed
    return table


# --------------------------------------------------------------------------
# 版本号（CAS）
# --------------------------------------------------------------------------

_BUMP_SQL = (
    "UPDATE dfc_setting SET value = (COALESCE(NULLIF(value, ''), '0')::bigint + 1)::text,"
    " revision = revision + 1, updated_at = %s WHERE key = %s RETURNING value"
)

#: `dfc_setting.updated_at` 的列类型探测（每次写入前查一次，不缓存：缓存一旦在
#: 「进程比迁移先起」的窗口里记成 False，之后每次写权限版本都会硬报类型错）。
_UPDATED_AT_COLUMN_SQL = (
    "SELECT data_type FROM information_schema.columns"
    " WHERE table_schema = 'public' AND table_name = 'dfc_setting'"
    " AND column_name = 'updated_at'"
)

_REVISION_SQL = "SELECT value FROM dfc_setting WHERE key = %s"


async def _wants_instant(conn: Any) -> bool:
    """`dfc_setting.updated_at` 现在要瞬时还是墙钟串（两种列类型各一种入参）。"""
    cursor = await conn.execute(_UPDATED_AT_COLUMN_SQL)
    row = await cursor.fetchone()
    if not row:
        return True
    data_type = row.get("data_type") if hasattr(row, "get") else None
    return data_type != "text"


def _is_database(obj: Any) -> bool:
    """`Database` 有 `fetch_all`/`fetch_one`，事务里的 `AsyncConnection` 只有游标。"""
    return callable(getattr(obj, "fetch_one", None))


async def _bump_on(conn: Any) -> int:
    stamp = timeutil.now() if await _wants_instant(conn) else timeutil.fmt()
    cursor = await conn.execute(_BUMP_SQL, (stamp, PERMISSION_REVISION_KEY))
    row = await cursor.fetchone()
    return int(row["value"], 10) if row else 0


async def bump_revision(conn_or_db) -> int:
    """在同一事务内递增权限版本号，返回新值，并让进程内缓存失效。

    调用方传事务连接（`AsyncConnection`）时与业务写入同事务；传 `Database` 时自开一个
    事务。无论哪种情况都 `gate().reset()`：本进程缓存里存的是旧提交的数据，必须让下
    一次 `ensure_fresh()` 重新加载，否则同一个 worker 会继续用改动前的快照判权限。
    """
    if _is_database(conn_or_db):
        async with conn_or_db.transaction() as conn:
            value = await _bump_on(conn)
    else:
        value = await _bump_on(conn_or_db)
    gate().reset()
    return value


async def current_revision(conn_or_db) -> int:
    """读当前权限版本号，不递增（用于「无实际改动」的提交只回读）。"""
    if _is_database(conn_or_db):
        row = await conn_or_db.fetch_one(_REVISION_SQL, (PERMISSION_REVISION_KEY,))
    else:
        cursor = await conn_or_db.execute(_REVISION_SQL, (PERMISSION_REVISION_KEY,))
        row = await cursor.fetchone()
    if not row:
        return 0
    try:
        return int(row["value"], 10)
    except (TypeError, ValueError):
        return 0


# --------------------------------------------------------------------------
# 进程内缓存
# --------------------------------------------------------------------------


#: 权限快照加载的最大尝试次数：加载期间 `permission_revision` 变化就整份重读。
_RELOAD_ATTEMPTS = 3


class PermissionSnapshotUnstable(RuntimeError):
    """权限快照加载期间修订号持续变化：拒绝发布半新半旧的矩阵（fail closed）。"""


class PermissionGate:
    """角色模块布尔 + 空间成员动作的进程内快照。

    刷新时机：`permission_revision` 变化（写操作同事务 `bump_revision`，并立即
    `reset()` 掉本进程缓存）或缓存为空。缓存键等价于「全局修订号 + 角色 / 成员行」：
    整份快照只在某一修订号下成立，修订号一变就整块重载，因此不会读到跨修订的混合状态。
    """

    def __init__(self) -> None:
        self._revision = -1
        self._role_modules: dict[str, frozenset[str]] = {}
        self._members: dict[tuple[str, str], dict[str, frozenset[str]]] = {}
        self._loaded = False

    @property
    def revision(self) -> int:
        """当前快照对应的 `permission_revision`；未加载为 -1。"""
        return self._revision

    def reset(self) -> None:
        """清空进程内缓存并把修订号置 -1（测试隔离与 `bump_revision` 后失效）。"""
        self._revision = -1
        self._role_modules = {}
        self._members = {}
        self._loaded = False

    async def _read_revision(self, db) -> int:
        """读当前权限版本号；**读不到就抛错**，不得当成「和缓存一致」。

        契约 §5.5.4：权限缓存无法核验 / 版本读取失败时必须 fail closed，不能回退到
        旧角色动作。所以这里不做 `except → -1` 的降级（那样会让 `ensure_fresh()`
        拿陈旧矩阵继续放行）。
        """
        return await current_revision(db)

    async def _load_rows(self, db) -> tuple[dict[str, frozenset[str]], dict[tuple[str, str], dict[str, frozenset[str]]]]:
        """读角色模块布尔与 active 空间成员动作（纯读取，不发布到缓存）。"""
        role_rows = await db.fetch_all(
            "SELECT role_key, module_id FROM dfc_role_module WHERE allowed"
        )
        member_rows = await db.fetch_all(
            "SELECT user_id, workspace_id, module_actions FROM dfc_workspace_member"
            " WHERE status = 'active'"
        )
        role_modules: dict[str, set[str]] = {}
        for row in role_rows:
            module_id = row["module_id"]
            if module_id in MODULE_INDEX:
                role_modules.setdefault(row["role_key"], set()).add(module_id)
        members: dict[tuple[str, str], dict[str, frozenset[str]]] = {}
        for row in member_rows:
            key = (str(row["user_id"]), str(row["workspace_id"]))
            members[key] = _member_actions(row["module_actions"])
        return (
            {role: frozenset(items) for role, items in role_modules.items()},
            members,
        )

    async def reload(self, db) -> None:
        """整份重载角色布尔与 active 空间成员动作。

        撤权与 `bump_revision()` 同事务提交，因此「行数据和版本号必须属于同一修订」：
        先读版本号、再读行、再读版本号，前后一致才发布；否则重试（缓存窗口内不允许
        把旧矩阵标成新修订，那会让撤权后仍按旧权限放行）。
        """
        for _ in range(_RELOAD_ATTEMPTS):
            before = await self._read_revision(db)
            role_modules, members = await self._load_rows(db)
            after = await self._read_revision(db)
            if before != after:
                continue
            self._role_modules = role_modules
            self._members = members
            self._revision = after
            self._loaded = True
            return
        # 加载期间修订号持续变化：不发布半新半旧的快照，让调用方 fail closed
        self.reset()
        raise PermissionSnapshotUnstable(
            "权限快照加载期间修订号持续变化，拒绝发布可能陈旧的权限矩阵"
        )

    async def ensure_fresh(self, db) -> bool:
        """每请求调用：修订号不一致或缓存为空时先重载再判定。

        返回是否发生了重载（调用方据此决定要不要重算撤权后的订阅/视图）。
        """
        current = await self._read_revision(db)
        if self._loaded and self._revision == current:
            return False
        await self.reload(db)
        return True

    def modules_of(self, role_key: str) -> frozenset[str]:
        return self._role_modules.get(role_key, frozenset())

    def member_actions(self, user_id: Any, workspace_id: Any) -> dict[str, frozenset[str]] | None:
        """该账号在该空间的模块动作；非 active 成员（或未知）返回 None。"""
        if user_id is None or workspace_id is None:
            return None
        return self._members.get((str(user_id), str(workspace_id)))


_GATE = PermissionGate()


def gate() -> PermissionGate:
    """进程内唯一的权限缓存实例。"""
    return _GATE


def modules_payload() -> list[dict[str, str]]:
    """`GET /permissions` 的 modules 段：17 个模块的稳定 ID、中文名与类型。"""
    return [
        {"id": item.module_id, "label": item.label, "type": item.module_type}
        for item in MODULES
    ]


def platform_policies() -> dict[str, str]:
    """平台固定政策的只读快照（前端展示「只读 / 仅 SUPER」用）。"""
    return dict(PLATFORM_POLICY)


def space_action_catalogue() -> dict[str, list[str]]:
    """8 个业务模块的动作词表快照（前端配置成员动作时的选项来源）。"""
    return {module_id: list(actions) for module_id, actions in SPACE_ACTIONS.items()}
