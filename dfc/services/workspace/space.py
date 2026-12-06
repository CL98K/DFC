"""业务空间 / 成员 / 资产移动（接口契约 §9.9.2）。分类与引用各有自己的模块。

**授权三层，缺一不可。** 处理器上声明的是第一层（`required_perms` 能表达的那些行），
本模块负责剩下两层：`assert_super`（契约里的 `S` 联合断言）、`scope.assert_member`
逐资产操作（`POST /assets/move`）还要按资产类型再查一次对应模块动作——契约
§9.9.1 明确「不能借分类管理动作绕过资产动作权限」。

**为什么归档要暂停 schedule。** 归档后 `assert_member(write=True)` 会挡住新建/编辑/
发布/触发，但定时器不经过 HTTP，没人拦它。所以归档必须在同一个事务里把该空间的
全部 `dfc_schedule` 停掉并写 `paused_reason='workspace_archived'`，否则归档几分钟后
计划照跑，状态机形同虚设。重新 active **不自动启用旧计划**（§9.9.2）——被停的计划
要人再确认一次，这是有意的。

**revision 有两套，别混。** `dfc_workspace.revision` 管空间头（name/remark/status），
`dfc_workspace.member_revision` 管成员集合。合成一个的话「改空间名」会让所有成员
编辑请求 409，反之亦然。

**分类是单层的。** 每个业务空间一套自己的分类（`dfc_asset_classification`），没有
父子层级、也没有「全局固定分类」：资产的 `category_id` 非空且必须属于同一空间，
所以「分类里还有资产」就删不掉（`category.not_empty`）——删除被迫成为
一次显式搬迁，而不是把资产连带清掉。
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any

from psycopg import errors as pg_errors

from dfc.common.errors import ApiError, bad_param
from dfc.common.ids import new_id
from dfc.common.timeutil import fmt, utcnow
from dfc.services import idempotency
from dfc.services.auth import audit as audit_service
from dfc.services.auth import perm
from dfc.services.workspace import deletion_outbox
from dfc.services.workspace import classification
from dfc.services.workspace import reference
from dfc.services.workspace import scope

#: 名称上限（与 `datasource.MAX_NAME_LENGTH` 一致，前端输入框同宽）。
MAX_NAME_LENGTH = 128
#: 备注上限。
MAX_REMARK_LENGTH = 500
#: 单批移动的资产数上限（§9.9.2）。
MAX_MOVE_BATCH = 200

STATUS_ACTIVE = "active"
STATUS_ARCHIVED = "archived"
WORKSPACE_STATUSES = (STATUS_ACTIVE, STATUS_ARCHIVED)

MEMBER_ACTIVE = "active"
MEMBER_REMOVED = "removed"
MEMBER_STATUSES = (MEMBER_ACTIVE, MEMBER_REMOVED)

#: 成员关系说明（`dfc_workspace_member.note`）的长度上限，超长按 400 拒绝。
MEMBER_NOTE_LIMIT = 1000

#: 归档空间时定时器要写的暂停原因（§9.9.2 原文值）。
PAUSED_REASON_ARCHIVED = "workspace_archived"

#: 成员移除前的「负责资产」反查：(表, 归属列)。这些列都是既有 schema 的责任人字段。
#:
#: 注意这些列的**取值语义不统一**（既有实现事实）：`dfc_model.owner` / `dfc_flow.owner` 存的是
#: 账号（`account`），而 `dfc_operator.owner` / `dfc_file_input.owner` / `dfc_datasource.created_by`
#: 存的是用户主键（`dfc_user.id`）。所以 `_member_blockers` 用「id 或 account 任一命中」匹配，
#: 不去逐表硬编码语义——硬编码一旦新增资产表忘了登记，就会静默放走「还有负责资产」的移除。
_OWNED_ASSETS: tuple[tuple[str, str], ...] = (
    ("dfc_model", "owner"),
    ("dfc_flow", "owner"),
    ("dfc_operator", "owner"),
    ("dfc_file_input", "owner"),
    ("dfc_datasource", "created_by"),
    ("dfc_resource", "created_by"),
)

#: 仍在跑的执行状态：永久删除前的清理复核要用它反查「空间里还有活执行」。
_ACTIVE_EXECUTION_STATUSES = ("queued", "running")

#: ETag 实体名（必须与 GET 响应里的 etag 同串，否则前端 CAS 永远对不上）。
ETAG_WORKSPACE = "workspace"
ETAG_MEMBERS = "workspace-members"
#: 八种业务方向（架构 A.1.R `dfc_workspace.direction` 的 CHECK 枚举）。
#:
#: **没有 `general`。** 空间一建出来就有方向，方向决定它能装哪类资产（见
#: `scope.DIRECTION_ASSET_KINDS`）。先建通用空间、以后再归类的模型把方向兼容性
#: 推迟到有资产之后才校验，存量于是塞满跨方向的脏归属；现在方向是创建入参的
#: 必填项，`PUT` 只接受原值回传。`execution_log` / `runtime_monitor` 是纯展示
#: 方向（无资产），与 `lineage` 同类。
WORKSPACE_DIRECTIONS = (
    "datasource",
    "model",
    "operator",
    "lineage",
    "resource",
    "flow",
    "execution_log",
    "runtime_monitor",
)

#: 空间类型：`business` 普通业务空间，`common` 内置公共空间。
#:
#: 只有内置公共空间 `ws_operator_builtin` 是 common——所有模块共用的内置算子集合
#: 落在那里，不属于任何一个方向。客户端指定 common 一律拒绝：「公共」意味着对所有
#: 模块可见，允许自己建一条就等于允许绕过空间边界。
MODULE_TYPES = ("business", "common")
BUILTIN_COMMON_WORKSPACE_ID = "ws_operator_builtin"

#: `module_actions` 的模块维度（接口契约 §9.9.1 的八个业务模块，八个方向模块全在；
#: `lineage` 是只读视图入口，动作集合恒为空；`execution_log` / `runtime_monitor`
#: 同为展示方向，动作按执行冻结的 workspace_id 授权）。
SPACE_MODULES = (
    "datasource",
    "model",
    "operator",
    "resource",
    "flow",
    "lineage",
    "execution_log",
    "runtime_monitor",
)


# --------------------------------------------------------------------------- #
# 内部小工具
# --------------------------------------------------------------------------- #
def _text(value: Any, *, field: str, max_length: int, required: bool = True) -> str:
    """取名称/备注：去首尾空白、限长；`required` 时不允许空串。

    不做隐式 trim 之外的任何「美化」——契约 §9.10.1 对字典值明确说「无隐式 trim」，
    名称沿用同一口径：用户写什么就是什么（首尾空白仍按惯例剥掉）。
    """
    text = "" if value is None else str(value).strip()
    if not text:
        if required:
            raise bad_param(field, "不能为空")
        return ""
    if len(text) > max_length:
        raise bad_param(field, f"长度不能超过 {max_length}")
    return text


def _ts_text(value: Any) -> str:
    """把 `TIMESTAMPTZ` 列转成响应里的时间串。

    迁移 0016 起 `dfc_workspace.created_at` / `dfc_asset_classification.created_at` 是
    `TIMESTAMPTZ`，驱动交回 `datetime`；而 `idempotency._perform` 用
    `jsonx_dumps(result.data)` 落幂等结果，`json.dumps` 不接受 `datetime`——
    不转换就直接 500（实测 `GET /workspaces`、`GET /workspaces/{id}`、
    `PUT /workspaces/{id}` 三处同时炸）。转换口径与 `dfc/services/system/alerts.py`
    的 `_ts_text` 一致：`datetime` 走 `timeutil.fmt`，其余（存量字符串）原样返回。
    """
    if isinstance(value, datetime):
        return fmt(value)
    return str(value or "")


def _workspace_payload(
    found: dict[str, Any],
    *,
    member_count: int | None = None,
    category_count: int | None = None,
    permission_revision: int | None = None,
    counts_visible: bool = False,
) -> dict[str, Any]:
    revision = int(found.get("revision") or 0)
    payload: dict[str, Any] = {
        "id": found["id"],
        "name": found.get("name") or "",
        # 空间头一律带 direction 与 module_type：前者决定客户端去哪个模块入口，后者把
        # 内置公共空间与普通业务空间区分开（§9.9.2 `:1585`-`:1587`）。
        "direction": found.get("direction") or "",
        "module_type": found.get("module_type") or "business",
        "status": found.get("status") or STATUS_ACTIVE,
        "remark": found.get("remark") or "",
        "revision": revision,
        "etag": scope.etag(ETAG_WORKSPACE, revision),
        "created_by": found.get("created_by") or "",
        "created_at": _ts_text(found.get("created_at")),
        "updated_at": _ts_text(found.get("updated_at")),
    }
    if counts_visible:
        # 列表的两列计数（成员数/分类数）都是**按本次授权快照给值**：契约 §9.9.2
        # `:1603` 要求 `category_count` 对无权者为 null（不是 0），且 §9.9.1
        # `:1587` 不让安全详情向非成员泄漏其他空间的计数。前端把 null 显示成
        # 「—」，所以这两个键在列表里恒定存在，值才可能是 null。
        payload["member_count"] = None if member_count is None else int(member_count)
        payload["category_count"] = None if category_count is None else int(category_count)
    else:
        if member_count is not None:
            payload["member_count"] = int(member_count)
        if category_count is not None:
            # 只读加法字段（契约 §9.9.2 `:1603` 已定义，仅列表/我的空间投影携带）：
            # 空间内业务分类数，供空间列表的「分类数」列展示；空空间为 0。
            payload["category_count"] = int(category_count)
    if permission_revision is not None:
        payload["permission_revision"] = int(permission_revision)
    return payload


async def _member_revision(db: Any, workspace_id: str) -> int:
    return int(
        await scope.value(
            db,
            "SELECT member_revision FROM dfc_workspace WHERE id = %s",
            (str(workspace_id),),
        )
        or 0
    )


async def _member_count(db: Any, workspace_id: str) -> int:
    """active 成员数（`removed` 只留审计事实，不计入 member_count）。"""
    return int(
        await scope.value(
            db,
            "SELECT count(*) FROM dfc_workspace_member"
            " WHERE workspace_id = %s AND status = 'active'",
            (str(workspace_id),),
        )
        or 0
    )


async def _require_workspace_row(db: Any, workspace_id: str) -> dict[str, Any]:
    """空间行 + `member_revision`（`scope.workspace_row` 不含这一列）。"""
    found = await scope.workspace_row(db, workspace_id)
    found["member_revision"] = await _member_revision(db, str(workspace_id))
    return found


def _workspace_direction(raw: Any) -> str:
    """解析 `direction`：必须是八个业务方向之一，不接受 `general`（契约 §9.9.2）。

    没有「先不指定、以后再归类」这条路：方向的唯一变化入口是 `PUT`，而且 `PUT` 只
    接受原值回传。要换方向只能新建一个空间、把资产搬过去——方向决定了空间能装哪类
    资产，事后改方向等于让既有资产瞬间越界。
    """
    text = str(raw or "").strip()
    if not text:
        raise ApiError(
            "workspace.direction_invalid",
            "新建业务空间必须指定方向（数据源 / 模型 / 算子 / 血缘 / 资管 / 流程 / 执行日志 / 运行监控）。",
        )
    if text not in WORKSPACE_DIRECTIONS:
        raise ApiError(
            "workspace.direction_invalid",
            f"方向只能是 {'、'.join(WORKSPACE_DIRECTIONS)} 之一。",
        )
    return text


async def _workspace_facets(db: Any, workspace_id: str) -> tuple[str, str]:
    """读一行的 `(direction, module_type)`。

    不用 `scope.workspace_row`：那是共享模块的固定 SELECT 列表，加列会牵动成员/
    删除等多条路径，而这两列只有空间头 DTO 需要。
    """
    found = await scope.row(
        db,
        "SELECT direction, module_type FROM dfc_workspace WHERE id = %s",
        (str(workspace_id),),
    )
    row = found or {}
    return str(row.get("direction") or ""), str(row.get("module_type") or "business")


def _initial_members(raw: Any) -> list[dict[str, Any]]:
    """`POST /workspaces` 的初始成员（契约 §9.9.2 允许同事务显式指定）。

    接受 `[{user_id, module_actions}]`；也接受旧式的纯 id 数组（等价于
    `module_actions={}`）。重复账号折叠、保序。**未给就是空**——不自动全员加入：
    那等于每次建空间都把全公司拉进去，是默认空间时代的回填口径，不能推广。
    """
    if raw in (None, ""):
        return []
    if not isinstance(raw, list):
        raise bad_param("成员", "要按账号一个个选，不能整体传一个值")
    seen: set[str] = set()
    out: list[dict[str, Any]] = []
    for item in raw:
        if isinstance(item, dict):
            user_id = str(item.get("user_id") or "").strip()
            actions = perm.validate_module_actions(item.get("module_actions"))
        else:
            user_id = str(item or "").strip()
            actions = {}
        if not user_id:
            raise bad_param("成员", "名单里不能有空账号；去掉空项后重试")
        if user_id in seen:
            continue
        seen.add(user_id)
        out.append({"user_id": user_id, "module_actions": actions})
    return out


#: 方向 → 该方向对应、成员可配动作的业务模块（与前端 `DIRECTION_ACTION_MODULES` 同口径）。
DIRECTION_MODULES: dict[str, str] = {
    "datasource": "datasource",
    "model": "model",
    "operator": "operator",
    "lineage": "lineage",
    "resource": "resource",
    "flow": "flow",
    "execution_log": "execution_log",
    "runtime_monitor": "runtime_monitor",
}


def creator_module_actions(direction: str) -> dict[str, list[str]]:
    """创建者在该空间里自动获得的动作：本方向对应模块的全部动作。

    建空间的人一定是最先要在这里干活的人（通常就是 SUPER），让他先把自己加进成员
    名单再自己给自己配动作属于纯多余的往返；而「不在册」时连 `GET /workspaces/{id}`
    的 `module_actions` 都是空的。所以创建者在同一事务里直接入册，并拿到本方向模块
    的完整动作词表（其他方向的模块仍为空——空间里没有那类资产）。
    """
    module = DIRECTION_MODULES.get(str(direction or ""), "")
    actions = perm.SPACE_ACTIONS.get(module)
    if not actions:
        return {}
    return {module: list(actions)}


def _module_matrix(user: dict[str, Any] | None, workspace_id: str) -> dict[str, list[str]]:
    """该账号在这个空间里逐模块**实际可做**的动作（`GET /workspaces/{wid}` 用）。

    只回动作名，不回角色名、不回别人的权限——§9.9.1 要求安全详情不含其他空间的
    名称/计数，这条同理。判定完全交给 `perm`：空间动作 = 成员 module_actions ∩
    平台角色，任何在这里重算矩阵的写法都会和 auth 的缓存版本对不上。
    """
    return {
        module: sorted(perm.space_actions(user, workspace_id, module))
        for module in SPACE_MODULES
    }


async def _member_actions(db: Any, workspace_id: str, user_id: str) -> dict[str, list[str]]:
    """读某个成员自己的 `module_actions`（不在册就是空）。"""
    raw = await scope.value(
        db,
        "SELECT module_actions FROM dfc_workspace_member"
        " WHERE workspace_id = %s AND user_id = %s AND status = 'active'",
        (str(workspace_id), str(user_id)),
    )
    if not isinstance(raw, dict):
        return {}
    return {str(key): list(value) for key, value in raw.items()}


# --------------------------------------------------------------------------- #
# 空间
# --------------------------------------------------------------------------- #
#: 能统计空间内分类/成员的动作（契约 §9.9.2 `:1603`）。SUPER 或「对应业务模块开启
#: 且本人有 read/category.manage」才可数该空间全部有效分类；否则给 null（未授权，
#: 不是 0）——0 会被读成「该空间没有分类」，并向无权成员泄漏分类存在性。
_COUNT_ACTIONS = frozenset({"read", "category.manage"})


def _counts_authorized(user: dict[str, Any] | None, found: dict[str, Any]) -> bool:
    """本次授权快照里能否数该空间的分类与成员。

    只读进程内权限缓存（`perm.space_actions` 不查库）：SUPER 得到该模块全部动作，
    审计（AUDITOR）与非成员得到空集，普通成员得到「角色模块 ∧ 成员动作」。空间
    `direction` 与八业务模块一一对应，模块 ID 就是 direction。
    """
    if perm.is_super(user):
        return True
    actions = perm.space_actions(user, found.get("id"), str(found.get("direction") or ""))
    return bool(actions & _COUNT_ACTIONS)


async def list_workspaces(
    db: Any,
    user: dict[str, Any] | None,
    *,
    page: Any = None,
    size: Any = None,
    q: str | None = None,
    status: str | None = None,
    direction: str | None = None,
) -> dict[str, Any]:
    """`GET /workspaces`：只列可见空间。

    契约 §9.9.2 `:1584` 的 `direction` 过滤是**单方向且必填**的：每个模块入口只列本
    模块方向的空间，服务端不做跨方向聚合（否则模块入口会看见不属于它的空间）。
    """
    page_no, page_size = scope.page_args(page, size)
    visible = await scope.member_workspace_ids(db, user)
    if visible is not None and not visible:
        return {"items": [], "total": 0, "page": page_no, "size": page_size}

    # 内置算子库是系统空间（module_type=common），不进普通业务空间列表，SUPER 也不例外；
    # 旧库在 delta 之前没有该列，默认按 business 处理。
    where: list[str] = [
        "deleted_at IS NULL",
        "COALESCE(module_type, 'business') = 'business'",
    ]
    params: list[Any] = []
    if visible is not None:
        where.append("id = ANY(%s)")
        params.append(sorted(visible))
    keyword = (q or "").strip()
    if keyword:
        where.append("name ILIKE %s")
        params.append(f"%{keyword}%")
    wanted = (status or "").strip()
    if wanted:
        if wanted not in WORKSPACE_STATUSES:
            raise bad_param("状态", "只有两种取值：生效中，或已归档")
        where.append("status = %s")
        params.append(wanted)
    # 契约 §9.9.2：省略方向 = 不限方向（业务空间页默认展示全部）；传了就必须是本
    # 模块方向，非法值同样 400。
    wanted_direction = str(direction or "").strip()
    if wanted_direction:
        if wanted_direction not in WORKSPACE_DIRECTIONS:
            raise ApiError(
                "workspace.direction_invalid",
                f"方向只能是 {'、'.join(WORKSPACE_DIRECTIONS)} 之一。",
            )
        where.append("direction = %s")
        params.append(wanted_direction)
    clause = (" WHERE " + " AND ".join(where)) if where else ""

    total = int(
        await scope.value(db, f"SELECT count(*) FROM dfc_workspace{clause}", tuple(params)) or 0
    )
    found = await scope.rows(
        db,
        "SELECT id, name, direction, module_type, status, revision, remark, created_by,"
        " created_at, updated_at"
        f" FROM dfc_workspace{clause}"
        " ORDER BY name ASC, id ASC LIMIT %s OFFSET %s",
        tuple(params) + (page_size, (page_no - 1) * page_size),
    )

    counts: dict[str, int] = {}
    category_counts: dict[str, int] = {}
    ids = [str(item["id"]) for item in found]
    if ids:
        for line in await scope.rows(
            db,
            "SELECT workspace_id, count(*) AS n FROM dfc_workspace_member"
            " WHERE status = 'active' AND workspace_id = ANY(%s) GROUP BY workspace_id",
            (ids,),
        ):
            counts[str(line["workspace_id"])] = int(line["n"] or 0)
        # 分类计数与成员计数同一条 SQL 形态（分组一次算完），不逐空间查（避免 N+1）。
        # dfc_asset_classification 无 deleted_at：删除是物理删除，故无需再过滤。
        for line in await scope.rows(
            db,
            "SELECT workspace_id, count(*) AS n FROM dfc_asset_classification"
            " WHERE workspace_id = ANY(%s) GROUP BY workspace_id",
            (ids,),
        ):
            category_counts[str(line["workspace_id"])] = int(line["n"] or 0)

    revision = await scope.permission_revision(db)
    items: list[dict[str, Any]] = []
    for item in found:
        workspace_id = str(item["id"])
        # 先判本次授权再给计数：无权者的两列都是 null，不能落成 0（契约 `:1603`）。
        authorized = _counts_authorized(user, item)
        items.append(
            _workspace_payload(
                item,
                member_count=counts.get(workspace_id, 0) if authorized else None,
                category_count=category_counts.get(workspace_id, 0) if authorized else None,
                permission_revision=revision,
                counts_visible=True,
            )
        )
    return {"items": items, "total": total, "page": page_no, "size": page_size}


async def create_workspace(
    db: Any,
    user: dict[str, Any] | None,
    payload: dict[str, Any],
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`POST /workspaces`（S + I）。事务由 `idempotency.run` 提供。

    `direction` 必填（八业务方向之一）；`module_type` 只能是 business——common 是内置公共
    空间的专属类型，客户端无法凭空造一个「所有模块都看得见」的空间。
    `members` 可选：契约 §9.9.2 允许「同事务由 S 显式指定初始成员」，每人带自己的
    `module_actions`；**未指定不自动全员加入**。但**创建者始终自动入册**（同一事务），
    并直接获得本方向对应模块的全部动作——建空间的人不需要先把自己加进去、再给自己
    配动作（见 `creator_module_actions`）。
    """
    scope.assert_super(user)
    name = _text(payload.get("name"), field="名称", max_length=MAX_NAME_LENGTH)
    remark = _text(
        payload.get("remark"), field="备注", max_length=MAX_REMARK_LENGTH, required=False
    )
    direction = _workspace_direction(payload.get("direction"))
    module_type = str(payload.get("module_type") or "business").strip()
    if module_type != "business":
        raise bad_param(
            "空间类型",
            "只能新建 business 空间；common 是内置公共空间专用类型，不能由客户端指定。",
        )
    initial_members = _initial_members(payload.get("members"))
    actor_id = str((user or {}).get("id") or "")
    # 创建者在册且拿满本方向动作；显式名单里的同账号以这里为准（避免两行同键）。
    initial_members = [
        {"user_id": actor_id, "module_actions": creator_module_actions(direction)}
    ] + [item for item in initial_members if item["user_id"] != actor_id]

    workspace_id = new_id("ws_")
    try:
        created = await scope.row(
            db,
            "INSERT INTO dfc_workspace"
            " (id, name, direction, module_type, status, revision, created_by,"
            " created_at, remark, member_revision)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, now(), %s, %s)"
            " RETURNING id, name, direction, module_type, status, revision, remark,"
            " created_by, created_at, updated_at",
            (
                workspace_id,
                name,
                direction,
                module_type,
                STATUS_ACTIVE,
                1,
                str((user or {}).get("id") or ""),
                remark,
                1,
            ),
        )
    except pg_errors.UniqueViolation as exc:
        raise ApiError("workspace.name_taken", f"业务空间名称「{name}」已被占用") from exc

    for member in initial_members:
        member_id = member["user_id"]
        account = await scope.row(
            db, "SELECT id, status FROM dfc_user WHERE id = %s", (member_id,)
        )
        if account is None:
            raise bad_param("成员", "名单里有账号不存在（可能已删除）；刷新后重试")
        if str(account.get("status") or "") != "active":
            raise bad_param("成员", "名单里有账号已禁用，不能加入业务空间")
        await scope.row(
            db,
            "INSERT INTO dfc_workspace_member"
            " (workspace_id, user_id, status, revision, added_by, added_at,"
            " updated_by, updated_at, module_actions)"
            " VALUES (%s, %s, %s, 1, %s, now(), %s, now(), %s::jsonb)"
            " ON CONFLICT (workspace_id, user_id) DO NOTHING"
            " RETURNING user_id",
            (
                workspace_id,
                member_id,
                MEMBER_ACTIVE,
                actor_id,
                actor_id,
                json.dumps(member["module_actions"]),
            ),
        )

    permission_revision = await perm.bump_revision(db)
    await audit_service.record_for(
        db=None, user=user, action="新建业务空间", target=f"{name}（{workspace_id}）", ip=ip, conn=db
    )
    # 直接用 RETURNING 的行构造响应：`created_at` 由 DB 生成，本地拼一个空串
    # 会让 201 与随后的 GET 不一致（实测 `created_at: ""`）。
    body = _workspace_payload(
        dict(created or {}),
        member_count=len(initial_members),
        permission_revision=permission_revision,
    )
    return 201, body


async def get_workspace(
    db: Any, user: dict[str, Any] | None, workspace_id: str
) -> dict[str, Any]:
    """`GET /workspaces/{wid}`：空间头 + 成员集合版本 + 本人模块动作。"""
    found = await scope.visible_workspace_row(db, user, workspace_id)
    member_revision = await _member_revision(db, str(found["id"]))
    # `scope.workspace_row` 的列清单里没有 direction/module_type，补一次两列查询，
    # 否则空间详情会缺方向（`_workspace_payload` 不做任何猜测性兜底）。
    found["direction"], found["module_type"] = await _workspace_facets(db, str(found["id"]))
    # 「空间头」指列表项的同一组字段（含 member_count），细节页不能少字段
    body = _workspace_payload(
        found,
        member_count=await _member_count(db, str(found["id"])),
        permission_revision=await scope.permission_revision(db),
    )
    body["member_revision"] = member_revision
    body["member_etag"] = scope.etag(ETAG_MEMBERS, member_revision)
    body["module_actions"] = await _member_actions(
        db, str(found["id"]), str((user or {}).get("id") or "")
    )
    body["effective_actions"] = _module_matrix(user, str(found["id"]))
    return body


async def _busy_reasons(db: Any, workspace_id: str) -> list[str]:
    """归档前检查未解决的跨空间转移 intent（§9.9.2 → `workspace.busy`）。"""
    lines = await scope.rows(
        db,
        "SELECT id FROM dfc_asset_transfer WHERE state = 'planned'"
        " AND (workspace_id_from = %s OR workspace_id_to = %s)",
        (str(workspace_id), str(workspace_id)),
    )
    return [str(item["id"]) for item in lines]


async def update_workspace(
    db: Any,
    user: dict[str, Any] | None,
    workspace_id: str,
    payload: dict[str, Any],
    *,
    if_match: str | None = None,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`PUT /workspaces/{wid}`（S + If-Match + I）。"""
    scope.assert_super(user)
    expected = scope.parse_if_match(if_match, ETAG_WORKSPACE)
    expected_permission = scope.parse_permission_revision(payload)
    await scope.assert_permission_revision(db, expected_permission)

    if "name" in payload:
        name = _text(payload.get("name"), field="名称", max_length=MAX_NAME_LENGTH)
    else:
        name = None
    if "remark" in payload:
        remark = _text(payload.get("remark"), field="备注", max_length=MAX_REMARK_LENGTH, required=False)
    else:
        remark = None
    wanted_status = (str(payload.get("status") or "").strip() or None) if "status" in payload else None
    if wanted_status is not None and wanted_status not in WORKSPACE_STATUSES:
        raise bad_param("状态", "只有两种取值：生效中，或已归档")

    found = await scope.row(
        db,
        "SELECT id, name, direction, module_type, status, revision, remark,"
        " created_by, created_at, updated_at"
        " FROM dfc_workspace WHERE id = %s AND deleted_at IS NULL FOR UPDATE",
        (str(workspace_id),),
    )
    if found is None:
        raise ApiError("workspace.not_found", "业务空间不存在")
    scope.require_revision_match(expected, found["revision"], "workspace.version_conflict")
    if "direction" in payload:
        # 契约 §9.9.2 `:1587`「禁止修改 direction」：方向决定空间能装哪类资产，
        # 事后改等于让既有资产瞬间越界。原值回传视为幂等空操作。
        current_direction = str(found.get("direction") or "")
        if _workspace_direction(payload.get("direction")) != current_direction:
            raise ApiError("workspace.direction_immutable")

    new_status = wanted_status or str(found.get("status") or STATUS_ACTIVE)
    archiving = new_status != str(found.get("status") or STATUS_ACTIVE) and new_status == STATUS_ARCHIVED
    if archiving:
        busy = await _busy_reasons(db, str(workspace_id))
        if busy:
            raise ApiError(
                "workspace.busy",
                "该业务空间还有未解决的跨空间转移，请先完成或撤销",
                data={"transfers": busy},
            )

    next_revision = int(found["revision"] or 0) + 1
    try:
        updated = await scope.row(
            db,
            "UPDATE dfc_workspace SET name = %s, remark = %s, status = %s, revision = %s,"
            " updated_at = now()"
            " WHERE id = %s AND deleted_at IS NULL"
            " RETURNING id, name, direction, module_type, status, revision, remark,"
            " created_by, created_at, updated_at",
            (
                name if name is not None else str(found.get("name") or ""),
                remark if remark is not None else str(found.get("remark") or ""),
                new_status,
                next_revision,
                str(workspace_id),
            ),
        )
    except pg_errors.UniqueViolation as exc:
        # `uq_workspace_name`（迁移 0016）。不兜底就会从 base 的兜底分支冒成 500，
        # 而契约 §9.9.2 要求改名撞名同样是 409 workspace.name_taken。
        raise ApiError(
            "workspace.name_taken",
            f"业务空间名称「{name if name is not None else found.get('name')}」已被占用",
        ) from exc

    paused = 0
    if archiving:
        # 定时器不走 HTTP，只能在这里停（§9.9.2 原文要求同事务暂停并写死因）。
        paused = int(
            await scope.value(
                db,
                "WITH hit AS ("
                " UPDATE dfc_schedule SET enabled = 0, next_run = NULL, paused_reason = %s"
                " WHERE enabled = 1 AND flow_id IN"
                " (SELECT id FROM dfc_flow WHERE workspace_id = %s) RETURNING 1)"
                " SELECT count(*) FROM hit",
                (PAUSED_REASON_ARCHIVED, str(workspace_id)),
            )
            or 0
        )

    permission_revision = await perm.bump_revision(db)
    await audit_service.record_for(
        db=None,
        user=user,
        action="归档业务空间" if archiving else "修改业务空间",
        target=f"{updated.get('name')}（{workspace_id}）",
        ip=ip,
        conn=db,
    )
    body = _workspace_payload(updated or found, permission_revision=permission_revision)
    body["member_revision"] = await _member_revision(db, str(workspace_id))
    if archiving:
        body["paused_schedules"] = paused
    return 200, body


# --------------------------------------------------------------------------- #
# 永久删除（墓碑）
# --------------------------------------------------------------------------- #
#: 删除记录状态（墓碑 `state`）：登记即 pending；门禁复核挡住转 blocked；清理完成
#: 转 completed。契约 `docs/design/接口契约.md:1600` 的 202 枚举只含
#: pending|blocked|unknown —— completed 是终态，只能从 `GET /workspaces/{wid}/deletion`
#: 读到（架构 `数织云DFC架构设计.md:3046` 的墓碑 DDL 也列出 completed）。
DELETION_STATE_PENDING = "pending"
DELETION_STATE_BLOCKED = "blocked"
DELETION_STATE_COMPLETED = "completed"
#: 删除阶段（墓碑 `phase`）：与 state 分开，描述这一步在做什么。
DELETION_PHASE_CLEANING = "cleaning"
DELETION_PHASE_BLOCKED = "blocked"
DELETION_PHASE_COMPLETED = "completed"

#: 完成事件 id 的后缀：同一 operation 的 blocked / completed 两条事件不能共用
#: `event_id`（独立日志按 id 唯一、追加后不可改写，0093 头部注释）。
_COMPLETED_EVENT_SUFFIX = ":completed"


async def _purge_blockers(db: Any, workspace_id: str) -> dict[str, int]:
    """统计挡住永久删除的在线内容（成员/分类/资产）。

    只统计、绝不删除：契约 §9.9.2 明确永久删除不递归清理内容，内容必须由人先
    按各自的动作权限处置（分类删空、资产移走或删除、成员移出）。资产口径与
    `_OWNED_ASSETS` 一致，且只数未逻辑删除的行。
    """
    members = int(
        await scope.value(
            db,
            "SELECT count(*) FROM dfc_workspace_member"
            " WHERE workspace_id = %s AND status = 'active'",
            (str(workspace_id),),
        )
        or 0
    )
    categories = int(
        await scope.value(
            db,
            "SELECT count(*) FROM dfc_asset_classification WHERE workspace_id = %s",
            (str(workspace_id),),
        )
        or 0
    )
    assets = 0
    for table, _owner in _OWNED_ASSETS:
        assets += int(
            await scope.value(
                db,
                f"SELECT count(*) FROM {table} WHERE workspace_id = %s AND deleted_at IS NULL",
                (str(workspace_id),),
            )
            or 0
        )
    return {"members": members, "categories": categories, "assets": assets}


def _purge_refusal(blockers: dict[str, int]) -> ApiError:
    """把「还有什么没清」写成客户能照着做的拒绝（handler-conventions §5）。"""
    parts: list[str] = []
    if blockers.get("members"):
        parts.append(f"{blockers['members']} 位成员")
    if blockers.get("categories"):
        parts.append(f"{blockers['categories']} 个资产分类")
    if blockers.get("assets"):
        parts.append(f"{blockers['assets']} 个资产")
    return ApiError(
        "workspace.not_empty",
        f"该业务空间里还有 {'、'.join(parts)}，所以不能永久删除。"
        "请先把成员移出、把分类里的资产移走或删除，并删掉空分类，再回来重试。",
        data=dict(blockers),
    )


async def _cleanup_blockers(db: Any, workspace_id: str) -> dict[str, int]:
    """清理复核：查「删了会让别人悬空」的在途副作用。

    `_purge_blockers` 只看得到空间内的实体（成员/分类/资产）；
    没释放的 retention pin、还在排队或运行的构建都挂在**别的**表上，照着空间 id
    就不再指向一个存在的归属，所以登记墓碑后再复核一遍，查到就把墓碑记成 blocked。

    只查得到的三类。查不到的（broker 上的队列对象、外部系统里的镜像）不在这里
    硬造，登记在 D-226「门禁范围」的已知未覆盖里。
    """
    key = str(workspace_id)
    transfers = int(
        await scope.value(
            db,
            "SELECT count(*) FROM dfc_asset_transfer"
            " WHERE state = 'planned' AND (workspace_id_from = %s OR workspace_id_to = %s)",
            (key, key),
        )
        or 0
    )
    pins = int(
        await scope.value(
            db,
            "SELECT (SELECT count(*) FROM dfc_file_input_pin p"
            "  JOIN dfc_file_input f ON f.id = p.input_id"
            "  WHERE f.workspace_id = %s AND f.deleted_at IS NULL)"
            " + (SELECT count(*) FROM dfc_resource_version_pin v"
            "  JOIN dfc_resource r ON r.id = v.resource_id"
            "  WHERE r.workspace_id = %s AND r.deleted_at IS NULL)",
            (key, key),
        )
        or 0
    )
    executions = int(
        await scope.value(
            db,
            "SELECT count(*) FROM dfc_execution WHERE workspace_id = %s AND status = ANY(%s)",
            (key, list(_ACTIVE_EXECUTION_STATUSES)),
        )
        or 0
    )
    return {"transfers": transfers, "pins": pins, "executions": executions}


def _cleanup_reasons(blockers: dict[str, int]) -> list[dict[str, Any]]:
    """把清理复核结果写成墓碑的 `blocked_reasons`（jsonb 数组，客户端照着做）。"""
    reasons: list[dict[str, Any]] = []
    if blockers.get("transfers"):
        reasons.append(
            {
                "reason": "active_transfer",
                "count": int(blockers["transfers"]),
                "message": f"还有 {blockers['transfers']} 个未完成的资产转移涉及该空间，"
                "请先等它结束或让它过期后重试永久删除",
            }
        )
    if blockers.get("pins"):
        reasons.append(
            {
                "reason": "retained_pin",
                "count": int(blockers["pins"]),
                "message": f"还有 {blockers['pins']} 个保留 pin 钉住该空间的资产版本，"
                "请等持有方释放（或到期）后重试永久删除",
            }
        )
    if blockers.get("executions"):
        reasons.append(
            {
                "reason": "active_execution",
                "count": int(blockers["executions"]),
                "message": f"该空间还有 {blockers['executions']} 个排队或运行中的构建，"
                "请先等它们结束或取消后重试永久删除",
            }
        )
    return reasons


async def delete_workspace(
    db: Any,
    user: dict[str, Any] | None,
    workspace_id: str,
    *,
    if_match: str | None = None,
    ip: str | None = None,
    idempotency_key: str = "",
    request_hash: str = "",
) -> Any:
    """`DELETE /workspaces/{wid}`（S + If-Match + I）：登记删除意图（墓碑 + outbox）。

    运维 §6.2 `:396`（「PG 原子意图」）要求删除 producer 在同一短 PG 事务里锁空间、
    CAS `workspace_revision`、冻结 tombstone / actor / requested_at / 审计快照与
    唯一 outbox 事件，且**此事务内没有网络 IO**、不得先返回 202 或开始清理。所以
    本函数只做「纯登记」：

    1. 门禁全在登记之前（`_purge_blockers` → `workspace.not_empty`、
       `workspace.reference_in_use`），被挡住时一条墓碑都不留；
    2. 登记墓碑（state=pending、phase=cleaning，重复调用沿用同一条墓碑与
       `operation_id`，并沿用首次的 `requested_by`/`requested_at`）；
    3. 清理复核 `_cleanup_blockers`：有在途副作用就把墓碑记 blocked 并回 202
       blocked（空间不动、不写审计、不 bump 权限版本）；
    4. 同一事务写 outbox 事件（`event_id = operation_id`，冻结
       `previous_revision` / `requested_by` / `requested_at` / `audit_snapshot`）。

    这里**不删除空间、不写成功审计、不 bump 权限版本**。真正可 202 的条件是运维
    §6.2 `:400` 的「独立持久 + 回读校验 + PG CAS 三者完成」：handler 在
    `idempotency.run` 的事务提交之后调 `deletion_outbox.settle_inline`（append →
    回读核对冻结字段/规范 hash/签名/前序/sequence → PG CAS 置 confirmed），确认
    之后才进 `finalize_deletion` 落 `deleted_at`、墓碑 completed、恢复日志三列、
    审计与权限版本。确认失败时墓碑与 outbox 保持 pending（留在库里给后台
    dispatcher 按原 `event_id` 重投），handler 回 503 `common.not_ready`。

    202 的 `state` 只回 pending / blocked（契约 `:1600` 的枚举），completed 这部分
    进度由 `GET /workspaces/{wid}/deletion` 读墓碑给出（架构 `:3046`）；冻结
    （对一切新请求 404）由 `finalize_deletion` 写入 `deleted_at` 生效。
    """
    scope.assert_super(user)
    expected = scope.parse_if_match(if_match, ETAG_WORKSPACE)

    found = await scope.row(
        db,
        "SELECT id, name, direction, status, revision FROM dfc_workspace"
        " WHERE id = %s AND deleted_at IS NULL FOR UPDATE",
        (str(workspace_id),),
    )
    if found is None:
        raise ApiError("workspace.not_found", "业务空间不存在")
    scope.require_revision_match(expected, found["revision"], "workspace.version_conflict")
    # 契约 `:1600`：永久删除 active 与 archived 都可发起（D-228 第 ③ 条），所以不再要求
    # 先归档。受理后在同一事务里原子冻结：墓碑先落库 ⇒ `scope.workspace_row`、列表与
    # 写入路径都过滤 `deleted_at`，该空间对新请求即刻 404、计划与触发都进不来；门禁
    # （`_purge_blockers` / `workspace.reference_in_use` / `_cleanup_blockers`）一条都不放宽。

    blockers = await _purge_blockers(db, str(found["id"]))
    if any(blockers.values()):
        raise _purge_refusal(blockers)

    # 只读引用是别人空间的依赖：删了源空间就会让引用悬空，所以两个方向都拦。
    if await reference.active_reference_count(db, str(found["id"])) > 0:
        raise ApiError(
            "workspace.reference_in_use",
            "还有别的空间以只读引用依赖这个空间（或被它引用），现在不能删除。"
            "请先让对方撤销全部引用，确认没有活动构建后再回来重试。",
        )

    workspace_key = str(found["id"])
    requested_by = str((user or {}).get("id") or "")
    before_revision = int(found["revision"] or 0)
    next_revision = before_revision + 1
    registered_at = utcnow()

    # 先登记墓碑再做清理复核：墓碑是这次删除的唯一持久记录，先落库，被门禁挡住时
    # 才有地方写 blocked 与原因。重复调用（上次被挡住）沿用同一条墓碑与 operation_id，
    # 不新开一条——否则同一个空间会留下互相矛盾的删除记录。
    existing = await scope.row(
        db,
        "SELECT deletion_operation_id, requested_by, requested_at, workspace_revision,"
        " request_hash, state, phase, audit_snapshot FROM dfc_workspace_tombstone"
        " WHERE workspace_id = %s FOR UPDATE",
        (workspace_key,),
    )
    # 冻结值：首次登记时取本次请求的 actor/时间/版本/hash，重复调用一律沿用墓碑里
    # 已有的那几个（运维 `:396`「`operation_id`、`event_id`、workspace_revision、
    # request_hash 与快照从此不可改，重试沿用原意图」）。沿用才让 outbox 的
    # `ON CONFLICT (event_id)` 深度比对在重试时真的相等，journal 也就只会追加一次。
    if existing is None:
        operation_id = new_id("del_")
        frozen_by = requested_by
        frozen_at = registered_at
        frozen_revision = before_revision
        frozen_hash = str(request_hash or "")
        frozen_snapshot: Any = None
    else:
        operation_id = str(existing.get("deletion_operation_id") or "") or new_id("del_")
        frozen_by = str(existing.get("requested_by") or requested_by)
        frozen_at = existing.get("requested_at") or registered_at
        frozen_revision = int(existing.get("workspace_revision") or before_revision)
        frozen_hash = str(existing.get("request_hash") or request_hash or "")
        frozen_snapshot = existing.get("audit_snapshot")
    if isinstance(frozen_snapshot, dict) and frozen_snapshot:
        # 重试：登记快照也沿用墓碑里冻结的那份，不按「此刻」的空间状态重算。
        # 否则登记之后合法发生的状态推进（例如先归档再重试）会把 status 从
        # active 重算成 archived，outbox 的 payload 深比对就判成「同一次删除的
        # 目标状态已变化」并 409——一次已经确认过日志的删除再也接不上。冻结
        # 快照本来就是「重试沿用原意图」（运维 `:396`）的一部分。
        registration = dict(frozen_snapshot)
        registration["operation_id"] = operation_id
    else:
        registration = {
            "workspace_id": workspace_key,
            "workspace_name": str(found.get("name") or ""),
            "direction": str(found.get("direction") or ""),
            "status": str(found.get("status") or ""),
            "workspace_revision": frozen_revision,
            "operation_id": operation_id,
            "requested_by": frozen_by,
            "requested_at": fmt(frozen_at),
        }
    if existing is None:
        await scope.row(
            db,
            "INSERT INTO dfc_workspace_tombstone ("
            " workspace_id, workspace_name, deletion_operation_id, idempotency_key,"
            " request_hash, requested_by, requested_at, workspace_revision, completed_at,"
            " audit_event_id, audit_snapshot, state, phase, revision, updated_at"
            ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, NULL, %s, %s::jsonb, %s, %s, 1, %s)"
            " RETURNING workspace_id",
            (
                workspace_key,
                registration["workspace_name"],
                operation_id,
                str(idempotency_key or ""),
                str(request_hash or ""),
                requested_by,
                registered_at,
                before_revision,
                # `audit_event_id` 自己生成而不取审计返回值——`audit_service.record_for`
                # 是 fire-and-forget（返回 None，id 由库生成），拿不到就不能假装拿到。
                new_id("aud_"),
                json.dumps(registration, ensure_ascii=False),
                DELETION_STATE_PENDING,
                DELETION_PHASE_CLEANING,
                registered_at,
            ),
        )
    else:
        await scope.row(
            db,
            "UPDATE dfc_workspace_tombstone SET state = %s, phase = %s,"
            " blocked_reasons = '[]'::jsonb, revision = revision + 1, updated_at = %s"
            " WHERE workspace_id = %s RETURNING workspace_id",
            (
                DELETION_STATE_PENDING,
                DELETION_PHASE_CLEANING,
                registered_at,
                workspace_key,
            ),
        )

    cleanup = await _cleanup_blockers(db, workspace_key)
    if any(cleanup.values()):
        reasons = _cleanup_reasons(cleanup)
        await scope.row(
            db,
            "UPDATE dfc_workspace_tombstone SET state = %s, phase = %s,"
            " blocked_reasons = %s::jsonb, revision = revision + 1, updated_at = %s"
            " WHERE workspace_id = %s RETURNING revision",
            (
                DELETION_STATE_BLOCKED,
                DELETION_PHASE_BLOCKED,
                json.dumps(reasons, ensure_ascii=False),
                utcnow(),
                workspace_key,
            ),
        )
        # blocked 也是一次「删除意图已受理」，所以同样要落 outbox 并先确认日志：
        # 运维 `:400` 对 202 的要求不分状态。空间一行没动：不 bump 权限版本、
        # 不写成功审计，`revision` 仍是空间头版本。
        await deletion_outbox.enqueue(
            db,
            event_id=operation_id,
            operation_id=operation_id,
            workspace_id=workspace_key,
            workspace_revision=frozen_revision,
            request_hash=frozen_hash,
            event_type=deletion_outbox.EVENT_BLOCKED,
            payload={
                # 意图自己冻结的版本（不是请求到达时的 head）：重试时 head 可能已经
                # 推进（例如登记后先归档），payload 必须与 outbox 里那条仍相等。
                "previous_revision": frozen_revision,
                "requested_by": frozen_by,
                "requested_at": fmt(frozen_at),
                "audit_snapshot": registration,
                "blocked_reasons": reasons,
            },
        )
        data = {
            "workspace_id": workspace_key,
            "operation_id": operation_id,
            "state": DELETION_STATE_BLOCKED,
            "revision": before_revision,
            "status_url": f"/workspaces/{workspace_key}/deletion",
        }
        return idempotency.Result(202, data, pending_event_id=operation_id)

    # 通过清理复核也只是「登记好了、可以派发」：真正落 `deleted_at` 要等日志确认。
    # 同一个 operation 会先后产生 blocked 与 completed 两条事件（0093 头部注释），
    # 而独立日志按 event_id 唯一，所以完成事件另起一个 id，operation_id 仍沿用。
    completed_event_id = _completed_event_id(operation_id)
    await deletion_outbox.enqueue(
        db,
        event_id=completed_event_id,
        operation_id=operation_id,
        workspace_id=workspace_key,
        workspace_revision=frozen_revision,
        request_hash=frozen_hash,
        event_type=deletion_outbox.EVENT_COMPLETED,
        payload={
            # 同 blocked：冻结版本，重试沿用原意图（运维 `:396`）。
            "previous_revision": frozen_revision,
            "requested_by": frozen_by,
            "requested_at": fmt(frozen_at),
            "audit_snapshot": registration,
            "blocked_reasons": [],
        },
    )
    data = {
        "workspace_id": workspace_key,
        "operation_id": operation_id,
        # 202 只回受理态：真实终态（completed）从 GET /deletion 读墓碑。
        "state": DELETION_STATE_PENDING,
        "revision": next_revision,
        "status_url": f"/workspaces/{workspace_key}/deletion",
    }
    return idempotency.Result(202, data, pending_event_id=completed_event_id)


def _completed_event_id(operation_id: str) -> str:
    """完成事件在 outbox / 独立日志里的 id。

    同一次删除意图（`operation_id`）会先后产生 blocked 与 completed 两条事件
    （0093 头部注释），而独立日志按 `event_id` 唯一、追加后不可改写，所以完成
    事件必须另起 id；`operation_id` 仍沿用，冻结的 workspace_revision 与
    request_hash 不变。
    """
    return f"{operation_id}{_COMPLETED_EVENT_SUFFIX}"


def _deletion_failure(message: str) -> ApiError:
    """把删除收尾时的行状态不符统一成「已不存在」（不泄露内部状态机）。"""
    return ApiError("workspace.not_found", message)


async def finalize_deletion(
    db: Any,
    *,
    workspace_id: str,
    operation_id: str,
    workspace_revision: int,
    before_revision: int = 0,
    requested_by: str = "",
    blocked_reasons: Any = None,
    event_id: str = "",
    ip: str | None = None,
    user: dict[str, Any] | None = None,
    drift_evidence: dict[str, Any] | None = None,
) -> bool:
    """日志确认之后才做的收尾：落 `deleted_at`、墓碑 completed、审计、权限版本。

    调用点只有两个，都在独立日志已持久且回读核对通过之后：handler 的
    `deletion_outbox.settle_inline`（同步路径）和后台 `dispatch_once`（补投路径）。
    `operation_id` 与 `workspace_revision` 当 CAS 条件用——冻结状态被改动过就不收尾，
    这条删除留给 quarantine/人工，绝不「无条件 UPDATE」把状态盖过去。

    `drift_evidence` 只给「日志已经确认过这条意图」的收尾路径用（同步重试
    `settle_inline` 与后台对账 `reconcile_confirmed`）。意图登记之后 space 仍可能被
    合法推进（先归档、或上一次收尾被并发改动挡下），此时 head 已经不等于冻结的
    `previous_revision`。**漂移不再被无条件接受**：只有对账在锁内产出的证据链
    （schema `deletion_outbox.DRIFT_EVIDENCE_SCHEMA`）说明「同一 operation、独立日志
    已核验、空间持续冻结、这次推进逐项归因于本次删除」且 `observed_head_revision`
    正是此刻锁内 head 时，才允许以当前 head 收尾；否则拒收，留给隔离/人工核对。
    证据落审计 `change_summary.drift_evidence` 与墓碑 `audit_snapshot.deletion_evidence`，
    意图身份仍由墓碑的 `deletion_operation_id` + 冻结 `workspace_revision` 把住。

    返回 True 表示这次真的完成了收尾；False 表示这个空间早已被收尾过（幂等重放，
    不重复写审计、不重复 bump 权限版本）。
    """
    workspace_key = str(workspace_id)
    found = await scope.row(
        db,
        "SELECT id, name, revision, deleted_at, deletion_operation_id, deletion_phase"
        " FROM dfc_workspace WHERE id = %s FOR UPDATE",
        (workspace_key,),
    )
    if found is None:
        raise _deletion_failure("业务空间不存在")
    already = str(found.get("deletion_operation_id") or "") == str(operation_id) and (
        found.get("deleted_at") is not None
    )
    if already:
        return False
    if str(found.get("deletion_operation_id") or "") not in ("", str(operation_id)):
        raise _deletion_failure("业务空间不存在")
    head_revision = int(found.get("revision") or 0)
    drift_accepted = False
    if before_revision and head_revision != int(before_revision):
        # 漂移不再无条件接受：只认对账在锁内产出的证据链——同一 operation、独立
        # 日志已核验、空间持续冻结、推进逐项可归因，且 observed_head 就是此刻锁内
        # 的 head；任何一项对不上都拒收尾（reconcile 会置 unknown 等人工对账）。
        evidence = drift_evidence or {}
        attribution = evidence.get("attribution") or {}
        if not (
            evidence.get("schema") == deletion_outbox.DRIFT_EVIDENCE_SCHEMA
            and evidence.get("result") == "attributable"
            and int(evidence.get("observed_head_revision") or -1) == head_revision
            and int(evidence.get("frozen_revision") or -1) == int(before_revision)
            and str(evidence.get("operation_id") or "") == str(operation_id)
            and bool(attribution.get("ok"))
            and not attribution.get("blocking")
        ):
            raise _deletion_failure("业务空间版本已推进，且没有可归因到本次删除的证据")
        drift_accepted = True
        before_revision = head_revision

    tomb = await scope.row(
        db,
        "SELECT workspace_name, workspace_revision, state, phase,"
        " blocked_reasons, audit_snapshot, revision"
        " FROM dfc_workspace_tombstone WHERE workspace_id = %s FOR UPDATE",
        (workspace_key,),
    )
    if tomb is None:
        raise _deletion_failure("业务空间不存在")
    if int(tomb.get("workspace_revision") or 0) != int(workspace_revision):
        # 墓碑冻结的版本与本事件不符：说明这条事件不是这次删除意图，拒收尾。
        raise _deletion_failure("业务空间不存在")

    deleted_at = utcnow()
    next_revision = head_revision + 1
    deleted = await scope.row(
        db,
        "UPDATE dfc_workspace SET revision = %s, deleted_at = %s,"
        " deletion_operation_id = %s, deletion_phase = %s,"
        " deletion_requested_by = %s, deletion_revision = 1"
        " WHERE id = %s AND deleted_at IS NULL"
        " RETURNING id, name, revision, deleted_at",
        (
            next_revision,
            deleted_at,
            str(operation_id),
            DELETION_PHASE_COMPLETED,
            str(requested_by or ""),
            workspace_key,
        ),
    )
    if deleted is None:
        return False

    snapshot = dict(tomb.get("audit_snapshot") or {})
    snapshot["workspace_revision"] = next_revision
    snapshot["deleted_at"] = fmt(deleted_at)
    if drift_accepted:
        # 推进证据随墓碑一起落库：保留期清理（purge）在版本差一时只认它。
        snapshot["deletion_evidence"] = drift_evidence
    outbox = await scope.row(
        db,
        "SELECT journal_ref, journal_hash, journaled_at FROM dfc_workspace_deletion_outbox"
        " WHERE event_id = %s",
        (str(event_id or _completed_event_id(operation_id)),),
    )
    await scope.row(
        db,
        "UPDATE dfc_workspace_tombstone SET workspace_name = %s, workspace_revision = %s,"
        " completed_at = %s, audit_snapshot = %s::jsonb, state = %s, phase = %s,"
        " recovery_journal_ref = %s, recovery_journal_hash = %s, recovery_journaled_at = %s,"
        " revision = revision + 1, updated_at = %s"
        " WHERE workspace_id = %s RETURNING revision",
        (
            str(deleted.get("name") or tomb.get("workspace_name") or ""),
            next_revision,
            deleted_at,
            json.dumps(snapshot, ensure_ascii=False),
            DELETION_STATE_COMPLETED,
            DELETION_PHASE_COMPLETED,
            (outbox or {}).get("journal_ref"),
            (outbox or {}).get("journal_hash"),
            (outbox or {}).get("journaled_at"),
            deleted_at,
            workspace_key,
        ),
    )

    # 空间从可见集合里消失会改变成员能看到的东西，按权限变更推进全局版本。
    await perm.bump_revision(db)
    await audit_service.record_for(
        db=None,
        user=user,
        action="永久删除业务空间",
        target=f"{deleted.get('name')}（{workspace_key}）",
        ip=ip,
        conn=db,
        target_kind="workspace",
        target_id=workspace_key,
        before_revision=int(before_revision or head_revision),
        after_revision=next_revision,
        change_summary={
            "deletion_operation_id": str(operation_id),
            "frozen_revision": int(workspace_revision),
            "observed_head_revision": head_revision,
            "evidence_schema": (
                deletion_outbox.DRIFT_EVIDENCE_SCHEMA if drift_accepted else ""
            ),
            "drift_evidence": drift_evidence if drift_accepted else {},
        },
    )
    return True


async def get_deletion(
    db: Any, user: dict[str, Any] | None, workspace_id: str
) -> dict[str, Any]:
    """`GET /workspaces/{wid}/deletion`（S）：只读回报墓碑，不推进、不重试。"""
    scope.assert_super(user)
    # 读墓碑而不是 dfc_workspace：state/phase/blocked_reasons 是删除流程自己的进度，
    # 空间行上没有这几列，之前硬编码成 completed/[] 等于把「还没清理完」也说成完成。
    found = await scope.row(
        db,
        "SELECT workspace_id, deletion_operation_id, workspace_revision, state, phase,"
        " blocked_reasons, revision, updated_at"
        " FROM dfc_workspace_tombstone WHERE workspace_id = %s",
        (str(workspace_id),),
    )
    if found is None:
        raise ApiError("workspace.deletion_not_found", "该业务空间没有永久删除记录")
    reasons = found.get("blocked_reasons") or []
    if not isinstance(reasons, list):
        reasons = [dict(reasons)] if isinstance(reasons, dict) else []
    return {
        "workspace_id": str(found["workspace_id"]),
        "operation_id": str(found.get("deletion_operation_id") or ""),
        "state": str(found.get("state") or DELETION_STATE_PENDING),
        "revision": int(found.get("revision") or 0),
        "workspace_revision": int(found.get("workspace_revision") or 0),
        "phase": str(found.get("phase") or DELETION_PHASE_CLEANING),
        "blocked_reasons": reasons,
        "updated_at": fmt(found["updated_at"]) if found.get("updated_at") else None,
    }


# --------------------------------------------------------------------------- #
# 成员
# --------------------------------------------------------------------------- #
async def list_members(
    db: Any,
    user: dict[str, Any] | None,
    workspace_id: str,
    *,
    page: Any = None,
    size: Any = None,
) -> dict[str, Any]:
    """`GET /workspaces/{wid}/members`（仅 SUPER，§9.9.2）。

    默认只列出**当前还在这个业务空间里的成员**（`status = active`）：移除过的成员
    不再出现在名单里，`total` 也只算在册成员 —— 移除后名单和计数立刻同步缩小
    （现场反馈：移除后仍显示，看起来像没移除成功）。历史留痕在审计里，不在名单里。

    全员名单只对 SUPER 开放：空间详情只给本人 `module_actions`，不枚举全员安全资料。
    """
    scope.assert_super(user)
    found = await _require_workspace_row(db, workspace_id)
    page_no, page_size = scope.page_args(page, size)
    total = int(
        await scope.value(
            db,
            "SELECT count(*) FROM dfc_workspace_member"
            " WHERE workspace_id = %s AND status = %s",
            (str(found["id"]), MEMBER_ACTIVE),
        )
        or 0
    )
    lines = await scope.rows(
        db,
        "SELECT m.user_id, m.status, m.revision, m.note, m.removed_by, m.updated_by,"
        " m.module_actions,"
        " to_char(m.updated_at AT TIME ZONE 'Asia/Shanghai',"
        " 'YYYY-MM-DD HH24:MI:SS') AS updated_at,"
        " to_char(m.added_at AT TIME ZONE 'Asia/Shanghai',"
        " 'YYYY-MM-DD HH24:MI:SS') AS created_at, u.account, u.name, u.role"
        " FROM dfc_workspace_member m LEFT JOIN dfc_user u ON u.id = m.user_id"
        " WHERE m.workspace_id = %s AND m.status = %s"
        " ORDER BY m.added_at ASC, m.user_id ASC LIMIT %s OFFSET %s",
        (str(found["id"]), MEMBER_ACTIVE, page_size, (page_no - 1) * page_size),
    )
    revision = int(found.get("member_revision") or 0)
    items = [
        {
            "user_id": str(line["user_id"]),
            "account": line.get("account") or "",
            "name": line.get("name") or "",
            "status": line.get("status") or MEMBER_REMOVED,
            # 契约 §9.9.2 成员项含 role：平台角色是只读展示，成员关系不改变它
            "role": line.get("role") or "",
            # 生命周期字段：note 是加入/移除说明，removed_by 只在 removed 时有值，
            # updated_by/updated_at 记录最近一次成员关系变更（系统维护，客户端不可写）。
            "note": line.get("note") or "",
            "removed_by": line.get("removed_by") or "",
            "updated_by": line.get("updated_by") or "",
            "updated_at": line.get("updated_at") or "",
            # 成员关系的创建时间就是入册时间 added_at（最近变更另由 updated_at 承载）；
            # 契约 §9.9.2 成员项未列该字段，属加法字段，见差异文档。
            "created_at": line.get("created_at") or "",
            # 本人被授予的模块动作；空字典 = 在册但没有任何模块动作。
            "module_actions": line.get("module_actions") or {},
        }
        for line in lines
    ]
    return {
        "items": items,
        "total": total,
        "page": page_no,
        "size": page_size,
        "revision": revision,
        "etag": scope.etag(ETAG_MEMBERS, revision),
    }


async def _member_blockers(db: Any, workspace_id: str, user_id: str) -> list[str]:
    """移除成员前必须清掉的依赖：负责资产、未完成转移、未完成离职。

    负责资产的归属列语义不统一（见 `_OWNED_ASSETS` 注释）：model/flow 存账号，
    operator/file_input/datasource 存用户主键。这里把两个候选值都带上，任一命中即算负责。
    """
    blockers: list[str] = []
    account = str(
        await scope.value(db, "SELECT account FROM dfc_user WHERE id = %s", (str(user_id),))
        or ""
    )
    # psycopg 把 Python `tuple` 适配成复合类型（record），只有 `list` 才适配成数组，
    # 所以 `= ANY(%s)` 的实参必须是 list，否则报「malformed array literal: "(a,b)"」。
    owners = [str(user_id), account] if account else [str(user_id)]
    for table, column in _OWNED_ASSETS:
        count = int(
            await scope.value(
                db,
                f"SELECT count(*) FROM {table}"
                # psycopg 把 Python 元组适配成数组，`IN %s` 展开不出列表，必须写成 `= ANY(%s)`
                f" WHERE workspace_id = %s AND {column} = ANY(%s) AND deleted_at IS NULL",
                (str(workspace_id), owners),
            )
            or 0
        )
        if count:
            blockers.append(f"{table}:{count}")
    transfer = int(
        await scope.value(
            db,
            "SELECT count(*) FROM dfc_asset_transfer WHERE created_by = %s AND state = 'planned'",
            (str(user_id),),
        )
        or 0
    )
    if transfer:
        blockers.append(f"dfc_asset_transfer:{transfer}")
    offboarding = int(
        await scope.value(
            db,
            "SELECT count(*) FROM dfc_offboarding WHERE user_id = %s AND state <> 'completed'",
            (str(user_id),),
        )
        or 0
    )
    if offboarding:
        blockers.append(f"dfc_offboarding:{offboarding}")
    return blockers


async def put_member(
    db: Any,
    user: dict[str, Any] | None,
    workspace_id: str,
    user_id: str,
    payload: dict[str, Any],
    *,
    if_match: str | None = None,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`PUT /workspaces/{wid}/members/{uid}`（S + If-Match 成员集合 + I）。"""
    scope.assert_super(user)
    expected = scope.parse_if_match(if_match, ETAG_MEMBERS)
    expected_permission = scope.parse_permission_revision(payload)
    await scope.assert_permission_revision(db, expected_permission)

    wanted = str(payload.get("status") or "").strip()
    if wanted not in MEMBER_STATUSES:
        raise bad_param("状态", "只有两种取值：在空间内，或已移除")

    # 模块动作是**完整替换**：省略与空字典等价于「在册但没有任何动作」，契约 §9.9.2
    # 的 PUT 体里它是必填项（`module_actions!`）。
    actions = perm.validate_module_actions(payload.get("module_actions"))

    # note：省略=保留原说明，显式 null / 空串=清空（与账号资料的 null 语义一致）。
    note_given = "note" in payload
    note_text = payload.get("note")
    if note_text is not None:
        if not isinstance(note_text, str):
            raise bad_param("成员说明", "必须是文字，或留空")
        note_text = note_text.strip() or None
        if note_text is not None and len(note_text) > MEMBER_NOTE_LIMIT:
            raise bad_param(
                "成员说明", f"最多 {MEMBER_NOTE_LIMIT} 个字符（当前 {len(note_text)} 个字符）"
            )

    found = await scope.row(
        db,
        "SELECT id, status, revision, member_revision FROM dfc_workspace"
        # 墓碑（`deleted_at` 非空）不算「空间还在」：与 `update_workspace` 同一口径，
        # 永久删除登记之后成员写一律 404，否则 SUPER 还能给已删除的空间加人（审计 S05）。
        " WHERE id = %s AND deleted_at IS NULL FOR UPDATE",
        (str(workspace_id),),
    )
    if found is None:
        raise ApiError("workspace.not_found", "业务空间不存在")
    if str(found.get("status") or "") != STATUS_ACTIVE:
        raise ApiError("workspace.not_active", "业务空间已归档，不能变更成员")
    scope.require_revision_match(expected, found["member_revision"], "workspace.version_conflict")

    account = await scope.row(
        db, "SELECT id, account, name, status FROM dfc_user WHERE id = %s", (str(user_id),)
    )
    if account is None:
        raise bad_param("账号", "这个账号不存在，可能已被删除；刷新名单后重试")
    if str(account.get("status") or "") != "active":
        raise bad_param("账号", "目标账号已禁用，不能加入业务空间")

    if wanted == MEMBER_REMOVED:
        blockers = await _member_blockers(db, str(workspace_id), str(user_id))
        if blockers:
            raise ApiError(
                "workspace.member_in_use",
                "该账号在本空间仍有负责资产或未完成的转移/离职，请先移交",
                data={"blockers": blockers},
            )

    actor_id = str((user or {}).get("id") or "")
    member_row = await scope.row(
        db,
        "INSERT INTO dfc_workspace_member"
        " (workspace_id, user_id, status, revision, added_by, added_at, removed_at,"
        " removed_by, updated_at, updated_by, note, module_actions)"
        " VALUES (%s, %s, %s, 1, %s, now(),"
        " CASE WHEN %s = 'removed' THEN now() ELSE NULL END,"
        " CASE WHEN %s = 'removed' THEN %s ELSE NULL END, now(), %s, %s, %s::jsonb)"
        " ON CONFLICT (workspace_id, user_id) DO UPDATE"
        " SET status = EXCLUDED.status, revision = dfc_workspace_member.revision + 1,"
        " removed_at = CASE WHEN EXCLUDED.status = 'removed' THEN now() ELSE NULL END,"
        " removed_by = CASE WHEN EXCLUDED.status = 'removed'"
        " THEN EXCLUDED.removed_by ELSE NULL END,"
        " updated_at = now(), updated_by = EXCLUDED.updated_by,"
        " note = CASE WHEN %s THEN EXCLUDED.note ELSE dfc_workspace_member.note END,"
        # 移除即清空：留下的动作会在重新加入时变成谁都没批过的历史权限。
        " module_actions = CASE WHEN EXCLUDED.status = 'removed'"
        " THEN '{}'::jsonb ELSE EXCLUDED.module_actions END"
        " RETURNING workspace_id, user_id, status, note, removed_by, updated_by,"
        " module_actions,"
        " to_char(updated_at AT TIME ZONE 'Asia/Shanghai',"
        " 'YYYY-MM-DD HH24:MI:SS') AS updated_at",
        (
            str(workspace_id),
            str(user_id),
            wanted,
            actor_id,
            wanted,
            wanted,
            actor_id,
            actor_id,
            note_text,
            json.dumps(actions),
            note_given,
        ),
    )
    member_revision = int(found["member_revision"] or 0) + 1
    await scope.row(
        db,
        "UPDATE dfc_workspace SET member_revision = %s, updated_at = now()"
        " WHERE id = %s RETURNING member_revision",
        (member_revision, str(workspace_id)),
    )
    permission_revision = await perm.bump_revision(db)
    # masked_summary 只记白名单字段（status/note 里若有敏感字样由 audit 层丢弃）。
    summary = audit_service.masked_summary({"status": wanted, "note": note_text})
    await audit_service.record_for(
        db=None,
        user=user,
        action="添加空间成员" if wanted == MEMBER_ACTIVE else "移除空间成员",
        target=f"{account.get('account')}（{workspace_id}）",
        ip=ip,
        conn=db,
        workspace_id=str(workspace_id),
        target_kind="workspace_member",
        target_id=str(user_id),
        before_revision=int(found["member_revision"] or 0),
        after_revision=member_revision,
        masked_summary=summary,
    )
    written = member_row or {}
    return 200, {
        "workspace_id": str(workspace_id),
        "user_id": str(user_id),
        "status": wanted,
        # 契约 §9.9.2 的成员项也带这四个生命周期字段：移除后名单里不再出现该成员，
        # 客户端要靠这次响应里的 removed_by / updated_at / note 才能说清「谁在什么时候
        # 因为什么移除的」，所以写操作的响应必须原样回传。
        "note": written.get("note") or "",
        "removed_by": written.get("removed_by") or "",
        "updated_by": written.get("updated_by") or "",
        "updated_at": written.get("updated_at") or "",
        # 契约 §9.9.2 的成员项带 module_actions，写操作也要原样回传。
        "module_actions": written.get("module_actions") or {},
        "member_revision": member_revision,
        "etag": scope.etag(ETAG_MEMBERS, member_revision),
        "permission_revision": permission_revision,
    }


# --------------------------------------------------------------------------- #
# 资产移动
# --------------------------------------------------------------------------- #
def _asset_list(raw: Any) -> list[dict[str, Any]]:
    if isinstance(raw, list) and not raw:
        raise bad_param("资产", "至少要移动一个资产")
    if not isinstance(raw, list):
        raise bad_param("资产", "必须是资产列表")
    if len(raw) > MAX_MOVE_BATCH:
        raise ApiError(
            "common.request_too_large",
            f"单批最多 {MAX_MOVE_BATCH} 个资产",
            data={"limit": MAX_MOVE_BATCH},
        )
    out: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for item in raw:
        if not isinstance(item, dict):
            raise bad_param("资产", "每一项都要写清是哪个资产")
        kind = str(item.get("kind") or "").strip()
        if kind not in scope.ASSET_KINDS:
            raise bad_param("资产", f"不支持的资产类型：{kind or '空'}")
        asset_id = str(item.get("id") or "").strip()
        if not asset_id:
            raise bad_param("资产", "每一项都要带资产编号")
        try:
            expected = int(item.get("expected_revision"))
        except (TypeError, ValueError):
            raise bad_param("版本号", "必须是整数") from None
        marker = (kind, asset_id)
        if marker in seen:
            raise bad_param("资产", f"同一资产重复出现：{kind} {asset_id}")
        seen.add(marker)
        out.append({"kind": kind, "id": asset_id, "expected_revision": expected})
    return out


async def _assert_asset_in_workspace(
    db: Any,
    user: dict[str, Any] | None,
    kind: str,
    spec: Any,
    row: dict[str, Any],
    workspace_id: str,
) -> None:
    """`POST /assets/move` 只搬目录：资产必须**已经**在入参空间里。

    契约 §9.9.3 明写「任何资产 `workspace_id` 创建后不可改」，跨空间只能由 S 走
    `/asset-transfers`（新建 id、重建依赖、凭据不复制）。此前这里直接把
    `workspace_id` 覆盖成入参值，等于给了任何持有该类资产 W 的人一条把别人空间
    资产拉进自己空间的路径——见复核缺陷 1。

    非可见空间按「不存在」处理（`<entity>.not_found`），否则「跨空间报 409」本身
    就是存在性泄露；全局身份（super/auditor）能看到源空间，此时报 400 并指向
    正确的端点。
    """
    current = str(row.get("workspace_id") or "")
    if current == workspace_id:
        return
    if not current:
        raise ApiError(spec.not_found, f"{kind} 不存在：{row.get('asset_id')}")
    await scope.visible_workspace_row(db, user, current)
    raise bad_param(
        "资产",
        f"资产 {kind}（{row.get('asset_id')}）属于另一个业务空间，"
        "这里只调整目录；要跨业务空间移动，请用「资产转移」入口（需要更高权限）",
    )


async def move_assets(
    db: Any,
    user: dict[str, Any] | None,
    payload: dict[str, Any],
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`POST /assets/move`（逐资产模块动作 + I，全批同事务）。

    只换分类，不换空间：`workspace_id` 创建后不可变，跨空间只有资产转移一条路。
    锁序固定为 `datasource → file_input → resource → model → flow → operator`，
    保证并发两批移动同一组资产时不会交叉死锁（§9.9.2 要求一致锁序）。
    """
    workspace_id = str(payload.get("workspace_id") or "").strip()
    if not workspace_id:
        raise bad_param("业务空间", "不能为空")
    assets = _asset_list(payload.get("assets"))
    space = await _require_workspace_row(db, workspace_id)
    if str(space.get("status") or "") != STATUS_ACTIVE:
        raise ApiError("workspace.not_active", "业务空间已归档，不能移动资产")

    # 契约 §9.9.1「不能借分类管理动作绕过资产动作权限」：逐类型查该模块的 update，
    # 而不是引用层或空间层的 read。
    for kind in sorted({item['kind'] for item in assets}):
        perm.assert_space(user, workspace_id, reference.ASSET_MODULE[kind], "update")

    await scope.assert_member(db, user, workspace_id, write=True)
    expected_permission = scope.parse_permission_revision(payload)
    await scope.assert_permission_revision(db, expected_permission)

    raw_category = payload.get("target_category_id")
    target_category = str(raw_category).strip() if raw_category not in (None, "") else None
    if target_category:
        await classification.category_row(db, workspace_id, target_category)

    direction, _module_type = await _workspace_facets(db, workspace_id)
    allowed = scope.DIRECTION_ASSET_KINDS.get(direction, ())
    mismatched = [
        {"kind": one["kind"], "id": one["id"]}
        for one in assets
        if one["kind"] not in allowed
    ]
    if mismatched:
        kinds = "、".join(sorted({one["kind"] for one in mismatched}))
        raise ApiError(
            "asset.direction_mismatch",
            f"该业务空间的方向是「{direction}」，不接受 {kinds} 类资产："
            "跨方向请改为建立只读引用，或用「资产转移」复制成新资产",
            data={"workspace_direction": direction, "assets": mismatched},
        )

    order = ("datasource", "file_input", "resource", "model", "flow", "operator")
    moved: list[dict[str, Any]] = []
    for kind in order:
        # 同类型内按 id 排序再加锁：否则两批重叠资产以相反数组顺序进来会交叉等待，
        # 一致锁序（§9.9.1）就成了空话。
        for item in sorted(
            [one for one in assets if one["kind"] == kind], key=lambda one: one["id"]
        ):
            spec = scope.ASSET_KINDS[kind]
            row = await scope.row(
                db,
                f"SELECT {spec.id_column} AS asset_id, workspace_id,"
                f" {spec.revision_column} AS revision, category_id"
                f" FROM {spec.table} WHERE {spec.id_column} = %s AND deleted_at IS NULL"
                " FOR UPDATE",
                (item["id"],),
            )
            if row is None:
                # 契约 §9.9.1 的通用 404 是 `<entity>.not_found`，没有 `common.not_found`。
                raise ApiError(spec.not_found, f"{kind} 不存在：{item['id']}")
            await _assert_asset_in_workspace(db, user, kind, spec, row, workspace_id)
            scope.require_revision_match(
                item["expected_revision"], row["revision"], "common.version_conflict"
            )
            if kind == "file_input":
                # FILE 输入继承源空间（§9.9.2）：源数据源没跟着搬就不许单独跨空间。
                owner_space = await scope.value(
                    db,
                    "SELECT workspace_id FROM dfc_datasource WHERE id ="
                    " (SELECT ds_id FROM dfc_file_input WHERE id = %s)",
                    (item["id"],),
                )
                if str(owner_space or "") != workspace_id:
                    raise ApiError(
                        "asset.in_use",
                        "文件输入跟随其源数据源所在空间，不能单独跨空间移动",
                        data={"kind": kind, "id": item["id"]},
                    )
            if target_category is None:
                # 没给目标分类 = 只校验不搬：仍回读当前分类，免得调用方各自猜。
                updated = dict(row)
            else:
                # 只改分类。`workspace_id` 不在这里写：资产归属创建后不可变（§9.9.3）。
                updated = await scope.row(
                    db,
                    f"UPDATE {spec.table} SET category_id = %s,"
                    f" {spec.revision_column} = {spec.revision_column} + 1"
                    f" WHERE {spec.id_column} = %s"
                    f" RETURNING {spec.id_column} AS asset_id,"
                    f" {spec.revision_column} AS revision, category_id",
                    (target_category, item["id"]),
                )
            moved.append(
                {
                    "kind": kind,
                    "id": item["id"],
                    "category_id": (updated or {}).get("category_id"),
                    "revision": int((updated or {}).get("revision") or 0),
                }
            )

    permission_revision = await perm.bump_revision(db)
    await audit_service.record_for(
        db=None,
        user=user,
        action="移动资产",
        target=f"{len(moved)} 项 → {workspace_id}/{target_category or '原分类'}",
        ip=ip,
        conn=db,
    )
    return 200, {"moved": moved, "permission_revision": permission_revision}

