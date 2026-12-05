"""空间作用域：动作权限 ∩ active 成员身份（契约 §9.9.1）。

**为什么需要这一层。** 契约 §9.9.1 把授权改成两层：先看 12 项动作权限（`perm.can`），
再要求普通/自定义角色的身份同时是该空间的 **active 成员**。`perm.can` 里
`role == "super"` 直接放行、`auditor` 有全局只读，这两条都属于平台身份，不该被
空间成员关系约束；其余角色必须逐空间判定。

**为什么不做成中间件。** 「这个请求的目标空间是哪个」不是路由层面的信息：
`POST /assets/move` 的空间在 body、`GET /resources?workspace_id=` 在查询串、
`GET /executions/{id}` 则要先按执行反查。把它塞进 `prepare()` 只能靠猜路径，
猜错就是越权。因此判定函数放在服务层，由每个服务在拿到 workspace_id 之后调用，
并在同一个事务里重验（§9.9.1 要求「提交前重验权限/成员/CAS/状态」）。

**状态机。** 空间 archived 之后：允许获授权的历史读、审计与 E-W 安全停止，
禁止新建/编辑/发布/新触发（`workspace.not_active`）。这条也在这里判，
因为它和成员判定必须用同一份空间状态，分两处判早晚会漂移。

**连接适配。** 本模块的判定函数既要能在只读路径上接 `Database`（`fetch_one` 等快捷
方法），也要能在 `idempotency.run` 的事务里接 psycopg 连接（只有 `execute` + 游标）。
两套接口由下面的 `row/rows/value` 适配，业务函数不必关心自己拿到的是哪一个。
"""

from __future__ import annotations

from typing import Any, Iterable, Sequence

from dfc.common.errors import ApiError, bad_param
from dfc.common.paging import DEFAULT_PAGE_SIZE, MAX_PAGE_SIZE, parse_paging_values
from dfc.services.auth import perm as perm_module

#: 平台身份：绕过成员关系（super 全局可管，auditor 全局只读）
GLOBAL_ROLES = ("super", "auditor")


def is_global(role: str | None) -> bool:
    """该角色是否不受空间成员关系约束。"""
    return str(role or "") in GLOBAL_ROLES


def assert_super(user: dict[str, Any] | None) -> None:
    """判定契约里的 `S`：动作权限「权限/用户与角色管理」full **且** 账号仍是 super。

    `required_perms` 只能表达前半句——虽然保留组规则禁止自定义角色持有该组，
    auditor 仍会以 `read` 通过读意图。空间创建/归档/成员/移交这类操作不可只靠
    「能读到权限矩阵」放行，所以在服务层叠加后半句（§9.9.1 的 `S` 是联合断言，
    不是第 13 项动作）。
    """
    if str((user or {}).get("role") or "") != "super":
        raise ApiError("auth.forbidden", "该操作仅限内置超级用户")


# --------------------------------------------------------------------------- #
# 连接适配：Database 与事务连接都可用（与 release 服务的 _row/_rows 同形）
# --------------------------------------------------------------------------- #
async def row(source: Any, sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
    if hasattr(source, "fetch_one"):
        return await source.fetch_one(sql, params)
    cursor = await source.execute(sql, params)
    return await cursor.fetchone()


async def rows(source: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    if hasattr(source, "fetch_all"):
        return list(await source.fetch_all(sql, params))
    cursor = await source.execute(sql, params)
    return list(await cursor.fetchall())


async def value(source: Any, sql: str, params: Sequence[Any] = ()) -> Any:
    found = await row(source, sql, params)
    if found is None:
        return None
    return next(iter(found.values()))


# --------------------------------------------------------------------------- #
# 可见性与成员
# --------------------------------------------------------------------------- #
async def member_workspace_ids(db: Any, user: dict[str, Any] | None) -> set[str] | None:
    """可见空间 id 集合；`None` 表示「全部空间」（super / auditor）。

    只算 `status='active'` 的成员行：被移除的成员保留历史行（`status='removed'`），
    那是审计事实，不是访问权。
    """
    if not user:
        return set()
    if is_global(user.get("role")):
        return None
    found = await rows(
        db,
        "SELECT workspace_id FROM dfc_workspace_member"
        " WHERE user_id = %s AND status = 'active'",
        (str(user.get("id") or ""),),
    )
    return {str(item["workspace_id"]) for item in found}


def filter_visible(workspace_ids: set[str] | None, candidate: str) -> bool:
    """`None`（全局身份）恒真；否则要求候选空间在可见集合内。"""
    return workspace_ids is None or candidate in workspace_ids


async def workspace_row(db: Any, workspace_id: str) -> dict[str, Any]:
    """取空间行；不存在抛 `workspace.not_found`（404）。"""
    found = await row(
        db,
        "SELECT id, name, direction, status, revision, remark, created_by, created_at,"
        " updated_at"
        " FROM dfc_workspace WHERE id = %s AND deleted_at IS NULL",
        (str(workspace_id or ""),),
    )
    if found is None:
        raise ApiError("workspace.not_found", "业务空间不存在")
    return found


async def visible_workspace_row(
    db: Any, user: dict[str, Any] | None, workspace_id: str
) -> dict[str, Any]:
    """可见空间行：不存在 → 404；无权 → 同样 404（不暴露「存在但你不能看」）。

    契约 §9.9.1「安全详情不含其他空间名称/计数」，所以无权时不能报 403——
    403 本身就是一条存在性泄露。
    """
    found = await workspace_row(db, workspace_id)
    if is_global((user or {}).get("role")):
        return found
    ids = await member_workspace_ids(db, user)
    if filter_visible(ids, str(found["id"])):
        return found
    raise ApiError("workspace.not_found", "业务空间不存在")


async def assert_member(
    db: Any,
    user: dict[str, Any] | None,
    workspace_id: str,
    *,
    write: bool = False,
) -> None:
    """要求 `user` 是该空间 active 成员；`write=True` 时还要求空间未归档。

    调用点已经过了 `perm.can`（动作权限），这里只补第二层。因此 super/auditor
    按平台身份放行，但**归档空间仍然拒绝写入**——契约 §9.9.1 明确 super
    「仍遵守状态机、安全门禁与审计」，归档是状态机的一部分。
    """
    found = await workspace_row(db, workspace_id)
    if write:
        # 归档与写入的竞争窗口：归档路径先 `SELECT ... FOR UPDATE` 再改状态，
        # 写路径若只做无锁读，就会出现「读到 active → 归档提交 → 本事务写入」，
        # 绕过 §9.9.1「archived 禁新建/编辑/发布/触发」。这里用 `FOR SHARE`
        # 与归档的 `FOR UPDATE` 互斥，同时允许多个写入者并存；锁定读拿到的是
        # 最新已提交版本，所以状态以它为准（而不是先读到的快照）。
        locked = await row(
            db,
            "SELECT id, status FROM dfc_workspace"
            " WHERE id = %s AND deleted_at IS NULL FOR SHARE",
            (str(found["id"]),),
        )
        if locked is not None:
            found = {**found, "status": locked.get("status")}
    if write and str(found.get("status") or "") != "active":
        raise ApiError("workspace.not_active", "业务空间已归档，不能新建或修改内容")
    if is_global((user or {}).get("role")):
        return
    member = await value(
        db,
        "SELECT status FROM dfc_workspace_member"
        " WHERE workspace_id = %s AND user_id = %s",
        (str(found["id"]), str((user or {}).get("id") or "")),
    )
    if str(member or "") != "active":
        raise ApiError("auth.forbidden", "当前账号不是该业务空间的成员")


async def assert_member_of_asset(
    db: Any,
    user: dict[str, Any] | None,
    kind: str,
    asset_id: str,
    *,
    write: bool = False,
) -> str:
    """按资产反查其空间并判成员，返回 space id。

    `kind` 取 `ASSET_KINDS` 的键；表名与主键列由白名单给出，绝不接受调用方拼表名。
    """
    spec = ASSET_KINDS.get(str(kind or ""))
    if spec is None:
        raise ValueError(f"未知资产类型：{kind}")
    space = await value(
        db,
        f"SELECT workspace_id FROM {spec.table} WHERE {spec.id_column} = %s",
        (str(asset_id or ""),),
    )
    if not space:
        raise ApiError(spec.not_found, f"{kind} 不存在")
    await assert_member(db, user, str(space), write=write)
    return str(space)


class AssetKind:
    """一类资产在空间/目录操作里需要的元信息。"""

    __slots__ = ("table", "id_column", "revision_column", "perm", "super_only", "not_found")

    def __init__(
        self,
        table: str,
        *,
        id_column: str = "id",
        revision_column: str = "revision",
        perm: tuple[str, str, str],
        super_only: bool = False,
        not_found: str = "common.bad_param",
    ) -> None:
        self.table = table
        self.id_column = id_column
        self.revision_column = revision_column
        self.perm = perm
        self.super_only = super_only
        #: 该类资产「不存在/不可见」要回的 err。契约 §9.9.1 约定通用 404 用
        #: `<entity>.not_found`（**没有** `common.not_found` 这个码），所以按实体给。
        self.not_found = not_found


def can_asset(user: dict[str, Any] | None, kind: str) -> bool:
    """该类资产的**写**动作权限（`asset.kind` 的 `perm` 行 + maintenance 意图）。

    算子只允许 super（`super_only`）：算子发布是平台级动作，普通角色即使被授予
    「融合模型 / 新建·编辑草稿」也不能借移动之名改动它（§9.9.1 明确目录/移动
    不能绕过资产动作权限）。
    """
    spec = ASSET_KINDS.get(str(kind or ""))
    if spec is None:
        return False
    if spec.super_only:
        return str((user or {}).get("role") or "") == "super"
    group, action, intent = spec.perm
    return perm_module.can(user, group, action, intent)


#: 允许参与目录/空间移动的六类资产（架构 A.1.12）。
#:
#: `revision_column` 的差异是既有 schema 事实：`dfc_model`/`dfc_flow` 没有独立
#: `revision` 列，其 CAS 令牌一直是 `draft_revision`（§9.9.2 只要求「expected_revision」，
#: 具体列由实体决定）。`dfc_operator` 的主键是 `op`（算子全名），不是 `id`。
ASSET_KINDS: dict[str, AssetKind] = {
    "datasource": AssetKind(
        "dfc_datasource",
        perm=("datasource", "datasource.connection.manage", "maintenance"),
        not_found="datasource.not_found",
    ),
    "resource": AssetKind(
        "dfc_resource",
        perm=("resource", "resource.draft.write", "maintenance"),
        not_found="resource.not_found",
    ),
    "model": AssetKind(
        "dfc_model",
        revision_column="draft_revision",
        perm=("model", "model.draft.write", "maintenance"),
        not_found="model.not_found",
    ),
    "flow": AssetKind(
        "dfc_flow",
        revision_column="draft_revision",
        perm=("flow", "flow.draft.write", "maintenance"),
        not_found="flow.not_found",
    ),
    "operator": AssetKind(
        "dfc_operator",
        id_column="op",
        perm=("operator", "operator.code.manage", "maintenance"),
        super_only=True,
        not_found="operator.not_found",
    ),
    "file_input": AssetKind(
        "dfc_file_input",
        perm=("datasource", "datasource.connection.manage", "maintenance"),
        not_found="file_input.not_found",
    ),
}

#: 方向 → 该方向的空间能装哪些资产类（架构 A.1.R 的方向语义）。
#:
#: 空元组 = 纯展示方向（`lineage` 只有血缘图，`execution_log` / `runtime_monitor`
#: 只有日志与监控视角，没有可移动资产）。移动、引用、资产写入都按这张表判定
#: 「资产类是否属于空间方向」，跨方向一律 409 `asset.direction_mismatch`。
DIRECTION_ASSET_KINDS: dict[str, tuple[str, ...]] = {
    "datasource": ("datasource", "file_input"),
    "model": ("model",),
    "operator": ("operator",),
    "lineage": (),
    "resource": ("resource",),
    "flow": ("flow",),
    "execution_log": (),
    "runtime_monitor": (),
}

#: 资产类 → 读它所需的最小模块动作 `(模块, 动作)`（契约 §9.9.1 的 read 位）。
#:
#: `file_input` 归在数据源模块下：它的读权限就是数据源读权限（同一批连接与样例）。
ASSET_READ_ACTIONS: dict[str, tuple[str, str]] = {
    "datasource": ("datasource", "read"),
    "file_input": ("datasource", "read"),
    "resource": ("resource", "read"),
    "model": ("model", "read"),
    "flow": ("flow", "read"),
    "operator": ("operator", "read"),
}

#: 兼容旧名（早期只用于 `assert_member_of_asset` 的表名校验）
ASSET_TABLES = tuple(spec.table for spec in ASSET_KINDS.values())


# --------------------------------------------------------------------------- #
# 权限版本（撤权屏障）
# --------------------------------------------------------------------------- #
async def permission_revision(db: Any) -> int:
    """当前全局权限版本（`dfc_setting.permission_revision`）。

    成员/权限变更都要推进它：HTTP 侧下次鉴权会读到新值，WebSocket 侧据此
    撤销订阅并重算授权快照（§9.9.2「PG 提交是撤权屏障」）。
    """
    raw = await value(db, "SELECT value FROM dfc_setting WHERE key = 'permission_revision'")
    try:
        return int(str(raw or "0").strip() or "0")
    except ValueError:
        return 0


def parse_permission_revision(body: dict[str, Any]) -> int:
    """`expected_permission_revision` 必填（缺失/非法 → 400 `common.bad_param`）。"""
    raw = (body or {}).get("expected_permission_revision")
    if raw is None or isinstance(raw, bool):
        raise bad_param(
            "expected_permission_revision",
            "必须携带上一次读取到的权限版本，用于防止成员变更被覆盖",
        )
    try:
        number = int(raw)
    except (TypeError, ValueError):
        raise bad_param("expected_permission_revision", "应为整数") from None
    if number < 0:
        raise bad_param("expected_permission_revision", "不能为负数")
    return number


async def assert_permission_revision(db: Any, expected: int) -> int:
    """CAS：期望版本与库内不一致 → 409 `permission.version_conflict`。

    文案与 `data.current_revision` 同 `require_revision_match` 口径（契约 §2.2:74-79
    允许冲突回包带当前状态，§5 要求并发提示统一）：客户拿得到「现在是什么版本」，
    复读后可直接重试。这里读得到真实库内值，故总是带上。
    """
    current = await permission_revision(db)
    if int(expected) != current:
        raise ApiError(
            "permission.version_conflict",
            "期间有人改过，请复核后重试",
            data={"current_revision": current},
        )
    return current


# --------------------------------------------------------------------------- #
# 强 ETag / CAS / 分页
# --------------------------------------------------------------------------- #
def etag(entity: str, revision: Any) -> str:
    """强 ETag 文本（`"<entity>-<revision>"`，与 `schedule_etag` 同形）。"""
    return f'"{entity}-{int(revision or 0)}"'


def parse_if_match(if_match: str | None, entity: str) -> int:
    """解析 `If-Match`：缺失 428、格式错 400、返回期望 revision。

    与 `dfc/services/schedule/schedule.py::_parse_if_match` 保持同一套语义，
    便于前端共用一个 CAS 组件。
    """
    text = (if_match or "").strip()
    if not text:
        raise ApiError(
            "common.precondition_required",
            "请先刷新页面读到最新的版本，再重新提交这次修改",
        )
    if text == "*":
        raise bad_param("If-Match", "请原样带上一次读到的版本号，不要用通配符")
    body = text.strip('"')
    prefix = f"{entity}-"
    if not body.startswith(prefix):
        raise bad_param("If-Match", "版本号格式不对，请刷新页面后重新提交")
    try:
        return int(body[len(prefix):])
    except ValueError:
        raise bad_param("If-Match", "版本号格式不对，请刷新页面后重新提交") from None


def require_revision_match(expected: int, actual: Any, err: str = "common.version_conflict") -> None:
    """CAS 不符即抛冲突（默认 409），并把**当前**版本号放进 `data.current_revision`。

    调用方一律在事务里、先 `SELECT ... FOR UPDATE` 拿到 `actual` 再调本函数，所以
    `actual` 就是「锁住之后看到的当前版本」，可以安全回给客户端（契约 §2.2:74-79
    允许并发冲突的 `data.current_revision`）。旧实现恒抛同一句「请重新读取后再提交」、
    `data` 为空，客户端不知道该改成哪个版本号，只能盲重试。
    """
    current = int(actual or 0)
    if int(expected) == current:
        return
    # `actual is None` 表示「实体已不在」（如离职闭包里查不到的行），此时没有可信的
    # 当前版本可回，只改文案、不硬造值。负数是调用方传的「缺失」哨兵，同样不回。
    data = {"current_revision": current} if actual is not None and current >= 0 else None
    raise ApiError(err, "期间有人改过，请复核后重试", data=data)


def page_args(
    page: Any,
    size: Any,
    *,
    default_size: int = DEFAULT_PAGE_SIZE,
    max_size: int = MAX_PAGE_SIZE,
) -> tuple[int, int]:
    """严格分页参数解析（契约 §4.1），与 `dfc.common.paging.parse_paging` 同一套语义。

    非法数字直接 400 `common.bad_param`，**不再静默纠正**：`page=0` 不是「第 1 页」，
    `size=0` 也不是「回落到默认值」。`size` 超上限夹取；`page` 翻过末页由查询层
    返回空 `items`（不是 404）。
    """
    return parse_paging_values(page, size, default_size=default_size, max_size=max_size)


def join_names(items: Iterable[dict[str, Any]], key: str = "name") -> str:
    """把若干行拼成一行逗号分隔文本（错误详情用，不用于正常响应）。"""
    return "、".join(str(item.get(key) or "") for item in items)