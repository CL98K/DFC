"""业务分类（`dfc_asset_classification`）：单层标签，每资产恰一个。

**为什么是「分类」而不是「目录」。** 架构 §9.8 把原来的多层目录换成单层分类：
资产的组织维度只有「业务空间 × 分类」，不建树、不递归，因此不存在「移动子树」
「父目录必须空」这类递归语义——一个资产换分类就是一次单行 UPDATE，权限判定也只
需要「目标分类与资产同空间」。

**为什么分类没有独立权限。** 分类不是权限边界：能不能建/改名由所在空间的模块动作
`category.manage` 决定；`shared`（该分类下已发布资产可被跨空间固定引用看见）只改
可见性、不授予任何动作，因此§9.9.2 只要求 active 成员身份，不要求额外动作。

**删除是硬性的。** 分类被任何资产引用就不能删（409 `category.not_empty`），
不做「挪到默认分类」的隐式兜底——新版没有默认分类，兜底会凭空创造用户没建过的
分类，也会让「删掉这个分类」变成暗中搬运别人资产的批量写。
"""

from __future__ import annotations

from typing import Any, Sequence

from psycopg import errors as pg_errors

from dfc.common.errors import ApiError, bad_param
from dfc.common.ids import new_id
from dfc.common.timeutil import fmt
from dfc.services.auth import audit as audit_service
from dfc.services.auth import perm
from dfc.services.workspace import scope

#: 分类名上限，与空间名同宽（前端共用输入框）。
MAX_NAME_LENGTH = 128
#: `If-Match` 的实体名（强 ETag `"category-<revision>"`）。
ETAG_CATEGORY = "category"
#: 允许 `shared` 的方向：只有算子与模型有「已发布版本可被跨空间引用」的语义。
SHARED_DIRECTIONS = ("operator", "model")
#: 六张带 `category_id` 的资产表（DDL 见 delta.sql `:47`-`:82`）。
ASSET_TABLES = (
    "dfc_datasource",
    "dfc_file_input",
    "dfc_flow",
    "dfc_model",
    "dfc_operator",
    "dfc_resource",
)


def _text(value: Any, *, field: str, max_length: int, required: bool = True) -> str:
    text = "" if value is None else str(value).strip()
    if not text:
        if required:
            raise bad_param(field, "不能为空")
        return ""
    if len(text) > max_length:
        raise bad_param(field, f"长度不能超过 {max_length}")
    return text


def _ts_text(value: Any) -> str:
    return fmt(value) if hasattr(value, "tzinfo") else str(value or "")


def _module_of(workspace: dict[str, Any]) -> str:
    """分类所属模块 = 空间的 `direction`（资产按方向归属模块，§9.9.1）。"""
    return str(workspace.get("direction") or "")


def _payload(found: dict[str, Any]) -> dict[str, Any]:
    revision = int(found.get("revision") or 0)
    return {
        "id": str(found.get("id") or ""),
        "workspace_id": str(found.get("workspace_id") or ""),
        "name": str(found.get("name") or ""),
        "shared": bool(found.get("shared")),
        "revision": revision,
        "etag": scope.etag(ETAG_CATEGORY, revision),
        "created_by": str(found.get("created_by") or ""),
        "created_at": _ts_text(found.get("created_at")),
    }


async def _space(db: Any, user: dict[str, Any] | None, workspace_id: str) -> dict[str, Any]:
    """取可见空间行（不可见一律 404，不泄露名称）。"""
    found = await scope.visible_workspace_row(db, user, str(workspace_id))
    if not str(found.get("direction") or ""):
        found["direction"] = await scope.value(
            db, "SELECT direction FROM dfc_workspace WHERE id = %s", (str(workspace_id),)
        )
    return found


async def category_row(db: Any, workspace_id: str, category_id: str) -> dict[str, Any]:
    found = await scope.row(
        db,
        "SELECT id, workspace_id, name, shared, revision, created_by, created_at"
        " FROM dfc_asset_classification WHERE workspace_id = %s AND id = %s",
        (str(workspace_id), str(category_id)),
    )
    if found is None:
        raise ApiError(
            "category.not_found",
            "该业务分类不存在或已删除（分类不能跨业务空间使用）",
        )
    return found


async def list_categories(
    db: Any,
    user: dict[str, Any] | None,
    workspace_id: str,
    *,
    page: Any = None,
    size: Any = None,
) -> dict[str, Any]:
    """`GET /workspaces/{wid}/categories`：本空间的全部分类。

    分类不是权限边界，active 成员看到的就是全部；不做「按资产可见性裁剪子集」，
    否则空分类在界面上会时隐时现，让人以为分类丢了。
    """
    page_no, page_size = scope.page_args(page, size)
    found = await _space(db, user, str(workspace_id))
    perm.assert_space(user, str(workspace_id), _module_of(found), "read")
    total = int(
        await scope.value(
            db,
            "SELECT count(*) FROM dfc_asset_classification WHERE workspace_id = %s",
            (str(workspace_id),),
        )
        or 0
    )
    lines = await scope.rows(
        db,
        "SELECT id, workspace_id, name, shared, revision, created_by, created_at"
        " FROM dfc_asset_classification WHERE workspace_id = %s"
        " ORDER BY name ASC, id ASC LIMIT %s OFFSET %s",
        (str(workspace_id), page_size, (page_no - 1) * page_size),
    )
    return {
        "items": [_payload(line) for line in lines],
        "total": total,
        "page": page_no,
        "size": page_size,
        "revision": await scope.permission_revision(db),
    }


def _shared_flag(raw: Any, direction: str) -> bool:
    if raw is None:
        return False
    if not isinstance(raw, bool):
        raise bad_param("shared", "只能是 true 或 false")
    if raw and direction not in SHARED_DIRECTIONS:
        raise bad_param(
            "shared",
            "只有算子空间与模型空间的分类可以共享；其他方向的资产没有跨空间引用语义",
        )
    return raw


async def create_category(
    db: Any,
    user: dict[str, Any] | None,
    workspace_id: str,
    payload: dict[str, Any],
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`POST /workspaces/{wid}/categories`（`category.manage` ∩ active 成员）。"""
    found = await _space(db, user, str(workspace_id))
    direction = _module_of(found)
    perm.assert_space(user, str(workspace_id), direction, "category.manage")
    name = _text(payload.get("name"), field="名称", max_length=MAX_NAME_LENGTH)
    shared = _shared_flag(payload.get("shared"), direction)
    if str(found.get("status") or "") != "active":
        raise ApiError("workspace.not_active", "业务空间已归档，不能再新建分类")

    category_id = new_id("ct_")
    try:
        created = await scope.row(
            db,
            "INSERT INTO dfc_asset_classification"
            " (id, workspace_id, name, shared, revision, created_by, created_at)"
            " VALUES (%s, %s, %s, %s, 1, %s, now())"
            " RETURNING id, workspace_id, name, shared, revision, created_by, created_at",
            (
                category_id,
                str(workspace_id),
                name,
                shared,
                str((user or {}).get("id") or ""),
            ),
        )
    except pg_errors.UniqueViolation as exc:
        raise ApiError(
            "category.name_taken", f"该业务空间里已有名为「{name}」的分类"
        ) from exc

    await audit_service.record_for(
        db=None,
        user=user,
        action="新建业务分类",
        target=f"{name}（{category_id}@{workspace_id}）",
        ip=ip,
        conn=db,
    )
    return 201, _payload(dict(created or {"id": category_id, "workspace_id": workspace_id}))


async def update_category(
    db: Any,
    user: dict[str, Any] | None,
    workspace_id: str,
    category_id: str,
    payload: dict[str, Any],
    *,
    if_match: str | None = None,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`PUT /workspaces/{wid}/categories/{cid}`（If-Match；改 `shared` 只需成员身份）。"""
    found = await _space(db, user, str(workspace_id))
    direction = _module_of(found)
    current = await scope.row(
        db,
        "SELECT id, workspace_id, name, shared, revision FROM dfc_asset_classification"
        " WHERE workspace_id = %s AND id = %s FOR UPDATE",
        (str(workspace_id), str(category_id)),
    )
    if current is None:
        raise ApiError("category.not_found", "该业务分类不存在或已删除")
    expected = scope.parse_if_match(if_match, ETAG_CATEGORY)
    scope.require_revision_match(expected, current.get("revision"))

    new_name = current.get("name")
    if "name" in (payload or {}):
        perm.assert_space(user, str(workspace_id), direction, "category.manage")
        new_name = _text(payload.get("name"), field="名称", max_length=MAX_NAME_LENGTH)
    new_shared = bool(current.get("shared"))
    if "shared" in (payload or {}):
        # 只翻共享开关不需要 `category.manage`：它不改变任何人能做的动作，
        # 只影响跨空间引用时该分类下的已发布资产是否可见。
        new_shared = _shared_flag(payload.get("shared"), direction)

    try:
        updated = await scope.row(
            db,
            "UPDATE dfc_asset_classification"
            " SET name = %s, shared = %s, revision = revision + 1,"
            " updated_by = %s, updated_at = now()"
            " WHERE workspace_id = %s AND id = %s"
            " RETURNING id, workspace_id, name, shared, revision, created_by, created_at",
            (
                new_name,
                new_shared,
                str((user or {}).get("id") or ""),
                str(workspace_id),
                str(category_id),
            ),
        )
    except pg_errors.UniqueViolation as exc:
        raise ApiError(
            "category.name_taken", f"该业务空间里已有名为「{new_name}」的分类"
        ) from exc

    if new_shared != bool(current.get("shared")):
        # 共享集合变了，授权快照必须失效（否则引用侧仍按旧可见性放行）。
        await perm.bump_revision(db)
    await audit_service.record_for(
        db=None,
        user=user,
        action="修改业务分类",
        target=f"{new_name}（{category_id}@{workspace_id}）",
        ip=ip,
        conn=db,
    )
    return 200, _payload(dict(updated or current))


async def asset_counts(db: Any, workspace_id: str, category_id: str) -> dict[str, int]:
    """该分类下（未删除）资产计数，0 的不进结果。"""
    counts: dict[str, int] = {}
    for table in ASSET_TABLES:
        raw = await scope.value(
            db,
            f"SELECT count(*) FROM {table}"
            " WHERE workspace_id = %s AND category_id = %s AND deleted_at IS NULL",
            (str(workspace_id), str(category_id)),
        )
        total = int(raw or 0)
        if total:
            counts[table] = total
    return counts


async def delete_category(
    db: Any,
    user: dict[str, Any] | None,
    workspace_id: str,
    category_id: str,
    *,
    if_match: str | None = None,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`DELETE /workspaces/{wid}/categories/{cid}`（If-Match；有资产 409）。"""
    found = await _space(db, user, str(workspace_id))
    perm.assert_space(user, str(workspace_id), _module_of(found), "category.manage")
    current = await scope.row(
        db,
        "SELECT id, name, revision FROM dfc_asset_classification"
        " WHERE workspace_id = %s AND id = %s FOR UPDATE",
        (str(workspace_id), str(category_id)),
    )
    if current is None:
        raise ApiError("category.not_found", "该业务分类不存在或已删除")
    expected = scope.parse_if_match(if_match, ETAG_CATEGORY)
    scope.require_revision_match(expected, current.get("revision"))

    counts = await asset_counts(db, str(workspace_id), str(category_id))
    if counts:
        raise ApiError(
            "category.not_empty",
            "分类下还有资产，删掉会让它们失去归属；先移动或删除这些资产再删分类",
            data={"blockers": counts},
        )

    await scope.row(
        db,
        "DELETE FROM dfc_asset_classification WHERE workspace_id = %s AND id = %s RETURNING id",
        (str(workspace_id), str(category_id)),
    )
    await audit_service.record_for(
        db=None,
        user=user,
        action="删除业务分类",
        target=f"{current.get('name')}（{category_id}@{workspace_id}）",
        ip=ip,
        conn=db,
    )
    return 200, {"id": str(category_id), "workspace_id": str(workspace_id), "deleted": True}


async def assert_target_category(
    db: Any, user: dict[str, Any] | None, workspace_id: str, category_id: str
) -> dict[str, Any]:
    """`POST /assets/move` 的目标分类：必须存在且与资产**同空间**。"""
    return await category_row(db, workspace_id, category_id)
