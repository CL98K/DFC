"""资产业务分类（`dfc_asset_classification`）的归属校验与展示名。

设计取消了「文件夹 / 目录」与全局固定分类：每个业务空间内是**单层业务分类**，六张资产表
（`dfc_datasource` / `dfc_file_input` / `dfc_flow` / `dfc_model` / `dfc_operator` /
`dfc_resource`）的归属列统一是 `category_id`（非空，复合外键指向
`dfc_asset_classification(workspace_id, id)`）。

六个服务各自的入参归一化（必填 / 部分更新）、错误码（不存在 404、跨空间 400）与展示名
补齐都走这里，避免同一套判定被复制六遍后走样。
"""

from __future__ import annotations

from typing import Any, Iterable

from dfc.common.errors import ApiError, bad_param
from dfc.services.workspace import scope

#: 请求体 / 响应里的字段名（客户可见的机器名）。
FIELD = "category_id"
#: 列表项里展示用的分类名。
NAME_FIELD = "category_name"


def require_workspace_id(body: dict[str, Any]) -> str:
    """写路径必须显式给出业务空间（不再有默认空间兜底）。"""
    raw = body.get("workspace_id")
    if not isinstance(raw, str) or not raw.strip():
        raise bad_param("workspace_id", "必须显式指定业务空间")
    return raw.strip()


async def assert_in_workspace(db: Any, workspace_id: str, category_id: str) -> str:
    """分类必须存在且属于该空间：不存在 404，跨空间 400 `common.bad_param`。"""
    found = await scope.row(
        db,
        "SELECT workspace_id FROM dfc_asset_classification WHERE id = %s",
        (category_id,),
    )
    if found is None:
        raise ApiError("category.not_found", f"业务分类不存在：{category_id}")
    if str(found["workspace_id"]) != str(workspace_id):
        raise bad_param(FIELD, "业务分类不属于该业务空间")
    return category_id


async def category_of(
    db: Any, workspace_id: str, raw: Any, *, required: bool
) -> str | None:
    """请求体里的 `category_id` → 可落库的分类 id。

    `required=True`（新建）时缺失即 400；`required=False`（部分更新）时缺失 / 空白返回
    `None`，表示本次不改归属——列非空，旧值一定存在。
    """
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        if required:
            raise bad_param(FIELD, "必须指定业务分类")
        return None
    if not isinstance(raw, str):
        raise bad_param(FIELD, "必须是字符串")
    return await assert_in_workspace(db, workspace_id, raw.strip())


async def names_of(db: Any, category_ids: Iterable[Any]) -> dict[str, str]:
    """分类 id → 名称（列表 / 详情补 `category_name` 用；一次查完，不逐行回查）。"""
    ids = sorted({str(value) for value in category_ids if value})
    if not ids:
        return {}
    rows = await scope.rows(
        db,
        "SELECT id, name FROM dfc_asset_classification WHERE id = ANY(%s)",
        (ids,),
    )
    return {str(row["id"]): str(row["name"]) for row in rows}
