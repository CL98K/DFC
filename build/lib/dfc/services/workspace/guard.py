"""业务空间引用的冻结期复验（接口契约 §9.9.2 `:1588`-`:1591`，架构 `:3096`）。

**这是缺口 B 的补丁模块。** `space.create_reference` 在**建引用**时已经校验过三层
（源资产属主、调用者对源资产的 read、目标方向接受该类资产）；契约还要求
「建立引用和**每次新构建、发布或执行冻结**时」把同一套判据再跑一遍，且
「此约束也适用于 super」。2026-11-28 之前的三条冻结路径（模型发布
`model/publish.py::request_publish`、流程发布 `release.py::_freeze`、执行冻结
`release.py::request_run`）完全没有查 `dfc_workspace_reference`，于是：

* 源空间的成员被移出后，对方仍能靠旧引用继续发布/执行（授权撤销不生效）；
* 引用被撤销（`state='revoked'`）后，新操作照旧解析它，违反 DELETE references 语义；
* super 借用 `scope.is_global` 直接越过了成员关系，与「含 super」的明文相反。

**判据只按本次冻结实际用到的 `(kind, asset_id)` 集合做**（lead m00601 裁定 (ii)）。
不退化成「该空间全部 active 引用」——那会把与本次构建无关的历史引用变成发布阻塞，
是比泄漏更难排查的故障。

**为什么不用 `scope.assert_member`。** 那个函数对 `is_global(role)` 直接 `return`
（super/auditor 放行），而契约要求**含 super** 也要在两侧空间里是 active 成员。
所以这里自己查 `dfc_workspace_member`，只认 `status='active'` 的成员行。

**顺序即语义。** 先看引用状态（revoked → 409，因为「新操作不得解析已撤销引用」），
再看两侧 active 成员（→ 403），最后看源资产方向 read（→ 403）。都用已注册错误码：
`workspace.reference_in_use`（`dfc/common/errors.py:194`）与 `auth.forbidden`，
不新造码（ERR_SPEC 里没有更贴切的）。

**不做的事。** 不校验源资产版本行是否还存在/仍是 published——那是 `space._require_version`
在建立引用时的事，冻结快照本身已经固定了不可变版本身份（「已冻结 execution 按既有
冻结快照继续」）。本模块只回答「这条引用现在还能不能被解析」。
"""

from __future__ import annotations

import logging
from typing import Any, Iterable, Sequence

from dfc.common.errors import ApiError
from dfc.services.auth import perm
from dfc.services.workspace import reference, scope

log = logging.getLogger(__name__)

#: 一条 usage = (资产类, 资产 id)；只认 `scope.ASSET_READ_ACTIONS` 里有的类
Usage = tuple[str, str]

#: 引用行（含已撤销行——撤销是墓碑，`state` 才是结论）
_REFERENCE_SQL = (
    "SELECT id, source_workspace_id, source_asset_kind, source_asset_id, "
    "source_version_id, state, revision FROM dfc_workspace_reference "
    "WHERE target_workspace_id = %s AND source_asset_kind = %s AND source_asset_id = %s "
    "ORDER BY created_at, id"
)

#: 成员关系：只认 `active` 行（`invited`/`disabled` 都不算授权）
_MEMBER_SQL = "SELECT status FROM dfc_workspace_member WHERE workspace_id = %s AND user_id = %s"

#: 成员在该模块的动作配置。复验直接读行而不吃 `perm` 的授权快照：冻结期判据必须反映
#: 提交这一刻库里的事实，缓存慢一拍就会把一个已被收回的权限放过去。
_MEMBER_ACTIONS_SQL = (
    "SELECT module_actions -> %s AS actions FROM dfc_workspace_member"
    " WHERE workspace_id = %s AND user_id = %s AND status = 'active'"
)

#: 源空间状态（不走 `scope.workspace_row`：那里无行会抛 404 `workspace.not_found`，
#: 而这里的语义是「引用不可解析」，应该统一报 409 让调用方去重新建引用）
_SOURCE_STATUS_SQL = "SELECT status FROM dfc_workspace WHERE id = %s AND deleted_at IS NULL"

_FORBIDDEN_MEMBERSHIP = "当前账号不是该业务空间的成员，无法使用跨空间引用；请让空间管理员先把你加为成员"
_FORBIDDEN_READ = "当前账号没有源资产的读取权限，无法使用该跨空间引用；请联系源空间管理员授予对应读取权限"
_REVOKED = "该引用指向的源资产授权已被撤销，不能用于新的构建、发布或执行；请重新建立引用或改为使用本空间的资产"
_SOURCE_GONE = "该引用指向的源业务空间已归档或删除，不能用于新的构建、发布或执行；请重新选择源资产"


# --------------------------------------------------------------------------- #
# usage 归一化
# --------------------------------------------------------------------------- #
def _text(raw: Any) -> str:
    return str(raw or "").strip()


def _collect(raw: Iterable[Any] | None) -> list[Usage]:
    """把各种形状归一成去重后的 `(kind, asset_id)` 列表，丢掉无法识别的项。"""
    found: dict[Usage, None] = {}
    for item in raw or ():
        kind = asset_id = ""
        if isinstance(item, (tuple, list)) and len(item) >= 2:
            kind, asset_id = _text(item[0]), _text(item[1])
        elif isinstance(item, dict):
            kind = _text(item.get("kind") or item.get("asset_kind"))
            asset_id = _text(item.get("asset_id") or item.get("id"))
        elif isinstance(item, str) and ":" in item:
            head, _, tail = item.partition(":")
            kind, asset_id = _text(head), _text(tail)
        if not kind or not asset_id:
            continue
        if kind not in scope.ASSET_READ_ACTIONS:
            log.debug("引用复验跳过未知资产类 %r（资产 %s）", kind, asset_id)
            continue
        found[(kind, asset_id)] = None
    return list(found)


def usages_of_operators(frozen: Iterable[Any] | None) -> list[Usage]:
    """模型发布侧：`model.publish._frozen_candidates` 的 `[{"op": …, "version": …}]`。

    只取算子身份 `(operator, op)`；版本与 `code_sha256` 的存在性校验留在
    `_frozen_candidates` 里（那不是引用校验）。
    """
    usages: list[Usage] = []
    for item in frozen or ():
        op = _text((item or {}).get("op") if isinstance(item, dict) else item)
        if op:
            usages.append(("operator", op))
    return _collect(usages)


def usages_of_snapshot(snapshot: dict[str, Any] | None) -> list[Usage]:
    """流程/执行冻结侧：从冻结快照的 steps 取资产引用。

    快照 `nodes` 里能表达跨空间依赖的字段只有两类（`release._build_snapshot`）：

    * `model_ref` = `"model_id@version"` → `(model, model_id)`；
    * extract/load step 的 `read.ds_id` / `write.ds_id` → `(datasource, ds_id)`。

    快照里没有 operator/resource 的直接 id（算子只以 package 身份出现，资源集由
    执行期 `_freeze_resource_sets` 另算），所以这里不凭空造这两类 usage。
    """
    usages: list[Usage] = []
    for node in (snapshot or {}).get("nodes") or ():
        if not isinstance(node, dict):
            continue
        model_ref = _text(node.get("model_ref"))
        if model_ref:
            model_id = model_ref.partition("@")[0].strip() or model_ref
            usages.append(("model", model_id))
        for field in ("read", "write"):
            block = node.get(field)
            if isinstance(block, dict):
                ds_id = _text(block.get("ds_id"))
                if ds_id:
                    usages.append(("datasource", ds_id))
    return _collect(usages)


# --------------------------------------------------------------------------- #
# 判据
# --------------------------------------------------------------------------- #
async def _member_active(db: Any, workspace_id: str, user_id: str) -> bool:
    status = await scope.value(db, _MEMBER_SQL, (workspace_id, user_id))
    return str(status or "") == "active"


async def _assert_source_usable(
    db: Any, user: dict[str, Any] | None, row: dict[str, Any], target: str
) -> None:
    source = _text(row.get("source_workspace_id"))
    kind = _text(row.get("source_asset_kind"))
    status = await scope.value(db, _SOURCE_STATUS_SQL, (source,))
    if status is None or str(status) != "active":
        raise ApiError("workspace.reference_in_use", _SOURCE_GONE)

    user_id = _text((user or {}).get("id"))
    if not user_id:
        raise ApiError("auth.forbidden", _FORBIDDEN_MEMBERSHIP)
    # 契约明写「含 super」：不走 scope.assert_member，两侧成员关系都要 active 行
    for workspace_id in (target, source):
        if not await _member_active(db, workspace_id, user_id):
            log.info(
                "引用复验拒绝：用户 %s 不是空间 %s 的 active 成员（引用 %s）",
                user_id,
                workspace_id,
                row.get("id"),
            )
            raise ApiError("auth.forbidden", _FORBIDDEN_MEMBERSHIP)

    spec = scope.ASSET_READ_ACTIONS.get(kind)
    if spec is None:
        log.debug("引用 %s 的资产类 %r 没有 read 权限映射，跳过权限位", row.get("id"), kind)
        return
    module_id, action = spec
    if module_id not in perm.role_modules(user):
        raise ApiError("auth.forbidden", _FORBIDDEN_READ)
    actions = await scope.value(db, _MEMBER_ACTIONS_SQL, (module_id, source, user_id))
    if action not in (actions or ()):
        raise ApiError("auth.forbidden", _FORBIDDEN_READ)


async def assert_references_usable(
    db: Any,
    user: dict[str, Any] | None,
    target_workspace_id: str | None,
    usages: Sequence[Usage] | Iterable[Any] | None,
) -> None:
    """在调用者的事务里复验本次冻结用到的跨空间引用。

    * 没有 usage、或空间为空 → 直接返回（本空间资产不需要引用；这是「照常成功」路径）；
    * 某 usage 在该空间没有引用行 → 跳过（说明资产是本空间的，或从未建立引用）；
    * 只有 `revoked` 行 → 409 `workspace.reference_in_use`（撤销后新操作不得解析）；
    * 有 `active` 行 → 校验源空间 status、两侧 active 成员、源资产 read（403）。

    调用方必须在**同一个事务**里、写入任何冻结产物**之前**调用。
    """
    items = _collect(usages)
    target = _text(target_workspace_id)
    if not items or not target:
        return

    for kind, asset_id in items:
        refs = await scope.rows(db, _REFERENCE_SQL, (target, kind, asset_id))
        if not refs:
            continue
        active = [row for row in refs if str(row.get("state") or "") == reference.REFERENCE_ACTIVE]
        if not active:
            log.info("引用复验拒绝：%s/%s 在空间 %s 的引用已撤销", kind, asset_id, target)
            raise ApiError("workspace.reference_in_use", _REVOKED)
        checked: set[tuple[str, str]] = set()
        for row in active:
            source = _text(row.get("source_workspace_id"))
            if source in checked:
                continue
            checked.add(source)
            await _assert_source_usable(db, user, row, target)
    return None
