"""跨空间引用的冻结期复验（A13/P1，设计 2026-12-05；接口契约 §9.9.2）。

**判据是「目标空间权限 + 引用/对象存活」，不是「源空间身份」。** 依据：

* 架构设计 `:178`（§2.6）：「既有引用是仅限该目标空间/资产版本的持久能力，分类
  改名、移动及关闭共享不撤销它，后续 build/publish/execute 不再检查源分类共享
  或要求调用人加入源空间；仍验证目标模块/成员/动作、引用自身状态及源未删除。」
* 接口契约 `:1594` 的「源成员 read/use 或分类共享」只对**首次建立**引用生效，
  执行点是 `workspace/reference.py::create_reference`；`:1596` 明写后续「不再重验
  源共享开关或源成员；仍重验调用者目标模块/成员/动作、引用 active、源资产未删除、
  版本存在且契约兼容」。
* 可观测性 `:248`、测试与验收 `:404`（W-DURABLE-SHARED-REFERENCE）与 `:303`
  （W-CROSS-DIRECTION-REFERENCE）与上面同一口径。

A13 之前的本文件（缺口 B 补丁）在冻结期又查了一遍**两侧** active 成员与源模块
`read`，于是「目标空间里的成员能建引用、却用不了自己空间的已发布资产」——正是
A13 要修的那条 P1。现在源空间身份只在**建引用**时参与判定，冻结期不再回看。

**引用已经固化了必要内容**：`dfc_workspace_reference` 一行固定
`source_workspace_id + source_asset_kind + source_asset_id + source_version_id`
（精确不可变版本）与建引用时的 `source_contract_hash`（`workspace/contract.py` 对
版本行不可变列求的 SHA-256）。冻结期因此不需要源空间的任何身份，只需要拿这份冻结
身份核对「引用还在、源资产没删、版本还在且内容没变」。

**顺序即语义。** 先看引用状态（`revoked` → 409，撤销后新操作不得解析），再看调用者
在**目标空间**的权限（→ 403；先判权限，避免向无权者泄露源空间存在性），最后核对
源资产/版本存活与契约（→ 409）。错误码仍用已注册的 `workspace.reference_in_use`
（`dfc/common/errors.py:217`）与 `auth.forbidden`，不新造码。

**判据只按本次冻结实际用到的 `(kind, asset_id)` 集合做**（lead m00601 裁定 (ii)）
不退化成「该空间全部 active 引用」——那会把与本次构建无关的历史引用变成发布阻塞。

**归档的源空间不再拦。** 设计 `:178`/`:248` 明写源空间归档不撤销既有引用；只有
「源空间被删除」「源资产被删除」「版本没了或内容变了」才让引用不可解析。

**目标模块由调用点声明。** 引用行没有记录 `target_module`，冻结期由调用点传入本次
消费它的模块与动作（模型发布 → `model`/`publish`，流程冻结 → `flow`/`publish`，
触发执行 → `flow`/`use`），判定走 `perm.assert_space`（super 按平台身份放行，普通
账号要 active 成员 + 该模块动作）。未声明模块时退化成「目标空间 active 成员」，这样
`exec/execution.py` 的重试/补数路径（不在本次改动范围）不会因为多出模块动作要求而
被误拒。
"""

from __future__ import annotations

import json
import logging
from typing import Any, Iterable, Sequence

from dfc.common.errors import ApiError
from dfc.services.auth import perm
from dfc.services.workspace import contract as contract_service
from dfc.services.workspace import reference, scope

log = logging.getLogger(__name__)

#: 一条 usage = (资产类, 资产 id)；只认 `scope.ASSET_READ_ACTIONS` 里有的类
Usage = tuple[str, str]

#: 引用行（含已撤销行——撤销是墓碑，`state` 才是结论）。带上冻结的版本与合约摘要：
#: 冻结期核对的就是这两列，不再回源空间查身份。
_REFERENCE_SQL = (
    "SELECT id, source_workspace_id, source_asset_kind, source_asset_id, "
    "source_version_id, source_contract_hash, state, revision "
    "FROM dfc_workspace_reference "
    "WHERE target_workspace_id = %s AND source_asset_kind = %s AND source_asset_id = %s "
    "ORDER BY created_at, id"
)

#: 源业务空间是否还在。**不判 `status`**：归档不撤销既有引用（架构 `:178`、
#: 可观测性 `:248`），只有删除才让引用不可解析。
_SOURCE_WORKSPACE_SQL = "SELECT id FROM dfc_workspace WHERE id = %s AND deleted_at IS NULL"

_FORBIDDEN_TARGET = (
    "当前账号在该业务空间没有「{module}」的「{action}」动作权限，无法使用跨空间引用；"
    "请联系本空间管理员授予对应动作"
)
_REVOKED = (
    "该引用指向的源资产授权已被撤销，不能用于新的构建、发布或执行；"
    "请重新建立引用或改为使用本空间的资产"
)
_SOURCE_GONE = (
    "该引用指向的源业务空间已被删除，不能用于新的构建、发布或执行；请重新选择源资产"
)
_SOURCE_ASSET_GONE = (
    "该引用指向的源资产已被删除，不能用于新的构建、发布或执行；请重新建立引用"
)
_SOURCE_VERSION_GONE = (
    "该引用指向的源版本已不存在，不能用于新的构建、发布或执行；请重新建立引用"
)
_CONTRACT_CHANGED = (
    "该引用指向的源版本内容与建立引用时不一致（契约不兼容），不能用于新的构建、"
    "发布或执行；请重新建立引用"
)


# --------------------------------------------------------------------------- #
# usage 归一化
# --------------------------------------------------------------------------- #
def _text(raw: Any) -> str:
    return str(raw or "").strip()


def _spec_of(node: Any) -> dict[str, Any] | None:
    """模型/流程节点的 spec：优先内存里的 dict，其次 `spec_json` 文本。"""
    if not isinstance(node, dict):
        return None
    spec = node.get("spec")
    if isinstance(spec, dict):
        return spec
    raw = node.get("spec_json")
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
        except (TypeError, ValueError):
            return None
        return parsed if isinstance(parsed, dict) else None
    return spec if isinstance(spec, dict) else None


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


def usages_of_model(nodes: Iterable[Any] | None) -> list[Usage]:
    """模型发布侧：从模型定义的 resource 节点取 `(resource, resource_id)`。

    资源节点把「用哪个私有资源、哪个精确版本」写在 `spec`（`resource_id` +
    `resource_version_id` + `sha256`）。跨空间资源必须在目标模型空间留有指向它的
    精确版本引用（契约 `:1689`），发布时复验这条引用仍 `active`、源资源未删除、
    版本摘要未变——与模型/算子引用同一套判据，不另开一套。
    """
    usages: list[Usage] = []
    for node in nodes or ():
        spec = _spec_of(node)
        if spec is None:
            continue
        resource_id = _text(spec.get("resource_id"))
        if resource_id:
            usages.append(("resource", resource_id))
    return _collect(usages)


# --------------------------------------------------------------------------- #
# 判据
# --------------------------------------------------------------------------- #
async def _assert_target_usable(
    db: Any,
    user: dict[str, Any] | None,
    target: str,
    module: str | None,
    action: str | None,
) -> None:
    """调用者能否在**目标空间**消费这条引用（A13：替代旧的两侧成员 + 源 read）。"""
    if module:
        try:
            perm.assert_space(user, target, module, action or "read")
        except ApiError as exc:
            log.info(
                "引用复验拒绝：用户 %s 在目标空间 %s 缺少 %s/%s（%s）",
                (user or {}).get("id"),
                target,
                module,
                action or "read",
                exc.err,
            )
            raise ApiError(
                "auth.forbidden",
                _FORBIDDEN_TARGET.format(module=module, action=action or "read"),
                data={"module_id": module, "action": action or "read", "workspace_id": target},
            ) from exc
        return
    # 调用点没声明消费模块（例如执行侧重试/补数）：只要求目标空间的 active 成员身份。
    await scope.assert_member(db, user, target)


async def _version_now(
    db: Any, kind: str, asset_id: str, version_id: str
) -> dict[str, Any] | None:
    """按引用冻结的 `(kind, asset_id, version_id)` 取源版本行（不可变列）。"""
    locator = reference.VERSION_LOCATORS.get(kind)
    if locator is None:
        return None
    table, id_column, version_column = locator
    wanted = contract_service.CONTRACT_FIELDS.get(kind, ())
    # 资源版本表没有 status 列（版本行本身不可变），取常量避免 UndefinedColumn。
    columns = ", ".join(
        ("NULL::text AS status" if (name == "status" and kind == "resource") else name)
        for name in wanted
    ) or "NULL::text AS contract_columns"
    return await scope.row(
        db,
        f"SELECT {columns} FROM {table}"
        f" WHERE {id_column} = %s AND {version_column}::text = %s",
        (str(asset_id), str(version_id)),
    )


async def _assert_source_alive(db: Any, row: dict[str, Any]) -> None:
    """源空间未被删除 + 源资产未被删除（设计 `:178`「仍…验证…源未删除」）。"""
    source = _text(row.get("source_workspace_id"))
    if not source or await scope.value(db, _SOURCE_WORKSPACE_SQL, (source,)) is None:
        log.info("引用复验拒绝：源空间 %s 已删除（引用 %s）", source, row.get("id"))
        raise ApiError("workspace.reference_in_use", _SOURCE_GONE)
    kind = _text(row.get("source_asset_kind"))
    asset_id = _text(row.get("source_asset_id"))
    spec = scope.ASSET_KINDS.get(kind)
    if spec is None or not asset_id:
        return
    alive = await scope.value(
        db,
        f"SELECT {spec.id_column} FROM {spec.table}"
        f" WHERE {spec.id_column} = %s AND deleted_at IS NULL",
        (asset_id,),
    )
    if alive is None:
        log.info("引用复验拒绝：源资产 %s/%s 已删除（引用 %s）", kind, asset_id, row.get("id"))
        raise ApiError("workspace.reference_in_use", _SOURCE_ASSET_GONE)


async def _assert_contract_matches(db: Any, row: dict[str, Any]) -> None:
    """版本还在，且内容与建引用时写入的 `source_contract_hash` 一致（契约兼容）。"""
    kind = _text(row.get("source_asset_kind"))
    asset_id = _text(row.get("source_asset_id"))
    version_id = _text(row.get("source_version_id"))
    if not reference.VERSION_LOCATORS.get(kind):
        return
    version = await _version_now(db, kind, asset_id, version_id)
    if version is None:
        log.info(
            "引用复验拒绝：源版本 %s/%s@%s 已不存在（引用 %s）",
            kind, asset_id, version_id, row.get("id"),
        )
        raise ApiError("workspace.reference_in_use", _SOURCE_VERSION_GONE)
    stored = _text(row.get("source_contract_hash"))
    if not stored:
        # 列是后加的（`store/schema/delta.sql:114`）：老行没有摘要时只核对版本存在。
        return
    if contract_service.contract_hash(kind, asset_id, version_id, version) != stored:
        log.info(
            "引用复验拒绝：源版本 %s/%s@%s 契约已变（引用 %s）",
            kind, asset_id, version_id, row.get("id"),
        )
        raise ApiError("workspace.reference_in_use", _CONTRACT_CHANGED)


async def assert_references_usable(
    db: Any,
    user: dict[str, Any] | None,
    target_workspace_id: str | None,
    usages: Sequence[Usage] | Iterable[Any] | None,
    *,
    target_module: str | None = None,
    target_action: str | None = None,
) -> None:
    """在调用者的事务里复验本次冻结用到的跨空间引用（A13：按目标空间权限判定）。

    * 没有 usage、或空间为空 → 直接返回（本空间资产不需要引用）；
    * 某 usage 在该空间没有引用行 → 跳过（说明资产是本空间的，或从未建立引用）；
    * 只有 `revoked`/`invalid` 行 → 409 `workspace.reference_in_use`（已撤销或源资产
      已逻辑删除的引用，后续操作一律不得再解析）；
    * 有 `active` 行 → 目标空间权限（403）+ 源空间/资产/版本存活与契约（409）。

    `target_module` / `target_action` 是本次**消费**这条引用的模块与动作，缺省时
    退化成「目标空间 active 成员」。调用方必须在**同一个事务**里、写入任何冻结产物
    **之前**调用。
    """
    items = _collect(usages)
    target = _text(target_workspace_id)
    if not items or not target:
        return

    checked_target = False
    seen: set[tuple[str, str, str, str]] = set()
    for kind, asset_id in items:
        refs = await scope.rows(db, _REFERENCE_SQL, (target, kind, asset_id))
        if not refs:
            continue
        active = [
            row for row in refs if str(row.get("state") or "") == reference.REFERENCE_ACTIVE
        ]
        if not active:
            log.info(
                "引用复验拒绝：%s/%s 在空间 %s 的引用已撤销或已失效", kind, asset_id, target
            )
            raise ApiError("workspace.reference_in_use", _REVOKED)
        if not checked_target:
            await _assert_target_usable(db, user, target, target_module, target_action)
            checked_target = True
        for row in active:
            key = (
                _text(row.get("source_workspace_id")),
                _text(row.get("source_asset_kind")),
                _text(row.get("source_asset_id")),
                _text(row.get("source_version_id")),
            )
            if key in seen:
                continue
            seen.add(key)
            await _assert_source_alive(db, row)
            await _assert_contract_matches(db, row)
    return None
