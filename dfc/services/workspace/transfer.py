"""跨空间转移 / 责任移交 / 离职移交（接口契约 §9.9.3）。

**为什么是「复制成新 ID」而不是「改 workspace_id」。** 契约 §9.9.3 明确
「任何资产的 `workspace_id` 在创建后不可修改」。跨空间转移因此是**复制**：
在目标空间里新建资产与草稿、用 `id_map` 把闭包内部的引用（流程步骤的
`model_ref` / `read_json.ds_id` / `write_json.ds_id`、资源的 `source_ds_id`）
重新指向新 ID；源空间那一份连同历史、pins、执行记录一概不动
（`source_unchanged: true` 是这一点的对外承诺，不是装饰）。

**闭包必须一次算全。** 只复制用户点名的那几行、把悬空引用留在目标空间，
等于把一个「跑不起来的流程」搬过去；所以 validate 与 apply 都用同一套
`_collect_closure` 展开依赖，闭包上限 200（超过按 `common.request_too_large`）。
依赖取法沿用既有实现事实：流程的依赖是 transform 步骤 `model_ref` 指向的
模型，加上读/写步骤 `read_json`/`write_json` 里的 `ds_id`；资源的依赖是
`source_ds_id`。

**哪些东西不跨空间搬。** 契约逐条点名：源连接的 `cred_cipher` 不复制
（目标空间要重新录凭据）、`dfc_resource.current_version_id` 清空（不把旧发布
版本作为跨空间引用）、流程的 `release` / `dfc_schedule` 不带过去、算子版本的
`published_test_id` 清空、FILE 内容不隐式分发（所以 `file_input` 直接拒绝，
要求先到目标空间重新上传）。

**plan_hash 绑定什么。** `dfc/common/jsonx.py` 的规范 JSON 摘要：规范输入
（mode / 双空间 / 责任接收 / 目标分类）+ 闭包每一项的修订号 + 依赖理由。
故意**不**绑定 `permission_revision`——那个值由 `expected_permission_revision`
单独做 CAS，混进摘要只会让无关的成员变动把计划打成「已失效」。

**离职为什么要同事务做完。** 移交责任、暂停原 owner 的计划、移除成员、禁用
账号、撤会话，任何一步单独提交都会留下「账号已禁用但资产还挂在它名下」这类
中间态；所以全部在 `idempotency.run` 的事务里做，失败整体回滚。

**错误码口径。** 契约 §9.9.3 的三个专用码 `offboarding.plan_stale` /
`offboarding.incomplete` / `offboarding.active_effects` 已登记进
`dfc/common/errors.py::ERR_SPEC` 与 `tests/unit/test_errors.py::CONTRACT_ERRS`
（两者双向全等由单测守住）：

- `offboarding.plan_stale`：读到计划后用户信息 / 闭包 / 权限版本变了；
- `offboarding.incomplete`：负责资产里仍有未安排接收人的项（`data.missing`）；
- `offboarding.active_effects`：仍有未持久隔离的未知效果（`data.blocked_unknown`）；
  **普通排队 / 运行中的执行本身不阻止离职**（契约 `:209`：不因存在普通排队或运行
  中的执行而单独拒绝；活动执行只作为 `data.active_execution_ids` 如实回填给调用方）。

`user.offboarding_required` 仍用于「既有 PUT / DELETE users 不得绕过闭包」
（见 `assert_offboarding_clear`），二者语义不同：前者是专用离职计划校验，
後者是「改账号接口顺手拦下的遗留责任」。
"""

from __future__ import annotations

import json
from typing import Any, Iterable, Sequence

from psycopg.types.json import Jsonb

from dfc.common import jsonx, timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.common.ids import new_id
from dfc.services import setting as setting_service
from dfc.services.auth import audit as audit_service
from dfc.services.auth import perm
from dfc.services.auth import session as session_service
from dfc.services.workspace import scope

#: 转移方式（契约目前只定义这一种；`dfc_asset_transfer.mode` 的 CHECK 也只允许它）。
MODE_COPY_NEW_IDS = "copy_new_ids"
TRANSFER_MODES: tuple[str, ...] = (MODE_COPY_NEW_IDS,)

STATE_PLANNED = "planned"
STATE_APPLIED = "applied"
STATE_EXPIRED = "expired"

#: 依赖闭包上限（契约 §9.9.3 原文「闭包 ≤ 200」）。
MAX_CLOSURE = 200
#: 计划有效期：超过就该重新校验（`transfer.plan_stale`），与 `expires_at` 一致。
PLAN_TTL_SECONDS = 15 * 60
#: 目标空间内自动改名的尝试上限；用完仍撞名才是 `transfer.name_taken`。
MAX_RENAME_ATTEMPTS = 20

#: 离职暂停原 owner 计划时写的暂停原因（契约 §9.9.3 原文值）。
PAUSED_REASON_OFFBOARDED = "owner_offboarded"

#: 账号状态机器值（`dfc_user.status` 存 `active` / `disabled`，响应里才翻中文标签）。
USER_STATUS_ACTIVE = "active"
USER_STATUS_DISABLED = "disabled"

#: 字面状态：`dfc_workspace_member.status`。
MEMBER_ACTIVE = "active"
MEMBER_REMOVED = "removed"

#: 固定锁序（与 `dfc/services/workspace/space.py::move_assets` 同一口径）：
#: 先按实体类型、再按 ID 排，避免两个反向请求互相等锁。
LOCK_ORDER: tuple[str, ...] = (
    "datasource",
    "file_input",
    "resource",
    "model",
    "flow",
    "operator",
)
#: 真正会生成副本的顺序：被引用者先于引用者（流程要等模型/数据源的 id_map）。
COPY_ORDER: tuple[str, ...] = ("datasource", "resource", "model", "operator", "flow")

#: 可以复制到目标空间的资产类型。`file_input` 不在其中：它的内容在对象存储里，
#: 复制行等于让两个空间共享同一份 FILE（契约明令「不隐式跨 space 分发」）。
COPYABLE_KINDS: tuple[str, ...] = ("datasource", "resource", "model", "flow", "operator")

#: 每种资产的「名称列」（`dfc_operator` / `dfc_file_input` 不叫 name）。
_NAME_COLUMN = {"operator": "display_name", "file_input": "filename"}

#: 责任归属列及取值语义。`dfc_model.owner` / `dfc_flow.owner` 存**账号**；
#: 其余存**用户主键**（既有实现事实，见 `space.py::_OWNED_ASSETS` 的注释）。
_OWNER_COLUMNS: dict[str, tuple[str, str]] = {
    "datasource": ("created_by", "id"),
    "resource": ("created_by", "id"),
    "model": ("owner", "account"),
    "flow": ("owner", "account"),
    "operator": ("owner", "id"),
    "file_input": ("owner", "id"),
}

#: 复制出来的新 ID 前缀（沿用各表的既有前缀习惯）。
_COPY_PREFIX = {
    "datasource": "ds_",
    "resource": "rs_",
    "model": "mdl_",
    "flow": "flw_",
    "operator": "op_",
}

#: 执行侧的常量，取自 `dfc/services/exec/execution.py`（`ACTIVE_STATUSES` /
#: `UNSAFE_RECOVERY_STATES`）。这里复制字面量而不是 import，是为了让本模块
#: 不把运行时依赖带进工作空间的导入链；两边同时改动时必须一起改。
_ACTIVE_EXECUTION_STATUSES = ("queued", "running")
_UNSAFE_RECOVERY_STATES = ("blocked_unknown", "unrecoverable")


# --------------------------------------------------------------------------- #
# 入参解析
# --------------------------------------------------------------------------- #
def _require_id(value: Any, field: str) -> str:
    text = "" if value is None else str(value).strip()
    if not text:
        raise bad_param(field, "不能为空")
    return text


def _optional_id(value: Any) -> str | None:
    text = "" if value is None else str(value).strip()
    return text or None


def _parse_mode(payload: dict[str, Any]) -> str:
    raw = payload.get("mode")
    mode = "" if raw is None else str(raw).strip()
    if mode not in TRANSFER_MODES:
        raise ApiError(
            "transfer.invalid_mode",
            f"转移方式不合法，目前只支持 {MODE_COPY_NEW_IDS}",
            data={"allowed": list(TRANSFER_MODES)},
        )
    return mode


def _asset_list(raw: Any) -> list[dict[str, Any]]:
    """解析 `assets: [{kind, id, expected_revision}]`；校验口径与
    `space.py::_asset_list` 保持一致（同一批语义，报错文案也照抄）。"""
    if raw is None or (isinstance(raw, (list, tuple)) and not raw):
        raise bad_param("assets", "至少要转移一个资产")
    if not isinstance(raw, (list, tuple)):
        raise bad_param("assets", "必须是数组")
    if len(raw) > MAX_CLOSURE:
        raise ApiError(
            "common.request_too_large",
            f"单批最多 {MAX_CLOSURE} 个资产",
            data={"limit": MAX_CLOSURE},
        )
    items: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for entry in raw:
        if not isinstance(entry, dict):
            raise bad_param("assets", "每项必须是对象")
        kind = "" if entry.get("kind") is None else str(entry.get("kind")).strip()
        if kind not in scope.ASSET_KINDS:
            raise bad_param("assets", f"不支持的资产类型：{kind or '空'}")
        asset_id = "" if entry.get("id") is None else str(entry.get("id")).strip()
        if not asset_id:
            raise bad_param("assets", "每项必须带 id")
        try:
            expected_revision = int(entry.get("expected_revision"))
        except (TypeError, ValueError) as exc:
            raise bad_param("expected_revision", "必须是整数") from exc
        if expected_revision < 0:
            raise bad_param("expected_revision", "不能为负数")
        if (kind, asset_id) in seen:
            raise bad_param("assets", f"同一资产重复出现：{kind}:{asset_id}")
        seen.add((kind, asset_id))
        items.append({"kind": kind, "id": asset_id, "expected_revision": expected_revision})
    return items


def _json_load(text: Any) -> Any:
    """`read_json` / `write_json` 是 TEXT 列，里面存 JSON 串。"""
    if isinstance(text, (dict, list)):
        return text
    if not isinstance(text, str) or not text.strip():
        return None
    try:
        return json.loads(text)
    except (TypeError, ValueError):
        return None


def _json_dump(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


def _ts_text(value: Any) -> str:
    """`TIMESTAMPTZ` 列驱动交回 `datetime`；直接塞进响应体会让
    `idempotency.jsonx_dumps` 抛 `TypeError` → 500。口径同
    `space.py::_ts_text`。"""
    from datetime import datetime

    if isinstance(value, datetime):
        return timeutil.fmt(value)
    return str(value or "")


# --------------------------------------------------------------------------- #
# 责任接收人 / 目标分类
# --------------------------------------------------------------------------- #
async def _load_user(db: Any, user_id: str, *, for_update: bool = False) -> dict[str, Any]:
    suffix = " FOR UPDATE" if for_update else ""
    found = await scope.row(
        db,
        "SELECT id, account, name, role, dept, status, must_change_password"
        " FROM dfc_user WHERE id = %s" + suffix,
        (str(user_id),),
    )
    if found is None:
        raise ApiError("user.not_found", "账号不存在")
    return found


async def _assert_target_owner(db: Any, target_workspace_id: str, owner_id: str) -> dict[str, Any]:
    """契约：接收人必须**启用**且是目标空间的 **active 成员**，两条都不满足就
    `transfer.owner_ineligible`（不区分是谁的问题，避免泄露账号存在性细节）。"""
    owner = await _load_user(db, owner_id)
    if str(owner.get("status") or "") != USER_STATUS_ACTIVE:
        raise ApiError(
            "transfer.owner_ineligible",
            f"接收账号 {owner['account']} 未启用，不能接收资产责任",
            data={"user_id": str(owner_id)},
        )
    member = await scope.row(
        db,
        "SELECT status FROM dfc_workspace_member WHERE workspace_id = %s AND user_id = %s",
        (str(target_workspace_id), str(owner_id)),
    )
    if member is None or str(member.get("status") or "") != MEMBER_ACTIVE:
        raise ApiError(
            "transfer.owner_ineligible",
            f"接收账号 {owner['account']} 不是目标空间的启用成员",
            data={"user_id": str(owner_id), "workspace_id": str(target_workspace_id)},
        )
    return owner


async def _assert_category(db: Any, workspace_id: str, category_id: str) -> None:
    found = await scope.row(
        db,
        "SELECT id FROM dfc_asset_classification WHERE workspace_id = %s AND id = %s",
        (str(workspace_id), str(category_id)),
    )
    if found is None:
        # 分类按「不存在」处理（报 403 等于确认另一个空间有这个分类）。
        raise ApiError("category.not_found", "业务分类不存在")


async def _lock_workspaces(db: Any, workspace_ids: Iterable[str]) -> dict[str, dict[str, Any]]:
    """双空间按 ID 排序加行锁：锁序固定，两个反向请求不会互相等死。"""
    wanted = sorted({str(item) for item in workspace_ids})
    found = await scope.rows(
        db,
        "SELECT id, name, status, revision FROM dfc_workspace"
        " WHERE id = ANY(%s) AND deleted_at IS NULL ORDER BY id FOR UPDATE",
        (wanted,),
    )
    by_id = {str(item["id"]): item for item in found}
    for workspace_id in wanted:
        if workspace_id not in by_id:
            raise ApiError("workspace.not_found", "业务空间不存在")
    return by_id


# --------------------------------------------------------------------------- #
# 依赖闭包
# --------------------------------------------------------------------------- #
async def _dependencies_of(db: Any, kind: str, asset_id: str) -> list[tuple[str, str, str]]:
    """返回该资产的直接依赖 `[(kind, id, reason)]`。"""
    found: list[tuple[str, str, str]] = []
    if kind == "flow":
        steps = await scope.rows(
            db,
            "SELECT step_id, model_ref, read_json, write_json FROM dfc_flow_step"
            " WHERE flow_id = %s ORDER BY step_id",
            (str(asset_id),),
        )
        for step in steps:
            step_id = str(step.get("step_id") or "")
            model_ref = str(step.get("model_ref") or "").strip()
            if model_ref:
                model_id = model_ref.split("@", 1)[0].strip()
                if model_id:
                    found.append(("model", model_id, f"步骤 {step_id} 引用的融合模型"))
            for field, label in (("read_json", "读"), ("write_json", "写")):
                payload = _json_load(step.get(field))
                ds_id = ""
                if isinstance(payload, dict):
                    ds_id = str(payload.get("ds_id") or "").strip()
                if ds_id:
                    found.append(("datasource", ds_id, f"步骤 {step_id} 的{label}数据源"))
    elif kind == "resource":
        row = await scope.row(
            db,
            "SELECT source_ds_id FROM dfc_resource WHERE id = %s AND deleted_at IS NULL",
            (str(asset_id),),
        )
        ds_id = "" if row is None else str(row.get("source_ds_id") or "").strip()
        if ds_id:
            found.append(("datasource", ds_id, "资源引用的数据源"))
    return found


async def _collect_closure(
    db: Any, source_workspace_id: str, items: Sequence[dict[str, Any]]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """把点名的资产连同依赖闭包一次展开；返回 `(assets, dependencies)`。

    `assets` 里每一项都带闭包内该资产的**当前修订号**（plan_hash 要绑定它）；
    `dependencies` 只记「因为依赖而被带上的」项，附上人话理由。
    """
    assets: list[dict[str, Any]] = []
    dependencies: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    pending: list[tuple[str, str, int | None, str | None]] = [
        (item["kind"], item["id"], item["expected_revision"], None) for item in items
    ]
    while pending:
        kind, asset_id, expected_revision, reason = pending.pop(0)
        key = (kind, asset_id)
        if key in seen:
            continue
        seen.add(key)
        if kind not in COPYABLE_KINDS:
            raise ApiError(
                "transfer.dependency_conflict",
                f"{kind} 的内容不随跨空间转移分发，请先在目标空间重新上传后再引用",
                data={"kind": kind, "id": asset_id},
            )
        spec = scope.ASSET_KINDS[kind]
        name_column = _NAME_COLUMN.get(kind, "name")
        row = await scope.row(
            db,
            f"SELECT {spec.id_column} AS asset_id, workspace_id,"
            f" {spec.revision_column} AS revision, {name_column} AS asset_name"
            f" FROM {spec.table} WHERE {spec.id_column} = %s AND deleted_at IS NULL",
            (asset_id,),
        )
        if row is None:
            raise ApiError(
                "transfer.dependency_conflict",
                f"{kind} {asset_id} 不存在或已删除，无法建立完整依赖闭包",
                data={"kind": kind, "id": asset_id},
            )
        if str(row.get("workspace_id") or "") != str(source_workspace_id):
            raise ApiError(
                "transfer.dependency_conflict",
                f"{kind} {asset_id} 不在源空间内，无法建立完整依赖闭包",
                data={"kind": kind, "id": asset_id},
            )
        actual = int(row.get("revision") or 0)
        if expected_revision is not None:
            scope.require_revision_match(expected_revision, actual, "asset.version_conflict")
        assets.append(
            {
                "kind": kind,
                "id": asset_id,
                "name": str(row.get("asset_name") or ""),
                "workspace_id": str(source_workspace_id),
                "revision": actual,
            }
        )
        if len(assets) > MAX_CLOSURE:
            raise ApiError(
                "common.request_too_large",
                f"依赖闭包超过 {MAX_CLOSURE} 个资产，请分批转移",
                data={"limit": MAX_CLOSURE},
            )
        for dep_kind, dep_id, dep_reason in await _dependencies_of(db, kind, asset_id):
            if (dep_kind, dep_id) in seen:
                continue
            dependencies.append({"kind": dep_kind, "id": dep_id, "reason": dep_reason})
            pending.append((dep_kind, dep_id, None, dep_reason))
    dependencies.sort(key=lambda item: (item["kind"], item["id"], item["reason"]))
    return assets, dependencies


def _plan_digest(
    *,
    mode: str,
    source_workspace_id: str,
    target_workspace_id: str,
    target_owner_id: str,
    target_category_id: str,
    assets: Sequence[dict[str, Any]],
    dependencies: Sequence[dict[str, Any]],
) -> str:
    """规范 JSON 摘要：规范输入 + 闭包每一项的修订号 + 依赖理由。"""
    payload = {
        "mode": mode,
        "source_workspace_id": str(source_workspace_id),
        "target_workspace_id": str(target_workspace_id),
        "target_owner_id": str(target_owner_id),
        "target_category_id": str(target_category_id),
        "assets": sorted(
            (
                {"kind": item["kind"], "id": item["id"], "revision": int(item["revision"])}
                for item in assets
            ),
            key=lambda item: (item["kind"], item["id"]),
        ),
        "dependencies": sorted(
            (
                {"kind": item["kind"], "id": item["id"], "reason": item["reason"]}
                for item in dependencies
            ),
            key=lambda item: (item["kind"], item["id"], item["reason"]),
        ),
    }
    return jsonx.canonical_digest(payload)


def _assert_direction_compatible(
    target_workspace: dict[str, Any],
    assets: Sequence[dict[str, Any]],
    dependencies: Sequence[dict[str, Any]],
) -> None:
    """复制闭包里的每类资产都必须是目标空间方向允许的资产类（契约 :1599-1600）。

    目标方向不允许该类资产（含 lineage/execution_log/runtime_monitor 这类不拥有资产的
    方向）即 409 `workspace.direction_incompatible`；不能靠依赖闭包把跨方向资产带进来。
    """
    target_direction = str(target_workspace.get("direction") or "")
    allowed = frozenset(scope.DIRECTION_ASSET_KINDS.get(target_direction, ()))
    for item in (*assets, *dependencies):
        kind = str(item.get("kind") or "")
        if kind in allowed:
            continue
        raise ApiError(
            "workspace.direction_incompatible",
            "复制内容与目标空间方向不兼容，请改用显式只读引用或复制到同方向空间",
            data={
                "kind": kind,
                "id": str(item.get("id") or ""),
                "target_direction": target_direction,
            },
        )


async def _prepare(db: Any, user: dict[str, Any], payload: dict[str, Any], *, write: bool) -> dict[str, Any]:
    """validate 与 apply 共用的前置校验；两处必须得出**同一个** plan_hash。"""
    scope.assert_super(user)
    mode = _parse_mode(payload)

    source_workspace_id = _require_id(payload.get("source_workspace_id"), "source_workspace_id")
    target_workspace_id = _require_id(payload.get("target_workspace_id"), "target_workspace_id")
    if source_workspace_id == target_workspace_id:
        raise bad_param("target_workspace_id", "目标空间必须与源空间不同")
    target_owner_id = _require_id(payload.get("target_owner_id"), "target_owner_id")
    # 资产表的 `category_id` 非空，空间也没有默认分类：目标分类必须显式给。
    target_category_id = _require_id(payload.get("target_category_id"), "target_category_id")

    expected_permission = scope.parse_permission_revision(payload)
    await scope.assert_permission_revision(db, expected_permission)

    await scope.assert_member(db, user, source_workspace_id, write=write)
    await scope.assert_member(db, user, target_workspace_id, write=write)
    source_workspace = await scope.workspace_row(db, source_workspace_id)
    target_workspace = await scope.workspace_row(db, target_workspace_id)
    if str(target_workspace.get("status") or "") != "active":
        raise ApiError("workspace.not_active", "目标空间已归档，不能接收资产")

    owner = await _assert_target_owner(db, target_workspace_id, target_owner_id)
    await _assert_category(db, target_workspace_id, target_category_id)

    items = _asset_list(payload.get("assets"))
    assets, dependencies = await _collect_closure(db, source_workspace_id, items)
    _assert_direction_compatible(target_workspace, assets, dependencies)
    permission_revision = await scope.permission_revision(db)
    plan_hash = _plan_digest(
        mode=mode,
        source_workspace_id=source_workspace_id,
        target_workspace_id=target_workspace_id,
        target_owner_id=target_owner_id,
        target_category_id=target_category_id,
        assets=assets,
        dependencies=dependencies,
    )
    return {
        "mode": mode,
        "source_workspace_id": source_workspace_id,
        "target_workspace_id": target_workspace_id,
        "target_owner_id": target_owner_id,
        "target_category_id": target_category_id,
        "target_owner": owner,
        "source_workspace": source_workspace,
        "target_workspace": target_workspace,
        "assets": assets,
        "dependencies": dependencies,
        "permission_revision": permission_revision,
        "plan_hash": plan_hash,
    }


def _source_assets_payload(assets: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    return [
        {
            "kind": item["kind"],
            "id": item["id"],
            "workspace_id": item["workspace_id"],
            "revision": int(item["revision"]),
        }
        for item in assets
    ]


# --------------------------------------------------------------------------- #
# 1) POST /asset-transfers/validate —— 只预演，不落库
# --------------------------------------------------------------------------- #
async def validate_transfer(db: Any, user: dict[str, Any], payload: dict[str, Any]) -> dict[str, Any]:
    """元数据预演：算闭包、算 plan_hash、回 checks；**一行都不写**。"""
    plan = await _prepare(db, user, payload, write=False)
    return {
        "ok": True,
        "mode": plan["mode"],
        "plan_hash": plan["plan_hash"],
        "source_assets": _source_assets_payload(plan["assets"]),
        "dependencies": plan["dependencies"],
        "target_owner_id": plan["target_owner_id"],
        "checks": {
            "mode": plan["mode"],
            "source_workspace_id": plan["source_workspace_id"],
            "target_workspace_id": plan["target_workspace_id"],
            "source_workspace_active": str(plan["source_workspace"].get("status") or "") == "active",
            "target_workspace_active": str(plan["target_workspace"].get("status") or "") == "active",
            "workspaces_distinct": plan["source_workspace_id"] != plan["target_workspace_id"],
            "target_owner_id": plan["target_owner_id"],
            "target_owner_enabled": str(plan["target_owner"].get("status") or "") == USER_STATUS_ACTIVE,
            "target_owner_member": True,
            "target_category_id": plan["target_category_id"],
            "closure_size": len(plan["assets"]),
            "closure_limit": MAX_CLOSURE,
            "credential_copied": False,
            "file_content_distributed": False,
            "customer_source_read": False,
        },
        "permission_revision": plan["permission_revision"],
    }


# --------------------------------------------------------------------------- #
# 2) POST /asset-transfers —— 落 planned 计划并原子复制
# --------------------------------------------------------------------------- #
def _unique_name_sql(kind: str) -> str:
    """建副本时的撞名探测：只有 `dfc_resource` 有 `(workspace_id, name)` 唯一索引。"""
    return "SELECT 1 AS hit FROM dfc_resource WHERE workspace_id = %s AND name = %s AND deleted_at IS NULL"


async def _unique_resource_name(db: Any, workspace_id: str, name: str) -> str:
    """目标空间里撞名就自动改名（`名字 (2)`、`名字 (3)`…），用完上限才是
    `transfer.name_taken`——契约明确「超出自动改名上限」才算错。"""
    base = name or "未命名资源"
    for attempt in range(1, MAX_RENAME_ATTEMPTS + 1):
        candidate = base if attempt == 1 else f"{base} ({attempt})"
        found = await scope.row(db, _unique_name_sql("resource"), (str(workspace_id), candidate))
        if found is None:
            return candidate
    raise ApiError(
        "transfer.name_taken",
        f"目标空间已有同名资源，自动改名 {MAX_RENAME_ATTEMPTS} 次仍冲突",
        data={"name": base, "attempts": MAX_RENAME_ATTEMPTS},
    )


async def _lock_closure(db: Any, assets: Sequence[dict[str, Any]]) -> None:
    """按固定锁序把闭包内每一行都锁住，并**在持锁后重验修订号**。

    `_collect_closure` 读到的只是加锁前的快照：它做的 `require_revision_match` 是
    「读时校验」，两个基于同一版本号的并发请求都能通过，先拿到锁的那个先写，后到的
    那个则在旧快照上继续复制。所以这里 `FOR UPDATE` 之后必须拿行上真实读到的修订号
    再比一次（契约 §9.9.1「同一事务锁资产/空间并重验 CAS」）。比较放在锁内，且与
    `perm.bump_revision` 的加锁顺序一致（先资产行、后全局设置），不会反向持锁。
    """
    expected = {
        (item["kind"], str(item["id"])): int(item.get("revision") or 0) for item in assets
    }
    for kind in LOCK_ORDER:
        ids = [item["id"] for item in assets if item["kind"] == kind]
        if not ids:
            continue
        spec = scope.ASSET_KINDS[kind]
        found = await scope.rows(
            db,
            f"SELECT {spec.id_column} AS asset_id, {spec.revision_column} AS revision"
            f" FROM {spec.table}"
            f" WHERE {spec.id_column} = ANY(%s) AND deleted_at IS NULL"
            f" ORDER BY {spec.id_column} FOR UPDATE",
            (ids,),
        )
        got = {str(row["asset_id"]): row for row in found}
        missing = sorted(set(ids) - set(got))
        if missing:
            raise ApiError(
                "transfer.dependency_conflict",
                f"依赖资产在加锁时已不存在：{kind}:{missing[0]}",
                data={"kind": kind, "id": missing[0]},
            )
        for asset_id in sorted(got):
            scope.require_revision_match(
                expected[(kind, asset_id)],
                got[asset_id].get("revision"),
                "asset.version_conflict",
            )


async def _copy_datasource(
    db: Any, asset: dict[str, Any], *, target_workspace_id: str, category_id: str,
    owner_id: str, now: Any,
) -> str:
    source = await scope.row(
        db,
        "SELECT id, name, type, type_label, host, db_name, db_user, remark, source_class, config"
        " FROM dfc_datasource WHERE id = %s AND deleted_at IS NULL",
        (asset["id"],),
    )
    if source is None:
        raise ApiError("transfer.dependency_conflict", "数据源在复制时已消失", data={"kind": "datasource", "id": asset["id"]})
    new = new_id(_COPY_PREFIX["datasource"])
    await db.execute(
        "INSERT INTO dfc_datasource"
        " (id, name, type, type_label, host, db_name, db_user, cred_cipher, status, table_count,"
        "  last_probe, remark, created_at, updated_at, source_class, config, created_by,"
        "  workspace_id, category_id, revision)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, NULL, 'unknown', 0, NULL, %s, %s, %s, %s, %s, %s, %s, %s, 1)",
        (
            new,
            source.get("name") or "",
            source.get("type") or "",
            source.get("type_label") or "",
            source.get("host"),
            source.get("db_name") or "",
            source.get("db_user") or "",
            source.get("remark"),
            now,
            now,
            source.get("source_class") or "sql",
            Jsonb(source.get("config") or {}),
            owner_id,
            target_workspace_id,
            category_id,
        ),
    )
    return new


async def _copy_resource(
    db: Any, asset: dict[str, Any], *, target_workspace_id: str, category_id: str,
    owner_id: str, now: Any, id_map: dict[tuple[str, str], str],
) -> str:
    source = await scope.row(
        db,
        # source_revision / refresh_schedule 必须一起复制：manual 的 source_revision 是 NULL，
        # 来源型是正整数，ck_resource_source_revision 要求两者严格对应，漏抄会直接撞约束。
        # `source_config` 同理（NOT NULL DEFAULT '{}'）：它是 D-215 的来源契约留痕，
        # 漏抄会被默认值兜成空对象、把来源事实静默抹掉（D-236 同类，普查发现）。
        "SELECT id, name, remark, source_kind, source_ds_id, source_ref, source_sql, refresh_cron,"
        "       source_revision, refresh_schedule, source_config"
        " FROM dfc_resource WHERE id = %s AND deleted_at IS NULL",
        (asset["id"],),
    )
    if source is None:
        raise ApiError("transfer.dependency_conflict", "资源在复制时已消失", data={"kind": "resource", "id": asset["id"]})
    name = await _unique_resource_name(db, str(target_workspace_id), str(source.get("name") or ""))
    source_ds_id = str(source.get("source_ds_id") or "").strip()
    new_ds_id = id_map.get(("datasource", source_ds_id)) if source_ds_id else None
    new = new_id(_COPY_PREFIX["resource"])
    await db.execute(
        "INSERT INTO dfc_resource"
        " (id, name, remark, source_kind, source_ds_id, source_ref, source_sql, refresh_cron,"
        "  source_revision, refresh_schedule, source_config,"
        "  current_version_id, last_checked_at, created_by, created_at, workspace_id, category_id, revision)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, NULL, %s, %s, %s, %s, 1)",
        (
            new,
            name,
            source.get("remark"),
            source.get("source_kind") or "",
            new_ds_id,
            source.get("source_ref"),
            source.get("source_sql"),
            source.get("refresh_cron"),
            source.get("source_revision"),
            Jsonb(source["refresh_schedule"]) if source.get("refresh_schedule") is not None else None,
            # 原样搬：里面记的是源空间的来源契约（D-215），列 `source_ds_id` 才是重映射后的活引用。
            Jsonb(source.get("source_config") or {}),
            owner_id,
            # 0049 起该列是 TIMESTAMPTZ、会话时区固定 UTC：必须给 aware 瞬时。
            # 旧代码传 `fmt(now)` 的 +08 墙钟串，会被当成 UTC 再存，整体早 8 小时。
            now,
            target_workspace_id,
            category_id,
        ),
    )
    return new


async def _copy_model(
    db: Any, asset: dict[str, Any], *, target_workspace_id: str, category_id: str,
    owner_account: str, now: Any,
) -> str:
    source = await scope.row(
        db,
        "SELECT id, name, descr FROM dfc_model WHERE id = %s AND deleted_at IS NULL",
        (asset["id"],),
    )
    if source is None:
        raise ApiError("transfer.dependency_conflict", "模型在复制时已消失", data={"kind": "model", "id": asset["id"]})
    new = new_id(_COPY_PREFIX["model"])
    # 副本是**新草稿**：version='v0'、draft_revision=1、status='draft'，不带旧发布版本。
    await db.execute(
        "INSERT INTO dfc_model"
        " (id, name, version, draft_revision, status, owner, descr, created_at, updated_at,"
        "  workspace_id, category_id)"
        " VALUES (%s, %s, 'v0', 1, 'draft', %s, %s, %s, %s, %s, %s)",
        (
            new,
            source.get("name") or "",
            owner_account,
            source.get("descr"),
            now,
            now,
            target_workspace_id,
            category_id,
        ),
    )
    # 节点/边的 ID 是「模型内」作用域（PK 带 model_id），可以原样随模型搬。
    await db.execute(
        "INSERT INTO dfc_model_node (model_id, node_id, node_type, title, sub, x, y, w, h, spec_json)"
        " SELECT %s, node_id, node_type, title, sub, x, y, w, h, spec_json"
        " FROM dfc_model_node WHERE model_id = %s",
        (new, asset["id"]),
    )
    # 边语义必须随边一起搬：`dfc_model_edge.edge_type` 是 NOT NULL DEFAULT 'stream'，
    # 漏抄会让 union/trigger/table 边在副本里静默退化成 stream（D-236 同类，普查发现）。
    await db.execute(
        "INSERT INTO dfc_model_edge (model_id, edge_id, from_node, to_node, label, edge_type)"
        " SELECT %s, edge_id, from_node, to_node, label, edge_type"
        " FROM dfc_model_edge WHERE model_id = %s",
        (new, asset["id"]),
    )
    return new


async def _copy_operator(
    db: Any, asset: dict[str, Any], *, target_workspace_id: str, category_id: str,
    owner_id: str, now: Any,
) -> str:
    source = await scope.row(
        db,
        "SELECT op, display_name, latest_version FROM dfc_operator"
        " WHERE op = %s AND deleted_at IS NULL",
        (asset["id"],),
    )
    if source is None:
        raise ApiError("transfer.dependency_conflict", "算子在复制时已消失", data={"kind": "operator", "id": asset["id"]})
    new = new_id(_COPY_PREFIX["operator"])
    # 副本的业务分类由调用方的 `target_category_id` 决定（目标空间必须已有该分类），
    # 与其余资产一致；源空间的业务分类不随复制迁移。
    await db.execute(
        "INSERT INTO dfc_operator"
        " (op, owner, display_name, latest_version, created_at, workspace_id, category_id, revision)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, 1)",
        (
            new,
            owner_id,
            source.get("display_name") or "",
            int(source.get("latest_version") or 1),
            now,
            target_workspace_id,
            category_id,
        ),
    )
    # 版本行是这个算子自己的代码与测试报告（不是「跨空间引用」），随算子搬；
    # 但 `published_test_id` 指向源空间的测试记录，必须清空。
    # D-236：`input_schema`/`output_schema`/`io_schema_sha256` 必须原样搬。三者在库里有
    # DEFAULT（'{"fields": []}'）/ 可空，漏抄不报错、只会把 IO 声明静默抹成空 schema。
    # 哈希也不重算：它是源版本声明的指纹，重算就等于改写了被复制的历史。
    await db.execute(
        "INSERT INTO dfc_operator_version"
        " (op, version, form, rows_effect, params_json, input_schema, output_schema,"
        "  io_schema_sha256, doc, code, code_sha256, status,"
        "  test_report, published_test_id, created_at, note)"
        " SELECT %s, version, form, rows_effect, params_json, input_schema, output_schema,"
        " io_schema_sha256, doc, code, code_sha256, status,"
        " test_report, NULL, created_at, note"
        " FROM dfc_operator_version WHERE op = %s",
        (new, asset["id"]),
    )
    return new


def _remap_model_ref(model_ref: Any, id_map: dict[tuple[str, str], str]) -> str | None:
    """`model_id@version` → 目标空间的新模型 ID（**不带版本**：副本没有发布版本，
    带着旧版本尾巴就成了跨空间发布引用，契约明令禁止）。"""
    text = "" if model_ref is None else str(model_ref).strip()
    if not text:
        return None
    model_id = text.split("@", 1)[0].strip()
    return id_map.get(("model", model_id)) or model_id


def _remap_ds_json(text: Any, id_map: dict[tuple[str, str], str]) -> str | None:
    payload = _json_load(text)
    if not isinstance(payload, dict):
        return text if isinstance(text, str) else None
    ds_id = str(payload.get("ds_id") or "").strip()
    if ds_id:
        payload["ds_id"] = id_map.get(("datasource", ds_id)) or ds_id
    return _json_dump(payload)


async def _copy_flow(
    db: Any, asset: dict[str, Any], *, target_workspace_id: str, category_id: str,
    owner_account: str, now: Any, id_map: dict[tuple[str, str], str],
) -> str:
    source = await scope.row(
        db,
        "SELECT id, name, cron FROM dfc_flow WHERE id = %s AND deleted_at IS NULL",
        (asset["id"],),
    )
    if source is None:
        raise ApiError("transfer.dependency_conflict", "流程在复制时已消失", data={"kind": "flow", "id": asset["id"]})
    new = new_id(_COPY_PREFIX["flow"])
    # 保留期不能写死：与 `POST /flows` 同口径读系统设置（D-090）。
    retention_age_min = await setting_service.get_int(db, "retention_age_min")
    retention_bytes_gb = await setting_service.get_int(db, "retention_bytes_gb")
    # 副本是**新草稿**：release=NULL（不带发布版本）、draft_revision=1；
    # 不带 `dfc_schedule`（计划属于源空间的运维事实，不能在目标空间自动跑起来）。
    await db.execute(
        "INSERT INTO dfc_flow"
        " (id, name, status, release, draft_revision, cron, retention_age_min, retention_bytes_gb,"
        "  max_chain, owner, created_at, updated_at, workspace_id, category_id)"
        " VALUES (%s, %s, 'draft', NULL, 1, %s, %s, %s, 5, %s, %s, %s, %s, %s)",
        (
            new,
            source.get("name") or "",
            source.get("cron"),
            retention_age_min,
            retention_bytes_gb,
            owner_account,
            # 0066 起该两列是 TIMESTAMPTZ、会话时区固定 UTC：必须给 aware 瞬时。
            # 旧代码传 `fmt(now)` 的 +08 墙钟串，会被当成 UTC 再存，整体早 8 小时。
            now,
            now,
            target_workspace_id,
            category_id,
        ),
    )
    steps = await scope.rows(
        db,
        "SELECT step_id, name, kind, model_ref, topic_out, read_json, write_json, descr, x, y, w, h"
        " FROM dfc_flow_step WHERE flow_id = %s ORDER BY step_id",
        (asset["id"],),
    )
    for step in steps:
        await db.execute(
            "INSERT INTO dfc_flow_step"
            " (flow_id, step_id, name, kind, model_ref, topic_out, read_json, write_json,"
            "  descr, x, y, w, h)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                new,
                step.get("step_id"),
                step.get("name") or "",
                step.get("kind") or "",
                _remap_model_ref(step.get("model_ref"), id_map),
                step.get("topic_out"),
                _remap_ds_json(step.get("read_json"), id_map),
                _remap_ds_json(step.get("write_json"), id_map),
                step.get("descr"),
                step.get("x"),
                step.get("y"),
                step.get("w"),
                step.get("h"),
            ),
        )
    await db.execute(
        "INSERT INTO dfc_flow_step_input (flow_id, step_id, from_step, role)"
        " SELECT %s, step_id, from_step, role FROM dfc_flow_step_input WHERE flow_id = %s",
        (new, asset["id"]),
    )
    await db.execute(
        "INSERT INTO dfc_flow_edge (flow_id, edge_id, from_step, to_step, role)"
        " SELECT %s, edge_id, from_step, to_step, role FROM dfc_flow_edge WHERE flow_id = %s",
        (new, asset["id"]),
    )
    return new


async def apply_transfer(
    db: Any, user: dict[str, Any], payload: dict[str, Any], *, ip: str | None = None
) -> tuple[int, dict[str, Any]]:
    """把 validate 通过的 `plan_hash` 落成 `planned` 计划并原子复制。

    `db` 是幂等层给的事务连接：复制、计划行、审计全在一个 PG 事务里，
    任何一步失败整体回滚（不会留下「副本建了一半」的半成品）。
    """
    plan_hash = str(payload.get("plan_hash") or "").strip()
    if not plan_hash:
        raise bad_param("plan_hash", "必须携带 validate 返回的 plan_hash")

    # 先锁双空间（固定锁序），再做其余校验：校验读到的状态必须与写锁一致。
    source_workspace_id = _require_id(payload.get("source_workspace_id"), "source_workspace_id")
    target_workspace_id = _require_id(payload.get("target_workspace_id"), "target_workspace_id")
    if source_workspace_id == target_workspace_id:
        raise bad_param("target_workspace_id", "目标空间必须与源空间不同")
    workspaces = await _lock_workspaces(db, (source_workspace_id, target_workspace_id))
    if str(workspaces[target_workspace_id].get("status") or "") != "active":
        raise ApiError("workspace.not_active", "目标空间已归档，不能接收资产")

    plan = await _prepare(db, user, payload, write=True)
    if plan["plan_hash"] != plan_hash:
        raise ApiError(
            "transfer.plan_stale",
            "转移计划已失效（资产、依赖或责任接收在这期间发生了变化），请重新校验",
            data={"expected": plan["plan_hash"], "provided": plan_hash},
        )

    # 同一份计划已经落过就拒绝：否则会重复生成整套副本。
    reused = await scope.row(
        db,
        "SELECT id FROM dfc_asset_transfer WHERE plan_hash = %s AND state = %s LIMIT 1",
        (plan_hash, STATE_APPLIED),
    )
    if reused is not None:
        raise ApiError(
            "transfer.plan_stale",
            "该转移计划已经执行过，请重新校验后再提交",
            data={"transfer_id": str(reused["id"])},
        )
    # 顺手清掉过期计划：`state='planned'` 是「空间忙」的唯一依据，不清就永久 busy。
    await db.execute(
        "UPDATE dfc_asset_transfer SET state = %s, revision = revision + 1"
        " WHERE state = %s AND expires_at <= now()",
        (STATE_EXPIRED, STATE_PLANNED),
    )

    assets = plan["assets"]
    await _lock_closure(db, assets)

    now = timeutil.utcnow()
    owner_id = plan["target_owner_id"]
    owner_account = str(plan["target_owner"].get("account") or "")
    category_id = plan["target_category_id"]
    id_map: dict[tuple[str, str], str] = {}
    ordered = sorted(assets, key=lambda item: (COPY_ORDER.index(item["kind"]), item["id"]))
    for asset in ordered:
        kind = asset["kind"]
        if kind == "datasource":
            new = await _copy_datasource(
                db, asset, target_workspace_id=target_workspace_id, category_id=category_id,
                owner_id=owner_id, now=now,
            )
        elif kind == "resource":
            new = await _copy_resource(
                db, asset, target_workspace_id=target_workspace_id, category_id=category_id,
                owner_id=owner_id, now=now, id_map=id_map,
            )
        elif kind == "model":
            new = await _copy_model(
                db, asset, target_workspace_id=target_workspace_id, category_id=category_id,
                owner_account=owner_account, now=now,
            )
        elif kind == "operator":
            new = await _copy_operator(
                db, asset, target_workspace_id=target_workspace_id, category_id=category_id,
                owner_id=owner_id, now=now,
            )
        elif kind == "flow":
            new = await _copy_flow(
                db, asset, target_workspace_id=target_workspace_id, category_id=category_id,
                owner_account=owner_account, now=now, id_map=id_map,
            )
        else:  # pragma: no cover - `_collect_closure` 已经挡掉不可复制的类型
            raise ApiError("transfer.dependency_conflict", f"不支持的转移类型：{kind}")
        id_map[(kind, asset["id"])] = new

    transfer_id = new_id("xfer_")
    plan_json = {
        "mode": plan["mode"],
        "source_workspace_id": source_workspace_id,
        "target_workspace_id": target_workspace_id,
        "target_owner_id": owner_id,
        "target_category_id": category_id,
        "assets": _source_assets_payload(assets),
        "dependencies": plan["dependencies"],
        "id_map": {f"{kind}:{source_id}": new for (kind, source_id), new in id_map.items()},
        "plan_hash": plan_hash,
    }
    await db.execute(
        "INSERT INTO dfc_asset_transfer"
        " (id, workspace_id_from, workspace_id_to, mode, plan_hash, plan_json, state,"
        "  created_by, created_at, expires_at, applied_at, revision)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, now(), now() + make_interval(secs => %s), NULL, 1)",
        (
            transfer_id,
            source_workspace_id,
            target_workspace_id,
            plan["mode"],
            plan_hash,
            Jsonb(plan_json),
            STATE_PLANNED,
            str(user.get("id") or ""),
            PLAN_TTL_SECONDS,
        ),
    )
    # 复制已全部完成，同一事务里把计划置为 applied（`workspace.busy` 随之解除）。
    await db.execute(
        "UPDATE dfc_asset_transfer SET state = %s, applied_at = now(), revision = revision + 1"
        " WHERE id = %s",
        (STATE_APPLIED, transfer_id),
    )

    permission_revision = await perm.bump_revision(db)
    await audit_service.record_for(
        db=None,
        user=user,
        action="跨空间转移资产",
        target=(
            f"{len(id_map)} 项 {source_workspace_id} → {target_workspace_id}"
            f"（接收人 {owner_account}，计划 {transfer_id}）"
        ),
        ip=ip,
        conn=db,
    )
    copied = [
        {
            "kind": asset["kind"],
            "source_id": asset["id"],
            "target_id": id_map[(asset["kind"], asset["id"])],
            "target_workspace_id": target_workspace_id,
            "category_id": category_id,
            "draft_revision": 1,
        }
        for asset in ordered
    ]
    return 201, {
        "mode": plan["mode"],
        "copied": copied,
        "id_map": {f"{kind}:{source_id}": new for (kind, source_id), new in id_map.items()},
        "source_unchanged": True,
        "permission_revision": permission_revision,
    }


# --------------------------------------------------------------------------- #
# 3) POST /workspaces/{wid}/ownership-transfers —— 责任移交
# --------------------------------------------------------------------------- #
async def _owner_value(db: Any, kind: str, to_user: dict[str, Any]) -> str:
    _, mode = _OWNER_COLUMNS[kind]
    if mode == "account":
        return str(to_user.get("account") or "")
    return str(to_user.get("id") or "")


async def _match_owner_values(db: Any, user_id: str) -> list[str]:
    account = str(await scope.value(db, "SELECT account FROM dfc_user WHERE id = %s", (str(user_id),)) or "")
    values = [str(user_id)]
    if account:
        values.append(account)
    return values


async def transfer_ownership(
    db: Any,
    user: dict[str, Any],
    workspace_id: str,
    payload: dict[str, Any],
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """只改责任 owner 列：空间归属、历史 actor、动作权限一概不动。"""
    scope.assert_super(user)
    workspace_id = _require_id(workspace_id, "workspace_id")
    from_user_id = _require_id(payload.get("from_user_id"), "from_user_id")
    to_user_id = _require_id(payload.get("to_user_id"), "to_user_id")
    if from_user_id == to_user_id:
        raise bad_param("to_user_id", "接收人不能与原责任人相同")
    expected_permission = scope.parse_permission_revision(payload)
    await scope.assert_permission_revision(db, expected_permission)
    await scope.assert_member(db, user, workspace_id, write=True)

    from_user = await _load_user(db, from_user_id)
    to_user = await _assert_target_owner(db, workspace_id, to_user_id)
    items = _asset_list(payload.get("assets"))

    # 闭环 ABBA 前提：先按固定锁序把涉及的行锁住，再逐个校验归属与修订号。
    targets: list[dict[str, Any]] = []
    for kind in LOCK_ORDER:
        for item in items:
            if item["kind"] != kind:
                continue
            spec = scope.ASSET_KINDS[kind]
            column, _ = _OWNER_COLUMNS[kind]
            row = await scope.row(
                db,
                f"SELECT {spec.id_column} AS asset_id, workspace_id, {spec.revision_column} AS revision,"
                f" {column} AS owner_value FROM {spec.table}"
                f" WHERE {spec.id_column} = %s AND deleted_at IS NULL FOR UPDATE",
                (item["id"],),
            )
            if row is None:
                raise ApiError(spec.not_found, f"{kind} 不存在：{item['id']}")
            if str(row.get("workspace_id") or "") != workspace_id:
                raise bad_param("assets", f"资产 {kind}:{item['id']} 不属于该业务空间")
            scope.require_revision_match(item["expected_revision"], int(row.get("revision") or 0), "asset.version_conflict")
            targets.append({**item, "owner_value": str(row.get("owner_value") or "")})

    accepted = set(await _match_owner_values(db, from_user_id))
    for item in targets:
        if item["owner_value"] not in accepted:
            raise ApiError(
                "transfer.owner_ineligible",
                f"资产 {item['kind']}:{item['id']} 当前的责任人不是 {from_user.get('account')}",
                data={"kind": item["kind"], "id": item["id"]},
            )

    file_inputs = [item for item in targets if item["kind"] == "file_input"]
    for item in file_inputs:
        # 契约：子 FILE 随父源一致核验——FILE 换责任人时，它的源数据源必须
        # 在同一批里一起换，或者已经由接收人负责，否则两边责任人会不一致。
        ds_id = str(await scope.value(db, "SELECT ds_id FROM dfc_file_input WHERE id = %s", (item["id"],)) or "")
        if not ds_id:
            continue
        if ("datasource", ds_id) in {(entry["kind"], entry["id"]) for entry in targets}:
            continue
        ds_owner = str(await scope.value(db, "SELECT created_by FROM dfc_datasource WHERE id = %s", (ds_id,)) or "")
        if ds_owner != to_user_id:
            raise ApiError(
                "transfer.owner_ineligible",
                f"文件输入 {item['id']} 的源数据源责任人与接收人不一致，请把源数据源一起移交",
                data={"kind": "file_input", "id": item["id"], "ds_id": ds_id},
            )

    transferred: list[dict[str, Any]] = []
    for item in targets:
        kind = item["kind"]
        spec = scope.ASSET_KINDS[kind]
        column, _ = _OWNER_COLUMNS[kind]
        new_owner = await _owner_value(db, kind, to_user)
        await db.execute(
            f"UPDATE {spec.table} SET {column} = %s WHERE {spec.id_column} = %s",
            (new_owner, item["id"]),
        )
        transferred.append({"kind": kind, "id": item["id"], "owner_id": to_user_id})

    permission_revision = await perm.bump_revision(db)
    await audit_service.record_for(
        db=None,
        user=user,
        action="移交资产责任",
        target=(
            f"{len(transferred)} 项 {from_user.get('account')} → {to_user.get('account')}"
            f"（{workspace_id}）"
        ),
        ip=ip,
        conn=db,
    )
    return 200, {"transferred": transferred, "permission_revision": permission_revision}


# --------------------------------------------------------------------------- #
# 4) GET /users/{uid}/offboarding —— 离职待处置闭包（无副作用）
# --------------------------------------------------------------------------- #
def _user_revision(row: dict[str, Any]) -> int:
    """`dfc_user` 没有 revision 列，CAS 令牌只能由「账号可变字段的内容摘要」构造。

    这样做的后果是诚实的：账号被改了名字 / 角色 / 部门 / 状态，令牌立刻变，
    计划随之失效（等价于 `offboarding.plan_stale`）；而什么都没变时令牌稳定，
    重试同一份计划不会被误判。

    令牌必须能被严格 JCS 编码：`jsonx` 拒绝超过 ±(2^53−1) 的整数
    （IEEE-754 双精度可精确表示范围），而请求体会把本令牌回传进
    `expected_user_revision`，进而进入幂等键的 `request_hash`
    （见 dfc/services/idempotency.py 的 `request_hash` →
    `jsonx.canonical_digest`）。因此这里只取 13 位十六进制（52 bit），
    恒 ≤ 2^52−1 < 2^53−1；早先取 15 位（60 bit）会让部分账号的离职请求
    在幂等摘要阶段抛 `JsonBodyError` 而变成 500。
    """
    digest = jsonx.canonical_digest(
        {
            "id": str(row.get("id") or ""),
            "account": str(row.get("account") or ""),
            "name": str(row.get("name") or ""),
            "role": str(row.get("role") or ""),
            "dept": str(row.get("dept") or ""),
            "status": str(row.get("status") or ""),
            "must_change_password": bool(row.get("must_change_password")),
        }
    )
    return int(digest[:13], 16)


async def _user_assets(db: Any, row: dict[str, Any]) -> list[dict[str, Any]]:
    """该用户「负责的」全部资产（跨空间）；归属列的取值语义逐类型不同。"""
    owners = await _match_owner_values(db, str(row["id"]))
    assets: list[dict[str, Any]] = []
    for kind in LOCK_ORDER:
        spec = scope.ASSET_KINDS[kind]
        column, _ = _OWNER_COLUMNS[kind]
        found = await scope.rows(
            db,
            f"SELECT {spec.id_column} AS asset_id, workspace_id, {spec.revision_column} AS revision"
            f" FROM {spec.table} WHERE {column} = ANY(%s) AND deleted_at IS NULL"
            f" ORDER BY {spec.id_column}",
            (owners,),
        )
        for item in found:
            assets.append(
                {
                    "kind": kind,
                    "id": str(item["asset_id"]),
                    "workspace_id": str(item.get("workspace_id") or ""),
                    "revision": int(item.get("revision") or 0),
                }
            )
    assets.sort(key=lambda item: (item["workspace_id"], item["kind"], item["id"]))
    return assets


def _asset_set_hash(user_id: str, assets: Sequence[dict[str, Any]]) -> str:
    return jsonx.canonical_digest(
        {
            "user_id": str(user_id),
            "assets": [
                {
                    "kind": item["kind"],
                    "id": item["id"],
                    "workspace_id": item["workspace_id"],
                    "revision": int(item["revision"]),
                }
                for item in assets
            ],
        }
    )


async def _active_intents(db: Any, user_id: str) -> list[dict[str, Any]]:
    """未解决的跨空间转移计划（`state='planned'`）——它们会挡住空间归档。"""
    found = await scope.rows(
        db,
        "SELECT id, workspace_id_from, workspace_id_to, state, expires_at FROM dfc_asset_transfer"
        " WHERE created_by = %s AND state = %s ORDER BY created_at",
        (str(user_id), STATE_PLANNED),
    )
    return [
        {
            "kind": "asset_transfer",
            "id": str(item["id"]),
            "workspace_id_from": str(item.get("workspace_id_from") or ""),
            "workspace_id_to": str(item.get("workspace_id_to") or ""),
            "expires_at": _ts_text(item.get("expires_at")),
        }
        for item in found
    ]


async def _blocked_unknown(db: Any, owner_values: Sequence[str]) -> list[dict[str, Any]]:
    found = await scope.rows(
        db,
        "SELECT id, flow_id, recovery_state FROM dfc_execution"
        " WHERE flow_owner = ANY(%s) AND recovery_state = ANY(%s) ORDER BY id",
        (list(owner_values), list(_UNSAFE_RECOVERY_STATES)),
    )
    return [
        {
            "kind": "execution",
            "id": str(item["id"]),
            "flow_id": str(item.get("flow_id") or ""),
            "recovery_state": str(item.get("recovery_state") or ""),
        }
        for item in found
    ]


async def _active_execution_ids(db: Any, owner_values: Sequence[str]) -> list[str]:
    found = await scope.rows(
        db,
        "SELECT id FROM dfc_execution WHERE flow_owner = ANY(%s) AND status = ANY(%s) ORDER BY id",
        (list(owner_values), list(_ACTIVE_EXECUTION_STATUSES)),
    )
    return [str(item["id"]) for item in found]


async def _user_workspaces(db: Any, user_id: str) -> list[dict[str, Any]]:
    found = await scope.rows(
        db,
        "SELECT m.workspace_id, m.status AS member_status, m.revision AS member_revision,"
        " w.name AS workspace_name, w.status AS workspace_status"
        " FROM dfc_workspace_member m LEFT JOIN dfc_workspace w ON w.id = m.workspace_id"
        " WHERE m.user_id = %s ORDER BY m.workspace_id",
        (str(user_id),),
    )
    return [
        {
            "workspace_id": str(item["workspace_id"]),
            "name": str(item.get("workspace_name") or ""),
            "workspace_status": str(item.get("workspace_status") or ""),
            "member_status": str(item.get("member_status") or ""),
            "member_revision": int(item.get("member_revision") or 0),
        }
        for item in found
    ]


async def get_offboarding(db: Any, user: dict[str, Any], user_id: str) -> dict[str, Any]:
    """展示待处置闭包；**不替管理员自动接管**，也不吐任何密钥/凭据。"""
    scope.assert_super(user)
    target = await _load_user(db, _require_id(user_id, "user_id"))
    assets = await _user_assets(db, target)
    owner_values = await _match_owner_values(db, str(target["id"]))
    return {
        "user_id": str(target["id"]),
        "revision": _user_revision(target),
        "permission_revision": await scope.permission_revision(db),
        "asset_set_hash": _asset_set_hash(str(target["id"]), assets),
        "assets": assets,
        "active_intents": await _active_intents(db, str(target["id"])),
        "blocked_unknown": await _blocked_unknown(db, owner_values),
        "workspaces": await _user_workspaces(db, str(target["id"])),
    }


# --------------------------------------------------------------------------- #
# 5) POST /users/{uid}/offboarding —— 离职移交执行
# --------------------------------------------------------------------------- #
def _assignments(payload: dict[str, Any]) -> list[dict[str, Any]]:
    raw = payload.get("assignments")
    if raw is None or (isinstance(raw, (list, tuple)) and not raw):
        raise bad_param("assignments", "至少要给出一项移交安排")
    if not isinstance(raw, (list, tuple)):
        raise bad_param("assignments", "必须是数组")
    result: list[dict[str, Any]] = []
    for entry in raw:
        if not isinstance(entry, dict):
            raise bad_param("assignments", "每项必须是对象")
        workspace_id = _require_id(entry.get("workspace_id"), "workspace_id")
        to_user_id = _require_id(entry.get("to_user_id"), "to_user_id")
        result.append(
            {
                "workspace_id": workspace_id,
                "to_user_id": to_user_id,
                "assets": _asset_list(entry.get("assets")),
            }
        )
    return result


async def offboard_user(
    db: Any, user: dict[str, Any], user_id: str, payload: dict[str, Any], *, ip: str | None = None
) -> tuple[int, dict[str, Any]]:
    """锁用户 + 责任闭包，同事务完成：移交 → 暂停计划 → 移成员 → 禁用 → 撤会话。"""
    scope.assert_super(user)
    user_id = _require_id(user_id, "user_id")
    if user_id == str(user.get("id") or ""):
        raise ApiError("auth.self_delete", "不能对自己执行离职移交")
    try:
        expected_user_revision = int(payload.get("expected_user_revision"))
    except (TypeError, ValueError) as exc:
        raise bad_param("expected_user_revision", "必须是整数") from exc
    expected_permission = scope.parse_permission_revision(payload)
    asset_set_hash = str(payload.get("asset_set_hash") or "").strip()
    if not asset_set_hash:
        raise bad_param("asset_set_hash", "必须携带 GET 返回的 asset_set_hash")
    assignments = _assignments(payload)

    # 用户行先锁：并发的两次离职/改角色必须串行。
    target = await _load_user(db, user_id, for_update=True)
    if str(target.get("role") or "") in perm.LOCKED_ROLE_KEYS:
        raise ApiError(
            "user.role_locked",
            f"账号 {target['account']} 是内置角色「{target['role']}」，不可离职移交",
        )
    if str(target.get("status") or "") != USER_STATUS_ACTIVE:
        raise ApiError(
            "user.offboarding_required",
            f"账号 {target['account']} 已经是禁用状态，无需重复离职移交",
        )
    if _user_revision(target) != expected_user_revision:
        raise ApiError(
            "offboarding.plan_stale",
            "账号信息已变化，请重新读取离职计划后再提交",
            data={"expected": expected_user_revision, "current": _user_revision(target)},
        )
    await scope.assert_permission_revision(db, expected_permission)

    closure = await _user_assets(db, target)
    if _asset_set_hash(user_id, closure) != asset_set_hash:
        raise ApiError(
            "offboarding.plan_stale",
            "离职待处置资产集合已变化，请重新读取离职计划后再提交",
            data={"expected": asset_set_hash, "current": _asset_set_hash(user_id, closure)},
        )
    owner_values = await _match_owner_values(db, user_id)
    blocked = await _blocked_unknown(db, owner_values)
    if blocked:
        raise ApiError(
            "offboarding.active_effects",
            "该用户还有未隔离的未知执行效果，请先在执行控制台对账/隔离后再离职",
            data={"blocked_unknown": blocked},
        )

    # 先把闭包锁住（固定锁序），再核验移交安排 —— 校验读的是写锁下的行。
    closure_index = {(item["kind"], item["id"]): item for item in closure}
    locked: dict[tuple[str, str], int] = {}
    for kind in LOCK_ORDER:
        ids = [item["id"] for item in closure if item["kind"] == kind]
        if not ids:
            continue
        spec = scope.ASSET_KINDS[kind]
        found = await scope.rows(
            db,
            f"SELECT {spec.id_column} AS asset_id, {spec.revision_column} AS revision FROM {spec.table}"
            f" WHERE {spec.id_column} = ANY(%s) AND deleted_at IS NULL"
            f" ORDER BY {spec.id_column} FOR UPDATE",
            (ids,),
        )
        for item in found:
            locked[(kind, str(item["asset_id"]))] = int(item.get("revision") or 0)
        for asset_id in ids:
            if (kind, asset_id) not in locked:
                raise ApiError(
                    "asset.version_conflict",
                    f"资产 {kind}:{asset_id} 在离职移交期间被删除，请重新读取离职计划",
                )

    planned: dict[tuple[str, str], str] = {}
    for entry in assignments:
        workspace_id = entry["workspace_id"]
        await scope.assert_member(db, user, workspace_id, write=True)
        if str(entry["to_user_id"]) == str(user_id):
            # 接收人就是本次离职的账号本人：资产会被转给一个紧接着就禁用的账号，
            # 责任落到谁都进不去的地方（审计 S06）。
            raise ApiError(
                "transfer.owner_ineligible",
                f"接收账号 {target['account']} 是本次离职的账号本人，不能接收自己的资产责任",
                data={"user_id": str(user_id)},
            )
        await _assert_target_owner(db, workspace_id, entry["to_user_id"])
        for item in entry["assets"]:
            key = (item["kind"], item["id"])
            actual = closure_index.get(key)
            if actual is None:
                raise bad_param(
                    "assignments",
                    f"资产 {item['kind']}:{item['id']} 不在该用户的待处置集合内",
                )
            if str(actual["workspace_id"]) != workspace_id:
                raise bad_param(
                    "assignments",
                    f"资产 {item['kind']}:{item['id']} 属于 {actual['workspace_id']}，不能记到 {workspace_id}",
                )
            scope.require_revision_match(item["expected_revision"], locked.get(key, -1), "asset.version_conflict")
            previous = planned.get(key)
            if previous is not None and previous != entry["to_user_id"]:
                raise bad_param("assignments", f"资产 {item['kind']}:{item['id']} 被分配给了两个接收人")
            planned[key] = entry["to_user_id"]

    missing = sorted({f"{kind}:{asset_id}" for (kind, asset_id) in closure_index} - {f"{k}:{i}" for (k, i) in planned})
    if missing:
        raise ApiError(
            "offboarding.incomplete",
            f"还有 {len(missing)} 项负责资产没有安排接收人，离职计划不完整",
            data={"missing": missing},
        )

    # 「原 owner 负责的流程」必须在**改动归属之前**定下来：下面一旦把 flow 的 owner
    # 改给接收人，再按原 owner 去查就查不到刚转走的那些流程，它们的定时器会继续跑
    # （审计 S04）。人走了，计划就该停——无论责任接下来归谁。
    pause_flow_ids = [
        str(row["id"])
        for row in await scope.rows(
            db, "SELECT id FROM dfc_flow WHERE owner = ANY(%s) ORDER BY id", (owner_values,)
        )
    ]

    transferred: list[dict[str, Any]] = []
    for entry in assignments:
        to_user = await _load_user(db, entry["to_user_id"])
        for item in entry["assets"]:
            kind = item["kind"]
            spec = scope.ASSET_KINDS[kind]
            column, _ = _OWNER_COLUMNS[kind]
            await db.execute(
                f"UPDATE {spec.table} SET {column} = %s WHERE {spec.id_column} = %s",
                (await _owner_value(db, kind, to_user), item["id"]),
            )
            transferred.append(
                {
                    "kind": kind,
                    "id": item["id"],
                    "workspace_id": entry["workspace_id"],
                    "to_user_id": entry["to_user_id"],
                }
            )

    # 暂停原 owner 负责的流程的定时器：人走了但计划照跑，等于没人负责的自动写库。
    # `pause_flow_ids` 是改动归属前的命中集合，所以转走的流程也在里面（审计 S04）。
    paused_rows = await scope.rows(
        db,
        "WITH hit AS ("
        "  UPDATE dfc_schedule SET enabled = 0, next_run = NULL, paused_reason = %s"
        "  WHERE enabled = 1 AND flow_id = ANY(%s)"
        "  RETURNING flow_id"
        ") SELECT flow_id FROM hit ORDER BY flow_id",
        (PAUSED_REASON_OFFBOARDED, pause_flow_ids),
    )
    paused_schedule_ids = [str(item["flow_id"]) for item in paused_rows]

    removed_rows = await scope.rows(
        db,
        "UPDATE dfc_workspace_member SET status = %s, revision = revision + 1, removed_at = now()"
        " WHERE user_id = %s AND status = %s RETURNING workspace_id",
        (MEMBER_REMOVED, user_id, MEMBER_ACTIVE),
    )
    removed_memberships = sorted(str(item["workspace_id"]) for item in removed_rows)
    if removed_memberships:
        # 成员集合变了，空间头的 member_revision 必须跟着变（见 space.py 的注释：
        # 两套 revision 不能混，改了成员就不能只 bump permission_revision）。
        await db.execute(
            "UPDATE dfc_workspace SET member_revision = member_revision + 1 WHERE id = ANY(%s)",
            (removed_memberships,),
        )

    active_execution_ids = await _active_execution_ids(db, owner_values)
    await db.execute(
        "UPDATE dfc_user SET status = %s WHERE id = %s",
        (USER_STATUS_DISABLED, user_id),
    )
    # 撤会话走 `session.revoke_account`：它用传进来的 `db`（不另起事务），所以在
    # `idempotency.run` 的事务里与禁用账号一起提交/一起回滚。旧实现直接 DELETE 会话
    # 行，撤了但没走统一口径：没有 `revoked_at`/`revoke_reason` 可审计，会话表里也
    # 查不到「为什么掉了」。语义上禁用账号 = 全部会话失效（契约 `:1614`
    # 「撤会话/WS/个人凭据」），`revoked_at` 落库后 token 校验（`session.py:273` 的
    # `revoked_at IS NULL`）自然拒绝，`sessions_revoked: true` 才是真的。
    await session_service.revoke_account(db, str(target.get("account") or ""))

    plan_json = {
        "expected_user_revision": expected_user_revision,
        "asset_set_hash": asset_set_hash,
        "assignments": [
            {
                "workspace_id": entry["workspace_id"],
                "to_user_id": entry["to_user_id"],
                "assets": [
                    {"kind": item["kind"], "id": item["id"], "expected_revision": item["expected_revision"]}
                    for item in entry["assets"]
                ],
            }
            for entry in assignments
        ],
        "transferred": transferred,
        "paused_schedule_ids": paused_schedule_ids,
        "removed_memberships": removed_memberships,
    }
    offboarding_id = new_id("offb_")
    await db.execute(
        "INSERT INTO dfc_offboarding"
        " (id, user_id, state, plan_json, created_by, created_at, completed_at, revision)"
        " VALUES (%s, %s, 'completed', %s, %s, now(), now(), 1)",
        (offboarding_id, user_id, Jsonb(plan_json), str(user.get("id") or "")),
    )

    permission_revision = await perm.bump_revision(db)
    await audit_service.record_for(
        db=None,
        user=user,
        action="执行离职移交",
        target=(
            f"{target['account']}：移交 {len(transferred)} 项、移除 {len(removed_memberships)} 个成员身份、"
            f"暂停 {len(paused_schedule_ids)} 个计划（{offboarding_id}）"
        ),
        ip=ip,
        conn=db,
    )
    return 200, {
        "user_id": user_id,
        "status": "禁用",
        "transferred": transferred,
        "removed_memberships": removed_memberships,
        "permission_revision": permission_revision,
        "sessions_revoked": True,
        "paused_schedule_ids": paused_schedule_ids,
        "active_execution_ids": active_execution_ids,
    }


# --------------------------------------------------------------------------- #
# 供 accounts.py 复用：§9.9.3 末段「禁用/删除不得绕过离职闭包」
# --------------------------------------------------------------------------- #
async def assert_offboarding_clear(db: Any, user_id: str) -> None:
    """禁用或删除账号前必须确认它没有负责资产与活动效果。

    契约 §9.9.3 末段原文：既有 PUT / DELETE users「不得绕过闭包：禁用/删除有
    负责资产或活动/unknown 效果者 409 `user.offboarding_required`」。这里只做
    读检查，写操作仍在调用方（`accounts.update_user` / `accounts.delete_user`）。
    """
    row = await scope.row(
        db, "SELECT id, account FROM dfc_user WHERE id = %s", (str(user_id),)
    )
    if row is None:
        return  # 不存在时由调用方报 user.not_found，这里不抢错误码
    assets = await _user_assets(db, row)
    owner_values = await _match_owner_values(db, str(row["id"]))
    active_executions = await _active_execution_ids(db, owner_values)
    blocked = await _blocked_unknown(db, owner_values)
    if not assets and not active_executions and not blocked:
        return
    raise ApiError(
        "user.offboarding_required",
        "该用户仍有负责资产或活动中的执行效果，需先完成离职移交",
        data={
            "assets": [f"{item['kind']}:{item['id']}" for item in assets],
            "active_execution_ids": active_executions,
            "blocked_unknown": blocked,
        },
    )