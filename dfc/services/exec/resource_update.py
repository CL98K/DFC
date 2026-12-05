"""执行级资源更新（契约 §9.10.3、§8.10 :601-603）。

三条端点共用本模块：

* `POST /executions/{id}/resource-updates` → `accept_update`（受理即 **202**，不表示 ready/applied）
* `GET  /executions/{id}/resource-updates` → `list_updates`（纯读，无副作用）
* `GET  /executions/{id}/resource-updates/{update_id}` → `get_update`（纯读）

授权口径（契约 §8.10）：

* 写 = 流程写 `F-W`（「流程 / 编排 DAG」maintenance）+ 每项目标资源的 `DS-R`；
* 读 = 执行读 `E-R`（「运行 / 触发 / 停止执行」read）+ 每项引用资源的 `DS-R`。

受理事务只做「登记 + 冻结」：校验执行/步骤仍在运行、期望 revision、能力与兼容性，
冻结完整目标资源清单与候选 worker，按 CAS 递增一次
`dfc_execution.resource_control_revision`，然后落 `dfc_resource_update` 与
`dfc_resource_update_step`。真正的准备/推进由 worker 侧完成，因此 GET 里能看到
`accepted / preparing / ready / applied / failed / finished` 全闭集，而 POST 只返回 accepted。
"""

from __future__ import annotations

import json
import os
import re
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, Sequence

from dfc.common import ids, jsonx, timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.common.paging import paged
from dfc.services.auth import perm
from dfc.services.exec.execution import (
    _fetch_all,
    _fetch_one,
    _int,
    _opt_int,
    _opt_text,
    _run,
    _text,
    _time_text,
    load_execution,
)
from dfc.services.workspace import reference as reference_service
from dfc.services.workspace import scope

#: 更新请求状态闭集（契约 §9.10.3）
UPDATE_STATES = ("accepted", "preparing", "ready", "applied", "failed", "finished")
#: 步骤状态闭集（契约 §9.10.3）
STEP_STATES = ("accepted", "preparing", "ready", "applied", "failed", "not_applied")
#: 仍未结束（占住 `uq_execution_open_resource_update`）的状态
OPEN_STATES = ("accepted", "preparing", "ready")

#: 目前支持执行级资源更新的步骤类别
SUPPORTED_STEP_KINDS = ("model", "transform")

#: 写权限：流程写 F-W → `flow.draft.write`
WRITE_PERM = ("flow", "flow.draft.write", "maintenance")
#: 读权限：执行读 E-R → `execution.read`
READ_PERM = ("runtime", "execution.read", "read")
#: 资源读权限：DS-R → `datasource.read`
RESOURCE_PERM = ("datasource", "datasource.read", "read")

ACTION_LABEL = "执行级资源更新"
EXECUTION_RUNNING = "running"
STEP_RUNNING = "running"

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


# ---- 参数解析 --------------------------------------------------------------


def _require(user: dict[str, Any] | None, spec: Sequence[str]) -> None:
    group, action, intent = spec
    perm.assert_can(user, group, action, intent)


def _positive_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise bad_param(name, "必须是正整数")
    if value <= 0:
        raise bad_param(name, "必须是正整数")
    return value


def _non_empty_text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise bad_param(name, "必须是非空字符串")
    return value.strip()


def _target_item(raw: Any, name: str) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise bad_param(name, "必须是对象")
    binding_id = _non_empty_text(raw.get("binding_id"), name + ".binding_id")
    resource_id = _non_empty_text(raw.get("resource_id"), name + ".resource_id")
    version_id = _non_empty_text(raw.get("resource_version_id"), name + ".resource_version_id")
    sha256 = _non_empty_text(raw.get("sha256"), name + ".sha256").lower()
    if not _SHA256_RE.match(sha256):
        raise bad_param(name + ".sha256", "必须是 64 位小写十六进制 sha256")
    return {
        "binding_id": binding_id,
        "resource_id": resource_id,
        "resource_version_id": version_id,
        "sha256": sha256,
    }


def parse_body(body: Any) -> dict[str, Any]:
    """解析并规范化 POST 请求体（契约 §9.10.3）。

    形状不合法一律 `400 common.bad_param`；重复 `step_id` / 重复 `binding_id` 同样 400
    （契约 :1531「步骤与绑定不可重复」）。步骤按 `step_id` 排序，保证后续锁序稳定。
    """
    if not isinstance(body, dict):
        raise bad_param("body", "必须是 JSON 对象")
    expected_revision = _positive_int(body.get("expected_revision"), "expected_revision")
    note = body.get("note")
    if note is not None and not isinstance(note, str):
        raise bad_param("note", "必须是字符串")
    raw_steps = body.get("steps")
    if not isinstance(raw_steps, list) or not raw_steps:
        raise bad_param("steps", "必须是非空数组")

    steps: list[dict[str, Any]] = []
    seen_steps: set[str] = set()
    for index, raw in enumerate(raw_steps):
        name = f"steps[{index}]"
        if not isinstance(raw, dict):
            raise bad_param(name, "必须是对象")
        step_id = _non_empty_text(raw.get("step_id"), name + ".step_id")
        if step_id in seen_steps:
            raise bad_param("steps", f"步骤 {step_id} 重复")
        seen_steps.add(step_id)
        expected_scope_revision = _positive_int(
            raw.get("expected_scope_revision"), name + ".expected_scope_revision"
        )
        raw_targets = raw.get("target_resources")
        if not isinstance(raw_targets, list) or not raw_targets:
            raise bad_param(name + ".target_resources", "必须是非空数组")
        targets: list[dict[str, Any]] = []
        seen_bindings: set[str] = set()
        for offset, raw_target in enumerate(raw_targets):
            target = _target_item(raw_target, f"{name}.target_resources[{offset}]")
            if target["binding_id"] in seen_bindings:
                raise bad_param(
                    name + ".target_resources", f"绑定 {target['binding_id']} 重复"
                )
            seen_bindings.add(target["binding_id"])
            targets.append(target)
        steps.append(
            {
                "step_id": step_id,
                "expected_scope_revision": expected_scope_revision,
                "target_resources": targets,
            }
        )
    steps.sort(key=lambda item: item["step_id"])
    return {"expected_revision": expected_revision, "steps": steps, "note": note}


# ---- DTO 组装 --------------------------------------------------------------


def _json_list(value: Any) -> list[dict[str, Any]]:
    """JSONB 列 → `list[dict]`；psycopg 已解码的 list 与文本两种形态都接受。"""
    if isinstance(value, list):
        return [item for item in value if isinstance(item, dict)]
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8", "replace")
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            return []
        if isinstance(parsed, list):
            return [item for item in parsed if isinstance(item, dict)]
    return []


def _error_obj(code: Any, rule: Any) -> dict[str, Any] | None:
    """契约 :1532 的 `error`：`{err, rule, step_id?, binding_id?}`，无错误时 null。"""
    if not _opt_text(code):
        return None
    return {"err": _text(code), "rule": _opt_text(rule)}


def _member_item(member: dict[str, Any]) -> dict[str, Any]:
    """不可变集成员 → DTO 目标项（`version_id/payload_sha256` 映射为契约字段名）。"""
    return {
        "binding_id": _text(member.get("binding_id")),
        "resource_id": _text(member.get("resource_id")),
        "resource_version_id": _opt_text(member.get("version_id")),
        "sha256": _opt_text(member.get("payload_sha256")),
    }


def _applied_at(step_rows: Sequence[dict[str, Any]]) -> str | None:
    """全部 step applied 时取各自 `first_bound_at` 最大值，否则 null（契约 :1543）。"""
    if not step_rows:
        return None
    stamps: list[Any] = []
    for row in step_rows:
        if _text(row.get("state")) != "applied":
            return None
        stamp = row.get("first_bound_at")
        if stamp is None:
            return None
        stamps.append(stamp)
    if all(isinstance(stamp, datetime) for stamp in stamps):
        return _time_text(max(stamps))
    return max(_time_text(stamp) for stamp in stamps)


def _step_item(
    step_row: dict[str, Any],
    *,
    scope_row: dict[str, Any] | None,
    target_members: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    return {
        "step_id": _text(step_row.get("step_id")),
        "initial_resource_set_id": _opt_text(
            (scope_row or {}).get("initial_resource_set_id")
        ),
        "previous_resource_set_id": _opt_text(step_row.get("previous_resource_set_id")),
        "target_resource_set_id": _opt_text(step_row.get("target_resource_set_id")),
        "expected_scope_revision": _int(step_row.get("expected_scope_revision")),
        "active_scope_revision": _opt_int((scope_row or {}).get("revision")),
        "state": _text(step_row.get("state")),
        "ready_at": _time_text(step_row.get("ready_at")),
        "first_input_identity": _opt_text(step_row.get("first_input_identity")),
        "first_bound_at": _time_text(step_row.get("first_bound_at")),
        "error": _error_obj(step_row.get("error_code"), step_row.get("reason")),
        "target_resources": [_member_item(member) for member in target_members],
        "preparation_receipts": _json_list(step_row.get("preparation_receipts")),
    }


def _update_item(
    update_row: dict[str, Any],
    *,
    step_rows: Sequence[dict[str, Any]],
    step_targets: dict[str, Sequence[dict[str, Any]]],
    scopes: dict[str, dict[str, Any]],
    workspace_id: str,
    trace_id: str | None,
) -> dict[str, Any]:
    steps = [
        _step_item(
            step_row,
            scope_row=scopes.get(_text(step_row.get("step_id"))),
            target_members=step_targets.get(_text(step_row.get("step_id")), ()),
        )
        for step_row in step_rows
    ]
    return {
        "update_id": _text(update_row.get("id")),
        "execution_id": _text(update_row.get("execution_id")),
        "revision": _int(update_row.get("revision"), 1),
        "state": _text(update_row.get("state")),
        "requested_by": _opt_text(update_row.get("actor_account"))
        or _opt_text(update_row.get("requested_by")),
        "requested_at": _time_text(update_row.get("requested_at")),
        "note": _opt_text(update_row.get("note")),
        "ready_at": _time_text(update_row.get("ready_at")),
        "applied_at": _applied_at(step_rows),
        "finished_at": _time_text(update_row.get("finished_at")),
        "error": _error_obj(update_row.get("error_code"), update_row.get("reason")),
        "steps": steps,
        "audit": {
            "actor": _opt_text(update_row.get("actor_account"))
            or _opt_text(update_row.get("requested_by")),
            "workspace_id": workspace_id,
            "request_digest": _text(update_row.get("request_sha256")),
            # 0028 未给 dfc_resource_update 建 trace 列，这里给本次请求的 trace，
            # 不伪造历史值（见交付说明「未解决问题」）。
            "trace_id": trace_id,
        },
    }


# ---- 读侧装配 --------------------------------------------------------------

_UPDATE_SQL = (
    "SELECT u.*, actor.account AS actor_account"
    " FROM dfc_resource_update u"
    " LEFT JOIN dfc_user actor ON actor.id = u.requested_by"
)


async def _scopes_of(handle: Any, execution_id: str) -> dict[str, dict[str, Any]]:
    rows = await _fetch_all(
        handle,
        "SELECT * FROM dfc_execution_resource_scope WHERE execution_id = %s"
        " ORDER BY step_id",
        (execution_id,),
    )
    return {_text(row.get("step_id")): row for row in rows}


async def _steps_of(
    handle: Any, execution_id: str, update_ids: Sequence[str]
) -> dict[str, list[dict[str, Any]]]:
    if not update_ids:
        return {}
    rows = await _fetch_all(
        handle,
        "SELECT * FROM dfc_resource_update_step"
        " WHERE execution_id = %s AND update_id = ANY(%s)"
        " ORDER BY update_id, step_id",
        (execution_id, list(update_ids)),
    )
    grouped: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        grouped.setdefault(_text(row.get("update_id")), []).append(row)
    return grouped


async def _targets_of(
    handle: Any, execution_id: str, step_rows: Sequence[dict[str, Any]]
) -> dict[str, Sequence[dict[str, Any]]]:
    """每个 step 的冻结目标集成员（`target_resource_set_id` 指向不可变集）。"""
    targets: dict[str, Sequence[dict[str, Any]]] = {}
    for step_row in step_rows:
        set_id = _opt_text(step_row.get("target_resource_set_id"))
        if not set_id:
            targets[_text(step_row.get("step_id"))] = ()
            continue
        row = await _fetch_one(
            handle,
            "SELECT members FROM dfc_execution_resource_set"
            " WHERE execution_id = %s AND step_id = %s AND id = %s",
            (execution_id, _text(step_row.get("step_id")), set_id),
        )
        targets[_text(step_row.get("step_id"))] = _json_list(
            (row or {}).get("members")
        )
    return targets


async def _referenced_into(
    handle: Any,
    *,
    workspace_id: str | None,
    resource_id: str,
    version_id: str | None = None,
) -> bool:
    """跨空间资源在本次执行里是否可用：**冻结 flow 空间**是否持有精确版本引用。

    契约 :1720：本次显式更新所选的跨空间资源必须持有直接指向 execution 冻结 flow
    workspace 的 active 精确版本引用；模型空间的引用不得转授给流程空间。`version_id`
    给 `None` 时只判「该资源在本空间有任一 active 引用」（列表/详情可见性），精确
    版本判定（受理/冻结）必须给出资源版本。
    """
    if not workspace_id or not resource_id:
        return False
    found = await reference_service.active_reference_of(
        handle,
        target_workspace_id=str(workspace_id),
        source_asset_kind="resource",
        source_asset_id=str(resource_id),
        source_version_id=version_id,
    )
    return found is not None


async def _assert_resources_visible(
    handle: Any,
    user: dict[str, Any] | None,
    resource_ids: Sequence[str],
    *,
    workspace_id: str | None = None,
) -> None:
    """每项引用资源的 `DS-R`：不可见一律按 404，不回显名称或客户值（契约 :1541）。

    可见性两条路：调用者是资源所在空间的成员，或本执行冻结的 flow 空间持有指向它
    的 active 引用（契约 :1720）。跨空间引用只带来「这一个资源可按版本使用」的
    能力，不扩大到浏览源空间其它资源。
    """
    wanted = {_text(item) for item in resource_ids if _text(item)}
    if not wanted:
        return
    _require(user, RESOURCE_PERM)
    rows = await _fetch_all(
        handle,
        "SELECT id, workspace_id FROM dfc_resource"
        " WHERE id = ANY(%s) AND deleted_at IS NULL",
        (sorted(wanted),),
    )
    found = {_text(row.get("id")): _opt_text(row.get("workspace_id")) for row in rows}
    allowed = await scope.member_workspace_ids(handle, user)
    for resource_id in sorted(wanted):
        owner = found.get(resource_id)
        if owner is None:
            raise ApiError("resource.not_found", "资源不存在")
        if allowed is not None and owner not in allowed:
            if not await _referenced_into(
                handle, workspace_id=workspace_id, resource_id=resource_id
            ):
                raise ApiError("resource.not_found", "资源不存在")


def _resource_ids_of(step_rows: Sequence[dict[str, Any]], targets: dict[str, Sequence[dict[str, Any]]]) -> list[str]:
    collected: list[str] = []
    for step_row in step_rows:
        for member in targets.get(_text(step_row.get("step_id")), ()):
            collected.append(_text(member.get("resource_id")))
    return collected


async def list_updates(
    db: Any,
    user: dict[str, Any] | None,
    execution_id: str,
    *,
    page: int,
    size: int,
    trace_id: str | None = None,
) -> dict[str, Any]:
    """`GET /executions/{id}/resource-updates`（契约 §9.10.3）：分页 + 作用域 + 顶层 revision。"""
    _require(user, READ_PERM)
    execution = await load_execution(db, user, execution_id)
    workspace_id = _opt_text(execution.get("workspace_id")) or ""

    total = _int(
        await db.fetch_value(
            "SELECT count(*) FROM dfc_resource_update WHERE execution_id = %s",
            (execution_id,),
        )
    )
    offset = (page - 1) * size
    rows = await _fetch_all(
        db,
        _UPDATE_SQL
        + " WHERE u.execution_id = %s"
        " ORDER BY u.requested_at DESC, u.id DESC LIMIT %s OFFSET %s",
        (execution_id, size, offset),
    )
    scopes = await _scopes_of(db, execution_id)
    steps_by_update = await _steps_of(db, execution_id, [ _text(row.get("id")) for row in rows])

    items: list[dict[str, Any]] = []
    all_resource_ids: list[str] = []
    for row in rows:
        step_rows = steps_by_update.get(_text(row.get("id")), [])
        targets = await _targets_of(db, execution_id, step_rows)
        all_resource_ids.extend(_resource_ids_of(step_rows, targets))
        items.append(
            _update_item(
                row,
                step_rows=step_rows,
                step_targets=targets,
                scopes=scopes,
                workspace_id=workspace_id,
                trace_id=trace_id,
            )
        )
    # GET 若任一引用无权则整体拒绝
    await _assert_resources_visible(
        db, user, all_resource_ids, workspace_id=workspace_id
    )

    return paged(
        items,
        total,
        page,
        size,
        execution_id=execution_id,
        revision=_int(execution.get("resource_control_revision"), 1),
        scopes=[
            {
                "step_id": _text(row.get("step_id")),
                "initial_resource_set_id": _opt_text(row.get("initial_resource_set_id")),
                "active_resource_set_id": _opt_text(row.get("active_resource_set_id")),
                "revision": _int(row.get("revision")),
            }
            for _, row in sorted(scopes.items())
        ],
    )


async def get_update(
    db: Any,
    user: dict[str, Any] | None,
    execution_id: str,
    update_id: str,
    *,
    trace_id: str | None = None,
) -> dict[str, Any]:
    """`GET /executions/{id}/resource-updates/{update_id}`（契约 §9.10.3）。"""
    _require(user, READ_PERM)
    execution = await load_execution(db, user, execution_id)
    workspace_id = _opt_text(execution.get("workspace_id")) or ""
    row = await _fetch_one(
        db, _UPDATE_SQL + " WHERE u.execution_id = %s AND u.id = %s", (execution_id, update_id)
    )
    if row is None:
        raise ApiError("resource_update.not_found", "资源更新请求不存在")
    step_rows = (await _steps_of(db, execution_id, [update_id])).get(update_id, [])
    targets = await _targets_of(db, execution_id, step_rows)
    await _assert_resources_visible(
        db, user, _resource_ids_of(step_rows, targets), workspace_id=workspace_id
    )
    return _update_item(
        row,
        step_rows=step_rows,
        step_targets=targets,
        scopes=await _scopes_of(db, execution_id),
        workspace_id=workspace_id,
        trace_id=trace_id,
    )


# ---- 受理 ------------------------------------------------------------------


async def _kinds_of(handle: Any, flow_id: str) -> dict[str, str]:
    rows = await _fetch_all(
        handle, "SELECT step_id, kind FROM dfc_flow_step WHERE flow_id = %s", (flow_id,)
    )
    return {_text(row.get("step_id")): _text(row.get("kind")) for row in rows}


async def _version_of(
    handle: Any,
    target: dict[str, Any],
    *,
    workspace_id: str,
    binding_id: str,
) -> dict[str, Any]:
    """取不可变资源版本行；不可见与不存在同口径（不泄漏其它空间）。

    资源属于别的空间时，还要求本执行冻结的 flow 空间持有指向「这个资源 + 这个
    精确版本」的 active 引用（契约 :1720）；指向模型空间的引用不算（不可转授）。
    """
    version_row = await _fetch_one(
        handle,
        "SELECT v.id AS id, v.sha256 AS sha256, v.columns AS columns,"
        "       r.workspace_id AS workspace_id"
        " FROM dfc_resource_version v"
        " JOIN dfc_resource r ON r.id = v.resource_id"
        " WHERE v.id = %s AND v.resource_id = %s AND r.deleted_at IS NULL",
        (target["resource_version_id"], target["resource_id"]),
    )
    if version_row is None:
        raise ApiError("resource.version_not_found", "资源版本不存在")
    owner = _opt_text(version_row.get("workspace_id"))
    if owner != workspace_id and not await _referenced_into(
        handle,
        workspace_id=workspace_id,
        resource_id=_text(target["resource_id"]),
        version_id=_text(target["resource_version_id"]),
    ):
        raise ApiError("resource.version_not_found", "资源版本不存在")
    if _opt_text(version_row.get("sha256")) != target["sha256"]:
        raise ApiError(
            "resource_update.incompatible",
            f"绑定 {binding_id} 的 sha256 与不可变版本不符，请按安全检查项修正",
        )
    return version_row


def _binding_member(
    target: dict[str, Any], version_row: dict[str, Any]
) -> dict[str, Any]:
    """首次绑定的冻结成员：设计 :4230 的完整规范清单六列。

    `schema_sha256` 由版本行的 `columns` 规范摘要推导；仓库没有索引规格事实，
    `index_spec_sha256` 取空清单的规范摘要（不伪造索引）。
    """
    columns_raw = version_row.get("columns")
    try:
        columns = json.loads(columns_raw) if isinstance(columns_raw, str) and columns_raw else []
    except ValueError:
        columns = []
    return {
        "binding_id": target["binding_id"],
        "resource_id": target["resource_id"],
        "version_id": target["resource_version_id"],
        "payload_sha256": target["sha256"],
        "schema_sha256": jsonx.canonical_digest({"columns": columns}),
        "index_spec_sha256": jsonx.canonical_digest({}),
    }


async def _pin_members(handle: Any, update_id: str, plan: Sequence[dict[str, Any]]) -> None:
    """把这次请求冻结的每个版本钉住（`pin_kind='execution'`，`holder_id`=请求 id）。

    契约 §9.10.2 / §8.8：执行一旦读了某版资源，这版就不能被裁剪或删除。此前
    `dfc_resource_version_pin` 只有写入口没有生产调用方，于是删除保护、
    `pins_summary`、`prune_versions` 的 pin 守卫全在空转。钉住的时机是**受理时**
    （`_accept` 与步骤集写在同一事务）：受理就是「即将读这一版」的持久承诺，
    等真正读取再钉会留下被裁剪的窗口。释放点在 `finish_open_updates`。
    """
    for step in plan:
        for member in step["frozen_members"]:
            await _run(
                handle,
                "INSERT INTO dfc_resource_version_pin"
                " (resource_id, version_id, pin_kind, holder_id)"
                " VALUES (%s, %s, 'execution', %s) ON CONFLICT DO NOTHING",
                (
                    member["resource_id"],
                    member["version_id"],
                    update_id,
                ),
            )


async def _plan_step(
    handle: Any,
    *,
    execution_id: str,
    item: dict[str, Any],
    kinds: dict[str, str],
    workspace_id: str,
) -> dict[str, Any]:
    """校验一个 step 的目标集并冻结「目标集成员 + 候选 worker」。"""
    step_id = item["step_id"]
    step_row = await _fetch_one(
        handle,
        "SELECT * FROM dfc_exec_step WHERE execution_id = %s AND step_id = %s",
        (execution_id, step_id),
    )
    if step_row is None:
        raise ApiError("execution.step_not_found", f"执行 {execution_id} 下没有 step {step_id}")
    step_status = _text(step_row.get("status"))
    if step_status != STEP_RUNNING:
        raise ApiError(
            "resource_update.state_conflict",
            f"当前不能受理资源更新（步骤 {step_id} 当前 {step_status}）",
        )
    kind = kinds.get(step_id) or "transform"
    if kind not in SUPPORTED_STEP_KINDS:
        raise ApiError(
            "resource_update.unsupported",
            f"步骤 {step_id} 的类别 {kind} 不支持执行级资源更新",
        )

    scope_row = await _fetch_one(
        handle,
        "SELECT * FROM dfc_execution_resource_scope WHERE execution_id = %s AND step_id = %s",
        (execution_id, step_id),
    )
    if scope_row is None:
        raise ApiError(
            "resource_update.unsupported",
            f"步骤 {step_id} 没有冻结的资源集，不能做执行级资源更新",
        )
    active_revision = _int(scope_row.get("revision"))
    if item["expected_scope_revision"] != active_revision:
        raise ApiError(
            "resource_update.version_conflict",
            f"资源作用域已改变（步骤 {step_id} 当前 {active_revision}）",
        )

    previous_set_id = _opt_text(scope_row.get("active_resource_set_id"))
    initial_row = await _fetch_one(
        handle,
        "SELECT members FROM dfc_execution_resource_set"
        " WHERE execution_id = %s AND step_id = %s AND id = %s",
        (execution_id, step_id, _opt_text(scope_row.get("initial_resource_set_id"))),
    )
    members = _json_list((initial_row or {}).get("members"))
    if not members:
        # 首次绑定：执行启动时 flow 快照里没有资源绑定事实（见 `freeze_initial_sets`），
        # 初始集因此为空。此时本次请求的目标集就是该步骤的首次绑定定义——不伪造
        # 既有绑定，也不假装它「不可读」。
        frozen = []
        for target in item["target_resources"]:
            version_row = await _version_of(
                handle,
                target,
                workspace_id=workspace_id,
                binding_id=target["binding_id"],
            )
            frozen.append(_binding_member(target, version_row))
        return {
            "step_id": step_id,
            "expected_scope_revision": active_revision,
            "previous_resource_set_id": previous_set_id,
            "frozen_members": frozen,
            "frozen_candidates": _candidates_of(step_row, workspace_id),
            "first_binding": True,
        }
    by_binding = {_text(member.get("binding_id")): member for member in members}
    requested = {target["binding_id"]: target for target in item["target_resources"]}
    if set(requested) != set(by_binding):
        raise bad_param(
            f"steps[{step_id}].target_resources",
            "必须精确覆盖该步骤的全部绑定位置（含未变化的资源），不能按 resource_id 去重或只提交差量",
        )

    frozen: list[dict[str, Any]] = []
    for member in members:
        binding_id = _text(member.get("binding_id"))
        target = requested[binding_id]
        if target["resource_id"] != _text(member.get("resource_id")):
            raise ApiError(
                "resource_update.incompatible",
                f"绑定 {binding_id} 不能换成另一个资源，请按安全检查项修正",
            )
        # 版本不可见/不存在/摘要不符一律由 `_version_of` 统一判定：跨空间资源只有
        # 本执行冻结的 flow 空间持有精确版本引用时才放行（契约 :1720）。
        await _version_of(
            handle, target, workspace_id=workspace_id, binding_id=binding_id
        )
        updated = dict(member)
        updated["version_id"] = target["resource_version_id"]
        updated["payload_sha256"] = target["sha256"]
        frozen.append(updated)

    return {
        "step_id": step_id,
        "expected_scope_revision": active_revision,
        "previous_resource_set_id": previous_set_id,
        "frozen_members": frozen,
        "frozen_candidates": _candidates_of(step_row, workspace_id),
    }


def _candidates_of(step_row: dict[str, Any], workspace_id: str) -> list[dict[str, Any]]:
    """冻结候选 worker（契约 :1538）：受理时就是此刻执行上下文里的安全候选。

    没有上报 worker 时用步骤自身占位，保证 `frozen_candidates` 非空（0028 有 CHECK
    `jsonb_array_length > 0`），且不编造不存在的实例。
    """
    worker = _opt_text(step_row.get("worker")) or "local"
    return [
        {
            "worker": worker,
            "owner_instance_id": _opt_text(step_row.get("owner_instance_id")),
            "epoch": _int(step_row.get("epoch")),
            "attempt": _int(step_row.get("attempt")),
            "workspace_id": workspace_id,
        }
    ]


async def _accept(
    handle: Any,
    user: dict[str, Any] | None,
    execution_id: str,
    parsed: dict[str, Any],
    *,
    request_digest: str,
    idempotency_key: str,
    trace_id: str | None,
) -> tuple[int, dict[str, Any]]:
    _require(user, WRITE_PERM)
    execution = await load_execution(handle, user, execution_id, for_update=True)
    workspace_id = _opt_text(execution.get("workspace_id")) or ""
    # 普通角色必须是 execution 冻结 workspace 的 active 成员
    await scope.assert_member(handle, user, workspace_id)
    _require(user, RESOURCE_PERM)

    status = _text(execution.get("status"))
    if status != EXECUTION_RUNNING:
        raise ApiError(
            "resource_update.state_conflict", f"当前不能受理资源更新（当前 {status}）"
        )

    current_revision = _int(execution.get("resource_control_revision"), 1)
    if parsed["expected_revision"] != current_revision:
        raise ApiError(
            "resource_update.version_conflict",
            f"资源作用域已改变（当前 {current_revision}）",
        )

    open_row = await _fetch_one(
        handle,
        "SELECT id, state FROM dfc_resource_update"
        " WHERE execution_id = %s AND state = ANY(%s) LIMIT 1",
        (execution_id, list(OPEN_STATES)),
    )
    if open_row is not None:
        raise ApiError(
            "resource_update.state_conflict",
            "当前不能受理资源更新（已有未结束请求 "
            f"{_text(open_row.get('id'))}，当前 {_text(open_row.get('state'))}）",
        )

    kinds = await _kinds_of(handle, _text(execution.get("flow_id")))
    plan = [
        await _plan_step(
            handle,
            execution_id=execution_id,
            item=item,
            kinds=kinds,
            workspace_id=workspace_id,
        )
        for item in parsed["steps"]
    ]

    # CAS：受理成功才递增一次持久修订
    updated = await _run(
        handle,
        "UPDATE dfc_execution"
        " SET resource_control_revision = resource_control_revision + 1, rev = rev + 1"
        " WHERE id = %s AND resource_control_revision = %s",
        (execution_id, current_revision),
    )
    if not updated:
        raise ApiError(
            "resource_update.version_conflict",
            f"资源作用域已改变（当前 {current_revision}）",
        )

    requested_at = timeutil.now()
    update_id = ids.new_id("ru")
    await _run(
        handle,
        "INSERT INTO dfc_resource_update"
        " (id, execution_id, state, request_sha256, idempotency_key,"
        "  expected_control_revision, revision, requested_by, requested_at, note)"
        " VALUES (%s, %s, 'accepted', %s, %s, %s, 1, %s, %s, %s)",
        (
            update_id,
            execution_id,
            request_digest,
            idempotency_key,
            current_revision,
            _text(user.get("id")) if user else "",
            requested_at,
            parsed["note"],
        ),
    )
    for step in plan:
        set_id = ids.new_id("rset")
        await _run(
            handle,
            "INSERT INTO dfc_execution_resource_set"
            " (id, execution_id, step_id, members, manifest_sha256, created_at)"
            " VALUES (%s, %s, %s, %s::jsonb, %s, %s)",
            (
                set_id,
                execution_id,
                step["step_id"],
                json.dumps(step["frozen_members"], ensure_ascii=False, sort_keys=True),
                jsonx.canonical_digest(step["frozen_members"]),
                requested_at,
            ),
        )
        await _run(
            handle,
            "INSERT INTO dfc_resource_update_step"
            " (update_id, execution_id, step_id, expected_scope_revision,"
            "  previous_resource_set_id, target_resource_set_id, state,"
            "  frozen_candidates, preparation_receipts)"
            " VALUES (%s, %s, %s, %s, %s, %s, 'accepted', %s::jsonb, '[]'::jsonb)",
            (
                update_id,
                execution_id,
                step["step_id"],
                step["expected_scope_revision"],
                step["previous_resource_set_id"],
                set_id,
                json.dumps(step["frozen_candidates"], ensure_ascii=False, sort_keys=True),
            ),
        )

    await _pin_members(handle, update_id, plan)
    payload = await _update_payload(
        handle,
        execution_id,
        update_id,
        workspace_id=workspace_id,
        trace_id=trace_id,
    )
    return 202, payload


async def _update_payload(
    handle: Any,
    execution_id: str,
    update_id: str,
    *,
    workspace_id: str,
    trace_id: str | None,
) -> dict[str, Any]:
    row = await _fetch_one(
        handle, _UPDATE_SQL + " WHERE u.execution_id = %s AND u.id = %s", (execution_id, update_id)
    )
    if row is None:  # pragma: no cover - 刚插入必然存在
        raise ApiError("resource_update.not_found", "资源更新请求不存在")
    step_rows = (await _steps_of(handle, execution_id, [update_id])).get(update_id, [])
    targets = await _targets_of(handle, execution_id, step_rows)
    return _update_item(
        row,
        step_rows=step_rows,
        step_targets=targets,
        scopes=await _scopes_of(handle, execution_id),
        workspace_id=workspace_id,
        trace_id=trace_id,
    )


async def accept_update(
    db: Any,
    user: dict[str, Any] | None,
    execution_id: str,
    body: Any,
    *,
    request_digest: str,
    idempotency_key: str,
    trace_id: str | None = None,
    conn: Any | None = None,
) -> tuple[int, dict[str, Any]]:
    """受理 `POST /executions/{id}/resource-updates`。

    返回 `(202, Update DTO)`。`conn` 由幂等层传入（同一事务连接）；独立调用时自己开事务。
    """
    parsed = parse_body(body)
    if conn is not None:
        return await _accept(
            conn,
            user,
            execution_id,
            parsed,
            request_digest=request_digest,
            idempotency_key=idempotency_key,
            trace_id=trace_id,
        )
    async with db.transaction() as own:
        return await _accept(
            own,
            user,
            execution_id,
            parsed,
            request_digest=request_digest,
            idempotency_key=idempotency_key,
            trace_id=trace_id,
        )


# ---- 推进段：准备 → ready → 首采用 → 结束收敛 ------------------------------
#
# 锁序（设计 :4291/:4292，不得调换）：
#   控制事务：execution → 全部相关 scope（step_id 升序）→ 请求（update_id 升序）
#             → 逐步骤记录（step_id 升序）
#   绑定事务：单 scope → 请求 → 逐步骤记录；拿到请求锁后绝不再取 scope / execution 锁
# 每次进入本段都先按序取锁，禁止「先查后锁」再回头补锁。

_SCOPE_CONFLICT = "resource_update.scope_conflict"
_PREPARE_FAILED = "resource_update.preparation_failed"


def _unwrap(handle: Any) -> Any:
    """取到能真正执行 SQL 的句柄。

    psycopg 的事务对象（`AsyncTransaction`）只有 `.connection`，没有 `execute/fetch_one`；
    服务层既可能收到 `Database`、连接、也可能收到已经开着事务的句柄，统一在这里解包。
    """
    target = handle
    for _ in range(4):
        if hasattr(target, "execute") or hasattr(target, "fetch_one") or hasattr(
            target, "fetch_all"
        ):
            return target
        inner = getattr(target, "connection", None)
        if inner is None:
            return target
        target = inner
    return target


@asynccontextmanager
async def _tx(handle: Any) -> Any:
    """已有事务连接就直接用，独立句柄（`db`）就自己开一个。"""
    target = _unwrap(handle)
    if hasattr(target, "transaction"):
        async with target.transaction() as conn:
            yield _unwrap(conn)
    else:
        yield target


async def _lock_execution(handle: Any, execution_id: str) -> dict[str, Any]:
    row = await _fetch_one(
        handle,
        "SELECT * FROM dfc_execution WHERE id = %s FOR UPDATE",
        (execution_id,),
    )
    if row is None:
        raise ApiError("execution.not_found", f"执行 {execution_id} 不存在")
    return row


async def _lock_scopes(
    handle: Any, execution_id: str, *, step_ids: Sequence[str] | None = None
) -> dict[str, dict[str, Any]]:
    """按 step_id 升序锁 scope 行（传 `step_ids` 时只锁这些，仍然升序）。"""
    sql = "SELECT * FROM dfc_execution_resource_scope WHERE execution_id = %s"
    params: list[Any] = [execution_id]
    if step_ids is not None:
        sql += " AND step_id = ANY(%s)"
        params.append(sorted(_text(step_id) for step_id in step_ids))
    sql += " ORDER BY step_id FOR UPDATE"
    rows = await _fetch_all(handle, sql, tuple(params))
    return {_text(row.get("step_id")): row for row in rows}


async def _lock_update_row(
    handle: Any, execution_id: str, update_id: str
) -> dict[str, Any]:
    row = await _fetch_one(
        handle,
        "SELECT * FROM dfc_resource_update"
        " WHERE execution_id = %s AND id = %s FOR UPDATE",
        (execution_id, update_id),
    )
    if row is None:
        raise ApiError("resource_update.not_found", "资源更新请求不存在")
    return row


async def _lock_open_update(
    handle: Any, execution_id: str
) -> dict[str, Any] | None:
    rows = await _fetch_all(
        handle,
        "SELECT * FROM dfc_resource_update WHERE execution_id = %s AND state = ANY(%s)"
        " ORDER BY id FOR UPDATE",
        (execution_id, list(OPEN_STATES)),
    )
    return rows[0] if rows else None


async def _lock_step_rows(
    handle: Any,
    execution_id: str,
    update_id: str,
    *,
    step_ids: Sequence[str] | None = None,
) -> list[dict[str, Any]]:
    sql = (
        "SELECT * FROM dfc_resource_update_step"
        " WHERE execution_id = %s AND update_id = %s"
    )
    params: list[Any] = [execution_id, update_id]
    if step_ids is not None:
        sql += " AND step_id = ANY(%s)"
        params.append(sorted(_text(step_id) for step_id in step_ids))
    sql += " ORDER BY step_id FOR UPDATE"
    return await _fetch_all(handle, sql, tuple(params))


# ---- 准备收据 --------------------------------------------------------------


def _receipt_of(raw: Any) -> dict[str, Any]:
    """规范化一条准备收据（持久事实，写前全量校验）。"""
    name = "receipt"
    if not isinstance(raw, dict):
        raise bad_param(name, "必须是对象")
    node_id = _non_empty_text(
        raw.get("node_id") if raw.get("node_id") is not None else raw.get("worker"),
        f"{name}.node_id",
    )
    manifest = _non_empty_text(
        raw.get("set_manifest_sha256"), f"{name}.set_manifest_sha256"
    )
    if not _SHA256_RE.match(manifest):
        raise bad_param(f"{name}.set_manifest_sha256", "必须是 64 位小写十六进制摘要")
    index_sha = raw.get("index_sha256")
    if index_sha in (None, ""):
        index_sha_text = ""
    else:
        index_sha_text = _non_empty_text(index_sha, f"{name}.index_sha256")
        if not _SHA256_RE.match(index_sha_text):
            raise bad_param(f"{name}.index_sha256", "必须是 64 位小写十六进制摘要")
    attempt = _int(raw.get("attempt"), 0)
    epoch = _int(raw.get("epoch"), 0)
    if attempt < 0 or epoch < 0:
        raise bad_param(name, "attempt / epoch 不能为负")
    receipt = {
        "node_id": node_id,
        "owner": _opt_text(raw.get("owner")) or "",
        "owner_instance_id": _opt_text(raw.get("owner_instance_id")) or "",
        "lease_id": _opt_text(raw.get("lease_id")) or "",
        "attempt": attempt,
        "epoch": epoch,
        "set_manifest_sha256": manifest,
        "index_sha256": index_sha_text,
        "ready_at": _opt_text(raw.get("ready_at")) or timeutil.fmt(),
        "error_code": _opt_text(raw.get("error_code")),
        "reason": _opt_text(raw.get("reason")),
    }
    # 准备授权域（契约 §9.10.3 :1726）：带授权代次的收据额外记下授权身份，
    # 好让推进时能区分「当前 active 代次的收据」与「旧代次/租约域收据」。
    # 不带授权的历史收据仍是上面固定的 10 键，形态不变。
    preparation_id = _opt_text(raw.get("preparation_id"))
    if preparation_id is not None:
        generation = _int(raw.get("generation"), 0)
        if generation <= 0:
            raise bad_param(f"{name}.generation", "必须是正整数")
        receipt["preparation_id"] = preparation_id
        receipt["generation"] = generation
        receipt["worker_boot_id"] = _opt_text(raw.get("worker_boot_id")) or ""
        receipt["principal_id"] = _opt_text(raw.get("principal_id")) or ""
    return receipt


def _proof_identity(receipt: dict[str, Any]) -> dict[str, Any]:
    """去掉准备时刻后的「证明本体」：同一份证明换了时刻也还是同一份。"""
    return {key: value for key, value in receipt.items() if key != "ready_at"}


def _merge_receipt(
    receipts: Sequence[dict[str, Any]], incoming: dict[str, Any]
) -> tuple[list[dict[str, Any]], bool]:
    """同节点收据按 (attempt, epoch, generation) 取代；旧证明不得覆盖当前证明。"""
    node_id = incoming["node_id"]
    # 准备授权代次也算进取代键：同 attempt/epoch 下旧代次的收据不得盖掉新代次
    # （契约 §9.10.3 :1726「旧代际收据不可重新计数」）。
    new_key = (
        incoming["attempt"],
        incoming["epoch"],
        _int(incoming.get("generation"), 0),
    )
    current: dict[str, Any] | None = None
    others: list[dict[str, Any]] = []
    for existing in receipts:
        if _text(existing.get("node_id")) == node_id:
            current = existing
        else:
            others.append(existing)
    if current is not None:
        old_key = (
            _int(current.get("attempt"), 0),
            _int(current.get("epoch"), 0),
            _int(current.get("generation"), 0),
        )
        if new_key < old_key:
            return list(receipts), False
        if new_key == old_key and dict(current) == incoming:
            return list(receipts), False
    merged = others + [incoming]
    merged.sort(key=lambda item: _text(item.get("node_id")))
    return merged, True


def _advance_result(
    payload: dict[str, Any],
    *,
    advanced: bool,
    reason: str | None,
    detail: dict[str, Any] | None = None,
) -> dict[str, Any]:
    result: dict[str, Any] = {
        "update": payload,
        "advanced": advanced,
        "reason": reason,
        "update_id": payload.get("update_id"),
        "state": payload.get("state"),
        "revision": payload.get("revision"),
    }
    if detail:
        result.update(detail)
    return result


async def _payload(
    handle: Any,
    execution_id: str,
    update_id: str,
    *,
    workspace_id: str,
    trace_id: str | None,
) -> dict[str, Any]:
    return await _update_payload(
        handle,
        execution_id,
        update_id,
        workspace_id=workspace_id,
        trace_id=trace_id,
    )


async def mark_preparing(
    handle: Any,
    execution_id: str,
    update_id: str,
    *,
    trace_id: str | None = None,
) -> dict[str, Any]:
    """`accepted → preparing`：准备开始，请求 revision 同事务 +1。

    进入 preparing 的同时为**每个冻结候选**写一份独立的准备授权（契约 §9.10.3 :1725）：
    授权与定向投递 outbox 同事务落库，此后准备事件按授权判权，不再要求候选持有该步骤
    唯一的 runtime lease。
    """
    async with _tx(handle) as conn:
        execution = await _lock_execution(conn, execution_id)
        await _lock_scopes(conn, execution_id)
        update_row = await _lock_update_row(conn, execution_id, update_id)
        step_rows = await _lock_step_rows(conn, execution_id, update_id)
        workspace_id = _opt_text(execution.get("workspace_id")) or ""
        state = _text(update_row.get("state"))
        payload = await _payload(
            conn, execution_id, update_id, workspace_id=workspace_id, trace_id=trace_id
        )
        if state not in OPEN_STATES:
            return _advance_result(payload, advanced=False, reason=f"update_{state}")
        if state == "preparing":
            return _advance_result(payload, advanced=False, reason="already_preparing")
        if state == "ready":
            return _advance_result(payload, advanced=False, reason="already_ready")

        await _run(
            conn,
            "UPDATE dfc_resource_update SET state = 'preparing', revision = revision + 1"
            " WHERE execution_id = %s AND id = %s",
            (execution_id, update_id),
        )
        await _run(
            conn,
            "UPDATE dfc_resource_update_step SET state = 'preparing'"
            " WHERE execution_id = %s AND update_id = %s AND state = 'accepted'",
            (execution_id, update_id),
        )
        await _open_preparations(
            conn, execution, update_row, step_rows, trace_id=trace_id
        )
        payload = await _payload(
            conn, execution_id, update_id, workspace_id=workspace_id, trace_id=trace_id
        )
        return _advance_result(payload, advanced=True, reason="preparing")


async def record_receipt(
    handle: Any,
    execution_id: str,
    update_id: str,
    step_id: str,
    receipt: Any,
    *,
    trace_id: str | None = None,
) -> dict[str, Any]:
    """持久一条步骤准备收据；收据是持久事实，变化时请求 revision +1。"""
    incoming = _receipt_of(receipt)
    async with _tx(handle) as conn:
        execution = await _lock_execution(conn, execution_id)
        await _lock_scopes(conn, execution_id)
        update_row = await _lock_update_row(conn, execution_id, update_id)
        step_rows = await _lock_step_rows(
            conn, execution_id, update_id, step_ids=[step_id]
        )
        workspace_id = _opt_text(execution.get("workspace_id")) or ""
        if not step_rows:
            raise ApiError(
                "resource_update.step_not_found",
                f"资源更新 {update_id} 下没有 step {step_id}",
            )
        step_row = step_rows[0]
        state = _text(update_row.get("state"))
        payload = await _payload(
            conn, execution_id, update_id, workspace_id=workspace_id, trace_id=trace_id
        )
        if state not in OPEN_STATES:
            return _advance_result(
                payload, advanced=False, reason=f"update_{state}", detail={"receipt": incoming}
            )

        receipts = _json_list(step_row.get("preparation_receipts"))
        if isinstance(receipt, dict) and _opt_text(receipt.get("ready_at")) is None:
            # 重放旧结果时调用方通常不带准备时刻，`_receipt_of` 会补一个秒级的
            # `timeutil.fmt()`；跨秒重放就会让同一份证明看起来是新事实、白涨一次
            # revision（`_merge_receipt` 按整份字典比对）。这里沿用已有证明的时刻。
            identity = _proof_identity(incoming)
            for existing in receipts:
                if _proof_identity(dict(existing)) == identity:
                    incoming["ready_at"] = (
                        _opt_text(existing.get("ready_at")) or incoming["ready_at"]
                    )
                    break
        merged, changed = _merge_receipt(receipts, incoming)
        if not changed:
            return _advance_result(
                payload, advanced=False, reason="unchanged", detail={"receipt": incoming}
            )

        await _run(
            conn,
            "UPDATE dfc_resource_update_step"
            " SET preparation_receipts = %s::jsonb,"
            "     state = CASE WHEN state = 'accepted' THEN 'preparing' ELSE state END"
            " WHERE execution_id = %s AND update_id = %s AND step_id = %s",
            (
                json.dumps(merged, ensure_ascii=False, sort_keys=True),
                execution_id,
                update_id,
                step_id,
            ),
        )
        # 收据与（可能发生的）accepted→preparing 合并为一次事实变化，只 +1
        await _run(
            conn,
            "UPDATE dfc_resource_update SET revision = revision + 1"
            " WHERE execution_id = %s AND id = %s",
            (execution_id, update_id),
        )
        payload = await _payload(
            conn, execution_id, update_id, workspace_id=workspace_id, trace_id=trace_id
        )
        return _advance_result(
            payload, advanced=True, reason="receipt_recorded", detail={"receipt": incoming}
        )


# ---- 准备收据的**生产写入方**（D-210、契约 :1693）--------------------------
#
# `promote_ready` 只认「同一冻结候选 + 同 `set_manifest_sha256` + 非空
# `index_sha256`」的收据（`_matching_receipt`）。在本次改动之前，全仓只有测试直接调
# `record_receipt` 手工拼这 10 个键，生产侧根本没有写入方，`preparing → ready` 因此
# 不可达。`record_prepared_receipt` 就是那个写入方：它按契约 §9.10.3 第 2 步校验
# worker 上报的**完整目标材料 + 全部绑定索引**，全部匹配才落收据，任何一项不符都
# fail closed（绝不写「万能收据」）。
#
# 持久结构的约束（`_receipt_of` 只存 10 键）决定了参数的落位：
# `material{sha256,size,codec_version,canonical_order_sha256}` 与 `indexes[]` 是
# **校验输入**，校验通过后折叠进 `index_sha256`（索引/材料合同的摘要）——这是 10 键里
# 唯一可以承载「材料 + 索引合同」的摘要位，也是幂等比较的依据：同输入 ⇒ 同摘要 ⇒
# `_merge_receipt` 判定未变化 ⇒ revision 不涨。


def _non_negative_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise bad_param(name, "必须是非负整数")
    if value < 0:
        raise bad_param(name, "必须是非负整数")
    return value


def _column_names(value: Any) -> list[str]:
    if not isinstance(value, (list, tuple)) or not value:
        raise bad_param("columns", "必须是列名的非空数组")
    return [_non_empty_text(item, "columns") for item in value]


def _index_entries(value: Any) -> list[dict[str, str]]:
    """`indexes[]` → 按 `binding_id` 排序的 `[{binding_id, index_contract_sha256}]`。"""
    if not isinstance(value, (list, tuple)):
        raise bad_param("indexes", "必须是索引核验记录数组")
    entries: list[dict[str, str]] = []
    for item in value:
        if not isinstance(item, dict):
            raise bad_param("indexes", "每项必须是对象")
        binding_id = _non_empty_text(item.get("binding_id"), "indexes.binding_id")
        contract = _non_empty_text(
            item.get("index_contract_sha256"),
            "indexes.index_contract_sha256",
        )
        if not _SHA256_RE.match(contract):
            raise bad_param(
                "indexes.index_contract_sha256", "必须是 64 位小写十六进制摘要"
            )
        if item.get("verified") is not True:
            raise bad_param("indexes.verified", "索引未核验通过的准备结果不予持久化")
        entries.append(
            {"binding_id": binding_id, "index_contract_sha256": contract}
        )
    entries.sort(key=lambda entry: entry["binding_id"])
    return entries


def _format_version() -> int:
    """当前快照编码格式版本（延迟导入，避开 `dfc.runtime.resources` 的重依赖）。"""
    from dfc.runtime.resources import codec as codec_module

    return int(codec_module.FORMAT_VERSION)


def _prepared_material_digest(members: Sequence[dict[str, Any]]) -> str:
    """「完整目标材料」的摘要：按 `binding_id` 排序的 `{binding_id, payload_sha256}`。"""
    rows = [
        {
            "binding_id": _text(member.get("binding_id")),
            "payload_sha256": _opt_text(member.get("payload_sha256")),
        }
        for member in members
    ]
    rows.sort(key=lambda item: item["binding_id"])
    return jsonx.canonical_digest(rows)


def _prepared_index_digest(
    *,
    material_sha256: str,
    size_bytes: int,
    row_count: int,
    codec_version: int,
    order_sha256: str,
    columns: Sequence[str],
    indexes: Sequence[dict[str, str]],
) -> str:
    """`index_sha256`：材料合同 + 列 + 索引合同的一次性摘要（幂等比较的键）。"""
    return jsonx.canonical_digest(
        {
            "material": {
                "sha256": material_sha256,
                "size": size_bytes,
                "row_count": row_count,
                "codec_version": codec_version,
                "canonical_order_sha256": order_sha256,
            },
            "columns": list(columns),
            "indexes": [dict(entry) for entry in indexes],
        }
    )


def _prepared_candidate(
    step_row: dict[str, Any],
    *,
    node_id: str,
    attempt: Any,
    epoch: Any,
    owner_instance_id: Any,
    lease_id: Any = None,
) -> dict[str, Any]:
    """上报者必须落在该步骤**当前**的租约上；租约已推进 → `lease.fenced`（契约 :1693）。

    权威事实是 `dfc_exec_step` 行内的 `attempt` / `epoch` / `owner_instance_id` /
    `reservation_id`：`frozen_candidates` 只是受理当时的快照，重派或换 worker 后它会
    落后于行内值。因此先比「调用方 vs 行内」，再比「冻结候选 vs 行内」，最后才比
    「调用方 vs 冻结候选」——旧 owner 拿旧 attempt 重放收据时第一层就会被打回。
    """
    row_attempt = _int(step_row.get("attempt"), 0)
    row_epoch = _int(step_row.get("epoch"), 0)
    given_instance = _opt_text(owner_instance_id) or ""
    given_lease = _opt_text(lease_id) or ""
    if attempt is not None and _non_negative_int(attempt, "attempt") != row_attempt:
        raise ApiError("lease.fenced")
    if epoch is not None and _non_negative_int(epoch, "epoch") != row_epoch:
        raise ApiError("lease.fenced")
    row_instance = _opt_text(step_row.get("owner_instance_id")) or ""
    if given_instance and row_instance and given_instance != row_instance:
        raise ApiError("lease.fenced")
    row_lease = _opt_text(step_row.get("reservation_id")) or ""
    if given_lease and row_lease and given_lease != row_lease:
        raise ApiError("lease.fenced")
    for candidate in _json_list(step_row.get("frozen_candidates")):
        if (_text(candidate.get("worker")) or "local") != node_id:
            continue
        current_attempt = _int(candidate.get("attempt"), 0)
        current_epoch = _int(candidate.get("epoch"), 0)
        # 冻结快照已经落后于行内租约：这个候选不再有权上报（必须按当前 attempt 重派）
        if current_attempt != row_attempt or current_epoch != row_epoch:
            raise ApiError("lease.fenced")
        current_instance = _opt_text(candidate.get("owner_instance_id")) or ""
        if given_instance and current_instance and given_instance != current_instance:
            raise ApiError("lease.fenced")
        candidate_lease = _opt_text(candidate.get("lease_id")) or _opt_text(
            candidate.get("reservation_id")
        ) or ""
        if given_lease and candidate_lease and given_lease != candidate_lease:
            raise ApiError("lease.fenced")
        return {
            "attempt": row_attempt,
            "epoch": row_epoch,
            "owner_instance_id": row_instance or current_instance,
            "lease_id": row_lease or candidate_lease or given_lease,
        }
    raise ApiError("lease.fenced")


def _receipt_conflict(reason: str) -> ApiError:
    """准备结果与冻结目标不一致 → 409 `resource_update.receipt_conflict`（契约 :228/:1693）。

    与 `lease.fenced`（租约/epoch/attempt 已推进）、`common.bad_param`（形状或缺项）
    分开：这里租约仍然有效，只是这份准备结果和本次冻结的目标对不上。
    """
    return ApiError(
        "resource_update.receipt_conflict",
        f"资源准备收据与冻结目标不匹配：{reason}；请按当前冻结的目标重新准备后再上报",
    )


def _version_columns(value: Any) -> list[str]:
    if isinstance(value, (list, tuple)):
        return [str(item) for item in value]
    if isinstance(value, (bytes, bytearray)):
        value = value.decode("utf-8", "replace")
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            return []
        if isinstance(parsed, (list, tuple)):
            return [str(item) for item in parsed]
    return []


async def _verify_prepared_material(
    handle: Any,
    step_id: str,
    members: Sequence[dict[str, Any]],
    *,
    size_bytes: int,
    row_count: int | None,
    columns: Sequence[str] | None,
    indexes: Sequence[dict[str, str]],
) -> tuple[int, list[str]]:
    """逐绑定核对接口版本账目（大小/行数/列）与索引合同，全部对上才允许落收据。

    `row_count` / `columns` 允许缺省（`None`）：`resource_update.prepared` 事件载荷
    （契约 §9.10.3 :1697）只带材料摘要，不带行数与列名，此时由各绑定版本在
    `dfc_resource_version` 里登记的账目给出期望值；**给了就必须逐项相等**，不因为可选
    而放松核对。返回值是解析后的 `(行数, 列名)`，供上层折叠 `index_sha256` 使用。
    """
    expected_size = 0
    expected_rows = 0
    expected_columns: list[str] | None = None
    expected_indexes: list[dict[str, str]] = []
    for member in members:
        binding_id = _text(member.get("binding_id"))
        version_row = await _fetch_one(
            handle,
            "SELECT sha256, size_bytes, row_count, columns FROM dfc_resource_version"
            " WHERE id = %s AND resource_id = %s",
            (_opt_text(member.get("version_id")), _opt_text(member.get("resource_id"))),
        )
        if version_row is None:
            raise ApiError(
                "resource_update.state_conflict",
                f"步骤 {step_id} 的目标材料版本已不可读，请重新发起资源更新",
            )
        version_columns = _version_columns(version_row.get("columns"))
        if expected_columns is None:
            expected_columns = version_columns
        elif version_columns != expected_columns:
            raise ApiError(
                "resource_update.state_conflict",
                f"步骤 {step_id} 各绑定位置的列不一致，不能用同一份准备结果",
            )
        expected_size += _non_negative_int(_int(version_row.get("size_bytes"), 0), "size_bytes")
        expected_rows += _non_negative_int(_int(version_row.get("row_count"), 0), "row_count")
        expected_indexes.append(
            {
                "binding_id": binding_id,
                "index_contract_sha256": _opt_text(member.get("index_spec_sha256")) or "",
            }
        )

    ledger_columns = expected_columns if expected_columns is not None else []
    if columns is not None and list(columns) != ledger_columns:
        raise _receipt_conflict("上报的列与本次冻结的目标材料列不一致")
    if size_bytes != expected_size:
        raise _receipt_conflict("上报的大小与本次冻结的目标材料大小不一致")
    if row_count is not None and row_count != expected_rows:
        raise _receipt_conflict("上报的行数与本次冻结的目标材料行数不一致")

    given = {entry["binding_id"]: entry["index_contract_sha256"] for entry in indexes}
    for expected in sorted(expected_indexes, key=lambda item: item["binding_id"]):
        actual = given.get(expected["binding_id"])
        if actual is None:
            raise _receipt_conflict(
                f"缺少绑定 {expected['binding_id']} 的索引核验记录"
            )
        if (
            expected["index_contract_sha256"]
            and actual != expected["index_contract_sha256"]
        ):
            raise _receipt_conflict(
                f"绑定 {expected['binding_id']} 的索引合同与本次冻结的不一致"
            )
    return expected_rows, ledger_columns


async def record_prepared_receipt(
    handle: Any,
    execution_id: str,
    update_id: str,
    step_id: str,
    *,
    worker: Any,
    manifest_sha256: Any,
    material_sha256: Any,
    size_bytes: Any,
    codec: Any,
    order_sha256: Any,
    indexes: Any,
    row_count: Any = None,
    columns: Any = None,
    owner: Any = None,
    owner_instance_id: Any = None,
    lease_id: Any = None,
    attempt: Any = None,
    epoch: Any = None,
    preparation_id: Any = None,
    generation: Any = None,
    worker_boot_id: Any = None,
    principal_id: Any = None,
    trace_id: str | None = None,
) -> dict[str, Any]:
    """校验并持久一条 `resource_update.prepared` 收据（契约 :1693、设计 :4291）。

    与 `record_receipt` 的分工：那个只负责「原样持久 + 幂等合并 + 锁序」，本函数是
    生产侧的**唯一写入方**，负责先按契约把 worker 的上报核验干净：

    1. `manifest_sha256` 必须等于本次冻结集的 `manifest_sha256`，且能用成员重算出来；
    2. `material_sha256` 必须等于「完整目标材料」摘要（按 `binding_id` 排序的
       `{binding_id, payload_sha256}` 的规范化摘要）；
    3. `size_bytes` 必须与各绑定版本在库里登记的账目一致；`row_count` / `columns` 给定时
       同样逐一相等，**缺省时取账目期望值**（`resource_update.prepared` 事件载荷只带材料
       摘要，不带行数与列名，契约 §9.10.3 :1697）；
    4. `codec` 必须是当前快照编码格式版本，`order_sha256` 必须是 64 位小写摘要；
    5. `indexes[]` 必须覆盖**每一个**冻结绑定，摘要等于该绑定的 `index_spec_sha256`
       且 `verified=true`；
    6. 上报者必须是该步骤当前冻结候选，`attempt/epoch/owner_instance_id/lease_id`
       只许等于行内当前值（旧租约 → 409 `lease.fenced`）。

    带 `preparation_id/generation` 时走**准备授权域**（契约 §9.10.3 :1726）：不再要求
    上报者持有该步骤唯一的 runtime lease，改为核对授权代次本身（节点/身份/boot 逐字
    相符、代次仍 active、该候选没有更新代次、认证身份仍 active）；撤销或被取代的代次
    → 409 `resource_update.preparation_fenced`，身份失效 → 403 `identity.invalid`。
    不带授权参数的调用保持原租约域口径，历史行为不变。

    任一不符即抛错且不落库（形状/缺项 400 `common.bad_param`，租约过期 409
    `lease.fenced`，其余冻结任务/材料/索引合同不匹配 409
    `resource_update.receipt_conflict`，契约 §3.2 :228 / §9.10.3 :1693）。通过校验后把
    材料与索引合同折叠成 `index_sha256`，再交给 `record_receipt` 落库——锁序、幂等合并与
    revision 语义全部沿用，重复上报同一份结果不会推进 revision。
    """
    node_id = _non_empty_text(worker, "worker")
    manifest = _non_empty_text(manifest_sha256, "manifest_sha256")
    if not _SHA256_RE.match(manifest):
        raise bad_param("manifest_sha256", "必须是 64 位小写十六进制摘要")
    material = _non_empty_text(material_sha256, "material_sha256")
    if not _SHA256_RE.match(material):
        raise bad_param("material_sha256", "必须是 64 位小写十六进制摘要")
    size_value = _non_negative_int(size_bytes, "size_bytes")
    rows_value = None if row_count is None else _non_negative_int(row_count, "row_count")
    column_names = None if columns is None else _column_names(columns)
    codec_version = _positive_int(codec, "codec")
    if codec_version != _format_version():
        raise _receipt_conflict(
            "上报的编码格式版本与当前快照编码格式不一致，服务端不接受这份准备结果"
        )
    order_value = _non_empty_text(order_sha256, "order_sha256")
    if not _SHA256_RE.match(order_value):
        raise bad_param("order_sha256", "必须是 64 位小写十六进制摘要")
    index_entries = _index_entries(indexes)

    # 准备授权域参数（可选）：给了 preparation_id 就必须同时给出正整数代次。
    prep_id = _opt_text(preparation_id)
    prep_generation = 0
    prep_boot = ""
    prep_principal = ""
    if prep_id is not None:
        prep_generation = _int(generation, 0)
        if prep_generation <= 0:
            raise bad_param("generation", "必须是正整数")
        prep_boot = _opt_text(worker_boot_id) or ""
        prep_principal = _opt_text(principal_id) or ""

    async with _tx(handle) as conn:
        await _lock_execution(conn, execution_id)
        await _lock_scopes(conn, execution_id)
        await _lock_update_row(conn, execution_id, update_id)
        step_rows = await _lock_step_rows(
            conn, execution_id, update_id, step_ids=[step_id]
        )
        if not step_rows:
            raise ApiError(
                "resource_update.step_not_found",
                f"资源更新 {update_id} 下没有 step {step_id}",
            )
        step_row = step_rows[0]

        # 租约的权威事实在 `dfc_exec_step`（`attempt/epoch/owner_instance_id/reservation_id`），
        # 本行的 `frozen_candidates` 只是受理当时的快照；重派或换 worker 后快照会落后于行内值，
        # 因此候选校验必须拿执行步骤行内的事实来比，而不是拿准备收据行上的旧快照。
        lease_row = await _fetch_one(
            conn,
            "SELECT attempt, epoch, owner_instance_id, reservation_id"
            " FROM dfc_exec_step WHERE execution_id = %s AND step_id = %s",
            (execution_id, step_id),
        )
        if lease_row is None:
            raise ApiError("lease.fenced")
        lease_facts = {**step_row, **dict(lease_row)}

        set_row = await _set_row(
            conn,
            execution_id,
            step_id,
            _opt_text(step_row.get("target_resource_set_id")),
        )
        if set_row is None:
            raise ApiError(
                "resource_update.state_conflict",
                f"步骤 {step_id} 还没有冻结的目标资源集，不能写准备收据",
            )
        members = _json_list(set_row.get("members"))
        frozen_manifest = _opt_text(set_row.get("manifest_sha256")) or ""
        if not members or not _SHA256_RE.match(frozen_manifest):
            raise ApiError(
                "resource_update.state_conflict",
                f"步骤 {step_id} 的目标资源集不完整，请重新发起资源更新",
            )
        if jsonx.canonical_digest(members) != frozen_manifest:
            raise _receipt_conflict(
                f"步骤 {step_id} 的目标资源集清单与成员不一致，请重新发起资源更新"
            )
        if manifest != frozen_manifest:
            raise _receipt_conflict("上报的清单摘要与本次冻结的目标资源集不一致")
        if material != _prepared_material_digest(members):
            raise _receipt_conflict("上报的材料摘要与本次冻结的目标材料不一致")

        rows_value, column_names = await _verify_prepared_material(
            conn,
            step_id,
            members,
            size_bytes=size_value,
            row_count=rows_value,
            columns=column_names,
            indexes=index_entries,
        )
        if prep_id is not None:
            # 准备授权域：不借 runtime lease（契约 :1726），只核这份授权本身。
            authorized = await _authorized_preparation(
                conn,
                execution_id,
                step_id,
                preparation_id=prep_id,
                generation=prep_generation,
                node_id=node_id,
                principal_id=prep_principal,
                worker_boot_id=prep_boot,
            )
            if _text(authorized.get("manifest_sha256")) != frozen_manifest:
                raise _preparation_fenced(
                    "准备授权冻结的清单与本次目标集不一致，收据不予受理"
                )
            candidate = {
                "attempt": _int(attempt, 0),
                "epoch": _int(epoch, 0),
                "owner_instance_id": _opt_text(owner_instance_id) or "",
                "lease_id": _opt_text(lease_id) or "",
            }
        else:
            candidate = _prepared_candidate(
                lease_facts,
                node_id=node_id,
                attempt=attempt,
                epoch=epoch,
                owner_instance_id=owner_instance_id,
                lease_id=lease_id,
            )

        index_sha256 = _prepared_index_digest(
            material_sha256=material,
            size_bytes=size_value,
            row_count=rows_value,
            codec_version=codec_version,
            order_sha256=order_value,
            columns=column_names,
            indexes=index_entries,
        )
        # 同一 lease 代次只认一份准备证明（契约 §9.10.3 :1697：重派或换 worker 必须按
        # 当前 attempt/owner/epoch 重新准备）。所以这里按「证明身份」判定幂等：
        # 同 (node_id, attempt, epoch) 且 index_sha256 一致 → 复用原准备时刻，交给
        # `record_receipt` 走 unchanged 路径（不重复写、不动 revision、不改 ready_at）；
        # 同一代次却给出不同证明 → 409 `task.event_conflict`，绝不静默替换。
        # 判定键是证明身份而不是 event_id 文本：控制面没有事件表，`record_events` 也不落
        # 事件行，event_id 维度的幂等本轮无法实现（差异文档 D-235）。
        ready_at = timeutil.fmt()
        existing_receipts = _json_list(step_row.get("preparation_receipts"))
        if prep_id is not None:
            # 授权域的幂等键是 (node_id, preparation_id, generation)：同代次同证明复用
            # 原准备时刻（不重复写、不动 revision），同代次异证明 409；旧代次的收据根本
            # 不看——`_authorized_preparation` 已经把它挡在门外（旧代际收据不可重新计数）。
            for existing in existing_receipts:
                if _text(existing.get("node_id")) != node_id:
                    continue
                if _text(existing.get("preparation_id")) != prep_id:
                    continue
                if _int(existing.get("generation"), 0) != prep_generation:
                    continue
                if (
                    _text(existing.get("set_manifest_sha256")) == frozen_manifest
                    and _text(existing.get("index_sha256")) == index_sha256
                    and _opt_text(existing.get("ready_at"))
                ):
                    ready_at = _opt_text(existing.get("ready_at")) or ready_at
                    break
                raise ApiError(
                    "task.event_conflict",
                    f"步骤 {step_id} 的准备授权 {prep_id} 第 {prep_generation} 代"
                    "已有内容不同的准备收据；重新准备必须换授权代次",
                )
        for existing in (existing_receipts if prep_id is None else []):
            if _text(existing.get("node_id")) != node_id:
                continue
            if (
                _int(existing.get("attempt"), 0) != candidate["attempt"]
                or _int(existing.get("epoch"), 0) != candidate["epoch"]
            ):
                continue
            if (
                _text(existing.get("set_manifest_sha256")) == frozen_manifest
                and _text(existing.get("index_sha256")) == index_sha256
                and _opt_text(existing.get("ready_at"))
            ):
                ready_at = _opt_text(existing.get("ready_at")) or ready_at
                break
            raise ApiError(
                "task.event_conflict",
                f"步骤 {step_id} 在 attempt {candidate['attempt']} / epoch "
                f"{candidate['epoch']} 已有内容不同的准备收据；重新准备必须换租约代次",
            )

        receipt = {
            "node_id": node_id,
            "owner": _opt_text(owner) or node_id,
            "owner_instance_id": candidate["owner_instance_id"]
            or (_opt_text(owner_instance_id) or ""),
            "lease_id": candidate["lease_id"],
            "attempt": candidate["attempt"],
            "epoch": candidate["epoch"],
            "set_manifest_sha256": frozen_manifest,
            "index_sha256": index_sha256,
            # 证据可审计（A18）走的是「收据只折摘要」的路：材料/索引明细不在这里新增
            # 键名（契约见 tests/integration/test_resource_prepared_channel.py 的 10 键
            # 集合），而是留在 `resource_update.prepared` 任务事件载荷里，审计方拿
            # `_prepared_index_digest(...)` 重算就能证明这份 index_sha256 绑定的正是
            # 那批材料——收据被改过就对不上。
            "ready_at": ready_at,
        }
        if prep_id is not None:
            # 授权域收据额外绑定授权身份（契约 :1726）：推进时只认「当前 active 代次且
            # 已被授权行记账」的这份证明。
            receipt["preparation_id"] = prep_id
            receipt["generation"] = prep_generation
            receipt["worker_boot_id"] = prep_boot
            receipt["principal_id"] = prep_principal
        result = await record_receipt(
            conn, execution_id, update_id, step_id, receipt, trace_id=trace_id
        )
        if prep_id is not None:
            await _stamp_preparation_receipt(
                conn, prep_id, prep_generation, index_sha256
            )
        return result


async def _set_row(
    handle: Any, execution_id: str, step_id: str, set_id: str | None
) -> dict[str, Any] | None:
    if not set_id:
        return None
    return await _fetch_one(
        handle,
        "SELECT members, manifest_sha256 FROM dfc_execution_resource_set"
        " WHERE execution_id = %s AND step_id = %s AND id = %s",
        (execution_id, step_id, set_id),
    )


def _candidate_key(candidate: dict[str, Any]) -> tuple[str, int, int]:
    return (
        _text(candidate.get("worker")) or "local",
        _int(candidate.get("attempt"), 0),
        _int(candidate.get("epoch"), 0),
    )


def _matching_receipt(
    receipts: Sequence[dict[str, Any]],
    candidate: dict[str, Any],
    manifest_sha256: str,
) -> dict[str, Any] | None:
    """收据与本候选是同一证明：同节点 + 同 attempt/epoch + 同目标集摘要。"""
    worker, attempt, epoch = _candidate_key(candidate)
    for receipt in receipts:
        if _text(receipt.get("node_id")) != worker:
            continue
        if _int(receipt.get("attempt"), 0) != attempt:
            continue
        if _int(receipt.get("epoch"), 0) != epoch:
            continue
        if _text(receipt.get("set_manifest_sha256")) != manifest_sha256:
            continue
        if not _text(receipt.get("index_sha256")):
            continue
        return receipt
    return None


# ---- 准备授权（逐冻结候选独立，契约 §9.10.3 :1725-1730）---------------------


_PREPARATION_FENCED = "resource_update.preparation_fenced"
#: 准备授权状态闭集（契约 :1725）
PREPARATION_STATES = ("active", "revoked")


def _preparation_fenced(reason: str) -> ApiError:
    """准备授权域的 fencing 错误（409 `resource_update.preparation_fenced`）。"""
    return ApiError(_PREPARATION_FENCED, reason)


def _preparation_indexes_digest(indexes: Sequence[dict[str, Any]]) -> str:
    """准备结果里的索引合同摘要（按 `binding_id` 排序的规范摘要）。"""
    rows = [
        {
            "binding_id": _text(item.get("binding_id")),
            "index_contract_sha256": _opt_text(item.get("index_contract_sha256")),
        }
        for item in indexes
    ]
    rows.sort(key=lambda item: item["binding_id"])
    return jsonx.canonical_digest(rows)


def _member_indexes_digest(members: Sequence[dict[str, Any]]) -> str:
    """冻结成员携带的索引合同摘要（`index_spec_sha256`）按 `binding_id` 排序后的规范摘要。

    授权把这份摘要一起冻结：准备结果只认「与冻结合同逐字一致」的索引，缺一项或换一项
    都不构成该候选的准备完成（契约 :1726「完整清单/摘要/大小/codec/顺序/索引」）。
    """
    rows = [
        {
            "binding_id": _text(member.get("binding_id")),
            "index_contract_sha256": _opt_text(member.get("index_spec_sha256")),
        }
        for member in members
    ]
    rows.sort(key=lambda item: item["binding_id"])
    return jsonx.canonical_digest(rows)


async def _candidate_principal(
    handle: Any, node_id: str, candidate: dict[str, Any]
) -> str:
    """授权要绑定的身份：候选自带的优先，否则取该节点唯一的 active 身份。

    都取不到时退成空串（节点级授权）：上报时仍要求认证身份 active，撤销身份即拒绝。
    """
    preferred = _opt_text(candidate.get("principal_id"))
    if preferred:
        return preferred
    rows = await _fetch_all(
        handle,
        "SELECT principal FROM dfc_node_identity"
        " WHERE node_id = %s AND state = 'active' ORDER BY principal",
        (node_id,),
    )
    principals = [
        _text(row.get("principal")) for row in rows if _text(row.get("principal"))
    ]
    return principals[0] if len(principals) == 1 else ""


def _preparation_payload(
    *,
    preparation_id: str,
    generation: int,
    execution_id: str,
    step_id: str,
    update_id: str,
    resource_set_id: str,
    manifest_sha256: str,
    indexes_sha256: str,
    node_id: str,
    principal_id: str,
    worker_boot_id: str,
    members: Sequence[dict[str, Any]],
) -> dict[str, Any]:
    """定向投递的冻结控制指令（契约 :1725 的 `resource_update.prepare` v1）。

    载荷写进 outbox 后不再改：重发永远是同一份规范指令，worker 同身份同摘要复用准备结果。
    """
    return {
        "type": "resource_update.prepare",
        "version": 1,
        "authorization": {
            "preparation_id": preparation_id,
            "generation": generation,
            "execution_id": execution_id,
            "step_id": step_id,
            "update_id": update_id,
            "resource_set_id": resource_set_id,
            "node_id": node_id,
            "principal_id": principal_id,
            "worker_boot_id": worker_boot_id,
            "manifest_sha256": manifest_sha256,
            "indexes_sha256": indexes_sha256,
        },
        "target_resources": [dict(member) for member in members],
    }


async def _insert_preparation(
    handle: Any,
    *,
    execution_row: dict[str, Any],
    update_row: dict[str, Any],
    step_row: dict[str, Any],
    candidate: dict[str, Any],
    worker_boot_id: str = "",
    revoke_reason: str | None = None,
) -> dict[str, Any]:
    """写入一份准备授权 + 它的定向投递 outbox（调用方保证在同一事务里）。

    `generation` 按 (update_id, step_id, node_id) 单调递增；`revoke_reason` 非空表示这是
    重建：同事务先把仍然 active 的旧代次置 revoked，旧代次收据从此不可重新计数。
    """
    execution_id = _text(execution_row.get("id"))
    step_id = _text(step_row.get("step_id"))
    update_id = _text(update_row.get("id"))
    node_id = _text(candidate.get("worker")) or "local"
    set_id = _opt_text(step_row.get("target_resource_set_id")) or ""
    if not set_id:
        raise _preparation_fenced(f"步骤 {step_id} 还没有冻结目标集，不能发准备授权")
    set_row = await _set_row(handle, execution_id, step_id, set_id)
    if set_row is None:
        raise _preparation_fenced(f"步骤 {step_id} 的冻结目标集 {set_id} 不存在")
    manifest_sha256 = _text(set_row.get("manifest_sha256"))
    members = _json_list(set_row.get("members"))
    indexes_sha256 = _member_indexes_digest(members)
    principal_id = await _candidate_principal(handle, node_id, candidate)
    boot = _opt_text(worker_boot_id) or ""

    if revoke_reason is not None:
        await _run(
            handle,
            "UPDATE dfc_resource_preparation SET state = 'revoked', revoke_reason = %s,"
            " revoked_at = now(), revision = revision + 1"
            " WHERE update_id = %s AND step_id = %s AND node_id = %s"
            " AND state = 'active'",
            (revoke_reason, update_id, step_id, node_id),
        )
        await _run(
            handle,
            "UPDATE dfc_resource_preparation_outbox o"
            " SET state = 'failed', last_error = %s, updated_at = now()"
            " FROM dfc_resource_preparation p"
            " WHERE o.preparation_id = p.preparation_id"
            " AND o.generation = p.generation"
            " AND p.update_id = %s AND p.step_id = %s AND p.node_id = %s"
            " AND p.state = 'revoked'"
            " AND o.state IN ('pending', 'leased')",
            (revoke_reason, update_id, step_id, node_id),
        )

    row = await _fetch_one(
        handle,
        "SELECT COALESCE(MAX(generation), 0) AS generation FROM dfc_resource_preparation"
        " WHERE update_id = %s AND step_id = %s AND node_id = %s",
        (update_id, step_id, node_id),
    )
    generation = _int((row or {}).get("generation"), 0) + 1
    preparation_id = ids.new_id("prep")
    await _run(
        handle,
        "INSERT INTO dfc_resource_preparation"
        " (preparation_id, generation, execution_id, step_id, update_id,"
        "  resource_set_id, manifest_sha256, indexes_sha256, node_id,"
        "  principal_id, worker_boot_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            preparation_id,
            generation,
            execution_id,
            step_id,
            update_id,
            set_id,
            manifest_sha256,
            indexes_sha256,
            node_id,
            principal_id,
            boot,
        ),
    )
    payload = _preparation_payload(
        preparation_id=preparation_id,
        generation=generation,
        execution_id=execution_id,
        step_id=step_id,
        update_id=update_id,
        resource_set_id=set_id,
        manifest_sha256=manifest_sha256,
        indexes_sha256=indexes_sha256,
        node_id=node_id,
        principal_id=principal_id,
        worker_boot_id=boot,
        members=members,
    )
    # 授权与投递同事务：两个 INSERT 之间失败则整笔回滚，不会出现「有授权没指令」
    # 或「有指令没授权」（契约 :1725）。
    await _run(
        handle,
        "INSERT INTO dfc_resource_preparation_outbox"
        " (preparation_id, generation, payload, payload_sha256)"
        " VALUES (%s, %s, %s::jsonb, %s)",
        (
            preparation_id,
            generation,
            json.dumps(payload, ensure_ascii=False, sort_keys=True),
            jsonx.canonical_digest(payload),
        ),
    )
    return {
        "preparation_id": preparation_id,
        "generation": generation,
        "execution_id": execution_id,
        "step_id": step_id,
        "update_id": update_id,
        "resource_set_id": set_id,
        "manifest_sha256": manifest_sha256,
        "indexes_sha256": indexes_sha256,
        "node_id": node_id,
        "principal_id": principal_id,
        "worker_boot_id": boot,
        "state": "active",
    }


async def _open_preparations(
    handle: Any,
    execution_row: dict[str, Any],
    update_row: dict[str, Any],
    step_rows: Sequence[dict[str, Any]],
    *,
    trace_id: str | None = None,
) -> list[dict[str, Any]]:
    """`accepted → preparing` 后逐冻结候选开授权；已有 active 代次的候选跳过。

    幂等：准备阶段重复调用 `mark_preparing` 不会给同一个候选多开一代。
    """
    opened: list[dict[str, Any]] = []
    for step_row in step_rows:
        if _text(step_row.get("state")) not in ("accepted", "preparing"):
            continue
        for candidate in _json_list(step_row.get("frozen_candidates")):
            node_id = _text(candidate.get("worker")) or "local"
            existing = await _fetch_one(
                handle,
                "SELECT preparation_id FROM dfc_resource_preparation"
                " WHERE update_id = %s AND step_id = %s AND node_id = %s"
                " AND state = 'active'",
                (
                    _text(update_row.get("id")),
                    _text(step_row.get("step_id")),
                    node_id,
                ),
            )
            if existing is not None:
                continue
            opened.append(
                await _insert_preparation(
                    handle,
                    execution_row=execution_row,
                    update_row=update_row,
                    step_row=step_row,
                    candidate=candidate,
                )
            )
    return opened


async def authorize_preparation(
    handle: Any,
    execution_id: str,
    update_id: str,
    step_id: str,
    *,
    node_id: str,
    principal_id: str = "",
    worker_boot_id: str = "",
    trace_id: str | None = None,
) -> dict[str, Any]:
    """为原冻结候选重建一代准备授权（旧代次同事务撤销）。

    契约 :1725：仍 preparing 的请求**只能**为原冻结候选的新可信实例增 generation；
    换 node 必须让原请求失败后走显式新请求，因此这里对非冻结候选直接 fenced。
    """
    async with _tx(handle) as conn:
        execution = await _lock_execution(conn, execution_id)
        if _text(execution.get("status")) != EXECUTION_RUNNING:
            raise ApiError(
                "execution.not_running", "执行未在运行，不能发准备授权"
            )
        await _lock_scopes(conn, execution_id, step_ids=[step_id])
        update_row = await _lock_update_row(conn, execution_id, update_id)
        if _text(update_row.get("state")) != "preparing":
            raise _preparation_fenced(
                f"请求当前是 {_text(update_row.get('state'))}，只有 preparing 阶段能发准备授权"
            )
        step_rows = await _lock_step_rows(
            conn, execution_id, update_id, step_ids=[step_id]
        )
        if not step_rows:
            raise _preparation_fenced(f"步骤 {step_id} 不属于请求 {update_id}")
        step_row = step_rows[0]
        if _text(step_row.get("state")) not in ("accepted", "preparing"):
            raise _preparation_fenced(
                f"步骤 {step_id} 当前是 {_text(step_row.get('state'))}，不再发准备授权"
            )
        candidates = _json_list(step_row.get("frozen_candidates"))
        candidate = next(
            (
                item
                for item in candidates
                if (_text(item.get("worker")) or "local") == node_id
            ),
            None,
        )
        if candidate is None:
            raise _preparation_fenced(
                f"节点 {node_id} 不是步骤 {step_id} 的冻结候选；换节点必须走新请求"
            )
        if principal_id:
            candidate = {**candidate, "principal_id": principal_id}
        return await _insert_preparation(
            conn,
            execution_row=execution,
            update_row=update_row,
            step_row=step_row,
            candidate=candidate,
            worker_boot_id=worker_boot_id,
            revoke_reason=f"rebuilt generation: {trace_id or ''}".strip(),
        )


async def revoke_preparations_for_identity(
    handle: Any,
    *,
    node_id: str,
    principal_id: str,
    reason: str,
) -> list[dict[str, Any]]:
    """身份撤销时撤销该 (节点, 身份) 的 active 准备授权（契约 :1725）。

    锁序与准备/推进一致（execution → scope → 请求），因此不会与 `record_prepared_receipt`
    或 `promote_ready` 交叉事务；撤销后的代次收据不可再计数，历史行保留。
    """
    pending = await _fetch_all(
        handle,
        "SELECT DISTINCT execution_id FROM dfc_resource_preparation"
        " WHERE node_id = %s AND state = 'active'"
        " AND (principal_id = %s OR principal_id = '')"
        " ORDER BY execution_id",
        (node_id, principal_id),
    )
    revoked: list[dict[str, Any]] = []
    for row in pending:
        execution_id = _text(row.get("execution_id"))
        await _lock_execution(handle, execution_id)
        await _lock_scopes(handle, execution_id)
        updates = await _fetch_all(
            handle,
            "SELECT id FROM dfc_resource_update WHERE execution_id = %s"
            " AND state = 'preparing' ORDER BY id",
            (execution_id,),
        )
        for update_row in updates:
            await _lock_update_row(handle, execution_id, _text(update_row.get("id")))
        rows = await _fetch_all(
            handle,
            "UPDATE dfc_resource_preparation SET state = 'revoked',"
            " revoke_reason = %s, revoked_at = now(), revision = revision + 1"
            " WHERE execution_id = %s AND node_id = %s AND state = 'active'"
            " AND (principal_id = %s OR principal_id = '')"
            " RETURNING preparation_id, generation, step_id, update_id, principal_id",
            (reason, execution_id, node_id, principal_id),
        )
        for item in rows:
            revoked.append(
                {
                    "preparation_id": _text(item.get("preparation_id")),
                    "generation": _int(item.get("generation"), 0),
                    "execution_id": execution_id,
                    "step_id": _text(item.get("step_id")),
                    "update_id": _text(item.get("update_id")),
                    "principal_id": _text(item.get("principal_id")),
                    "state": "revoked",
                }
            )
        await _run(
            handle,
            "UPDATE dfc_resource_preparation_outbox o"
            " SET state = 'failed', last_error = %s, updated_at = now()"
            " FROM dfc_resource_preparation p"
            " WHERE o.preparation_id = p.preparation_id"
            " AND o.generation = p.generation"
            " AND p.execution_id = %s AND p.node_id = %s AND p.state = 'revoked'"
            " AND o.state IN ('pending', 'leased')",
            (reason, execution_id, node_id),
        )
    return revoked


async def current_preparation(
    handle: Any, execution_id: str, step_id: str, node_id: str
) -> dict[str, Any] | None:
    """该节点在该步骤上仍然 active 的最新准备授权（没有则 None）。"""
    row = await _fetch_one(
        handle,
        "SELECT * FROM dfc_resource_preparation"
        " WHERE execution_id = %s AND step_id = %s AND node_id = %s"
        " AND state = 'active' ORDER BY generation DESC LIMIT 1",
        (execution_id, step_id, node_id),
    )
    return dict(row) if row is not None else None


async def _active_preparations(
    handle: Any, execution_id: str, step_id: str
) -> dict[str, dict[str, Any]]:
    rows = await _fetch_all(
        handle,
        "SELECT preparation_id, generation, node_id, state, receipt_index_sha256,"
        " receipt_at FROM dfc_resource_preparation"
        " WHERE execution_id = %s AND step_id = %s AND state = 'active'"
        " ORDER BY node_id, generation",
        (execution_id, step_id),
    )
    return {_text(row.get("node_id")): dict(row) for row in rows}


def _authorized_receipt(
    receipts: Sequence[dict[str, Any]],
    preparation: dict[str, Any],
    manifest_sha256: str,
) -> dict[str, Any] | None:
    """按授权代次核收据：只认本代次、且已被授权行记账的那份证明。

    旧代次、revoked 代次与租约域（无 preparation_id）的收据都不算本候选的准备完成
    （契约 :1726「旧代际收据不可重新计数」）。
    """
    preparation_id = _text(preparation.get("preparation_id"))
    generation = _int(preparation.get("generation"), 0)
    recorded = _opt_text(preparation.get("receipt_index_sha256")) or ""
    for receipt in receipts:
        if _text(receipt.get("preparation_id")) != preparation_id:
            continue
        if _int(receipt.get("generation"), 0) != generation:
            continue
        if _text(receipt.get("set_manifest_sha256")) != manifest_sha256:
            continue
        index_sha = _text(receipt.get("index_sha256"))
        if not index_sha:
            continue
        if recorded and index_sha != recorded:
            continue
        return receipt
    return None


async def _revoked_candidates(
    handle: Any, execution_id: str, step_id: str
) -> set[str]:
    """该步骤上被撤销过准备授权的候选节点（撤销后它的旧收据不再计数，契约 :1725）。"""
    rows = await _fetch_all(
        handle,
        "SELECT DISTINCT node_id FROM dfc_resource_preparation"
        " WHERE execution_id = %s AND step_id = %s AND state = 'revoked'",
        (execution_id, step_id),
    )
    return {_text(row.get("node_id")) for row in rows}


def _receipt_for_candidate(
    receipts: Sequence[dict[str, Any]],
    candidate: dict[str, Any],
    manifest_sha256: str,
    preparation: dict[str, Any] | None,
    *,
    revoked: bool = False,
) -> dict[str, Any] | None:
    """有准备授权时按授权代次核收据，否则退回租约域口径（历史请求）。

    授权行存在但还没有授权域收据时，允许「无代次的租约域收据」作为过渡：存量请求
    可能在授权生成之前就由持租约的候选准备完毕，那份证明在授权生成前后是同一个事实。
    **该候选只要被撤销过授权，就不再退回租约域**——撤销后必须按新代次重新准备，
    旧收据不可重新计数（契约 :1725）。
    """
    if preparation is not None:
        authorized = _authorized_receipt(receipts, preparation, manifest_sha256)
        if authorized is not None or revoked:
            return authorized
        return _matching_receipt(
            [item for item in receipts if not _opt_text(item.get("preparation_id"))],
            candidate,
            manifest_sha256,
        )
    if revoked:
        return None
    return _matching_receipt(receipts, candidate, manifest_sha256)


async def _stamp_preparation_receipt(
    handle: Any,
    preparation_id: str,
    generation: int,
    index_sha256: str,
) -> None:
    """把受理到的收据记到授权行上（持久收据）：同代次只记第一份证明。"""
    await _run(
        handle,
        "UPDATE dfc_resource_preparation SET"
        " receipt_index_sha256 = COALESCE(receipt_index_sha256, %s),"
        " receipt_at = COALESCE(receipt_at, now()), revision = revision + 1"
        " WHERE preparation_id = %s AND generation = %s",
        (index_sha256, preparation_id, generation),
    )


async def _authorized_preparation(
    handle: Any,
    execution_id: str,
    step_id: str,
    *,
    preparation_id: str,
    generation: int,
    node_id: str,
    principal_id: str = "",
    worker_boot_id: str = "",
) -> dict[str, Any]:
    """校验上报所用的准备授权仍然有效（契约 :1726 的判权）。

    fail-closed：代次被撤销/过期、节点或身份/boot 不符、该候选已有更新代次、认证身份
    已不再 active，一律拒绝，不做任何自动重试或重放。
    """
    row = await _fetch_one(
        handle,
        "SELECT * FROM dfc_resource_preparation"
        " WHERE preparation_id = %s AND generation = %s",
        (preparation_id, generation),
    )
    if row is None:
        raise _preparation_fenced(
            f"准备授权 {preparation_id} 的第 {generation} 代不存在"
        )
    state = _text(row.get("state"))
    if state != "active":
        raise _preparation_fenced(
            f"准备授权 {preparation_id} 的第 {generation} 代已撤销"
            f"（{_opt_text(row.get('revoke_reason')) or state}），收据不再计数"
        )
    if _text(row.get("execution_id")) != execution_id:
        raise _preparation_fenced("准备授权绑定的是另一个执行")
    if _text(row.get("step_id")) != step_id:
        raise _preparation_fenced("准备授权绑定的是另一个步骤")
    if _text(row.get("node_id")) != node_id:
        raise _preparation_fenced(
            f"准备授权绑定的是节点 {_text(row.get('node_id'))}，不是 {node_id}"
        )
    bound_principal = _text(row.get("principal_id"))
    if bound_principal and bound_principal != (principal_id or ""):
        raise _preparation_fenced(
            f"准备授权绑定的是身份 {bound_principal}，不是 {principal_id or '(空)'}"
        )
    bound_boot = _text(row.get("worker_boot_id"))
    if bound_boot and bound_boot != (worker_boot_id or ""):
        raise _preparation_fenced(
            f"准备授权绑定的是 worker 代次 {bound_boot}，不是 {worker_boot_id or '(空)'}"
        )
    newer = await _fetch_one(
        handle,
        "SELECT generation FROM dfc_resource_preparation"
        " WHERE update_id = %s AND step_id = %s AND node_id = %s"
        " AND state = 'active' AND generation > %s LIMIT 1",
        (
            _text(row.get("update_id")),
            _text(row.get("step_id")),
            node_id,
            generation,
        ),
    )
    if newer is not None:
        raise _preparation_fenced(
            f"候选 {node_id} 已有更新的准备授权代次 {_int(newer.get('generation'), 0)}"
        )
    identity = await _fetch_one(
        handle,
        "SELECT state, revoked_at FROM dfc_node_identity"
        " WHERE node_id = %s AND principal = %s",
        (node_id, bound_principal or (principal_id or "")),
    )
    if identity is None or _text(identity.get("state")) != "active":
        raise ApiError(
            "identity.invalid",
            f"身份 {bound_principal or principal_id} 在节点 {node_id} 上已失效，不能准备",
        )
    return dict(row)


async def promote_ready(
    handle: Any,
    execution_id: str,
    update_id: str,
    *,
    trace_id: str | None = None,
) -> dict[str, Any]:
    """控制事务推进 `accepted/preparing → ready`（设计 :4291、契约 :1562）。

    全部步骤必须同时满足「执行仍 running、期望 scope 修订未变、每个冻结候选都有
    当前收据」，才一次性提交 active 集与 ready；任一候选准备失败 → 请求与全部步骤
    failed 且不动旧的 `active_resource_set_id`；缺回执或修订冲突 → 保持原状态返回原因。
    """
    async with _tx(handle) as conn:
        execution = await _lock_execution(conn, execution_id)
        scopes = await _lock_scopes(conn, execution_id)
        update_row = await _lock_update_row(conn, execution_id, update_id)
        step_rows = await _lock_step_rows(conn, execution_id, update_id)
        workspace_id = _opt_text(execution.get("workspace_id")) or ""
        state = _text(update_row.get("state"))
        payload = await _payload(
            conn, execution_id, update_id, workspace_id=workspace_id, trace_id=trace_id
        )
        if state not in OPEN_STATES:
            return _advance_result(payload, advanced=False, reason=f"update_{state}")
        if state == "ready":
            return _advance_result(payload, advanced=False, reason="already_ready")
        if _text(execution.get("status")) != EXECUTION_RUNNING:
            return _advance_result(
                payload, advanced=False, reason="execution_not_running"
            )

        pending: dict[str, list[str]] = {}
        conflicts: list[str] = []
        failures: dict[str, str] = {}
        ready_sets: dict[str, str] = {}
        for step_row in step_rows:
            step_id = _text(step_row.get("step_id"))
            step_state = _text(step_row.get("state"))
            if step_state in ("ready", "applied"):
                continue
            if step_state not in ("accepted", "preparing"):
                failures[step_id] = f"步骤状态 {step_state}"
                continue
            scope_row = scopes.get(step_id)
            set_id = _opt_text(step_row.get("target_resource_set_id"))
            if (
                scope_row is None
                or set_id is None
                or _int(scope_row.get("revision")) != _int(step_row.get("expected_scope_revision"))
                or _opt_text(scope_row.get("active_resource_set_id"))
                != _opt_text(step_row.get("previous_resource_set_id"))
            ):
                conflicts.append(step_id)
                continue
            set_row = await _set_row(conn, execution_id, step_id, set_id)
            manifest = _opt_text((set_row or {}).get("manifest_sha256")) or ""
            candidates = _json_list(step_row.get("frozen_candidates"))
            receipts = _json_list(step_row.get("preparation_receipts"))
            # 准备授权存在时按「当前 active 代次 + 授权记账」核收据，否则退回租约域口径。
            preparations = await _active_preparations(conn, execution_id, step_id)
            revoked_nodes = await _revoked_candidates(conn, execution_id, step_id)
            missing: list[str] = []
            for candidate in candidates:
                node_key = _candidate_key(candidate)[0]
                matched = _receipt_for_candidate(
                    receipts,
                    candidate,
                    manifest,
                    preparations.get(node_key),
                    revoked=node_key in revoked_nodes,
                )
                if matched is None:
                    missing.append(_candidate_key(candidate)[0])
                elif _opt_text(matched.get("error_code")):
                    failures[step_id] = (
                        f"节点 {_candidate_key(candidate)[0]} 准备失败："
                        f"{_opt_text(matched.get('error_code'))}"
                    )
            if step_id in failures:
                continue
            if missing:
                pending[step_id] = missing
                continue
            ready_sets[step_id] = set_id

        if failures:
            reason = "、".join(f"{step}: {msg}" for step, msg in sorted(failures.items()))
            now = timeutil.now()
            await _run(
                conn,
                "UPDATE dfc_resource_update SET state = 'failed', error_code = %s,"
                " reason = %s, revision = revision + 1"
                " WHERE execution_id = %s AND id = %s",
                (_PREPARE_FAILED, reason, execution_id, update_id),
            )
            await _run(
                conn,
                "UPDATE dfc_resource_update_step SET state = 'failed', error_code = %s,"
                " reason = %s WHERE execution_id = %s AND update_id = %s"
                " AND state <> 'applied'",
                (_PREPARE_FAILED, reason, execution_id, update_id),
            )
            payload = await _payload(
                conn, execution_id, update_id, workspace_id=workspace_id, trace_id=trace_id
            )
            return _advance_result(
                payload,
                advanced=True,
                reason="preparation_failed",
                detail={"failed_steps": sorted(failures)},
            )

        if pending or conflicts:
            parts: list[str] = []
            if pending:
                parts.append(
                    "缺少准备收据：" + "、".join(
                        f"{step}({','.join(nodes)})" for step, nodes in sorted(pending.items())
                    )
                )
            if conflicts:
                parts.append("资源作用域已改变：" + "、".join(sorted(conflicts)))
            return _advance_result(
                payload,
                advanced=False,
                reason="not_ready",
                detail={
                    "detail": "；".join(parts),
                    "pending_steps": sorted(pending),
                    "conflict_steps": sorted(conflicts),
                    "error_code": _SCOPE_CONFLICT if conflicts else "resource_update.receipt_missing",
                },
            )

        # 全部满足：一次性提交（active 集 + scope 修订 + 逐步 ready + 请求 ready）
        now = timeutil.now()
        for step_id, set_id in sorted(ready_sets.items()):
            updated = await _run(
                conn,
                "UPDATE dfc_execution_resource_scope"
                " SET active_resource_set_id = %s, revision = revision + 1"
                " WHERE execution_id = %s AND step_id = %s AND revision = %s",
                (
                    set_id,
                    execution_id,
                    step_id,
                    _int(scopes[step_id].get("revision")),
                ),
            )
            if not updated:
                raise ApiError(
                    _SCOPE_CONFLICT,
                    f"资源作用域在推进过程中改变（步骤 {step_id}）",
                )
            await _run(
                conn,
                "UPDATE dfc_resource_update_step SET state = 'ready', ready_at = %s,"
                " error_code = NULL, reason = NULL"
                " WHERE execution_id = %s AND update_id = %s AND step_id = %s",
                (now, execution_id, update_id, step_id),
            )
        await _run(
            conn,
            "UPDATE dfc_resource_update SET state = 'ready', ready_at = %s,"
            " error_code = NULL, reason = NULL, revision = revision + 1"
            " WHERE execution_id = %s AND id = %s",
            (now, execution_id, update_id),
        )
        payload = await _payload(
            conn, execution_id, update_id, workspace_id=workspace_id, trace_id=trace_id
        )
        return _advance_result(
            payload,
            advanced=True,
            reason="ready",
            detail={"ready_steps": sorted(ready_sets)},
        )


async def adopt_input(
    handle: Any,
    execution_id: str,
    step_id: str,
    *,
    input_identity: str,
    input_sha256: str,
    attempt: int = 0,
    epoch: int = 0,
    trace_id: str | None = None,
) -> dict[str, Any]:
    """绑定事务：记录/核对输入行，并在 ready 请求上完成首次采用（契约 :1565）。

    锁序严格是「单 scope → 请求 → 逐步骤记录」：拿到请求锁之后本事务绝不再取
    scope / execution 锁，因此不会与控制事务互相等待。
    """
    identity = _non_empty_text(input_identity, "input_identity")
    digest = _non_empty_text(input_sha256, "input_sha256")
    if not _SHA256_RE.match(digest):
        raise bad_param("input_sha256", "必须是 64 位小写十六进制摘要")
    async with _tx(handle) as conn:
        scopes = await _lock_scopes(conn, execution_id, step_ids=[step_id])
        update_row = await _lock_open_update(conn, execution_id)
        step_rows = (
            await _lock_step_rows(conn, execution_id, _text(update_row.get("id")))
            if update_row is not None
            else []
        )
        scope_row = scopes.get(step_id)
        step_row = next(
            (row for row in step_rows if _text(row.get("step_id")) == step_id), None
        )
        execution = await _fetch_one(
            conn,
            "SELECT workspace_id FROM dfc_execution WHERE id = %s",
            (execution_id,),
        )
        workspace_id = _opt_text((execution or {}).get("workspace_id")) or ""
        update_id = _opt_text((update_row or {}).get("id"))

        active_set_id = _opt_text((scope_row or {}).get("active_resource_set_id"))
        input_row = await _fetch_one(
            conn,
            "SELECT * FROM dfc_transform_input"
            " WHERE execution_id = %s AND step_id = %s AND input_identity = %s"
            " FOR UPDATE",
            (execution_id, step_id, identity),
        )
        if input_row is not None:
            stored = _opt_text(input_row.get("manifest_sha256"))
            if stored and stored != digest:
                raise ApiError(
                    "transform_input.conflict",
                    f"输入身份 {identity} 已存在且摘要不一致",
                )
            # D-215：输入摘要是比对口径、绑定时刻是顺序事实，两者都只代表**首次**
            # 绑定。这里用收窄 UPDATE 只在还是 NULL 时补一次：重试 / 重放同一身份
            # 不得改写 bound_at，否则「先绑后推进」的顺序就核不出来；已有值一律
            # 不动（历史行为保持，identity 字符串与 digest 比对也都不变）。
            await _run(
                conn,
                "UPDATE dfc_transform_input"
                " SET input_sha256 = COALESCE(input_sha256, %s),"
                "     bound_at = COALESCE(bound_at, %s)"
                " WHERE execution_id = %s AND step_id = %s AND input_identity = %s",
                (digest, timeutil.now(), execution_id, step_id, identity),
            )
            return {
                "resource_set_id": _opt_text(input_row.get("resource_set_id")) or active_set_id,
                "input_identity": identity,
                "first_adoption": False,
                "adopted": False,
                "update": await _maybe_payload(
                    conn, execution_id, update_id, workspace_id, trace_id
                ),
            }

        step_state = _text((step_row or {}).get("state"))
        adopt_set_id = active_set_id
        if step_row is not None and step_state == "ready":
            adopt_set_id = _opt_text(step_row.get("target_resource_set_id")) or adopt_set_id

        now = timeutil.now()
        # 输入行带上本步骤当前 attempt/epoch（步骤被重派时随之前进）
        attempt = _int(await _step_attempt(conn, execution_id, step_id), attempt)
        epoch = _int(await _step_epoch(conn, execution_id, step_id), epoch)
        await _run(
            conn,
            "INSERT INTO dfc_transform_input"
            " (execution_id, step_id, input_identity, parent_chunk_ids, output_manifest,"
            "  output_count, manifest_sha256, state, attempt, epoch, trace_id, resource_set_id,"
            "  input_sha256, bound_at)"
            " VALUES (%s, %s, %s, '[]'::jsonb, '{}'::jsonb, 0, %s, 'PREPARING', %s, %s, %s, %s,"
            " %s, %s)",
            (
                execution_id,
                step_id,
                identity,
                digest,
                attempt,
                epoch,
                trace_id or "",
                adopt_set_id,
                digest,
                now,
            ),
        )

        first_adoption = False
        if step_row is not None and step_state == "ready":
            await _run(
                conn,
                "UPDATE dfc_resource_update_step"
                " SET state = 'applied', first_input_identity = %s, first_bound_at = %s,"
                "     error_code = NULL, reason = NULL"
                " WHERE execution_id = %s AND update_id = %s AND step_id = %s",
                (identity, now, execution_id, update_id, step_id),
            )
            first_adoption = True
            # 首采用是持久事实变化：请求 revision +1（多项只 +1）
            await _run(
                conn,
                "UPDATE dfc_resource_update SET revision = revision + 1"
                " WHERE execution_id = %s AND id = %s",
                (execution_id, update_id),
            )
            remaining = await _fetch_all(
                conn,
                "SELECT state FROM dfc_resource_update_step"
                " WHERE execution_id = %s AND update_id = %s ORDER BY step_id",
                (execution_id, update_id),
            )
            if remaining and all(_text(row.get("state")) == "applied" for row in remaining):
                await _run(
                    conn,
                    "UPDATE dfc_resource_update SET state = 'applied'"
                    " WHERE execution_id = %s AND id = %s",
                    (execution_id, update_id),
                )

        return {
            "resource_set_id": adopt_set_id,
            "input_identity": identity,
            "first_adoption": first_adoption,
            "adopted": True,
            "update": await _maybe_payload(
                conn, execution_id, update_id, workspace_id, trace_id
            ),
        }


def input_identity_of(manifest_sha256: str) -> str:
    """同一批输入算出同一个身份：`<前缀>:<输入集清单摘要>`（契约 §9.10.3 :1691）。

    资源版本不进身份——重试、换 worker、恢复都必须复用同一个身份（W-RU-IMMUTABLE）。
    清单摘要是整批成员（`binding_id`/`resource_id`/`version_id` 与各 sha256）的规范化
    摘要，所以「同一批输入 ⇒ 同一身份」由它保证，不需要序号或时间戳参与。

    前缀的唯一真源在运行面（`dfc/runtime/step/plan.py` 的 `TRANSFORM_INPUT_IDENTITY`），
    这里**函数内** import：服务层不该在 import 期依赖 worker 运行面。
    """
    from dfc.runtime.step.plan import TRANSFORM_INPUT_IDENTITY

    digest = _non_empty_text(manifest_sha256, "manifest_sha256")
    if not _SHA256_RE.match(digest):
        raise bad_param("manifest_sha256", "必须是 64 位小写十六进制摘要")
    return f"{TRANSFORM_INPUT_IDENTITY}:{digest}"


async def _register_lease_input_probe(
    handle: Any,
    *,
    execution_id: str,
    step_id: str,
    node_id: str,
    owner_instance_id: str | None = None,
    lease_id: str = "",
    epoch: int = 0,
    attempt: int = 0,
) -> dict[str, Any]:
    """步骤领到租约时，若请求已 `ready` 就做首采用（`ready → applied`，D-080）。

    只在请求与步骤都已是 `ready` 时动作：
    - `accepted/preparing` 阶段什么也不做——这两个台阶归 `mark_preparing` /
      `promote_ready`，尤其**不写准备收据**：收据是「worker 对目标集做过兼容性
      校验」的证据，`promote_ready` 唯一依赖它判断能否 ready（见 :1273-1275），
      派工侧伪造一条就等于让请求在没有校验的情况下 ready。准备收据的生产方仍是
      缺口（D-080 后半段）。
    - 已 `ready` 时调 `adopt_input`：身份由目标集清单摘要派生，同输入同身份，
      重复派工不新增行、`first_bound_at` 只写一次。

    fail closed：目标集没有清单摘要时不猜身份，记与 `promote_ready` 同一个安全码
    `resource_update.preparation_failed`，步骤**保持 `ready`**，不伪造 `applied`。
    """
    probe = await _fetch_one(
        handle,
        "SELECT s.update_id AS update_id, s.state AS step_state,"
        "       s.target_resource_set_id AS set_id,"
        "       u.state AS update_state, r.manifest_sha256 AS manifest"
        "  FROM dfc_resource_update_step s"
        "  JOIN dfc_resource_update u ON u.id = s.update_id"
        "  LEFT JOIN dfc_execution_resource_set r"
        "    ON r.execution_id = s.execution_id AND r.step_id = s.step_id"
        "   AND r.id = s.target_resource_set_id"
        " WHERE s.execution_id = %s AND s.step_id = %s AND u.state = ANY(%s)"
        " ORDER BY u.requested_at DESC, u.id DESC LIMIT 1",
        (execution_id, step_id, list(OPEN_STATES)),
    )
    if probe is None:
        return {"status": "no_update"}
    update_id = _text(probe.get("update_id"))
    stage = f"{_text(probe.get('update_state'))}/{_text(probe.get('step_state'))}"
    if stage != "ready/ready":
        return {"status": "not_ready", "stage": stage, "update_id": update_id}

    manifest = _opt_text(probe.get("manifest"))
    if not manifest:
        await _run(
            handle,
            "UPDATE dfc_resource_update_step"
            " SET error_code = %s, reason = %s"
            " WHERE execution_id = %s AND update_id = %s AND step_id = %s"
            "   AND state = 'ready'",
            (
                _PREPARE_FAILED,
                "目标资源集缺少清单摘要，无法计算输入身份，本次没有登记首采用",
                execution_id,
                update_id,
                step_id,
            ),
        )
        return {"status": "missing_manifest", "update_id": update_id}

    adopted = await adopt_input(
        handle,
        execution_id,
        step_id,
        input_identity=input_identity_of(manifest),
        input_sha256=manifest,
        attempt=attempt,
        epoch=epoch,
    )
    return {
        "status": "adopted",
        "update_id": update_id,
        "input_identity": adopted.get("input_identity"),
        "first_adoption": adopted.get("first_adoption"),
        "resource_set_id": adopted.get("resource_set_id"),
    }


async def register_lease_input(
    handle: Any,
    *,
    execution_id: str,
    step_id: str,
    node_id: str,
    owner_instance_id: str | None = None,
    lease_id: str = "",
    epoch: int = 0,
    attempt: int = 0,
) -> dict[str, Any]:
    """派工登记的**唯一生产入口**：先做首采用判定，再物化本次尝试的只读资源输入。

    两件事分工明确：

    1. `_register_lease_input_probe`：资源更新请求若要接管本步骤（`ready/ready`），
       在这里做首采用（`ready → applied`，D-080）。返回值语义原样保留。
    2. `ensure_lease_inputs`：把本 execution+step 的**冻结资源集**（
       `dfc_execution_resource_scope.active_resource_set_id` 指向那一版 members）按
       精确版本物化成只读 mmap 产物 + 落一份清单，供 step 子进程映射（D-160）。

    为什么两件事都放在这里：派工是 `cli/scheduler.py` 与 `runtime/worker/reservation.py`
    两条执行入口的唯一交汇处（`dfc/runtime/worker/dispatch.py::_register_resource_inputs`），
    而物化必须发生在**子进程启动之前**（子进程只在 `DFC_RESOURCE_MMAP_DIR` 里找清单，
    连不上库）。没有资源更新请求的普通步骤同样要物化，所以不能只在 probe 的
    `ready/ready` 分支里做——这就是 probe 之外还要有无条件调用的原因。

    顺序：先 probe 再物化。首采用把输入身份指向步骤的目标集（`promote_ready` 已把
    active 集换成它），物化必须看到切换后的 active 集，否则会按旧版本落清单、随后被判成
    「与冻结元数据不一致」。物化之后再比对一次「账上绑定的集」与「物化出来的集」，
    不一致就按绑定集重新物化（A18 切换，见 `_rebind_stale_inputs`），仍不一致才失败。
    物化失败会抛（`ApiError`，脱敏原因），由 `dispatch._register_resource_inputs` 收集：
    `lease_pending_steps` 把这步判终态失败（`fail_reason` 带「资源输入准备失败：」）并归还
    槽位，这一步**不再派发**，同批其它步骤照常派（D-160 残留洞 1，task-85）。
    """
    result = await _register_lease_input_probe(
        handle,
        execution_id=execution_id,
        step_id=step_id,
        node_id=node_id,
        owner_instance_id=owner_instance_id,
        lease_id=lease_id,
        epoch=epoch,
        attempt=attempt,
    )
    # 服务层不该在 import 期依赖运行面资源包（`dfc.runtime.resources` 会拉 materialize
    # 与 pickle 编解码），所以函数内 import。
    from dfc.runtime.resources import execution_inputs

    materialized = await execution_inputs.ensure_lease_inputs(
        handle,
        execution_id=execution_id,
        step_id=step_id,
        attempt=attempt,
        epoch=epoch,
    )
    # 首采用把输入身份指向目标集 T，而清单可能是这次尝试早先按旧 active 集 A 物化的：
    # 这里比对两者，必要时按 T 重新物化（A18「切换」），仍不一致就失败封闭。
    await _rebind_stale_inputs(
        execution_inputs,
        handle,
        probe=result,
        materialized=materialized,
        execution_id=execution_id,
        step_id=step_id,
        attempt=attempt,
        epoch=epoch,
        node_id=node_id,
    )
    return result


def _input_binding_mismatch(probe: Any, materialized: Any) -> tuple[str, str] | None:
    """账上绑定的资源集 vs 本次尝试**已物化**的资源集，不一致时返回 `(绑定集, 物化集)`。

    只有首采用（`status == "adopted"`）才有「绑定」这回事；其它状态没有绑定事实可比。
    两项任一为空也不比：空集清单是「本步确实没有资源输入」的显式事实（D-160 洞 2）。
    """
    if not isinstance(probe, dict) or probe.get("status") != "adopted":
        return None
    bound = _opt_text(probe.get("resource_set_id"))
    seen = _opt_text((materialized or {}).get("resource_set_id"))
    if not bound or not seen or bound == seen:
        return None
    return bound, seen


async def _rebind_stale_inputs(
    execution_inputs: Any,
    handle: Any,
    *,
    probe: Any,
    materialized: Any,
    execution_id: str,
    step_id: str,
    attempt: int,
    epoch: int,
    node_id: str,
) -> None:
    """首采用绑定到 T，但本次尝试的只读产物仍是旧集 A 时，按 T **重新物化**（A18 切换）。

    为什么会有这个洞口：清单按 `execution+step+attempt+epoch` 定名且 first-writer-wins
    （`execution_inputs.ensure_lease_inputs`），同一次尝试内不会重写。所以如果更新恰好
    在这次尝试**已经物化之后**才被推进到 `ready`，清单里就是旧 active 集 A 的条目，
    而首采用把输入身份指向目标集 T。静默继续 = 输入身份与真正读到的行对不上（runner
    读到旧版本，账上还留一条错的首采用证据）。

    处理：删掉本次尝试的**陈旧清单**再物化一次。此时 `promote_ready` 已把 active 集换成
    T，第二次物化拿到的就是 T；子进程随后打开的是 T 的清单，与账上绑定一致。清单删除
    只针对「已经被判定过期」的这一份，且紧接着就被原子重写（失败时会落毒清单 ok=false，
    由子进程判失败，不会退化成空输入）。

    兜底：第二次仍不一致（例如物化复用了别的目录/并发推进）→ 失败封闭
    `resource_update.scope_conflict`，由派工把这一步判终态、下次尝试按新集重来。宁可
    失败，也不能让「证据描述的集」与「实际映射的集」不同。
    """
    mismatch = _input_binding_mismatch(probe, materialized)
    if mismatch is None:
        return
    bound, stale = mismatch
    if isinstance(probe, dict):
        # 审计：这次尝试的清单是从哪个旧集切换过来的，留在派工结果里可查
        probe["rebound_from"] = stale
    try:
        path = execution_inputs.manifest_path(
            execution_id=execution_id, step_id=step_id, attempt=attempt, epoch=epoch
        )
    except OSError as exc:  # 目录建不出来，等于拿不到「本尝试的清单」这一确定路径
        raise ApiError(
            _SCOPE_CONFLICT,
            f"步骤 {step_id} 绑定的资源集 {bound} 与已物化的资源集 {stale} 不一致，"
            "且无法定位本次尝试的输入清单，请重新派工该步骤",
        ) from exc
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass
    except OSError as exc:
        raise ApiError(
            _SCOPE_CONFLICT,
            f"步骤 {step_id} 绑定的资源集 {bound} 与已物化的资源集 {stale} 不一致，"
            "且本次尝试的输入清单无法作废，请重新派工该步骤",
        ) from exc
    again = await execution_inputs.ensure_lease_inputs(
        handle,
        execution_id=execution_id,
        step_id=step_id,
        attempt=attempt,
        epoch=epoch,
    )
    left = _input_binding_mismatch(probe, again)
    if left is not None:
        raise ApiError(
            _SCOPE_CONFLICT,
            f"步骤 {step_id} 绑定的资源集 {left[0]} 与重新物化后的资源集 {left[1]} 仍"
            "不一致：在线更新在本次尝试中切换但输入没能按新集重新物化，请重新派工该步骤",
        )


async def _step_attempt(handle: Any, execution_id: str, step_id: str) -> int:
    row = await _fetch_one(
        handle,
        "SELECT attempt FROM dfc_exec_step WHERE execution_id = %s AND step_id = %s",
        (execution_id, step_id),
    )
    return _int((row or {}).get("attempt"))


async def _step_epoch(handle: Any, execution_id: str, step_id: str) -> int:
    row = await _fetch_one(
        handle,
        "SELECT epoch FROM dfc_exec_step WHERE execution_id = %s AND step_id = %s",
        (execution_id, step_id),
    )
    return _int((row or {}).get("epoch"))


async def _maybe_payload(
    handle: Any,
    execution_id: str,
    update_id: str | None,
    workspace_id: str,
    trace_id: str | None,
) -> dict[str, Any] | None:
    if not update_id:
        return None
    return await _update_payload(
        handle,
        execution_id,
        update_id,
        workspace_id=workspace_id,
        trace_id=trace_id,
    )


async def finish_open_updates(
    handle: Any,
    execution_id: str,
    *,
    reason: str,
    trace_id: str | None = None,
) -> list[str]:
    """执行结束时收敛未结束请求：请求 finished，已 applied 的步骤保留。"""
    note = _non_empty_text(reason, "reason")
    async with _tx(handle) as conn:
        execution = await _fetch_one(
            conn,
            "SELECT id FROM dfc_execution WHERE id = %s FOR UPDATE",
            (execution_id,),
        )
        if execution is None:
            raise ApiError("execution.not_found", f"执行 {execution_id} 不存在")
        await _lock_scopes(conn, execution_id)
        now = timeutil.now()
        finished: list[str] = []
        while True:
            update_row = await _lock_open_update(conn, execution_id)
            if update_row is None:
                break
            update_id = _text(update_row.get("id"))
            await _lock_step_rows(conn, execution_id, update_id)
            await _run(
                conn,
                "UPDATE dfc_resource_update SET state = 'finished', finished_at = %s,"
                " error_code = NULL, reason = %s, revision = revision + 1"
                " WHERE execution_id = %s AND id = %s",
                (now, note, execution_id, update_id),
            )
            await _run(
                conn,
                "UPDATE dfc_resource_update_step SET state = 'not_applied',"
                " error_code = NULL, reason = %s"
                " WHERE execution_id = %s AND update_id = %s AND state <> 'applied'",
                (note, execution_id, update_id),
            )
            finished.append(update_id)
        # 执行结束才释放版本引用：受理时钉住的那批版本在整段执行期内都不能被裁剪
        # 或删除（已完成、失败、未采纳的请求一并释放，它们不再引用任何版本）。
        await _run(
            conn,
            "DELETE FROM dfc_resource_version_pin p"
            " WHERE p.pin_kind = 'execution'"
            "   AND p.holder_id IN (SELECT id FROM dfc_resource_update WHERE execution_id = %s)",
            (execution_id,),
        )
        return finished


async def freeze_initial_sets(
    handle: Any,
    execution_id: str,
    *,
    source_execution_id: str | None = None,
) -> list[str]:
    """执行启动/重试时按步骤冻结初始资源集与 scope（initial = active，revision = 1）。

    仓库的 flow 快照没有资源绑定字段，因此初始集成员为空；它的意义是「执行开始时的
    绑定事实」，首个更新把它当作首次绑定定义（见 `_plan_step`）。重试/补数/重跑沿用
    来源执行的 active 集成员，避免把已生效的绑定退回空集。
    """
    async with _tx(handle) as conn:
        steps = await _fetch_all(
            conn,
            "SELECT step_id FROM dfc_exec_step WHERE execution_id = %s ORDER BY step_id",
            (execution_id,),
        )
        existing = {
            _text(row.get("step_id"))
            for row in await _fetch_all(
                conn,
                "SELECT step_id FROM dfc_execution_resource_scope WHERE execution_id = %s",
                (execution_id,),
            )
        }
        now = timeutil.now()
        created: list[str] = []
        for row in steps:
            step_id = _text(row.get("step_id"))
            if step_id in existing:
                continue
            members: list[dict[str, Any]] = []
            if source_execution_id:
                source = await _fetch_one(
                    conn,
                    "SELECT s.members AS members FROM dfc_execution_resource_scope sc"
                    " JOIN dfc_execution_resource_set s"
                    "   ON s.execution_id = sc.execution_id"
                    "  AND s.step_id = sc.step_id"
                    "  AND s.id = sc.active_resource_set_id"
                    " WHERE sc.execution_id = %s AND sc.step_id = %s",
                    (source_execution_id, step_id),
                )
                members = _json_list((source or {}).get("members"))
            set_id = ids.new_id("rset")
            await _run(
                conn,
                "INSERT INTO dfc_execution_resource_set"
                " (id, execution_id, step_id, members, manifest_sha256, created_at)"
                " VALUES (%s, %s, %s, %s::jsonb, %s, %s)",
                (
                    set_id,
                    execution_id,
                    step_id,
                    json.dumps(members, ensure_ascii=False, sort_keys=True),
                    jsonx.canonical_digest(members),
                    now,
                ),
            )
            await _run(
                conn,
                "INSERT INTO dfc_execution_resource_scope"
                " (execution_id, step_id, initial_resource_set_id, active_resource_set_id,"
                "  revision)"
                " VALUES (%s, %s, %s, %s, 1)"
                " ON CONFLICT (execution_id, step_id) DO NOTHING",
                (execution_id, step_id, set_id, set_id),
            )
            created.append(step_id)
        return created


# ---- 调度推进者：accepted → preparing → ready（遗留项 D-080） ----------------
# 为什么需要这一层：`mark_preparing` / `promote_ready` / `adopt_input` 都只是
# 「单请求」原语，全仓没有任何生产代码按 tick 去调用它们，所以受理后的请求会
# 永久停在 accepted，`first_bound_at` 也就永远没有回填路径。本函数把可自动完成
# 的两跳编排进既有调度循环。
#
# 职责边界（契约 §9.10.3 :1558-1578，不得越界）：
#   accepted  → preparing：`mark_preparing`（开始准备；请求 revision 同事务 +1，
#                            这是本表能记录的「开始事实」——表里没有 started_at /
#                            attempt 列，且本任务不新增迁移）。
#   preparing → ready：    `promote_ready`（复核全部候选收据与 scope 修订后，
#                            一次性提交 active 集 + scope revision + ready；准备
#                            失败则请求与步骤置 failed，不重试、不自动前进）。
#   ready     → applied：  **不归本函数**。applied 是「worker 侧真实新输入已绑定」
#                            的事实，只能由 `adopt_input` 同事务写入 first_input_identity
#                            / first_bound_at 并置 applied；推进者若代为写入就是
#                            伪造没有新输入的 applied（契约「无新输入时保持 ready」）。
#   → finished：           **不归本函数**。执行结束由 `finish_open_updates`（finalize
#                            钩子 `dfc/runtime/worker/finalize.py`）按 execution 结束
#                            事实收敛；重复调用返回空列表，天然幂等。
#
# 因此本推进者只扫 `accepted` / `preparing` 两种开口状态；`ready` 及其之后不碰。
# 每行各自开事务（原语内部 `_tx`）、各自隔离异常：单条卡住或报错不影响同拍其余
# 请求，也不阻塞调度主循环（配 `limit` 分页）。

#: 单次 tick 默认最多推进多少条请求（分页，避免阻塞主循环）。
ADVANCE_BATCH = 20

#: 「副作用不明」等价语义：表里没有 unknown 列，只能用既有 `error_code` / `reason`
#: 承载。不新建迁移；不改状态（停在原状态），只标注以便按请求核对
#: （契约「COMMIT 未知只按请求查询，不再次创建或猜测回退」）。
_SIDE_EFFECT_UNKNOWN = "resource_update.side_effect_unknown"
_UNKNOWN_REASON = (
    "本次推进在提交时连接中断，结果未知：请先查看该请求的当前状态，"
    "确认没有变化后再重新发起，不要重复提交"
)


def _is_unknown_commit(exc: BaseException) -> bool:
    """判断异常是否属于「连不上 / 连接中断 / 等不到响应」这类提交结果未知的故障。

    只有连接层故障才可能让事务「已落库但客户端没拿到应答」；业务异常
    （ApiError）与约束冲突（IntegrityError 等数据库语义错误）一律是明确
    已回滚的，不能当作副作用不明。
    """
    unknown_names = {"OperationalError", "InterfaceError"}
    for klass in type(exc).__mro__:
        if klass.__module__.split(".")[0] == "psycopg" and klass.__name__ in unknown_names:
            return True
    return isinstance(exc, (ConnectionError, TimeoutError))


async def _mark_side_effect_unknown(
    handle: Any, execution_id: str, update_id: str
) -> bool:
    """把「推进提交结果未知」的请求打上等价标记，**不改状态**。

    只对仍处于开口状态（accepted/preparing）且尚未带 error 的请求标注一次；
    已带 error 或已离开开口状态则视为已收敛，直接返回 False（幂等，不重复递增）。
    """
    async with _tx(handle) as conn:
        row = await _fetch_one(
            conn,
            "SELECT state, error_code FROM dfc_resource_update"
            " WHERE execution_id = %s AND id = %s FOR UPDATE",
            (execution_id, update_id),
        )
        if row is None:
            return False
        if _text(row.get("state")) not in OPEN_STATES:
            return False
        if _opt_text(row.get("error_code")):
            return False
        await _run(
            conn,
            "UPDATE dfc_resource_update SET error_code = %s, reason = %s,"
            " revision = revision + 1 WHERE execution_id = %s AND id = %s",
            (_SIDE_EFFECT_UNKNOWN, _UNKNOWN_REASON, execution_id, update_id),
        )
        return True


async def advance_updates(
    handle: Any,
    *,
    limit: int = ADVANCE_BATCH,
    now: Any = None,
    trace_id: str | None = None,
) -> dict[str, int]:
    """把一批开口的执行级资源更新按状态机向前推进一拍。

    这是调度器 `_tick` 与 `--once` 单次测试共用的入口：只做控制事务能独立完成的
    `accepted → preparing` 与 `preparing → ready` 两跳（见上方职责边界），返回本拍
    统计供 `tick` 事件与测试断言：

    - ``scanned``   本拍扫到的 accepted/preparing 请求数
    - ``preparing`` 本拍 `accepted → preparing` 成功数
    - ``ready``     本拍 `preparing → ready` 成功数
    - ``failed``    本拍因候选准备失败被置 failed 的请求数（不重试、不再推进）
    - ``waiting``   仍停在 preparing 的请求数（缺收据 / 修订冲突 / 执行非运行）
    - ``unknown``   提交结果未知、已按原状态打等价标记的请求数（不在本拍重试）
    - ``errors``    单行处理抛异常、已隔离的请求数

    幂等：重复调用对同一批请求只会得到 `already_preparing` / `not_ready` 等
    `advanced=False` 结果，不重复推进、不重复写审计、不重复递增 revision。

    ``now`` 为调用方时间基准（与其它 tick 服务接口对称）；当前各推进原语在事务内
    自取 ``timeutil.now()``，故本参数不参与筛选，保留给测试注入与后续统一时钟。
    """
    try:
        batch = max(1, int(limit))
    except (TypeError, ValueError):
        batch = ADVANCE_BATCH

    stats = {
        "scanned": 0,
        "preparing": 0,
        "ready": 0,
        "failed": 0,
        "waiting": 0,
        "unknown": 0,
        "errors": 0,
    }

    rows = await _fetch_all(
        handle,
        "SELECT id, execution_id, state FROM dfc_resource_update"
        " WHERE state IN ('accepted', 'preparing')"
        " ORDER BY requested_at ASC, id ASC LIMIT %s",
        (batch,),
    )
    stats["scanned"] = len(rows)

    for row in rows:
        execution_id = _text(row.get("execution_id"))
        update_id = _text(row.get("id"))
        state = _text(row.get("state"))
        try:
            if state == "accepted":
                started = await mark_preparing(
                    handle, execution_id, update_id, trace_id=trace_id
                )
                if started.get("advanced"):
                    stats["preparing"] += 1
                state = _text(started.get("state"))

            if state == "preparing":
                promoted = await promote_ready(
                    handle, execution_id, update_id, trace_id=trace_id
                )
                reason = _text(promoted.get("reason"))
                if promoted.get("advanced") and reason == "ready":
                    stats["ready"] += 1
                elif promoted.get("advanced") and reason == "preparation_failed":
                    stats["failed"] += 1
                else:
                    stats["waiting"] += 1
            else:
                # accepted 未能进入 preparing（执行已被收尾等竞态）：本拍放过，
                # 由 finish_open_updates 收敛，不在此强行改状态。
                stats["waiting"] += 1
        except ApiError:
            # 业务冲突（执行已结束、scope 并发改变等）不等于副作用不明：
            # 状态已由失败方回滚，本拍放过，下一拍重试或由
            # finish_open_updates 收敛，绝不给请求打 unknown 标记。
            stats["errors"] += 1
        except Exception as exc:  # noqa: BLE001 —— 单行隔离：绝不拖垮同拍其余请求与主循环
            stats["errors"] += 1
            if _is_unknown_commit(exc):
                # 连接/提交层异常：无法确定事务是否已落库。按契约
                # 「COMMIT 未知只按请求查询，不再次创建或猜测回退」——
                # 不改状态，只打等价标记供按请求核对。
                try:
                    if await _mark_side_effect_unknown(
                        handle, execution_id, update_id
                    ):
                        stats["unknown"] += 1
                except Exception:  # noqa: BLE001 —— 标记失败也不得拖垮主循环
                    pass

    return stats
