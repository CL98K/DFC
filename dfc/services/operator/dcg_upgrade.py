# -*- coding: utf-8 -*-
"""DCG 目录版本升级：把当前冻结目录写成**新版本行**，旧行一行不动。

设计依据：

- `docs/design/数织云DFC架构设计.md:4695`：「一个 registry 快照中 canonical
  callable 只映射一个精确版本；自定义替换创建新的 registry 快照和版本，不能
  覆写旧映射。」→ 换快照就是**新增版本行**，不是就地改 `registry_version`。
- `docs/design/数织云DFC架构设计.md:4673-4692`：`dfc_dcg_function_version`
  主键 `(op, version)`，一行 =「这个身份的这一版由哪份实现支撑」。
- `docs/design/接口契约.md:1901`：2.5.0 → 2.6.1 全量重导，「历史身份不覆盖」。
- `docs/design/部署与运维.md:37`：新目录新包不覆盖历史，旧包固定不热换。

为什么需要这个模块：`operator.ensure_builtin_operators()` 是**播种**，语义是
「首次写入 + 发现漂移就 fail closed 保留原行」（`operator.py:288` 起）。它不负责
把一个已经上线的目录推进到新快照——那是显式的版本升级，必须由运维点一次。
播种路径继续只认 `version = 1`，所以本模块**不**接线进播种。

事务边界：全部 65 个算子的「新版本行（`dfc_operator_version` +
`dfc_dcg_function_version`）+ 资产头 CAS + 审计」在**同一个事务**里完成。要么
65 个全部推进到新版本，要么一行不动；不存在「升了一半」的库。资产头用
`UPDATE ... WHERE op = %s AND latest_version = %s` 加 CAS，读到的基线变了就
整体回滚（`operator.version_conflict`），沿用 `operator.update_operator` 的手法。

幂等：判据是**资产头当前指向的版本行的 `registry_version` / `registry_sha256`
是否已等于本次目录**，而不是某个写死的整数。已等于 → 直接返回，不写任何行；
重复执行任意次结果一致。

不伪造摘要：`registry_sha256` 一律由 `dcg_catalog.recompute_registry_sha256()`
复算并与源码常量比对，不等就拒绝；`code_sha256` / `io_schema_sha256` 由与播种
同一组函数算出来。每个算子在写入前还会做一次「只允许注册指针变化」的比对：
实现摘要、signature、semantic 归一化后必须与库里当前行逐字相等，任何真实差异
都会带着**函数名**拒绝执行，绝不静默改值。
"""

from __future__ import annotations

import json
import logging
from copy import deepcopy
from typing import Any, Mapping

from dfc.common.errors import ApiError
from dfc.common.jsonx import sha256_hex
from dfc.services.auth import audit as audit_service

from . import dcg_catalog
from . import operator as operator_service

log = logging.getLogger(__name__)

#: 归一化比对时替换注册指针的占位符（只在本模块内部使用，不落库）。
_POINTER = "<registry-pointer>"

#: 审计里的动作名（中文标签；`action` 不是协议字段名）。
AUDIT_ACTION = "升级 DCG 目录版本"


class DcgUpgradeRefused(RuntimeError):
    """显式升级被拒绝（fail closed）。`report` 是给 CLI 结构化作答用的明细。"""

    def __init__(self, reason: str, message: str, *, report: Mapping[str, Any] | None = None) -> None:
        self.reason = reason
        self.message = message
        self.report = dict(report or {})
        super().__init__(f"{reason}: {message}")


# ----------------------------------------------------------------------
# 目录快照与比对
# ----------------------------------------------------------------------
def _catalog_snapshot() -> dict[str, Any]:
    """取本次要写进去的目录事实源；任何缺口都 fail closed。"""
    try:
        check = dcg_catalog.self_check()
    except Exception as exc:  # 目录自检失败 = 没有可用的 65 项摘要
        raise DcgUpgradeRefused(
            "catalog_not_ready",
            f"DCG 目录自检未通过，拒绝升级：{exc}",
        ) from exc
    recomputed = dcg_catalog.recompute_registry_sha256()
    if recomputed != dcg_catalog.REGISTRY_SHA256:
        raise DcgUpgradeRefused(
            "catalog_sha256_mismatch",
            "DCG 目录摘要与源码声明的 registry_sha256 不一致，拒绝升级"
            f"（复算 {recomputed}，声明 {dcg_catalog.REGISTRY_SHA256}）。"
            "摘要必须由持有目录事实源的构建流程重算，本命令不猜。",
        )
    ids = dcg_catalog.identities()
    if len(ids) != 65 or len(set(ids)) != 65:
        raise DcgUpgradeRefused(
            "catalog_not_ready",
            f"DCG 目录身份数不是 65 个互异名（实得 {len(ids)}），拒绝升级",
        )
    return {
        "registry_version": dcg_catalog.REGISTRY_VERSION,
        "registry_sha256": dcg_catalog.REGISTRY_SHA256,
        "dcg_version": dcg_catalog.DCG_VERSION,
        "environment_sha256": dcg_catalog.ENVIRONMENT_SHA256,
        "catalog_digest": dcg_catalog.catalog_digest(),
        "self_check": check,
        "ids": ids,
    }


def _normalized_signature(spec: Any) -> Any:
    """signature_spec 去掉注册指针后用于逐字比对。"""
    value = deepcopy(spec)
    source = value.get("call_spec", {}).get("source") if isinstance(value, Mapping) else None
    if isinstance(source, dict):
        source["registry_version"] = _POINTER
    return value


def _normalized_semantic(spec: Any) -> Any:
    """semantic_spec 去掉 dcg_version 后用于逐字比对（catalog_digest 不归一化）。"""
    value = deepcopy(spec)
    if isinstance(value, dict):
        value["dcg_version"] = _POINTER
    return value


def _normalized_params(params: Any) -> Any:
    """params_json 去掉 call_spec.source.registry_version 后用于逐字比对。"""
    value = deepcopy(params)
    if isinstance(value, dict):
        source = value.get("call_spec", {}).get("source")
        if isinstance(source, dict):
            source["registry_version"] = _POINTER
    return value


def _drift_of(
    entry: dcg_catalog.DcgFunction,
    *,
    head_registry_version: str,
    dcg_row: Mapping[str, Any],
    op_row: Mapping[str, Any],
    snapshot: Mapping[str, Any],
) -> list[str]:
    """返回该算子「注册指针之外」的真实差异清单；空列表才算可以升级。

    比对对象是库里**当前资产头指向的那一对版本行**，不是写死的 v1，所以第二次
    执行（头已指向 2.6.1）同样成立。
    """
    drift: list[str] = []
    if dcg_row.get("implementation_qualname") != entry.implementation_qualname:
        drift.append(
            f"implementation_qualname: 库 {dcg_row.get('implementation_qualname')!r}"
            f" ≠ 目录 {entry.implementation_qualname!r}"
        )
    if dcg_row.get("implementation_sha256") != entry.implementation_sha256:
        drift.append(
            f"implementation_sha256: 库 {dcg_row.get('implementation_sha256')}"
            f" ≠ 目录 {entry.implementation_sha256}"
        )
    if dcg_row.get("environment_sha256") != snapshot["environment_sha256"]:
        drift.append(
            f"environment_sha256: 库 {dcg_row.get('environment_sha256')}"
            f" ≠ 目录 {snapshot['environment_sha256']}"
        )
    new_signature = json.loads(operator_service._dcg_signature_spec(entry))
    if _normalized_signature(dcg_row.get("signature_spec")) != _normalized_signature(new_signature):
        drift.append("signature_spec: 除 call_spec.source.registry_version 外与目录不一致")
    new_semantic = json.loads(operator_service._dcg_semantic_spec(entry))
    if _normalized_semantic(dcg_row.get("semantic_spec")) != _normalized_semantic(new_semantic):
        drift.append(
            "semantic_spec: 除 dcg_version 外与目录不一致"
            "（含 catalog_digest；目录内容变了就不是重绑指针，必须走重导）"
        )
    if _normalized_params(op_row.get("params_json")) != _normalized_params(
        operator_service._dcg_params(entry)
    ):
        drift.append("params_json: 除 call_spec.source.registry_version 外与目录不一致")
    # 代码摘要：把注册指针换回**当前行**的版本后，必须哈希到库里已冻结的
    # code_sha256。相等 ⇒ 实现正文一字未动，只改了指针；不等 ⇒ 真实差异。
    new_code = operator_service._dcg_code(entry)
    anchored = new_code.replace(snapshot["registry_version"], head_registry_version)
    if sha256_hex(anchored) != op_row.get("code_sha256"):
        drift.append(
            "code_sha256: 指针换回当前版本后与库里冻结摘要不一致"
            f"（复算 {sha256_hex(anchored)}，库 {op_row.get('code_sha256')}）"
        )
    return drift


# ----------------------------------------------------------------------
# 读取
# ----------------------------------------------------------------------
async def _read_heads(conn: Any) -> list[dict[str, Any]]:
    async with conn.cursor() as cursor:
        await cursor.execute(
            "SELECT op, latest_version FROM dfc_operator"
            " WHERE workspace_id = %s AND deleted_at IS NULL"
            " ORDER BY op FOR UPDATE",
            (operator_service.BUILTIN_WORKSPACE_ID,),
        )
        rows = await cursor.fetchall()
    return list(rows)


async def _read_dcg_row(conn: Any, op: str, version: int) -> dict[str, Any] | None:
    async with conn.cursor() as cursor:
        await cursor.execute(
            "SELECT callable_name, registry_version, registry_sha256,"
            "       implementation_qualname, implementation_sha256,"
            "       signature_spec, semantic_spec, environment_sha256, status"
            " FROM dfc_dcg_function_version WHERE op = %s AND version = %s",
            (op, version),
        )
        return await cursor.fetchone()


async def _read_op_row(conn: Any, op: str, version: int) -> dict[str, Any] | None:
    async with conn.cursor() as cursor:
        await cursor.execute(
            "SELECT form, rows_effect, params_json, doc, code, code_sha256,"
            "       status, input_schema, output_schema, io_schema_sha256"
            " FROM dfc_operator_version WHERE op = %s AND version = %s",
            (op, version),
        )
        return await cursor.fetchone()


# ----------------------------------------------------------------------
# 写入
# ----------------------------------------------------------------------
async def _write_dcg_row(
    conn: Any, entry: dcg_catalog.DcgFunction, version: int, snapshot: Mapping[str, Any]
) -> None:
    async with conn.cursor() as cursor:
        await cursor.execute(
            "INSERT INTO dfc_dcg_function_version"
            " (op, version, callable_name, registry_version, registry_sha256,"
            "  implementation_qualname, implementation_sha256, signature_spec,"
            "  semantic_spec, environment_sha256, status, created_at)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s,"
            "         'published', now())"
            " ON CONFLICT DO NOTHING",
            (
                entry.op,
                version,
                entry.op,
                snapshot["registry_version"],
                snapshot["registry_sha256"],
                entry.implementation_qualname,
                entry.implementation_sha256,
                operator_service._dcg_signature_spec(entry),
                operator_service._dcg_semantic_spec(entry),
                snapshot["environment_sha256"],
            ),
        )


async def _write_op_row(
    conn: Any, entry: dcg_catalog.DcgFunction, version: int
) -> dict[str, Any]:
    input_schema, output_schema = operator_service._dcg_schemas()
    code = operator_service._dcg_code(entry)
    params = operator_service._dcg_params(entry)
    doc = operator_service._dcg_doc(entry)
    io_hash = operator_service._io_schema_hash(input_schema, output_schema)
    async with conn.cursor() as cursor:
        await cursor.execute(
            "INSERT INTO dfc_operator_version"
            " (op, version, form, rows_effect, params_json, doc, code, code_sha256,"
            "  status, created_at, input_schema, output_schema, io_schema_sha256)"
            " VALUES (%s, %s, %s, %s, %s::jsonb, %s, %s, %s, 'published', now(),"
            "         %s::jsonb, %s::jsonb, %s)"
            " ON CONFLICT DO NOTHING",
            (
                entry.op,
                version,
                operator_service.DCG_FORM,
                operator_service.DCG_ROWS_EFFECT,
                json.dumps(params, sort_keys=True, separators=(",", ":")),
                doc,
                code,
                sha256_hex(code),
                json.dumps(input_schema, sort_keys=True, separators=(",", ":"), ensure_ascii=False),
                json.dumps(output_schema, sort_keys=True, separators=(",", ":"), ensure_ascii=False),
                io_hash,
            ),
        )
    return {
        "form": operator_service.DCG_FORM,
        "rows_effect": operator_service.DCG_ROWS_EFFECT,
        "params_json": params,
        "doc": doc,
        "code_sha256": sha256_hex(code),
        "io_schema_sha256": io_hash,
        "status": "published",
    }


async def _advance_head(conn: Any, op: str, *, base: int, target: int) -> None:
    async with conn.cursor() as cursor:
        # `await conn.execute()` 交回的是 cursor 而不是受影响行数，必须取 rowcount
        # （`operator.update_operator` 的注释同样踩过这一点）。
        await cursor.execute(
            "UPDATE dfc_operator SET latest_version = %s"
            " WHERE op = %s AND latest_version = %s",
            (target, op, base),
        )
        affected = cursor.rowcount
    if affected != 1:
        raise ApiError(
            "operator.version_conflict",
            f"算子 {op} 的基线版本已改变，请刷新后重试",
        )


# ----------------------------------------------------------------------
# 主流程
# ----------------------------------------------------------------------
class _RollbackPlan(Exception):
    """干跑哨兵：把已经执行过的写入原样回滚，再报告计划。"""


async def upgrade_dcg_version(
    db: Any, *, apply: bool = False, actor: str = "dfc-dcg-upgrade"
) -> dict[str, Any]:
    """把内置空间的 65 个 DCG 算子推进到当前冻结目录的**新版本**。

    `apply=False` 是干跑：走完全相同的校验与写入路径，最后整体回滚——所以干跑
    报告里的 `target_version`/`would_write` 是真试过的，不是纸面推算。

    返回（同时也是 CLI 的 JSON 事件字段）：

    - `applied`：是否真的提交（幂等复跑时为 `False`，因为本来就没有可写的新版本）；
    - `dry_run`：是否只是干跑（写入已回滚）；
    - `from_versions` / `head_version` / `target_version`：资产头现在停在哪一版、
      本次要推到哪一版（没有可推的版本时为 `None`）；
    - `ops` / `written` / `already_current`：65 个算子分别怎么处理；
    - `registry_version` / `registry_sha256` / `dcg_version` / `catalog_digest` /
      `environment_sha256`：本次写入的目录事实。
    """
    snapshot = _catalog_snapshot()
    report: dict[str, Any] = {
        "applied": False,
        "registry_version": snapshot["registry_version"],
        "registry_sha256": snapshot["registry_sha256"],
        "dcg_version": snapshot["dcg_version"],
        "catalog_digest": snapshot["catalog_digest"],
        "environment_sha256": snapshot["environment_sha256"],
        "target_version": None,
        # 幂等复跑时没有新版本可推，报告要给出「头已经停在哪一版」，否则日志
        # 打出的是 ``@vNone``，读日志的人无法确认头是不是已经推进过。
        "head_version": None,
        "from_versions": {},
        "ops": 0,
        "written": 0,
        "already_current": 0,
        "actor": actor,
    }
    entries = {entry.op: entry for entry in dcg_catalog.CATALOG}

    try:
        async with db.transaction() as conn:
            heads = await _read_heads(conn)
            head_ops = {row["op"] for row in heads}
            missing = sorted(set(entries) - head_ops)
            extra = sorted(head_ops - set(entries))
            if missing or extra:
                raise DcgUpgradeRefused(
                    "builtin_ops_mismatch",
                    "内置空间里的算子集合与 DCG 目录不一致，拒绝升级"
                    f"（缺 {missing}，多 {extra}）。先跑一次播种把 65 个身份补齐。",
                    report=report,
                )
            report["ops"] = len(heads)
            from_versions: dict[str, int] = {}
            head_versions: dict[str, int] = {}
            drift: dict[str, list[str]] = {}
            targets: dict[str, int] = {}
            for row in heads:
                op = row["op"]
                head = int(row["latest_version"])
                from_versions[str(head)] = from_versions.get(str(head), 0) + 1
                head_versions[op] = head
                dcg_row = await _read_dcg_row(conn, op, head)
                op_row = await _read_op_row(conn, op, head)
                if dcg_row is None:
                    # 头指向的 DCG 版本行必须存在：缺行说明库自相矛盾。
                    raise DcgUpgradeRefused(
                        "head_binding_missing",
                        f"算子 {op} 的 latest_version={head} 没有对应的"
                        " dfc_dcg_function_version 行，库状态自相矛盾，拒绝升级",
                        report=report,
                    )
                if op_row is None:
                    # `operator._operator_rows` 用 v.version = o.latest_version 内联，
                    # 缺行会让该算子直接从列表里消失——必须先修库，不能在这里猜。
                    raise DcgUpgradeRefused(
                        "head_version_missing",
                        f"算子 {op} 的 latest_version={head} 没有对应的"
                        " dfc_operator_version 行，库状态自相矛盾，拒绝升级",
                        report=report,
                    )
                found = _drift_of(
                    entries[op],
                    head_registry_version=str(dcg_row["registry_version"]),
                    dcg_row=dcg_row,
                    op_row=op_row,
                    snapshot=snapshot,
                )
                if found:
                    drift[op] = found
                    continue
                if (
                    dcg_row["registry_version"] == snapshot["registry_version"]
                    and dcg_row["registry_sha256"] == snapshot["registry_sha256"]
                ):
                    report["already_current"] += 1
                    continue
                targets[op] = head + 1
            report["from_versions"] = from_versions
            heads = sorted(set(head_versions.values()))
            if len(heads) == 1:
                report["head_version"] = heads[0]
            if drift:
                lines = [f"{op}: " + "；".join(items) for op, items in sorted(drift.items())]
                raise DcgUpgradeRefused(
                    "implementation_drift",
                    "以下算子的实现/签名/语义与当前目录存在指针之外的差异，"
                    "拒绝静默改写（先重导目录并补证据）：\n" + "\n".join(lines),
                    report=report,
                )
            if targets:
                distinct = sorted(set(targets.values()))
                if len(distinct) != 1:
                    raise DcgUpgradeRefused(
                        "head_versions_diverged",
                        "内置算子的 latest_version 不一致，无法用单一新版本推进，拒绝升级"
                        f"（实得 {distinct}）",
                        report=report,
                    )
                target = distinct[0]
                report["target_version"] = target
                for op in sorted(targets):
                    entry = entries[op]
                    await _write_dcg_row(conn, entry, target, snapshot)
                    written_op = await _write_op_row(conn, entry, target)
                    stored_dcg = await _read_dcg_row(conn, op, target)
                    if stored_dcg is None or (
                        stored_dcg["registry_version"] != snapshot["registry_version"]
                        or stored_dcg["registry_sha256"] != snapshot["registry_sha256"]
                        or stored_dcg["implementation_sha256"] != entry.implementation_sha256
                    ):
                        raise DcgUpgradeRefused(
                            "write_back_mismatch",
                            f"算子 {op}@{target} 的 DCG 版本行写入后回读不一致，拒绝升级",
                            report=report,
                        )
                    stored_op = await _read_op_row(conn, op, target)
                    if stored_op is None:
                        raise DcgUpgradeRefused(
                            "write_back_mismatch",
                            f"算子 {op}@{target} 的版本行写入后不存在，拒绝升级",
                            report=report,
                        )
                    if (
                        stored_op["code_sha256"] != written_op["code_sha256"]
                        or stored_op["io_schema_sha256"] != written_op["io_schema_sha256"]
                        or stored_op["status"] != "published"
                    ):
                        raise DcgUpgradeRefused(
                            "write_back_mismatch",
                            f"算子 {op}@{target} 的版本行回读与写入内容不一致（"
                            f"code_sha256 库 {stored_op['code_sha256']} / 写 "
                            f"{written_op['code_sha256']}），拒绝升级",
                            report=report,
                        )
                    await _advance_head(conn, op, base=targets[op] - 1, target=target)
                report["written"] = len(targets)
                await audit_service.record_for(
                    db=None,
                    user=None,  # 运维命令行没有登录身份；审计记系统动作，不伪造操作者
                    action=AUDIT_ACTION,
                    target=snapshot["registry_version"],
                    conn=conn,
                    change_summary={
                        "registry_version": snapshot["registry_version"],
                        "registry_sha256": snapshot["registry_sha256"],
                        "catalog_digest": snapshot["catalog_digest"],
                        "target_version": target,
                        "ops": len(targets),
                        "actor": actor,
                    },
                )
            report["applied"] = bool(apply and targets)
            report["dry_run"] = not apply
            if not apply:
                raise _RollbackPlan
            return report
    except _RollbackPlan:
        # 干跑：写入已执行、事务已回滚；报告仍是这次真跑出来的计划。
        report["applied"] = False
        report["dry_run"] = True
        return report
    finally:
        log.info(
            "DCG 目录升级：目录 %s，目标版本 %s（当前头 %s），已就绪 %s，本次写入 %s"
            "（apply=%s）",
            snapshot["registry_version"],
            report["target_version"],
            report["head_version"],
            report["already_current"],
            report["written"],
            apply,
        )