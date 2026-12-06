"""算子库域：CRUD / 版本 / 试算三关 / 发布 / 下线（契约 §9.3.1）。

规则（一句话版）：

- `{op}` = `u.<owner>.<op_name>`，**服务端拼**，客户端不能指定；
- 上传 / 改 / 试算 / 发布 / 下线 / 删除**仅 super**，其他人 403 `operator.forbidden`
  （owner 只用于归属审计，不替代授权）；内置算子（`kind=builtin`）不可改；
- 每次 PUT 产生**新版本行**，旧行一行不动（旧 `code_sha256` 已经进过 release 的
  `inline_code_sha256[]`，改了就是伪造历史）；
- 试算三关：schema 自洽 / 样例试算 / 行数契约，任一不过 → **422 `operator.test_failed`**
  （不是 200+ok:false），body 仍带 `checks`，`detail` 只给清洗后的中文原因。

用户代码只落盘、不在 API 进程执行（见 `sandbox.py`）。
"""

from __future__ import annotations

import json
import logging
import math
import re
import shutil
import time
from pathlib import Path
from typing import Any

from psycopg import errors as pg_errors

from dfc import config
from dfc.common import fieldtype, timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.common.jsonx import sha256_hex
from dfc.runtime.operators.capabilities import UnsupportedInputFormat, reject_unsupported
from dfc.services.auth import audit as audit_service
from dfc.services import asset_category
from dfc.services.auth import perm
from dfc.services.model.model import _reader as _model_reader  # 复用 Database/conn 统一读取
from dfc.services.model.shared import (
    backfill_contract_hash,
    public_contract_hash,
    public_fields,
    shared_categories,
    stored_contract_hash,
)
from dfc.services.workspace import scope as workspace_scope

logger = logging.getLogger(__name__)

from . import dcg_catalog, dcg_controls, node_controls
from . import sandbox

# ----------------------------------------------------------------------
# 内置算子表（契约 §9.3.1：9 个，`kind=builtin`、`owner=null`、`status` 恒 `published`）
# (op, 显示名, form, rows_effect, 说明)
# ----------------------------------------------------------------------
BUILTIN_OPERATORS: tuple[tuple[str, str, str, str, str], ...] = (
    ("direct", "直接映射", "value", "one_to_one", "把源字段原样映射到目标字段"),
    ("const", "常量", "value", "one_to_one", "向目标字段写一个固定常量"),
    ("expr", "计算", "value", "one_to_one", "用表达式算出目标字段的值"),
    ("lookup", "关联", "value", "one_to_one", "按键关联维表取一个值"),
    ("filter", "过滤", "apply", "may_drop", "按条件丢行"),
    ("expand", "展开", "expand", "reshape", "一行展开成多行"),
    ("aggregate", "块内聚合", "batch", "aggregate", "块内聚合出一行"),
    ("router", "条件分派", "value", "one_to_one", "按条件把行分派到不同下游"),
    ("clean", "清洗链", "apply", "may_drop", "去空格、补默认值、类型修正"),
)
BUILTIN_BY_OP = {row[0]: row for row in BUILTIN_OPERATORS}


def _engine_of(op: str, params: dict[str, Any] | None = None) -> str:
    """资产引擎：外部契约维度，只读投影，不新增列。

    DCG 函数行的身份是 `$` 前缀（参数里同时带 `engine=dcg`）；版本仍落在
    `dfc_operator_version`，`dfc_dcg_function_version` 只补「由哪份实现支撑」。
    """
    if str(op).startswith("$") or (params or {}).get("engine") == DCG_ENGINE:
        return DCG_ENGINE
    return "python"


async def _load_dcg_function_version(
    db: Any, op: str, version: int
) -> dict[str, Any] | None:
    """`dfc_dcg_function_version` 的精确版本行：详情/试算用它给出 DCG 契约。"""
    one, _ = _model_reader(db)
    return await one(
        "SELECT callable_name, registry_version, registry_sha256,"
        "       implementation_qualname, implementation_sha256,"
        "       signature_spec, semantic_spec, environment_sha256"
        "  FROM dfc_dcg_function_version WHERE op = %s AND version = %s",
        (op, version),
    )


def _contract_summary(
    op: str, engine: str, params: dict[str, Any] | None = None
) -> dict[str, Any]:
    """列表/共享项的短契约：Python 给 form/rows_effect，DCG 给签名。

    设计 §9.3.1 规定 DCG 不得冒充 Python 的 form/rows_effect；这里只是投影，
    真值仍以版本行与 `dfc_dcg_function_version` 为准。
    """
    if engine != DCG_ENGINE:
        return {
            "engine": "python",
            "form": (params or {}).get("form"),
            "rows_effect": (params or {}).get("rows_effect"),
        }
    entry = dcg_catalog.CATALOG_BY_OP.get(op)
    call = (params or {}).get("call_spec")
    if not isinstance(call, dict):
        call = dcg_controls.call_spec(op) if entry is not None else {}
    return {
        "engine": DCG_ENGINE,
        "callable": (params or {}).get("callable") or op,
        "signature": entry.signature if entry is not None else None,
        "deterministic": entry.deterministic if entry is not None else None,
        "min_args": call.get("min_args"),
        "max_args": call.get("max_args"),
    }


def _dcg_public_contract(op: str, params: dict[str, Any]) -> dict[str, Any]:
    """DCG 对外契约：签名 / 出参 / 约束 / 参数槽 / 未定义值策略。

    真值来自冻结的 `dfc_dcg_function_version.signature_spec` 与目录条目；
    版本行里的 `form`/`rows_effect` 只是兼容投影，不在这里出现。
    """
    entry = dcg_catalog.CATALOG_BY_OP.get(op)
    call = params.get("call_spec")
    if not isinstance(call, dict):
        call = dcg_controls.call_spec(op) if entry is not None else {}
    return {
        "engine": DCG_ENGINE,
        "callable": params.get("callable") or op,
        "signature": entry.signature if entry is not None else None,
        "returns": entry.returns if entry is not None else None,
        "constraints": entry.constraints if entry is not None else None,
        "parameters": call.get("parameters") or [],
        "min_args": call.get("min_args"),
        "max_args": call.get("max_args"),
        "undefined_policy": entry.undefined_policy if entry is not None else None,
        "deterministic": entry.deterministic if entry is not None else None,
        "source": call.get("source"),
    }

#: 平台内置算子所在的系统空间（契约 §9.3.1）。内置算子在库里是**真实的**
#: `dfc_operator` / `dfc_operator_version` 行（迁移 0083 播种），不再由服务层常量合成；
#: 这个空间对所有登录用户只读可见（不要求普通空间成员资格），但不出现在普通
#: `/workspaces` 列表，也不能通过普通空间接口创建、归档、删除或管理成员。
#: 上面的 `BUILTIN_OPERATORS` 仍是平台定义与播种来源。
BUILTIN_WORKSPACE_ID = "ws_operator_builtin"
#: 系统空间的展示名与说明，与迁移 0083 里的字面量逐字一致（迁移已 apply 冻结，不能回改）。
BUILTIN_WORKSPACE_NAME = "内置算子库"
BUILTIN_WORKSPACE_REMARK = (
    "平台内置算子所在系统空间：不能通过普通业务空间接口创建、归档、删除或管理成员。"
)
#: 内置空间自己的唯一业务分类（资产头的 `category_id` 非空，内置算子必须挂在一条分类下）。
BUILTIN_CATEGORY_ID = "cls_operator_builtin"
BUILTIN_CATEGORY_NAME = "内置算子"

# ----------------------------------------------------------------------
# DCG 函数算子（engine=dcg）：64 个唯一 canonical callable 的落库口径
# ----------------------------------------------------------------------
#: DCG 函数是**纯值函数**（表达式里的一次调用），所以 form/rows_effect 恒为
#: `value` / `one_to_one`：它们不丢行、不展开、不聚合（契约 §9.3.1 的 form 规则）。
DCG_FORM = "value"
DCG_ROWS_EFFECT = "one_to_one"
#: 引擎标记。冻结的 `dfc_operator` 上既没有 `kind` 也没有 `engine` 列
#: （`dfc/store/schema/*.sql` 是冻结清单，本轮不允许改），所以「这一行是 DCG 函数」
#: 由三处共同证明，缺一条都不算：`$name` 身份 + `params_json.engine` 标记 +
#: `dfc_dcg_function_version` 那条精确版本关系（设计 :3109/:5015）。
DCG_ENGINE = "dcg"
def _dcg_schemas() -> tuple[dict[str, Any], dict[str, Any]]:
    """函数调用参数不是流字段；未绑定真实流结构时显式声明空字段。"""
    return {"fields": []}, {"fields": []}


def _dcg_params(entry: dcg_catalog.DcgFunction) -> dict[str, Any]:
    return {
        "form": DCG_FORM,
        "engine": DCG_ENGINE,
        "callable": entry.op,
        "call_spec": dcg_controls.call_spec(entry.op),
    }


def _primitive_spec(row: tuple[str, str, str, str, str]) -> dict[str, Any]:
    op, name, form, rows_effect, doc = row
    return {
        "op": op, "name": name, "form": form, "rows_effect": rows_effect,
        "doc": doc, "call_spec": None,
        "configuration_spec": node_controls.configuration_spec(op),
        "input_spec": {"fields": []}, "output_spec": {"fields": []},
    }


def _primitive_params(spec: dict[str, Any]) -> dict[str, Any]:
    return {
        "form": spec["form"], "call_spec": None,
        "configuration_spec": spec["configuration_spec"],
    }


def _dcg_doc(entry: dcg_catalog.DcgFunction) -> str:
    """DCG 函数算子的中文说明：显示名 + 公开签名 + 出参 + 空值/错误边界。

    配置面板与详情页要能直接读懂「吃几个参数、出什么、空值怎么办」，所以把设计
    C.1.2 的签名、出参、约束三列压成一句话，而不是只写函数名。
    """
    return (
        f"DCG 函数 {entry.op}（{entry.display_name}）：{entry.signature}；"
        f"{entry.returns}；{entry.constraints}"
    )


def _dcg_code(entry: dcg_catalog.DcgFunction) -> str:
    """DCG 函数算子的 `dfc_operator_version.code`：冻结的规范 JSON 说明。

    与 9 个引擎原语同口径（`sort_keys` + 紧凑分隔符，中文不转义），这样
    `code_sha256` 只随内容变、不随解释器/字典顺序变——版本冻结才站得住。
    """
    spec = {
        "op": entry.op,
        "name": entry.display_name,
        "engine": DCG_ENGINE,
        "callable": entry.op,
        "classes": list(entry.classes),
        "form": DCG_FORM,
        "rows_effect": DCG_ROWS_EFFECT,
        "doc": _dcg_doc(entry),
        "signature": entry.signature,
        "call_spec": dcg_controls.call_spec(entry.op),
        "returns": entry.returns,
        "constraints": entry.constraints,
        "min_args": entry.min_args,
        "max_args": entry.max_args,
        "undefined_policy": entry.undefined_policy,
        "deterministic": entry.deterministic,
        "implementation": entry.implementation_qualname,
        "implementation_sha256": entry.implementation_sha256,
        "category_id": entry.category_id,
    }
    return json.dumps(spec, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _dcg_signature_spec(entry: dcg_catalog.DcgFunction) -> str:
    """`dfc_dcg_function_version.signature_spec`：调用形状与未定义值策略。"""
    return json.dumps(
        {
            "callable": entry.op,
            "signature": entry.signature,
            "call_spec": dcg_controls.call_spec(entry.op),
            "min_args": entry.min_args,
            "max_args": entry.max_args,
            "undefined_policy": entry.undefined_policy,
            "returns": entry.returns,
            "constraints": entry.constraints,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )


def _dcg_semantic_spec(entry: dcg_catalog.DcgFunction) -> str:
    """`dfc_dcg_function_version.semantic_spec`：业务语义与目录来源。"""
    return json.dumps(
        {
            "callable": entry.op,
            "display_name": entry.display_name,
            "classes": list(entry.classes),
            "category_id": entry.category_id,
            "deterministic": entry.deterministic,
            "higher_order": entry.is_higher_order,
            "nondeterministic": entry.is_nondeterministic,
            "doc": _dcg_doc(entry),
            "dcg_version": dcg_catalog.REGISTRY_VERSION,
            "policy_sha256": dcg_catalog.POLICY_SHA256,
            "catalog_digest": dcg_catalog.catalog_digest(),
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )


async def _seed_dcg_operators(conn: Any) -> None:
    """把 64 个 DCG 函数身份写进内置空间：分类 → 资产头 → 通用版本 → DCG 精确版本。

    幂等约定与 9 个引擎原语一致，全部 `ON CONFLICT DO NOTHING`：

    - 重复启动不重复插；
    - **已冻结的版本行一行不动**（`dfc_operator_version.code_sha256` 与
      `dfc_dcg_function_version.implementation_sha256` 都进过发布/编译记录，改了
      就是伪造历史）。发现目录与库里的首版来源不一致立即 fail closed，
      不自动更新、不提供旧格式分支；后续由显式版本流程处理；
    - 分类先建：资产头的 `category_id` 非空且必须指向同空间真实存在的分类
      （`fk_operator_classification`），缺分类会让整批插入失败。
    """
    for category in dcg_catalog.CATEGORIES:
        await conn.execute(
            "INSERT INTO dfc_asset_classification"
            " (id, workspace_id, name, shared, revision, created_by, created_at)"
            " VALUES (%s, %s, %s, false, 1, 'system', now())"
            " ON CONFLICT DO NOTHING",
            (category.id, BUILTIN_WORKSPACE_ID, category.name),
        )
    for entry in dcg_catalog.CATALOG:
        input_schema, output_schema = _dcg_schemas()
        doc = _dcg_doc(entry)
        code = _dcg_code(entry)
        await _assert_seed_version(conn, entry.op, code, _dcg_params(entry), DCG_FORM, DCG_ROWS_EFFECT)
        await _assert_dcg_seed_version(conn, entry)
        await conn.execute(
            "INSERT INTO dfc_operator"
            " (op, owner, display_name, latest_version, created_at, workspace_id,"
            "  category_id, revision)"
            " VALUES (%s, NULL, %s, 1, now(), %s, %s, 1)"
            " ON CONFLICT DO NOTHING",
            (entry.op, entry.display_name, BUILTIN_WORKSPACE_ID, entry.category_id),
        )
        await conn.execute(
            "INSERT INTO dfc_operator_version"
            " (op, version, form, rows_effect, params_json, doc, code, code_sha256,"
            "  status, created_at, input_schema, output_schema, io_schema_sha256)"
            " VALUES (%s, 1, %s, %s, %s::jsonb, %s, %s, %s, 'published', now(),"
            "         %s::jsonb, %s::jsonb, %s)"
            " ON CONFLICT DO NOTHING",
            (
                entry.op,
                DCG_FORM,
                DCG_ROWS_EFFECT,
                json.dumps(
                    _dcg_params(entry),
                    sort_keys=True,
                    separators=(",", ":"),
                ),
                doc,
                code,
                sha256_hex(code),
                json.dumps(input_schema, sort_keys=True, separators=(",", ":"), ensure_ascii=False),
                json.dumps(output_schema, sort_keys=True, separators=(",", ":"), ensure_ascii=False),
                _io_schema_hash(input_schema, output_schema),
            ),
        )
        # 引擎归属的**精确**版本关系：一行=「这个身份的这一版由哪份实现支撑」。
        await conn.execute(
            "INSERT INTO dfc_dcg_function_version"
            " (op, version, callable_name, registry_version, registry_sha256,"
            "  implementation_qualname, implementation_sha256, signature_spec,"
            "  semantic_spec, environment_sha256, status, created_at)"
            " VALUES (%s, 1, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s,"
            "         'published', now())"
            " ON CONFLICT DO NOTHING",
            (
                entry.op,
                entry.op,
                dcg_catalog.REGISTRY_VERSION,
                dcg_catalog.REGISTRY_SHA256,
                entry.implementation_qualname,
                entry.implementation_sha256,
                _dcg_signature_spec(entry),
                _dcg_semantic_spec(entry),
                dcg_catalog.ENVIRONMENT_SHA256,
            ),
        )


async def _assert_seed_version(
    conn: Any, op: str, code: str, params: dict[str, Any], form: str, rows_effect: str
) -> None:
    """存在的首版必须与唯一初始化来源完全相符；不更新或删除任何历史版本。"""
    one, _ = _model_reader(conn)
    row = await one(
        "SELECT code, code_sha256, params_json, input_schema, output_schema,"
        " io_schema_sha256, form, rows_effect FROM dfc_operator_version"
        " WHERE op = %s AND version = 1", (op,),
    )
    if row is None:
        return
    empty = {"fields": []}
    expected = {
        "code": code, "code_sha256": sha256_hex(code), "params_json": params,
        "input_schema": empty, "output_schema": empty,
        "io_schema_sha256": _io_schema_hash(empty, empty),
        "form": form, "rows_effect": rows_effect,
    }
    if any(row.get(key) != value for key, value in expected.items()):
        raise ApiError("common.not_ready", f"内置算子 {op}@v1 与冻结初始化来源漂移；禁止改写历史")


async def _assert_dcg_seed_version(conn: Any, entry: dcg_catalog.DcgFunction) -> None:
    one, _ = _model_reader(conn)
    row = await one(
        "SELECT callable_name, registry_version, registry_sha256, implementation_qualname,"
        " implementation_sha256, signature_spec, semantic_spec, environment_sha256"
        " FROM dfc_dcg_function_version WHERE op = %s AND version = 1", (entry.op,),
    )
    if row is None:
        return
    expected = {
        "callable_name": entry.op, "registry_version": dcg_catalog.REGISTRY_VERSION,
        "registry_sha256": dcg_catalog.REGISTRY_SHA256,
        "implementation_qualname": entry.implementation_qualname,
        "implementation_sha256": entry.implementation_sha256,
        "signature_spec": json.loads(_dcg_signature_spec(entry)),
        "semantic_spec": json.loads(_dcg_semantic_spec(entry)),
        "environment_sha256": dcg_catalog.ENVIRONMENT_SHA256,
    }
    if any(row.get(key) != value for key, value in expected.items()):
        raise ApiError("common.not_ready", f"DCG 算子 {entry.op}@v1 目录来源漂移；禁止改写历史")


#: `GET /operators` 列表项的键集。
#: 两个维度必须分开：`kind` 是内置/自建，`category_id`/`category_name` 是业务分类归属。
#: 空间/版本键（workspace_id/revision）只在服务端内部做过滤，不出 API。
OPERATOR_ITEM_KEYS = (
    "op",
    "name",
    "kind",
    "engine",
    "category_id",
    "category_name",
    "status",
    "version",
    "rows_effect",
    "contract_summary",
    "owner",
    "ts",
)

#: 共享非成员在 `GET /operators` 列表项里能看到的键（契约 §9.3.1 `:955`：「非成员
#: 只见 shared 分类的 published 安全契约」）。**没有** `owner` / `ts` / `revision`
#: / `code`——属主、构建时间与实现细节都是内部信息，不是公开契约。
#: `workspace_id` 与模型的共享白名单一致，用来指向资产所在空间。
SHARED_OPERATOR_ITEM_KEYS = (
    "op",
    "name",
    "kind",
    "engine",
    "workspace_id",
    "category_id",
    "status",
    "version",
    "rows_effect",
    "contract_summary",
    "contract_hash",
)

def _builtin_schema(op: str, side: str) -> dict[str, Any]:
    """节点配置不冒充流字段；实际流结构由画布绑定声明。"""
    if op not in BUILTIN_BY_OP or side not in ("input", "output"):
        raise ValueError("unknown builtin stream declaration")
    return {"fields": []}


#: form → 允许的 rows_effect（契约 §9.3.1 的上传规则）
FORM_ROWS_EFFECT: dict[str, tuple[str, ...]] = {
    "value": ("one_to_one",),
    "apply": ("one_to_one", "may_drop"),
    "batch": ("one_to_one", "may_drop", "aggregate"),
    "expand": ("reshape",),
}
#: E.3 的入口函数名与 form 一一对应
ENTRY_BY_FORM = {"value": "value", "apply": "apply", "batch": "batch", "expand": "expand"}

OP_NAME_RE = re.compile(r"^[a-z][a-z0-9_]{0,31}$")
OP_RE = re.compile(r"^u\.[A-Za-z0-9_.\-]{1,96}\.[a-z][a-z0-9_]{0,31}$")
MAX_CODE_BYTES = 200_000
MAX_PARAMS_BYTES = 64 * 1024
MAX_SAMPLE_ROWS = 200
MAX_SAMPLE_BYTES = 256 * 1024
MAX_NAME = 64
MAX_DOC = 2000
MAX_NOTE = 200
MAX_FIELD_DESC = 200

_CHECK_SCHEMA = "schema 自洽"
_CHECK_SAMPLE = "样例试算"
_CHECK_ROWS = "行数契约"


# ----------------------------------------------------------------------
# 工具
# ----------------------------------------------------------------------
def require_super(user: dict[str, Any] | None) -> None:
    """算子代码维护入口（契约 §9.3.1 首句 + 锁定动作 `operator.code.manage`）。

    上传、修改、试算、发布、下线、删除、归类都属「首发用户 Python 代码」的维护，
    契约把这一组统一归到锁定动作 `operator.code.manage`——锁定动作服务端只认
    super，owner 匹配不构成授权。错误码保留 `403 operator.forbidden`（契约各
    算子接口的错误表写的就是它），不是 `auth.forbidden`。
    """
    # 新语义下业务模块的 `perm.can()` 只回答「能不能进模块」，不看 intent，
    # 用它当维护锁会把上传/改/删/试算放给任何有 operator 模块权限的普通账号。
    # 契约把这一组定为锁定动作：服务端只认 SUPER 角色。
    if str((user or {}).get("role") or "") != "super":
        raise ApiError("operator.forbidden")


def _v(number: Any) -> str:
    return f"v{int(number)}"


def _vnum(raw: Any) -> int:
    """接受 3 / "3" / "v3"。"""
    if isinstance(raw, bool):
        raise bad_param("version", "必须是正整数版本号")
    if isinstance(raw, int) and raw > 0:
        return raw
    if isinstance(raw, str):
        text = raw.strip().lower().lstrip("v")
        if text.isdigit() and int(text) > 0:
            return int(text)
    raise bad_param("version", "必须是正整数版本号（如 2 或 \"v2\"）")


def split_op(op: str) -> tuple[str, str] | None:
    """`u.<owner>.<op_name>` → (owner, op_name)；不合规返回 None。"""
    if not isinstance(op, str):
        return None
    parts = op.split(".")
    if len(parts) < 3 or parts[0] != "u":
        return None
    owner, op_name = parts[1], ".".join(parts[2:])
    if not OP_NAME_RE.match(op_name):
        return None
    return owner, op_name


def _safe_dir(op: str) -> str:
    """不透明目录名：拒绝 `..`/分隔符/越界符号链接（契约 §9.3.1 总则）。"""
    safe = re.sub(r"[^a-z0-9_\-]", "_", op.lower())
    if not safe or ".." in safe:
        safe = sha256_hex(op)[:16]
    return safe


def op_dir(op: str, version: int) -> Path:
    return Path(config.DATA_DIR) / "operators" / _safe_dir(op) / _v(version)


def _write_code(op: str, version: int, code: str, meta: dict[str, Any]) -> None:
    """代码落盘：`data/operators/<op>/v<N>/operator.py` + `operator.json`（审计/排查用）。"""
    directory = op_dir(op, version)
    directory.mkdir(parents=True, exist_ok=True)
    if not sandbox.is_inside_data_dir(directory):
        raise ApiError("common.bad_param", "算子落盘路径越界")
    (directory / "operator.py").write_text(code, encoding="utf-8")
    (directory / "operator.json").write_text(
        json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8"
    )


def _read_code(op: str, version: int, fallback: str) -> str:
    """优先读落盘文件；读不到就回退库里的 `code`（库是唯一真相，文件只是排查副本）。"""
    path = op_dir(op, version) / "operator.py"
    try:
        if sandbox.is_inside_data_dir(path) and path.is_file():
            return path.read_text(encoding="utf-8")
    except OSError:
        pass
    return fallback


def _ts(value: Any) -> str | None:
    """TIMESTAMPTZ → 控制面时间串（`YYYY-MM-DD HH:MM:SS`，Asia/Shanghai）。

    不能直接 `timeutil.fmt(value)`：它对 `None` 会返回**当前时刻**。迁移 0034 把
    `dfc_operator_version.created_at` 改成 TIMESTAMPTZ 后，读出值是 datetime，
    必须在这里统一格式化，否则响应里会出现带 T/Z 的 ISO8601。
    """
    return None if value is None else timeutil.fmt(value)


def _params_of(raw: Any) -> dict[str, Any]:
    """只读取 canonical JSONB 对象，不为旧 TEXT 或坏数据补空参数。"""
    if not isinstance(raw, dict):
        raise ApiError("common.not_ready", "算子版本参数不是有效 JSONB 对象")
    return raw


# ----------------------------------------------------------------------
# 入参校验
# ----------------------------------------------------------------------
def _parse_name(raw: Any, field: str = "name") -> str:
    if not isinstance(raw, str) or not raw.strip():
        raise bad_param(field, "必须是非空字符串")
    text = raw.strip()
    if len(text) > MAX_NAME:
        raise bad_param(field, f"不能超过 {MAX_NAME} 个字符")
    return text


def _parse_doc(raw: Any) -> str:
    if raw is None:
        return ""
    if not isinstance(raw, str):
        raise bad_param("doc", "必须是字符串")
    if len(raw) > MAX_DOC:
        raise bad_param("doc", f"不能超过 {MAX_DOC} 个字符")
    return raw


def _parse_code(raw: Any) -> str:
    if not isinstance(raw, str) or not raw.strip():
        raise bad_param("code", "算子代码不能为空")
    if len(raw.encode("utf-8")) > MAX_CODE_BYTES:
        raise bad_param("code", f"代码不能超过 {MAX_CODE_BYTES} 字节")
    return raw


def _parse_params(raw: Any) -> dict[str, Any]:
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise bad_param("params", "必须是对象")
    if len(json.dumps(raw, ensure_ascii=False).encode("utf-8")) > MAX_PARAMS_BYTES:
        raise bad_param("params", "参数声明过大")
    return raw


def _reject_unsupported_input_formats(where: str, spec: Any) -> None:
    """差异文档 §9.28.2：声明了没有解码器的输入编码 → 422，**不进入执行**。

    能力矩阵只有 `dfc/runtime/operators/capabilities.py` 一份（JSON 是唯一真实路径，
    protobuf / MessagePack / Avro 如实登记为不支持）；这里只把判定翻成闭集错误码，
    不做第二次判断。认不出的键值（例如日期 `format`）由能力矩阵自己忽略。
    """
    try:
        reject_unsupported(spec, where=where)
    except UnsupportedInputFormat as exc:
        raise ApiError("operator.unsupported_input", exc.message) from exc


def _parse_form(raw: Any) -> str:
    if raw not in FORM_ROWS_EFFECT:
        raise bad_param("form", "必须是 value / apply / batch / expand 之一")
    return str(raw)


def _parse_rows_effect(raw: Any, form: str) -> str:
    allowed = FORM_ROWS_EFFECT[form]
    if raw not in allowed:
        raise bad_param(
            "rows_effect",
            f"form={form} 只允许 {' / '.join(allowed)}，收到 {raw!r}",
        )
    return str(raw)



def _spec_payload(body: dict[str, Any], base: str) -> tuple[bool, Any]:
    """只接受 *_spec；旧 API 名即使与 canonical 同值也拒绝。"""
    canonical = f"{base}_spec"
    legacy = f"{base}_schema"
    if legacy in body:
        raise bad_param(legacy, f"不再接受此字段，请使用 {canonical}")
    return canonical in body, body.get(canonical)


def _parse_options(
    field: str, name: str, item: dict[str, Any], desc: dict[str, Any], nullable: bool
) -> list[dict[str, Any]]:
    """校验 `select`/`iselect` 的静态选项（契约 §9.3.1 :995）。

    选项是**冻结在版本里的静态清单**：不允许动态 SQL / 数据源 / URL / 函数生成，
    因为一旦保存后被后端重新求值，同一版本在不同时刻就会给出不同候选值，版本不可变
    这件事就名存实亡了。这里能做的只有「不合法就拒」：
    - 每字段 ≤200 项、单项规范 JSON ≤8KiB（计入声明预算）；
    - label 非空、≤128 字（客户可见文案，不写机器名）；
    - value 严格符合字段类型与 nullable，按该字段 codec 的规范值去重。
    """
    raw = item.get("options")
    if not isinstance(raw, list):
        raise bad_param(field, f"字段 {name} 用下拉控件，选项必须是数组")
    if not raw:
        raise bad_param(field, f"字段 {name} 用下拉控件，至少要有 1 个选项")
    if len(raw) > fieldtype.MAX_OPTIONS:
        raise bad_param(field, f"字段 {name} 的选项太多（最多 {fieldtype.MAX_OPTIONS} 个）")
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for index, option in enumerate(raw):
        if not isinstance(option, dict):
            raise bad_param(
                field, f"字段 {name} 的第 {index + 1} 个选项必须是对象（label 与 value）"
            )
        label = option.get("label")
        if not isinstance(label, str) or not label.strip():
            raise bad_param(field, f"字段 {name} 的第 {index + 1} 个选项缺少 label")
        label = label.strip()
        if len(label) > fieldtype.MAX_OPTION_LABEL:
            raise bad_param(
                field,
                f"字段 {name} 的选项名太长（最多 {fieldtype.MAX_OPTION_LABEL} 个字）",
            )
        if "value" not in option:
            raise bad_param(field, f"字段 {name} 的选项「{label}」缺少 value")
        problem = fieldtype.value_problem(desc, option.get("value"), nullable=nullable)
        if problem is not None:
            raise bad_param(field, f"字段 {name} 的选项「{label}」的取值{problem}")
        value = fieldtype.canonical_value(desc, option.get("value"))
        key = fieldtype.option_key(desc, option.get("value"))
        if key in seen:
            raise bad_param(field, f"字段 {name} 的选项值重复：{label}")
        seen.add(key)
        if fieldtype.option_size(value) > fieldtype.MAX_OPTION_BYTES:
            raise bad_param(field, f"字段 {name} 的选项「{label}」太大（单项最多 8KiB）")
        out.append({"label": label, "value": value})
    return out


def _parse_schema(raw: Any, field: str, *, side: str = "input") -> dict[str, Any]:
    """schema 归一成 `{"fields":[{name,type,nullable,codec,desc,control,options}]}`。

    契约 §9.3.1 :995「入出参及画布控件裁决」：

    - `type` 只认 C.4 的闭集（见 `dfc.common.fieldtype`）：`any`、裸 `list`/`object`、
      资源专用名（`int64`/`float64`/`str`）、任意类名一律拒绝，也不隐式转字符串或浮点；
      拒绝发生在写路径（create/update/test），所以试算客户端提交的声明同样被拦。
    - 入参可带 `control: input|select|iselect`，**省略按规范化为 input，但不回填**：
      版本里存的是客户当时提交的那份声明，缺省由冻结的解释规则补（契约要求旧不可变
      版本不被改写）。
    - 出参不接受 `control`/`options`（首版下拉只做画布入参）；`input` 不接受
      `options`；`select`/`iselect` 必须有静态非空 `options`。

    `desc`（含义）是纯展示信息：非字符串一律忽略，字符串 strip 后截到
    `MAX_FIELD_DESC`；它不参与类型/重复名等校验，也不改变既有错误码。
    """
    if not isinstance(raw, dict):
        raise bad_param(field, "必须是对象（含 fields 数组）")
    fields = raw.get("fields")
    if not isinstance(fields, list):
        # 架构 :4314-4316：「显式且通过结构校验的 `{"fields": []}` 是合法空字段声明，
        # 不等于「未声明」」。所以这里只要求 fields 是数组——**空数组放行**，
        # 「没声明」由「请求里没有这个键」表达（缺键在 create/update 各自的口径里 400）。
        raise bad_param(field, "必须含 fields 数组")
    if len(fields) > 200:
        raise bad_param(field, "字段过多")
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for index, item in enumerate(fields):
        if not isinstance(item, dict):
            raise bad_param(field, f"第 {index} 个字段必须是对象")
        name = item.get("name")
        kind = item.get("type")
        if not isinstance(name, str) or not name.strip():
            raise bad_param(field, f"第 {index} 个字段缺少 name")
        if not isinstance(kind, str) or not kind.strip():
            raise bad_param(field, f"字段 {name} 缺少 type")
        if name in seen:
            raise bad_param(field, f"字段名重复：{name}")
        seen.add(name)
        try:
            type_desc = fieldtype.parse_type(kind)
        except fieldtype.TypeSpecError as exc:
            raise bad_param(field, f"字段 {name} 的类型「{kind}」不在支持范围：{exc}") from None
        # 契约 :997（2026-12-03 补充）：新写及新引用版本的 `decimal(p,s)`/`string(n)`
        # **不接受裸 decimal/string**。`parse_type` 仍认这两种写法（旧行要原样可读），
        # 所以严格化拦在写路径这里：create/update/test 提交的声明都必须带长度/精度。
        bare = fieldtype.explicit_size_problem(type_desc)
        if bare is not None:
            raise bad_param(field, f"字段 {name} 的类型「{kind}」{bare}")
        field_item: dict[str, Any] = {"name": name, "type": fieldtype.type_text(type_desc)}
        nullable = item.get("nullable")
        if nullable is not None and not isinstance(nullable, bool):
            raise bad_param(field, f"字段 {name} 的 nullable 只能是 true 或 false")
        if isinstance(nullable, bool):
            field_item["nullable"] = nullable
        if isinstance(item.get("codec"), str):
            field_item["codec"] = item["codec"]
        desc = item.get("desc")
        if isinstance(desc, str):
            desc = desc.strip()
            if desc:
                field_item["desc"] = desc[:MAX_FIELD_DESC]
        control = item.get("control")
        options_raw = item.get("options")
        if side != "input":
            if control is not None or options_raw is not None:
                raise bad_param(field, f"输出字段 {name} 不接受控件或选项")
        else:
            if control is not None:
                if not isinstance(control, str) or control.strip() not in fieldtype.CONTROLS:
                    raise bad_param(
                        field, f"字段 {name} 的控件只能是 input / select / iselect"
                    )
                control = control.strip()
            effective = control or "input"
            if effective == "input":
                if options_raw is not None:
                    raise bad_param(field, f"字段 {name} 的控件是输入框，不接受选项")
            else:
                if fieldtype.is_structural(type_desc):
                    raise bad_param(
                        field,
                        f"字段 {name} 是{fieldtype.type_label(type_desc)}类型，"
                        "结构类型只能用输入框，不支持下拉",
                    )
                if control is not None:
                    field_item["control"] = control
                field_item["options"] = _parse_options(
                    field, name, item, type_desc, bool(nullable)
                )
        out.append(field_item)
    return {"fields": out}


def _stored_schema(raw: Any) -> dict[str, Any]:
    """读路径只做解码、不重校验：历史/直接写入的声明（如 `any`）必须原样可读。

    写路径（create/update/test）仍由 `_parse_schema` 硬校验；读路径若也重校验，
    一份后来收紧口径的旧版本会让详情/共享契约整体 503——读不可用比读到旧值更糟。
    """
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str):
        try:
            value = json.loads(raw)
        except (TypeError, ValueError):
            return {}
        return value if isinstance(value, dict) else {}
    return {}


def _schema_of(raw: Any, *, side: str = "input") -> dict[str, Any]:
    """验证冻结的 canonical 声明；无效历史数据 fail closed，不补空结构。"""
    try:
        _parse_schema(raw, f"{side}_spec", side=side)
    except ApiError as exc:
        raise ApiError("common.not_ready", "算子版本流字段声明无效，请显式建立新版") from exc
    return raw


async def _workspace_for_write(
    db: Any, user: dict[str, Any], body: dict[str, Any]
) -> tuple[str, str]:
    """创建算子的空间与业务分类：两者都必须显式给出。

    依据契约 §9.3.1「仍须显式选择目标 active 业务空间」与 §9.9.1「super 仍遵守状态机」：
    归档空间对 super 也拒写，所以 active 判定放在 `is_global` 之前（由 `assert_member`
    的 `write=True` 统一做，这里不重复实现状态机）。分类必须存在且属于同一空间，
    跨空间按 400 处理（§9.9.1 不做存在性泄露）。
    """
    workspace_id = asset_category.require_workspace_id(body)
    await workspace_scope.workspace_row(db, workspace_id)  # 不存在 → 404 workspace.not_found
    await workspace_scope.assert_member(db, user, workspace_id, write=True)
    category_id = await asset_category.category_of(
        db, workspace_id, body.get(asset_category.FIELD), required=True
    )
    return workspace_id, category_id


async def _workspace_visible(db: Any, user: dict[str, Any], workspace_id: Any) -> bool:
    """非全局角色只能看到自己空间的算子（§9.9.1 融合模型权限范围内）。

    内置算子库是平台预置的系统空间：对所有登录用户只读可见（契约 §9.3.1
    「普通成员只读且不需要普通 workspace membership」）。
    """
    if workspace_scope.is_global((user or {}).get("role")):
        return True
    if str(workspace_id or "") == BUILTIN_WORKSPACE_ID:
        return True
    ids = await workspace_scope.member_workspace_ids(db, user)
    return workspace_scope.filter_visible(ids, workspace_id)


def _output_problem(value: Any, desc: dict[str, Any], *, nullable: bool) -> str | None:
    """出参取值的问题描述（`None` 表示通过）。

    样例试算必须与正式执行同一口径：正式执行把出参行交给
    `dfc.common.rowschema.RowSchema.encode_row`，`decimal(p,s)` 的精度/小数位、
    `string(n)` 的长度、int64 范围与字段的 NULL 约束都在那里拒绝；所以这里用
    `dfc.common.fieldtype` 的同一份结构描述（`parse_type` 的结果）取值，而不是
    只比基类型——按基类型比较会丢掉括号里的 p/s/n，试算放过而正式执行拒收
    （依据 `docs/impl/文档与实现差异.md:350` 残余③、`docs/design/接口契约.md:997`）。
    """
    return fieldtype.value_problem(desc, value, nullable=nullable)


def _row_problem(
    row: dict[str, Any],
    *,
    type_specs: dict[str, tuple[dict[str, Any], bool]],
    required_names: set[str],
    output_names: set[str],
) -> str | None:
    """一行出参的问题描述（`None` 表示通过）。

    B07（`docs/impl/full-repository-audit-2026-12-06.md:202`）：原先只遍历「返回行里出现
    的键」，于是 `apply` 返回 `[{}]`、声明里有非空必需输出时三关全绿。这里按声明走一遍：
    多余字段、必需键缺失（缺键等价 NULL，用 `fieldtype.value_problem` 的同一文案拒绝）、
    逐字段取值（`_output_problem`，与正式执行的 `RowSchema.encode_row` 同口径）。
    """
    if output_names and not set(row) <= output_names:
        return "出现了 output_schema 之外的字段"
    for name in sorted(required_names):
        if name not in row:
            desc, nullable = type_specs[name]
            reason = fieldtype.value_problem(desc, None, nullable=nullable)
            return f"字段 {name} 缺少必需值：{reason}"
    for name, value in row.items():
        spec = type_specs.get(name)
        if spec is None:
            continue
        reason = _output_problem(value, spec[0], nullable=spec[1])
        if reason is not None:
            return f"字段 {name} 与 output_schema 不符：{reason}"
    return None


# ----------------------------------------------------------------------
# 读取
# ----------------------------------------------------------------------
async def _operator_rows(db: Any, user: dict[str, Any]) -> list[dict[str, Any]]:
    """算子行：super 取最新版本，其他角色取最新 **published** 版本。

    内置算子也是库行（`BUILTIN_WORKSPACE_ID` 系统空间），所以这里一并取出，
    `kind` 由 `workspace_id` 派生（契约 §9.3.1：builtin 与 user 均为持久算子行）。
    """
    one, all_ = _model_reader(db)
    if (user or {}).get("role") == "super":
        sql = """
            SELECT o.op, o.owner, o.display_name, u.account AS owner_name,
                   v.version, v.status, v.rows_effect, v.form, v.params_json,
                   v.created_at,
                   o.workspace_id, o.category_id, o.revision
              FROM dfc_operator o
              JOIN dfc_operator_version v
                ON v.op = o.op AND v.version = o.latest_version
              LEFT JOIN dfc_user u ON u.id = o.owner
             WHERE o.deleted_at IS NULL
        """
    else:
        sql = """
            SELECT o.op, o.owner, o.display_name, u.account AS owner_name,
                   v.version, v.status, v.rows_effect, v.form, v.params_json,
                   v.created_at,
                   o.workspace_id, o.category_id, o.revision
              FROM dfc_operator o
              JOIN dfc_operator_version v ON v.op = o.op AND v.status = 'published'
              LEFT JOIN dfc_user u ON u.id = o.owner
             WHERE o.deleted_at IS NULL
               AND v.version = (SELECT max(v2.version) FROM dfc_operator_version v2
                                 WHERE v2.op = o.op AND v2.status = 'published')
        """
    rows = await all_(sql)
    if workspace_scope.is_global((user or {}).get("role")):
        return rows
    # 非全局角色只在自己所属的空间里看到算子（§9.9.1 融合模型权限范围内），
    # 但内置算子库对所有登录用户只读可见（契约 §9.3.1）。
    ids = await workspace_scope.member_workspace_ids(db, user)
    return [
        row
        for row in rows
        if str(row["workspace_id"] or "") == BUILTIN_WORKSPACE_ID
        or workspace_scope.filter_visible(ids, row["workspace_id"])
    ]


async def _shared_operator_rows(db: Any, user: dict[str, Any]) -> list[dict[str, Any]]:
    """非成员发现：分类**当前** `shared=true` 的空间里，最新 published 版本的行。

    只在非全局身份下使用：全局身份的 `_operator_rows` 已经覆盖全部空间，不需要再来
    一份。内置空间对所有登录用户可见（`_workspace_visible`），不参与共享发现。
    没有 shared 分类时直接空——不能把「有 published 版本」当成「可共享」。
    """
    if workspace_scope.is_global((user or {}).get("role")):
        return []
    pairs = await shared_categories(db)
    if not pairs:
        return []
    _one, all_ = _model_reader(db)
    rows = await all_(
        "SELECT o.op, o.owner, o.display_name, u.account AS owner_name,"
        "       v.version, v.status, v.rows_effect, v.form, v.created_at,"
        "       v.params_json, v.doc, v.input_schema, v.output_schema, v.contract_hash,"
        "       o.workspace_id, o.category_id, o.revision"
        "  FROM dfc_operator o"
        "  JOIN dfc_operator_version v ON v.op = o.op AND v.status = 'published'"
        "  LEFT JOIN dfc_user u ON u.id = o.owner"
        " WHERE o.deleted_at IS NULL"
        "   AND v.version = (SELECT max(v2.version) FROM dfc_operator_version v2"
        "                     WHERE v2.op = o.op AND v2.status = 'published')"
    )
    member_ids = await workspace_scope.member_workspace_ids(db, user)
    out: list[dict[str, Any]] = []
    for row in rows:
        workspace_id = str(row["workspace_id"] or "")
        if workspace_id == BUILTIN_WORKSPACE_ID:
            continue
        if workspace_scope.filter_visible(member_ids, row["workspace_id"]):
            continue
        if (workspace_id, str(row["category_id"] or "")) in pairs:
            out.append(row)
    return out


async def ensure_builtin_operators(db: Any) -> int:
    """把平台内置算子补齐成库行，返回内置算子的行数（恒为 64）。

    唯一初始化来源是当前冻结目录、调用控件和画布配置声明；没有旧 generic 槽路径。
    幂等：全部 `ON CONFLICT DO NOTHING`，重复调用不覆盖已有行。已存在的首版必须
    与该来源完全一致，否则 fail closed，交由显式新版本流程处理，绝不改写历史。

    9 个引擎原语（direct/const/expr/lookup/filter/expand/aggregate/router/clean）
    **不是算子资产**（架构 C.1：它们是平台建模/执行能力，不可被调用）。旧库曾把
    它们按内置算子播种；这里只做幂等软删（`deleted_at` 保留历史行与审计线索），
    不改写、不重建，也不影响画布控件（仍由 `node_controls.configuration_spec` 提供）。

    内置空间是唯一 `module_type='common'` 的空间，它自己的业务分类也要在这里保证存在：
    资产头的 `category_id` 非空，内置算子必须挂在同一空间的一条分类下。

    这里要保证**64 个 DCG 函数身份**（55 项 A 类 + 6 项 B 类 + 4 项 C 类，`$sort`
    在 A/B 重叠一次）都在库里：它们的目录来自
    `dfc/services/operator/dcg_catalog.py` 的冻结表（机械导出自 DCG 源码白名单，
    导入时不依赖 DCG 源码树），落库分三处——8 条 DCG 业务分类、`dfc_operator`
    资产头（`engine=dcg` 由 `$name` 身份 + `params_json.engine` + 下面那条精确版本
    关系共同证明）、以及 `dfc_dcg_function_version` 的首个不可变版本。
    因此本函数的返回值是**内置空间的有效资产行数**（64），不是原语个数。
    """
    async with db.transaction() as conn:
        await conn.execute(
            "INSERT INTO dfc_workspace"
            " (id, name, status, revision, created_by, created_at, remark, direction,"
            "  module_type)"
            " VALUES (%s, %s, 'active', 1, 'system', now(), %s, 'operator', 'common')"
            " ON CONFLICT DO NOTHING",
            (BUILTIN_WORKSPACE_ID, BUILTIN_WORKSPACE_NAME, BUILTIN_WORKSPACE_REMARK),
        )
        await conn.execute(
            "INSERT INTO dfc_asset_classification"
            " (id, workspace_id, name, shared, revision, created_by, created_at)"
            " VALUES (%s, %s, %s, false, 1, 'system', now())"
            " ON CONFLICT DO NOTHING",
            (BUILTIN_CATEGORY_ID, BUILTIN_WORKSPACE_ID, BUILTIN_CATEGORY_NAME),
        )
        # 架构 C.1：这 9 个是画布节点能力，不是可调用函数，也不进算子目录、
        # 分类计数与版本计数。旧库播种过的 9 行只软删：历史行与审计线索保留，
        # 不物理删、不改写；画布控件走 node_controls，不依赖这些资产行。
        await conn.execute(
            "UPDATE dfc_operator SET deleted_at = now()"
            " WHERE workspace_id = %s AND op = ANY(%s) AND deleted_at IS NULL",
            (BUILTIN_WORKSPACE_ID, [row[0] for row in BUILTIN_OPERATORS]),
        )
        try:
            await _seed_dcg_operators(conn)
        except ApiError as exc:
            # 冻结目录被改动时「保历史、不自动修」，但必须留一条 warning；
            # 设计 :4819-4830：静默修复等于伪造历史，静默忽略则无人发现目录漂移。
            if exc.err != "common.not_ready":
                raise
            logger.warning(
                "内置算子播种发现 DCG 目录与冻结版本不一致，保留原行不修复：%s", exc
            )
    # 事务外再数一次：放进事务里读会依赖游标形态（Database / conn 都可），
    # 这里用统一适配器读已提交的结果，简单且不挑驱动形态。
    total = await workspace_scope.value(
        db,
        "SELECT count(*) AS n FROM dfc_operator"
        " WHERE workspace_id = %s AND deleted_at IS NULL",
        (BUILTIN_WORKSPACE_ID,),
    )
    return int(total or 0)


#: `GET /operators` 的 size 上限（契约 §9.3.1 的 page/size；与模型列表 `_parse_limit` 同口径）。
MAX_PAGE_SIZE = 200


def _paging(raw: Any, name: str, *, default: int, cap: int | None = None) -> int:
    """分页参数校验：非正整数 400，超过上限取上限。"""
    if raw is None:
        return default
    if not isinstance(raw, int) or isinstance(raw, bool) or raw <= 0:
        raise bad_param(name, "必须是正整数")
    return min(raw, cap) if cap is not None else raw


def _asset_key(value: Any) -> bytes:
    """资产 id 的稳定字节序键（契约 :897：不依赖数据库本地化排序）。"""
    return str(value or "").encode("utf-8")


async def _ordered_operator_items(
    db: Any,
    user: dict[str, Any],
    *,
    kind: str | None = None,
    status: str | None = None,
    q: str | None = None,
    workspace_id: str | None = None,
    category_id: str | None = None,
) -> list[dict[str, Any]]:
    """按契约 :897 构造 `GET /operators` 的有序可见集合（成员组在前、共享组随后）。

    `kind` 由行的 `workspace_id` 派生：`BUILTIN_WORKSPACE_ID` 里的行是 `builtin`，其余
    是 `user`。内置算子不再是服务层常量，所以带 `workspace_id=ws_operator_builtin`
    能筛出内置、带普通空间只筛该空间的自建——两条规则由同一条 SQL 过滤保证。

    `workspace_id` / `category_id` 是可选的空间与业务分类过滤，与 `status`/`q` 同层、
    构建完 items 后统一筛。

    空间键只在这一层内部用（`_workspace_id`），返回前由 `list_operators` 投影成
    `OPERATOR_ITEM_KEYS`：`workspace_id`/`revision` 不是列表项字段。

    排序（契约 :897）：完整成员读权的行在前；算子没有 `updated_at` 列，成员组全部
    落在「无该时间」一档，因此组内按资产 id（`op`）的字节序升序；共享组随后、同样
    只按 `op` 字节序升序。`kind`（内置/自建）是归属维度，不参与排序——内置算子只是
    恰好 `op` 前缀稳定的一组成员行，不再特判提前。
    """
    items: list[dict[str, Any]] = []
    for row in await _operator_rows(db, user):
        builtin = str(row["workspace_id"] or "") == BUILTIN_WORKSPACE_ID
        if kind in ("builtin", "user") and kind != ("builtin" if builtin else "user"):
            continue
        params_of_row = _params_of(row.get("params_json"))
        engine = _engine_of(row["op"], params_of_row)
        items.append(
            {
                "op": row["op"],
                "name": row["display_name"],
                "kind": "builtin" if builtin else "user",
                "engine": engine,
                "category_id": str(row["category_id"] or ""),
                "status": row["status"],
                "version": _v(row["version"]),
                "rows_effect": row["rows_effect"],
                "contract_summary": _contract_summary(row["op"], engine, params_of_row),
                # 内置行没有属主（owner 列在系统空间里恒为 NULL），保持契约的 null。
                "owner": None if builtin else (row["owner_name"] or row["owner"]),
                # 内置行是平台播种的，`ts` 对用户没有意义（不是「最近修改」），保持 null。
                "ts": None if builtin else _ts(row["created_at"]),
                "_workspace_id": row["workspace_id"],
            }
        )
    # 排序裁决（2026-12-03）：完整成员读权的行在前、共享发现随后。算子没有 updated_at
    # 列，成员组沿用既有「内置在前、组内按 op」的稳定次序，共享组只按 op 升序。
    # 去重顺序同样按裁决：**先授权过滤与资产 ID 去重，再排序与计数分页**——成员行被
    # `status`/`q`/`kind` 过滤掉时，同 op 的共享行必须还能出现，所以去重放在过滤之后。
    shared_items: list[dict[str, Any]] = []
    for row in await _shared_operator_rows(db, user):
        # 列表项与详情共用同一个投影函数（契约 §9.3.1 `:955`），只挑列表字段。
        contract = _shared_operator_contract(
            {
                "op": row["op"],
                "display_name": row["display_name"],
                "workspace_id": row["workspace_id"],
                "category_id": row["category_id"],
            },
            row,
        )
        if kind in ("builtin", "user") and kind != contract["kind"]:
            continue
        shared_items.append(
            {
                "op": contract["op"],
                "name": contract["name"],
                "kind": contract["kind"],
                "engine": contract["engine"],
                "category_id": contract["category_id"],
                "status": contract["status"],
                "version": contract["version"],
                "rows_effect": contract.get("rows_effect"),
                "contract_summary": contract["contract_summary"],
                "workspace_id": contract["workspace_id"],
                "contract_hash": contract["contract_hash"],
                "_workspace_id": contract["workspace_id"],
                "_shared": True,
            }
        )
    if status:
        items = [item for item in items if item["status"] == status]
        shared_items = [item for item in shared_items if item["status"] == status]
    if workspace_id:
        items = [item for item in items if item.get("_workspace_id") == workspace_id]
        shared_items = [
            item for item in shared_items if item.get("_workspace_id") == workspace_id
        ]
    if category_id:
        items = [item for item in items if item["category_id"] == category_id]
        shared_items = [item for item in shared_items if item["category_id"] == category_id]
    if q:
        needle = str(q).strip().lower()
        items = [
            item
            for item in items
            if needle in str(item["op"]).lower() or needle in str(item["name"]).lower()
        ]
        shared_items = [
            item
            for item in shared_items
            if needle in str(item["op"]).lower() or needle in str(item["name"]).lower()
        ]
    # 跨组去重：同一 op 同时是成员可见与共享发现时只留成员行（成员读权更完整）。
    member_ops = {item["op"] for item in items}
    shared_items = [item for item in shared_items if item["op"] not in member_ops]
    items.sort(key=lambda item: _asset_key(item["op"]))
    shared_items.sort(key=lambda item: _asset_key(item["op"]))
    return items + shared_items


async def list_operators(
    db: Any,
    user: dict[str, Any],
    *,
    kind: str | None = None,
    status: str | None = None,
    q: str | None = None,
    workspace_id: str | None = None,
    category_id: str | None = None,
    page: int | None = None,
    size: int | None = None,
) -> list[dict[str, Any]]:
    """`GET /operators`：内置与自建算子同一个列表（都是库行，契约 §9.3.1）。

    排序与可见性集合由 `_ordered_operator_items` 按契约 :897 给出（成员组在前，
    组内按 `op` 字节序；共享组随后，按 `op` 字节序）。

    `page`/`size` 是契约 §9.3.1 的分页参数：先对同一有序集合切分，再投影 DTO；
    `page` 从 1 开始，`size` 缺省 20、上限 `MAX_PAGE_SIZE`。契约要求的 `total` 由
    `count_operators` 用同一过滤集合给出；`OperatorListHandler` 把两者装进
    `{items,total,page,size}` 信封（契约 :973）。
    """
    items = await _ordered_operator_items(
        db,
        user,
        kind=kind,
        status=status,
        q=q,
        workspace_id=workspace_id,
        category_id=category_id,
    )
    if page is not None or size is not None:
        page_no = _paging(page, "page", default=1)
        page_size = _paging(size, "size", default=20, cap=MAX_PAGE_SIZE)
        start = (page_no - 1) * page_size
        items = items[start : start + page_size]
    names = await asset_category.names_of(db, [item["category_id"] for item in items])
    return [
        (
            {
                **{key: item.get(key) for key in SHARED_OPERATOR_ITEM_KEYS},
                "category_name": names.get(item["category_id"], ""),
            }
            if item.get("_shared")
            else {
                **{key: item.get(key) for key in OPERATOR_ITEM_KEYS},
                "category_name": names.get(item["category_id"], ""),
            }
        )
        for item in items
    ]


async def count_operators(
    db: Any,
    user: dict[str, Any],
    *,
    kind: str | None = None,
    status: str | None = None,
    q: str | None = None,
    workspace_id: str | None = None,
    category_id: str | None = None,
) -> int:
    """`GET /operators` 的 `total`：与 `list_operators` 同一有序可见集合（契约 :897）。

    先过滤、再计数：不拿「全量行数」冒充总数，也不在分页之后计数。
    """
    items = await _ordered_operator_items(
        db,
        user,
        kind=kind,
        status=status,
        q=q,
        workspace_id=workspace_id,
        category_id=category_id,
    )
    return len(items)


async def _load_versions(db: Any, op: str) -> list[dict[str, Any]]:
    one, all_ = _model_reader(db)
    return await all_(
        "SELECT version, form, rows_effect, params_json, doc, code, code_sha256,"
        "       status, test_report, published_test_id, created_at, note,"
        "       input_schema, output_schema, contract_hash"
        "  FROM dfc_operator_version WHERE op = %s ORDER BY version DESC",
        (op,),
    )


def _shared_operator_contract(
    head: dict[str, Any], version_row: dict[str, Any]
) -> dict[str, Any]:
    """共享非成员的公开安全契约投影（契约 §9.3.1 `:967`）。

    只含签名/类型/语义：`form` / `rows_effect` / `params` / `input_spec` /
    `output_spec` / `doc`；不返回源码（`code`）、实现指纹（`code_sha256`）、
    测试报告、note、owner、revision、构建时间，也不返回完整版本历史。
    `contract_hash` 与模型同口径：`{schema_version:1, asset_id:op, version,
    input_spec, output_spec}` 的 JCS SHA-256（同一入口 `model/shared.py`
    `public_contract_hash`）。发布时已落 `dfc_operator_version.contract_hash` 列，
    这里优先取列值；历史行缺列才现算，并由 `_shared_operator_detail` 回填一次。
    """
    input_spec = {"fields": public_fields(_stored_schema(version_row.get("input_schema")))}
    output_spec = {"fields": public_fields(_stored_schema(version_row.get("output_schema")))}
    op = str(head["op"])
    version = _v(version_row["version"])
    is_builtin = str(head["workspace_id"] or "") == BUILTIN_WORKSPACE_ID
    params = _params_of(version_row.get("params_json"))
    engine = _engine_of(op, params)
    contract: dict[str, Any] = {
        "id": op,
        "op": op,
        "name": head["display_name"],
        "kind": "builtin" if is_builtin else "user",
        "engine": engine,
        "workspace_id": head["workspace_id"],
        "category_id": str(head["category_id"] or ""),
        "version": version,
        "status": "published",
        "contract_summary": _contract_summary(op, engine, params),
        "input_spec": input_spec,
        "output_spec": output_spec,
        "doc": version_row.get("doc") or "",
        "contract_hash": stored_contract_hash(version_row)
        or public_contract_hash(op, version, input_spec, output_spec),
    }
    if engine == DCG_ENGINE:
        # DCG 的契约是签名/出入参/语义/边界，不是 Python 的 form/rows_effect；
        # 后者只留在版本行里做兼容投影，不出现在对外契约。
        contract["contract"] = _dcg_public_contract(op, params)
    else:
        contract["form"] = version_row["form"]
        contract["rows_effect"] = version_row["rows_effect"]
        contract["params"] = params
    return contract


async def _shared_operator_detail(
    db: Any,
    head: dict[str, Any],
    version: Any,
    *,
    user: dict[str, Any] | None = None,
    ip: str | None = None,
) -> dict[str, Any] | None:
    """非成员详情：分类当前 shared + 指定/最新 published 版本，缺一返回 None（→ 404）。

    指定不可见版本与不存在的版本同样 404，不能用版本号猜出草稿是否存在。
    `user` 给定时，历史行（`contract_hash IS NULL`）按同一算法回填一次并留审计。
    """
    pairs = await shared_categories(db)
    pair = (str(head["workspace_id"] or ""), str(head["category_id"] or ""))
    if pair not in pairs:
        return None
    versions = await _load_versions(db, str(head["op"]))
    visible = [row for row in versions if row["status"] == "published"]
    if not visible:
        return None
    if version not in (None, ""):
        wanted = _vnum(version)
        chosen = next((row for row in visible if int(row["version"]) == wanted), None)
    else:
        chosen = visible[0]
    if chosen is None:
        return None
    contract = _shared_operator_contract(head, chosen)
    if user is not None and stored_contract_hash(chosen) is None:
        await backfill_contract_hash(
            db,
            user=user,
            asset_kind="operator",
            asset_id=str(head["op"]),
            version=int(chosen["version"]),
            value=str(contract["contract_hash"]),
            ip=ip,
        )
    return contract


def _validate_control_parameters(parameters: Any, *, canvas: bool = False) -> None:
    if not isinstance(parameters, list) or (canvas and not parameters):
        raise ValueError("invalid parameters")
    names: set[str] = set()
    for param in parameters:
        if not isinstance(param, dict):
            raise ValueError("invalid parameter")
        for key in ("name", "domain", "source_kind"):
            if not isinstance(param.get(key), str) or not param[key].strip():
                raise ValueError("missing parameter identity")
        if param["name"] in names:
            raise ValueError("duplicate parameter")
        names.add(param["name"])
        if type(param.get("required")) is not bool:
            raise ValueError("invalid required flag")
        if canvas:
            if param["source_kind"] != "canvas_configuration":
                raise ValueError("invalid canvas source")
        elif type(param.get("variadic")) is not bool:
            raise ValueError("invalid variadic flag")
        control = param.get("control")
        if not isinstance(control, str) or control not in fieldtype.CONTROLS:
            raise ValueError("invalid control")
        if control == "input":
            if "options" in param:
                raise ValueError("input cannot have options")
        else:
            options = param.get("options")
            if not isinstance(options, list) or not 1 <= len(options) <= 200:
                raise ValueError("invalid options")
            for option in options:
                if not isinstance(option, dict) or set(option) != {"label", "value"}:
                    raise ValueError("invalid option")
                label = option["label"]
                if not isinstance(label, str) or not label.strip() or len(label) > 128:
                    raise ValueError("invalid option label")
                value = option["value"]
                if value is not None and type(value) not in (str, bool, int, float):
                    raise ValueError("invalid option value")
                if type(value) is float and not math.isfinite(value):
                    raise ValueError("non-finite option value")
        if "default_kind" in param:
            if "default" in param or not isinstance(param["default_kind"], str) or not param["default_kind"].strip():
                raise ValueError("invalid default kind")


def _frozen_controls(op: str, chosen: dict[str, Any]) -> dict[str, Any]:
    """只读已选版本的 code；不通过当前目录补齐历史调用/节点配置。"""
    code = chosen.get("code")
    try:
        if not isinstance(code, str) or sha256_hex(code) != chosen.get("code_sha256"):
            raise ValueError("code digest mismatch")
        spec = json.loads(code)
        if not isinstance(spec, dict) or spec.get("op") != op or "call_spec" not in spec:
            raise ValueError("missing frozen controls")
        call = spec["call_spec"]
        if op.startswith("$"):
            if not isinstance(call, dict) or call.get("callable") != op:
                raise ValueError("missing callable")
            if call.get("effective_engine") != "dcg":
                raise ValueError("unconfirmed engine")
            source = call.get("source")
            source_keys = ("registry_version", "runtime_sha256", "implementation", "implementation_sha256")
            if not isinstance(source, dict) or not all(isinstance(source.get(k), str) and source[k] for k in source_keys):
                raise ValueError("missing source")
            for key in ("runtime_sha256", "implementation_sha256"):
                if re.fullmatch(r"[0-9a-f]{64}", source[key]) is None:
                    raise ValueError("invalid source digest")
            minimum, maximum = call.get("min_args"), call.get("max_args")
            if type(minimum) is not int or minimum < 0 or "max_args" not in call:
                raise ValueError("invalid minimum arity")
            if maximum is not None and (type(maximum) is not int or maximum < minimum):
                raise ValueError("invalid maximum arity")
            parameters = call.get("parameters")
            _validate_control_parameters(parameters)
            variadic = [index for index, param in enumerate(parameters) if param["variadic"]]
            if variadic and variadic != [len(parameters) - 1]:
                raise ValueError("invalid variadic position")
            if minimum != sum(param["required"] for param in parameters):
                raise ValueError("inconsistent minimum arity")
            if (maximum is None) != bool(variadic) or (maximum is not None and maximum != len(parameters)):
                raise ValueError("inconsistent maximum arity")
            return {"call_spec": call, "configuration_spec": None}
        config_spec = spec.get("configuration_spec")
        if call is not None or not isinstance(config_spec, dict):
            raise ValueError("missing canvas configuration")
        if config_spec.get("scope") != "canvas" or config_spec.get("callable") is not False or config_spec.get("op") != op:
            raise ValueError("invalid canvas configuration")
        _validate_control_parameters(config_spec.get("parameters"), canvas=True)
        return {"call_spec": None, "configuration_spec": config_spec}
    except (TypeError, ValueError, KeyError) as exc:
        raise ApiError("common.not_ready", f"内置算子 {op} 所选版本缺少有效冻结控件元数据") from exc


async def get_operator(
    db: Any, user: dict[str, Any], op: str, *, version: Any = None
) -> dict[str, Any]:
    """`GET /operators/{op}?version=`。

    内置与用户算子均读取已选持久版本，不合成或补齐旧声明；非 super 只能看到 published，
    指定不可见版本一律 404（不能拿最新 draft 覆盖已发布可见性），且不返回源码。
    """
    one, _all = _model_reader(db)
    is_super = (user or {}).get("role") == "super"

    head = await one(
        "SELECT op, owner, display_name, latest_version, deleted_at, created_at,"
        "       workspace_id, category_id, revision"
        "  FROM dfc_operator WHERE op = %s",
        (op,),
    )
    if head is None or head["deleted_at"] is not None:
        raise ApiError("operator.not_found", f"算子不存在：{op}")
    is_builtin = str(head["workspace_id"] or "") == BUILTIN_WORKSPACE_ID
    if not await _workspace_visible(db, user, head["workspace_id"]):
        # 非成员：分类当前 shared=true 时才可能看到，且只回公开安全契约（没有源码、
        # 实现指纹、owner、revision、版本历史）。其余情况与不存在同一响应：
        # 403 本身是存在性泄露（§9.9.1）。
        shared = await _shared_operator_detail(db, head, version, user=user)
        if shared is None:
            raise ApiError("operator.not_found", f"算子不存在：{op}")
        return shared
    versions = await _load_versions(db, op)
    visible = versions if is_super else [row for row in versions if row["status"] == "published"]
    if not visible:
        raise ApiError("operator.not_found", f"算子不存在：{op}")

    if version not in (None, ""):
        wanted = _vnum(version)
        chosen = next((row for row in visible if int(row["version"]) == wanted), None)
    else:
        chosen = visible[0]
    if chosen is None:
        raise ApiError("operator.not_found", f"算子不存在：{op}@{_v(version)}")

    owner_name = await one("SELECT account FROM dfc_user WHERE id = %s", (head["owner"],))
    # 业务分类名跟着 `category_id` 一起回：详情面板要显示「属于哪个业务分类」，
    # 让前端再发一次 `/workspaces/{wid}/categories` 只是为了翻译一个 id 不划算。
    head_category = str(head["category_id"] or "")
    category_names = await asset_category.names_of(db, [head_category])
    params_of_chosen = _params_of(chosen["params_json"])
    engine = _engine_of(op, params_of_chosen)
    payload: dict[str, Any] = {
        "op": head["op"],
        "name": head["display_name"],
        "kind": "builtin" if is_builtin else "user",
        # 引擎是契约维度（python/dcg）：DCG 的版本行仍带 form/rows_effect 兼容投影，
        # 但对外只给签名/出入参/语义/边界，不能拿 Python 的形态冒充 DCG 契约。
        "engine": engine,
        # 内置行的 owner 列恒为 NULL（系统空间里没有属主），契约 §9.3.1 也要求 null。
        "owner": None if is_builtin else (
            (owner_name or {}).get("account") if owner_name else head["owner"]
        ),
        "category_id": head_category,
        "category_name": category_names.get(head_category, ""),
        # 改业务分类的并发基线：`PUT /operators/{op}/category` 用它回 `If-Match`。
        # 只有改分类会推进它，普通编辑推进的是 `latest_version`（两条通道互不干扰）。
        # 列表项刻意不带它（契约 §9.3.1 列表 10 键），要改分类就先读一次详情。
        "revision": int(head["revision"] or 1),
        "versions": [
            {
                "version": _v(row["version"]),
                "status": row["status"],
                **({"rows_effect": row["rows_effect"]} if engine == "python" else {}),
                "code_sha256": row["code_sha256"],
                "ts": _ts(row["created_at"]),
                "note": row.get("note"),
            }
            for row in visible
        ],
        "version": _v(chosen["version"]),
        "doc": chosen["doc"] or "",
        # 声明属于**版本内容**（契约 §9.3.1），所以取 chosen 而不是 head。
        # 响应键用契约的 `*_spec`；库里 JSONB 列名仍是 input_schema/output_schema。
        "input_spec": _stored_schema(chosen.get("input_schema")),
        "output_spec": _stored_schema(chosen.get("output_schema")),
        "contract_summary": _contract_summary(op, engine, params_of_chosen),
    }
    if engine == DCG_ENGINE:
        payload["contract"] = _dcg_public_contract(op, params_of_chosen)
    else:
        payload["form"] = chosen["form"]
        payload["rows_effect"] = chosen["rows_effect"]
        payload["params"] = params_of_chosen
    if is_builtin:
        payload.update(_frozen_controls(op, chosen))
    # 源码只给 super 只读诊断，且不含任何宿主信息；内置算子的「code」是平台播种的
    # spec JSON，属实现细节，任何角色都不下发（契约 §9.3.1：内置算子不提供源码）。
    if is_super and not is_builtin:
        payload["code"] = chosen["code"]
    return payload


# ----------------------------------------------------------------------
# 创建 / 修改 / 删除
# ----------------------------------------------------------------------
async def create_operator(
    conn: Any, user: dict[str, Any], body: dict[str, Any], *, ip: str | None = None
) -> tuple[int, dict[str, Any]]:
    """`POST /operators`：201 `{op, version:"v1", status:"draft", rows_effect}`。

    `conn` 是幂等事务的连接（与 `update_operator` 同口径）：建算子、审计与
    幂等受理记录一起提交，同一 `Idempotency-Key` 重放不会撞 `operator.name_taken`。
    """
    require_super(user)
    op_name = body.get("op_name")
    if not isinstance(op_name, str) or not OP_NAME_RE.match(op_name.strip()):
        raise bad_param("op_name", "只允许 [a-z][a-z0-9_]{0,31}")
    op_name = op_name.strip()
    name = _parse_name(body.get("name"))
    code = _parse_code(body.get("code"))
    params = _parse_params(body.get("params"))
    form = _parse_form(body.get("form"))
    rows_effect = _parse_rows_effect(body.get("rows_effect"), form)
    doc = _parse_doc(body.get("doc"))
    # 契约 §9.3.1：创建时仍须显式选择 active 业务空间，且必须提交输入/输出声明。
    workspace_id, category_id = await _workspace_for_write(conn, user, body)
    if str(workspace_id or "") == BUILTIN_WORKSPACE_ID:
        # 内置算子库是平台播种的系统空间（迁移 0083）：往里建自建算子会污染
        # 「内置/自建」这个维度，也让平台升级时的对账无从下手。
        raise bad_param("workspace_id", "内置算子库由平台维护，不能把自建算子建到这里")
    input_schema = _parse_schema(_spec_payload(body, "input")[1], "input_spec")
    output_schema = _parse_schema(
        _spec_payload(body, "output")[1], "output_spec", side="output"
    )
    # 架构 :4258-4278：版本行同事务落 input_schema/output_schema/io_schema_sha256 三件，
    # 摘要只覆盖这两段声明（不含试算报告的 expected_scalar_schema/target_field）。
    io_schema_sha256 = _io_schema_hash(input_schema, output_schema)
    owner_account = str(user.get("account") or "")
    op = f"u.{owner_account}.{op_name}"

    one, _all = _model_reader(conn)
    taken = await one("SELECT op FROM dfc_operator WHERE op = %s", (op,))
    if taken is not None:
        raise ApiError("operator.name_taken", f"算子名已被占用：{op}")
    created_at = timeutil.utcnow()
    await conn.execute(
        "INSERT INTO dfc_operator"
        " (op, owner, display_name, latest_version, created_at, workspace_id, category_id)"
        " VALUES (%s, %s, %s, 1, %s, %s, %s)",
        (op, user.get("id"), name, created_at, workspace_id, category_id),
    )
    code_sha = sha256_hex(code)
    await conn.execute(
        "INSERT INTO dfc_operator_version"
        " (op, version, form, rows_effect, params_json, doc, code, code_sha256,"
        "  status, test_report, created_at, input_schema, output_schema, io_schema_sha256)"
        " VALUES (%s, 1, %s, %s, %s, %s, %s, %s, 'draft', %s::jsonb, %s, %s::jsonb, %s::jsonb, %s)",
        (
            op,
            form,
            rows_effect,
            json.dumps(params, ensure_ascii=False),
            doc,
            code,
            code_sha,
            json.dumps({"reports": {}}, ensure_ascii=False),
            created_at,
            json.dumps(input_schema, ensure_ascii=False),
            json.dumps(output_schema, ensure_ascii=False),
            io_schema_sha256,
        ),
    )
    # 审计 B21（`docs/impl/full-repository-audit-2026-12-06.md:216`）：落盘副本不在事务
    # 提交路径里做。原先这里先写 `data/operators/<op>/v1/operator.py` 再让外层提交，
    # 事务回滚（审计失败、幂等占位被接管、COMMIT 中断）就会留下一个库里并不存在的版本
    # 副本；而它还会在后续试算里被当成「文件已存在」盖掉真正的代码。库是唯一真相，
    # 副本一律由需要它的入口（试算/执行）按当前库行重写，见 `test_operator`。
    await audit_service.record_for(
        db=None, user=user, action="新建算子", target=f"{op}@v1", ip=ip, conn=conn
    )
    return 201, {"op": op, "version": "v1", "status": "draft", "rows_effect": rows_effect}


async def _is_builtin_operator(db: Any, op: str) -> bool:
    """按库判定「内置算子」：行落在 `ws_operator_builtin` 空间即内置。

    `BUILTIN_BY_OP` 只有 9 个引擎原语，DCG 的 64 个 `$` 函数同样是平台内置
    （同一系统空间、同一 `kind=builtin` 派生规则），静态表判不出来，必须查库，
    否则内置保护对 DCG 算子失效（改/删/试算都会放行）。
    """
    one, _all = _model_reader(db)
    row = await one("SELECT workspace_id FROM dfc_operator WHERE op = %s", (op,))
    return row is not None and str(row["workspace_id"] or "") == BUILTIN_WORKSPACE_ID


async def update_operator(
    conn: Any, user: dict[str, Any], op: str, body: dict[str, Any], *, ip: str | None = None
) -> tuple[int, dict[str, Any]]:
    """`PUT /operators/{op}`：合并后另起一个新版本行（旧行不动）。

    `conn` 是幂等事务的连接——同一 `Idempotency-Key` 重放不会多出版本行。
    """
    require_super(user)
    if op in BUILTIN_BY_OP or await _is_builtin_operator(conn, op):
        raise ApiError("operator.forbidden")
    if "base_version" not in body:
        raise bad_param("base_version", "缺少基线版本号（整数）")
    base_version = _vnum(body.get("base_version"))
    if body.get("name") is not None:
        name = _parse_name(body.get("name"))
    else:
        name = None
    if "code" in body and body.get("code") is not None:
        code = _parse_code(body.get("code"))
    else:
        code = None
    if "params" in body and body.get("params") is not None:
        params = _parse_params(body.get("params"))
    else:
        params = None
    if body.get("doc") is not None:
        doc = _parse_doc(body.get("doc"))
    else:
        doc = None
    note = body.get("note")
    if note is not None and not isinstance(note, str):
        raise bad_param("note", "必须是字符串")
    if isinstance(note, str) and len(note) > MAX_NOTE:
        raise bad_param("note", f"不能超过 {MAX_NOTE} 个字符")
    # 声明是版本内容（§9.3.1，PUT 请求体里 `input_spec!`/`output_spec!` 都是必填）。
    # 这里只把两份声明从请求体里取出来，**必填与结构校验放在版本冲突判断之后**：
    # 基线已经过期的调用方该先看到 409「请刷新」，而不是被一串 400 拦在前面。
    given_input, raw_input = _spec_payload(body, "input")
    given_output, raw_output = _spec_payload(body, "output")
    one, _all = _model_reader(conn)
    # 审计 B21（`docs/impl/full-repository-audit-2026-12-06.md:216`）：`latest_version` 的
    # 读—算—写必须在同一把行锁里。原先只 SELECT 不锁，两个同 `base_version` 的并发 PUT
    # 会读到同一个 latest、各自插同一版本号，后到者只剩唯一约束错误（500）而不是 409。
    # FOR UPDATE 把这段串行化：后到的请求在这里等到前者提交，随后读到新的 latest，
    # 基线比对自然给出 409 `operator.version_conflict`。
    head = await one(
        "SELECT op, owner, display_name, latest_version, deleted_at, workspace_id, category_id"
        "  FROM dfc_operator WHERE op = %s FOR UPDATE",
        (op,),
    )
    if head is None or head["deleted_at"] is not None:
        raise ApiError("operator.not_found", f"算子不存在：{op}")
    if body.get("workspace_id") not in (None, "", head["workspace_id"]):
        # 契约 §9.3.1「workspace_id 创建后不可改」：换空间等于换资产归属，须走迁移接口。
        raise bad_param("workspace_id", "创建后不可修改；如需迁移请走空间迁移接口")
    if not await _workspace_visible(conn, user, head["workspace_id"]):
        raise ApiError("operator.not_found", f"算子不存在：{op}")
    # 归属（业务分类）不随版本走：给了就校验并改，没给就沿用现有值。
    if asset_category.FIELD in body:
        category_id = await asset_category.category_of(
            conn,
            str(head["workspace_id"] or ""),
            body.get(asset_category.FIELD),
            required=False,
        )
    else:
        category_id = None
    latest = int(head["latest_version"])
    if base_version != latest:
        raise ApiError("operator.version_conflict", "算子基线版本已改变，请刷新")
    # 契约 §9.3.1：PUT 的 `input_spec!`/`output_spec!` 都是必填；架构 :4314-4316 要求
    # 「新写三者均必填，不设置或依赖 schema DEFAULT」。缺一份就 400，不再「没给就沿用
    # 基线」——静默继承会让作者以为没动声明，新版本行却复制了一份别人改过的声明。
    if not given_input or not given_output:
        missing = "input_spec" if not given_input else "output_spec"
        raise bad_param(missing, "新版本必须同时显式给出输入与输出声明")
    input_schema = _parse_schema(raw_input, "input_spec")
    output_schema = _parse_schema(raw_output, "output_spec", side="output")
    previous = await one(
        "SELECT form, rows_effect, params_json, doc, code, input_schema, output_schema"
        "  FROM dfc_operator_version"
        "  WHERE op = %s AND version = %s",
        (op, latest),
    )
    if previous is None:  # 理论上不会发生：latest_version 指向的行必须存在
        raise ApiError("operator.not_found", f"算子不存在：{op}@{_v(latest)}")

    form = _parse_form(body["form"]) if body.get("form") is not None else previous["form"]
    rows_effect_raw = (
        body["rows_effect"] if body.get("rows_effect") is not None else previous["rows_effect"]
    )
    rows_effect = _parse_rows_effect(rows_effect_raw, form)
    if code is None:
        code = previous["code"]
    if params is None:
        params = _params_of(previous["params_json"])
    if doc is None:
        doc = previous["doc"] or ""
    if name is None:
        name = head["display_name"]
    if category_id is None:
        category_id = head["category_id"]
    # 声明与摘要一起写进新版本行（就地改声明不产生新版本的路径本来就不存在）；
    # 版本行只追加，摘要因此天然不可覆盖。
    io_schema_sha256 = _io_schema_hash(input_schema, output_schema)

    new_version = latest + 1
    code_sha = sha256_hex(code)
    created_at = timeutil.utcnow()
    try:
        await conn.execute(
            "INSERT INTO dfc_operator_version"
            " (op, version, form, rows_effect, params_json, doc, code, code_sha256,"
            "  status, test_report, created_at, note, input_schema, output_schema, io_schema_sha256)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'draft', %s::jsonb, %s, %s, %s::jsonb, %s::jsonb, %s)",
            (
                op,
                new_version,
                form,
                rows_effect,
                json.dumps(params, ensure_ascii=False),
                doc,
                code,
                code_sha,
                json.dumps({"reports": {}}, ensure_ascii=False),
                created_at,
                note,
                json.dumps(input_schema, ensure_ascii=False),
                json.dumps(output_schema, ensure_ascii=False),
                io_schema_sha256,
            ),
        )
    except pg_errors.UniqueViolation as exc:
        # 行锁之外还有别的入口在写同一个 `version`（例如迁移/运维脚本、另一条不经
        # 本函数的路径）：唯一约束冲突映射成契约的 409，而不是把驱动的异常冒成 500。
        raise ApiError("operator.version_conflict", "算子基线版本已改变，请刷新") from exc
    # 头行的写入也带基线 CAS：即便有人绕开行锁改了 `latest_version`，这里也不会把
    # 头指到本事务插入的版本上（写不到就是一次冲突，交给调用方刷新后重来）。
    # 事务里的连接是 psycopg 连接，`await conn.execute(...)` 给的是游标，行数在
    # `cursor.rowcount`（`dfc/store/pg.py:106-123` 同一口径）；直接比对返回值会让
    # `affected != 1` 恒真，等于把 CAS 变成「永不动手」。
    async with conn.cursor() as cursor:
        await cursor.execute(
            "UPDATE dfc_operator"
            "   SET latest_version = %s, display_name = %s, category_id = %s"
            " WHERE op = %s AND latest_version = %s",
            (new_version, name, category_id, op, latest),
        )
        affected = cursor.rowcount
    if affected != 1:
        raise ApiError("operator.version_conflict", "算子基线版本已改变，请刷新")
    # 落盘副本与创建同口径：不在事务提交路径里写（见 `create_operator` 的注释）。
    await audit_service.record_for(
        db=None,
        user=user,
        action="修改算子",
        target=f"{op}@{_v(new_version)}",
        ip=ip,
        conn=conn,
    )
    return 200, {"op": op, "version": _v(new_version), "status": "draft", "rows_effect": rows_effect}


# ----------------------------------------------------------------------
# 改业务分类（管理属性：只改算子头，不产生新版本）
# ----------------------------------------------------------------------
async def move_category(
    db: Any,
    *,
    op: str,
    category_id: Any,
    revision: Any,
    user: dict[str, Any],
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`PUT /operators/{op}/category`：把算子挂到本空间的另一条业务分类下。

    业务分类是**管理属性**而不是版本内容，所以这条通道与 `PUT /operators/{op}` 分开：

    - 只写 `dfc_operator.category_id` 与 `revision`，**不动** `latest_version`，也不建版本行——
      版本行只追加，历史版本的 `code_sha256` 已经进过 release 快照，不能因为改了分类就多一行；
    - 目标分类必须存在且属于算子自己的空间：不存在 → 404 `category.not_found`，
      跨空间 → 400（§9.9.1：不做存在性泄露）；
    - 并发基线是 `revision`（`If-Match: "operator-<revision>"`）。`revision` 只由本接口推进，
      普通编辑推进的是 `latest_version`，两条通道各管各的，改代码不会把改分类的基线弄脏；
    - 内置算子的分类随平台发布（迁移 0083 播种），一律 403 `operator.forbidden`。

    `db` 是幂等事务的连接（与 `create_operator` / `update_operator` 同口径）：改分类、审计与
    幂等受理记录一起提交，同一 `Idempotency-Key` 重放不会再推进一次 `revision`。
    """
    require_super(user)
    if op in BUILTIN_BY_OP:
        raise ApiError("operator.forbidden")
    if isinstance(revision, bool) or not isinstance(revision, int) or revision < 1:
        raise bad_param("revision", "缺少当前的记录版本号（正整数），请先刷新页面")

    one, _all = _model_reader(db)
    # 先锁行再判可见与基线：`FOR UPDATE` 之后读到的 revision 才是「锁住的当前值」，
    # 可以直接回给冲突的调用方（契约 §2.2 `data.current_revision`）。
    head = await one(
        "SELECT op, display_name, deleted_at, workspace_id, category_id, revision"
        "  FROM dfc_operator WHERE op = %s FOR UPDATE",
        (op,),
    )
    if head is None or head["deleted_at"] is not None:
        raise ApiError("operator.not_found", f"算子不存在：{op}")
    workspace_id = str(head["workspace_id"] or "")
    if workspace_id == BUILTIN_WORKSPACE_ID:
        raise ApiError("operator.forbidden")
    if not await _workspace_visible(db, user, workspace_id):
        raise ApiError("operator.not_found", f"算子不存在：{op}")
    new_category_id = await asset_category.category_of(
        db, workspace_id, category_id, required=True
    )
    current = int(head["revision"] or 1)
    workspace_scope.require_revision_match(revision, current, err="operator.version_conflict")
    await db.execute(
        "UPDATE dfc_operator SET category_id = %s, revision = revision + 1 WHERE op = %s",
        (new_category_id, op),
    )
    category_name = (await asset_category.names_of(db, [new_category_id])).get(new_category_id, "")
    await audit_service.record_for(
        db=None,
        user=user,
        action="修改算子分类",
        target=f"{op}→{category_name or new_category_id}",
        ip=ip,
        conn=db,
    )
    return 200, {
        "op": op,
        "name": head["display_name"],
        # 能走到这里的一定是自建算子（内置上面已经 403），`kind` 恒为 user。
        "kind": "user",
        "category_id": new_category_id,
        "category_name": category_name,
        "revision": current + 1,
    }


def _json_mentions(node: Any, op: str) -> bool:
    if isinstance(node, dict):
        if node.get("op") == op:
            return True
        return any(_json_mentions(value, op) for value in node.values())
    if isinstance(node, list):
        return any(_json_mentions(item, op) for item in node)
    if isinstance(node, str):
        return node == op or node.startswith(f"{op}@")
    return False


async def _release_references(conn: Any, op: str) -> str | None:
    """任一版本是否被 release / 已构建包引用过（被引用只能下线，不能删）。"""
    one, all_ = _model_reader(conn)
    rows = await all_(
        "SELECT 'release' AS kind, flow_id AS ref, snapshot_json AS payload FROM dfc_flow_release"
        " UNION ALL SELECT 'package', model_id || '@' || version, manifest_json FROM dfc_package"
    )
    for row in rows:
        payload = row["payload"]
        if payload is None:
            continue
        if isinstance(payload, str):
            try:
                payload = json.loads(payload)
            except ValueError:
                if op in payload:
                    return str(row["ref"])
                continue
        if _json_mentions(payload, op):
            return str(row["ref"])
    # 流程草稿直接挂了模型/算子引用时也算在用
    steps = await all_(
        "SELECT flow_id, step_id, model_ref, read_json, write_json FROM dfc_flow_step"
    )
    for row in steps:
        blob = json.dumps(row, ensure_ascii=False, default=str)
        if op in blob:
            return f"{row['flow_id']}#{row['step_id']}"
    return None


async def delete_operator(
    db: Any, user: dict[str, Any], op: str, *, version: Any = None, ip: str | None = None
) -> None:
    """`DELETE /operators/{op}?version=`：被引用过 → 409 `operator.in_use`（只能下线）。"""
    require_super(user)
    if op in BUILTIN_BY_OP or await _is_builtin_operator(db, op):
        raise ApiError("operator.forbidden")
    wanted = _vnum(version) if version not in (None, "") else None
    async with db.transaction() as conn:
        one, all_ = _model_reader(conn)
        head = await one("SELECT op, deleted_at FROM dfc_operator WHERE op = %s", (op,))
        if head is None or head["deleted_at"] is not None:
            raise ApiError("operator.not_found", f"算子不存在：{op}")
        if wanted is not None:
            exists = await one(
                "SELECT version FROM dfc_operator_version WHERE op = %s AND version = %s",
                (op, wanted),
            )
            if exists is None:
                raise ApiError("operator.not_found", f"算子不存在：{op}@{_v(wanted)}")
        ref = await _release_references(conn, op)
        if ref is not None:
            raise ApiError(
                "operator.in_use",
                f"算子已被 {ref} 引用，不能删除；请改用下线",
            )
        if wanted is None:
            await conn.execute("DELETE FROM dfc_operator_version WHERE op = %s", (op,))
            await conn.execute("DELETE FROM dfc_operator WHERE op = %s", (op,))
            head_gone = True
        else:
            await conn.execute(
                "DELETE FROM dfc_operator_version WHERE op = %s AND version = %s", (op, wanted)
            )
            remaining = await one(
                "SELECT max(version) AS v FROM dfc_operator_version WHERE op = %s", (op,)
            )
            if remaining is None or remaining["v"] is None:
                await conn.execute("DELETE FROM dfc_operator WHERE op = %s", (op,))
                head_gone = True
            else:
                await conn.execute(
                    "UPDATE dfc_operator SET latest_version = %s WHERE op = %s",
                    (int(remaining["v"]), op),
                )
                head_gone = False
        await audit_service.record_for(
            db=None,
            user=user,
            action="删除算子",
            target=f"{op}@{_v(wanted)}" if wanted else op,
            ip=ip,
            conn=conn,
        )
    # 盘上目录与库内版本一一对应：删单版本只删该版本目录，整个算子删光才删根目录。
    # 旧实现无条件 rmtree 根目录——删 v1 会把 v2/v3 的代码一起抹掉，剩下的版本行
    # 在试算/发布时读不到 `code`（`_write_code` 的兜底只能重写最新版），是数据丢失。
    if wanted is None or head_gone:
        shutil.rmtree(op_dir(op, wanted or 1).parent, ignore_errors=True)
    else:
        shutil.rmtree(op_dir(op, wanted), ignore_errors=True)


# ----------------------------------------------------------------------
# 试算三关（契约 §9.3.1 test）
# ----------------------------------------------------------------------
def _schema_hash(schema: dict[str, Any] | None) -> str | None:
    if schema is None:
        return None
    return sha256_hex(json.dumps(schema, sort_keys=True, ensure_ascii=False))


def _io_schema_hash(
    input_schema: dict[str, Any] | None, output_schema: dict[str, Any] | None
) -> str | None:
    """版本行 `io_schema_sha256`：只覆盖版本自己的输入/输出两段声明。

    与试算报告的 `schema_hash` **不是**同一个摘要（后者还含 `expected_scalar_schema`
    与 `target_field`）；发布时用本摘要核对「版本的声明有没有被就地改过」。
    """
    if input_schema is None or output_schema is None:
        return None
    return _schema_hash({"input_schema": input_schema, "output_schema": output_schema})


def _sample_rows_of(raw: Any) -> list[dict[str, Any]]:
    if not isinstance(raw, list) or not raw:
        raise bad_param("sample_rows", "必须是非空数组")
    if len(raw) > MAX_SAMPLE_ROWS:
        raise bad_param("sample_rows", f"样例行数不能超过 {MAX_SAMPLE_ROWS}")
    rows: list[dict[str, Any]] = []
    for index, item in enumerate(raw):
        if not isinstance(item, dict):
            raise bad_param("sample_rows", f"第 {index} 行必须是对象")
        rows.append(item)
    if len(json.dumps(rows, ensure_ascii=False, default=str).encode("utf-8")) > MAX_SAMPLE_BYTES:
        raise bad_param("sample_rows", "样例数据过大")
    return rows


def _check(name: str, ok: bool, detail: str) -> dict[str, Any]:
    return {"name": name, "ok": ok, "detail": detail}


def _sized_declaration_problem(
    schema: dict[str, Any], side: str, *, purpose: str = "新试算"
) -> str | None:
    """试算/发布/构建/新引用对 `decimal`/`string` 的显式长度/精度要求（契约 :997 第二段）。

    `:997` 原话：「试算、参数/options、构建和实际执行同样检查范围/精度/长度，不能只在
    写声明时校验」「旧非法声明原样保全，但不因此获准用于新试算/发布/构建」。所以版本身
    上存着的裸 `string`/`decimal`（写路径严格化之前的旧行）在**新试算**这一关要明确失败，
    而不是先跑一遍再让结果对不上；失败文案要求「生成新版本」，不做迁移/回填。

    `purpose` 只改文案里的用途名（试算/发布/构建/新引用），检查本身四入口复用同一段，
    免得各入口各写一份、把「缺长度精度」漏成只有试算拦得住。
    """
    fields = schema.get("fields")
    if not isinstance(fields, list):
        return None
    for field in fields:
        if not isinstance(field, dict):
            continue
        name = field.get("name")
        try:
            desc = fieldtype.parse_type(field.get("type"))
        except fieldtype.TypeSpecError:
            continue  # 类型本身不合法由写路径/构建另行拒绝，这里只认长度精度
        problem = fieldtype.explicit_size_problem(desc)
        if problem is not None:
            return (
                f"{side}字段 {name} 的类型「{field.get('type')}」{problem}"
                f"；旧声明原样保全，但不获准用于{purpose}，请生成带显式长度/精度的新版本"
            )
    return None


def version_declaration_problem(
    input_schema: Any, output_schema: Any, *, purpose: str
) -> str | None:
    """按算子版本行的 `input_schema`/`output_schema` 判旧非法声明（纯函数，不碰库）。

    发布 / 构建 / 跨空间新引用各自只做一条 `SELECT`，判定复用这一处：四处各抄一份
    「逐字段 parse_type + explicit_size_problem」很容易有一处写着「只校验试算」，
    于是裸 `string`/`decimal` 的老版本又能在别的入口悄悄过关。声明结构本身坏了不在这
    里报（那是各入口自己的 `common.not_ready`/`bad_spec`），这里只认长度精度缺失。
    """
    for raw, side in ((input_schema, "入参"), (output_schema, "出参")):
        if not isinstance(raw, dict):
            continue
        problem = _sized_declaration_problem(raw, side, purpose=purpose)
        if problem is not None:
            return problem
    return None


def _run_checks(
    *,
    form: str,
    rows_effect: str,
    params_schema: dict[str, Any],
    params: dict[str, Any],
    input_schema: dict[str, Any],
    output_schema: dict[str, Any],
    expected_scalar_schema: dict[str, Any] | None,
    target_field: str | None,
    sample_rows: list[dict[str, Any]],
    code_path: Path,
) -> tuple[list[dict[str, Any]], int, int]:
    """三关依次跑。返回 (checks, rows_in, rows_out)。"""
    checks: list[dict[str, Any]] = []
    rows_in = len(sample_rows)

    # ---- 第一关：schema 自洽 -------------------------------------------------
    problem: str | None = None
    if form == "value":
        if expected_scalar_schema is None:
            problem = "value 形态必须给出 expected_scalar_schema"
        elif not target_field:
            problem = "value 形态必须给出 target_field"
        elif target_field not in {field["name"] for field in output_schema["fields"]}:
            problem = "target_field 不在 output_schema 里"
    if problem is None:
        # 契约 :997：旧版本行里的裸 `decimal`/`string` 不获准用于新试算（下面第一关
        # 明确失败并提示生成新版本），保证「声明类型」在试算这一关是真被强制的。
        problem = _sized_declaration_problem(input_schema, "入参")
    if problem is None:
        problem = _sized_declaration_problem(output_schema, "出参")
    if problem is None and expected_scalar_schema is not None:
        problem = _sized_declaration_problem(expected_scalar_schema, "试算结果")
    if problem is None and params_schema:
        unknown = [key for key in params if key not in params_schema]
        if unknown:
            problem = f"参数未在算子里声明：{'、'.join(sorted(unknown)[:3])}"
    if problem is None:
        input_names = {field["name"] for field in input_schema["fields"]}
        missing = [name for name in input_names if all(name not in row for row in sample_rows)]
        if input_names and len(missing) == len(input_names):
            problem = "样例数据与 input_schema 对不上（没有一行包含声明字段）"
    if problem is not None:
        checks.append(_check(_CHECK_SCHEMA, False, problem))
        checks.append(_check(_CHECK_SAMPLE, False, "schema 自洽未通过，未执行样例试算"))
        checks.append(_check(_CHECK_ROWS, False, "schema 自洽未通过，未校验行数契约"))
        return checks, rows_in, 0
    checks.append(_check(_CHECK_SCHEMA, True, "schema 与 form/参数声明一致"))

    # ---- 第二关：样例试算（独立子进程） --------------------------------------
    result = sandbox.run_operator(
        code_path, form=form, sample_rows=sample_rows, params=params, target_field=target_field
    )
    if not result.ok:
        checks.append(_check(_CHECK_SAMPLE, False, result.detail))
        checks.append(_check(_CHECK_ROWS, False, "样例试算未通过，未校验行数契约"))
        return checks, rows_in, 0

    output_names = {field["name"] for field in output_schema["fields"]}
    type_specs = {
        field["name"]: (fieldtype.parse_type(field["type"]), bool(field.get("nullable", True)))
        for field in output_schema["fields"]
    }
    #: 声明里不可空的字段：出参行必须真的带上它们（缺键等价 NULL，见 `_row_problem`）。
    required_names = {
        field["name"] for field in output_schema["fields"] if not bool(field.get("nullable", True))
    }
    out = result.out
    rows_out = 0
    problem = None
    if form == "value":
        if not isinstance(out, list) or len(out) != rows_in:
            problem = "算子必须对每行返回一个值"
        else:
            scalar_spec = expected_scalar_schema["fields"][0]
            scalar_desc = fieldtype.parse_type(scalar_spec["type"])
            scalar_nullable = bool(scalar_spec.get("nullable", True))
            for index, value in enumerate(out):
                reason = _output_problem(value, scalar_desc, nullable=scalar_nullable)
                if reason is not None:
                    problem = f"第 {index + 1} 行的结果与 expected_scalar_schema 不符：{reason}"
                    break
            rows_out = len(out)
    elif form == "apply":
        if not isinstance(out, list) or len(out) != rows_in:
            problem = "算子必须返回与输入等长的行数组"
        else:
            rows_out = sum(1 for row in out if row is not None)
            for index, row in enumerate(out):
                if row is None:
                    continue
                if not isinstance(row, dict):
                    problem = f"第 {index + 1} 行返回的不是对象"
                    break
                reason = _row_problem(
                    row,
                    type_specs=type_specs,
                    required_names=required_names,
                    output_names=output_names,
                )
                if reason is not None:
                    problem = f"第 {index + 1} 行的{reason}"
                    break
    elif form == "batch":
        if not isinstance(out, list):
            problem = "batch 必须返回行数组"
        else:
            rows_out = len(out)
            for index, row in enumerate(out):
                if not isinstance(row, dict):
                    problem = "batch 返回的行里有非对象元素"
                    break
                reason = _row_problem(
                    row,
                    type_specs=type_specs,
                    required_names=required_names,
                    output_names=output_names,
                )
                if reason is not None:
                    problem = f"batch 第 {index + 1} 行的{reason}"
                    break
    else:  # expand
        if not isinstance(out, list) or any(not isinstance(block, list) for block in out):
            problem = "expand 必须返回「块的数组」，每个块是行数组"
        else:
            rows_out = sum(len(block) for block in out)
            if len(out) > rows_in:
                problem = "expand 返回的块数多于输入行数"
            else:
                for block_index, block in enumerate(out):
                    for row_index, row in enumerate(block):
                        if not isinstance(row, dict):
                            problem = "expand 返回的行里有非对象元素"
                            break
                        reason = _row_problem(
                            row,
                            type_specs=type_specs,
                            required_names=required_names,
                            output_names=output_names,
                        )
                        if reason is not None:
                            problem = f"expand 第 {block_index + 1} 块第 {row_index + 1} 行的{reason}"
                            break
                    if problem is not None:
                        break
    if problem is not None:
        checks.append(_check(_CHECK_SAMPLE, False, problem))
        checks.append(_check(_CHECK_ROWS, False, "样例试算未通过，未校验行数契约"))
        return checks, rows_in, rows_out
    checks.append(_check(_CHECK_SAMPLE, True, f"样例 {rows_in} 行试算通过，产出 {rows_out} 行"))

    # ---- 第三关：行数契约 ---------------------------------------------------
    if form == "value":
        ok = rows_out == rows_in
        detail = "value 逐行一对一：行数不变" if ok else f"value 必须一对一（输入 {rows_in}，输出 {rows_out}）"
    elif form == "apply" and rows_effect == "one_to_one":
        dropped = rows_in - rows_out
        ok = dropped == 0
        detail = "apply 声明 one_to_one：不允许丢行" if ok else f"声明 one_to_one 但丢了 {dropped} 行"
    elif form == "apply":
        ok = rows_out <= rows_in
        detail = f"apply 声明 may_drop：允许丢行（{rows_in} → {rows_out}）"
    elif form == "batch" and rows_effect == "aggregate":
        ok = rows_out <= rows_in
        detail = f"batch 聚合：{rows_in} 行聚成 {rows_out} 行"
    elif form == "batch" and rows_effect == "one_to_one":
        ok = rows_out == rows_in
        detail = "batch 声明 one_to_one：行数必须不变" if ok else f"声明 one_to_one 但行数变了（{rows_in} → {rows_out}）"
    elif form == "batch":
        ok = rows_out <= rows_in
        detail = f"batch 声明 may_drop：允许丢行（{rows_in} → {rows_out}）"
    else:  # expand
        blocks = len(out) if isinstance(out, list) else 0
        ok = blocks == rows_in and rows_out >= rows_in
        detail = (
            f"expand 声明 reshape：{rows_in} 行展开成 {blocks} 块 / {rows_out} 行"
            if ok
            else f"expand 必须一行一块且不减少行数（输入 {rows_in}，块 {blocks}，输出 {rows_out}）"
        )
    checks.append(_check(_CHECK_ROWS, ok, detail))
    return checks, rows_in, rows_out


def _digest_of(value: Any) -> str:
    return sha256_hex(json.dumps(value, sort_keys=True, ensure_ascii=False, default=str))


async def test_operator(
    db: Any, user: dict[str, Any], op: str, body: dict[str, Any], *, ip: str | None = None
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """跑三关。返回 `(payload, failure)`：`failure is None` 表示通过。

    **注意顺序**：子进程试算在**事务之外**完成（§5 明令外部 IO 不得占事务），
    只有「登记报告 + draft→tested」才落库。
    """
    require_super(user)
    if op in BUILTIN_BY_OP or await _is_builtin_operator(db, op):
        raise ApiError("operator.forbidden")
    if "version" not in body:
        raise bad_param("version", "缺少版本号")
    version = _vnum(body.get("version"))
    _, input_raw = _spec_payload(body, "input")
    _, output_raw = _spec_payload(body, "output")
    _, scalar_raw = _spec_payload(body, "expected_scalar")
    input_schema = _parse_schema(input_raw, "input_spec")
    output_schema = _parse_schema(output_raw, "output_spec", side="output")
    expected_scalar_schema = (
        _parse_schema(scalar_raw, "expected_scalar_spec", side="output")
        if scalar_raw is not None else None
    )
    target_field = body.get("target_field")
    if target_field is not None and (not isinstance(target_field, str) or not target_field.strip()):
        raise bad_param("target_field", "必须是非空字符串")
    sample_rows = _sample_rows_of(body.get("sample_rows"))
    params = body.get("params")
    if params is None:
        raise bad_param("params", "缺少算子参数（可以为空对象 {}）")
    params = _parse_params(params)

    # 差异文档 §9.28.2：protobuf / MessagePack / Avro 没有解码器，声明了就在这里 422。
    # 位置刻意放在试算子进程与落库**之前**——「不支持就拒绝」，不许按文本 / 二进制
    # 猜着解析，也不让这类声明混进试算报告（否则报告会替一个不存在的解码能力背书）。
    _reject_unsupported_input_formats("input_spec", input_raw)
    _reject_unsupported_input_formats("params", params)

    one, _all = _model_reader(db)
    head = await one(
        "SELECT op, latest_version, deleted_at, display_name FROM dfc_operator WHERE op = %s", (op,)
    )
    if head is None or head["deleted_at"] is not None:
        raise ApiError("operator.not_found", f"算子不存在：{op}")
    row = await one(
        "SELECT version, form, rows_effect, params_json, code, code_sha256, status,"
        "       input_schema, output_schema, io_schema_sha256"
        "  FROM dfc_operator_version WHERE op = %s AND version = %s",
        (op, version),
    )
    if row is None:
        raise ApiError("operator.not_found", f"算子不存在：{op}@{_v(version)}")
    # 架构 :4314-4316：历史摘要为 NULL = 声明来源未确认，**新试算必须 fail closed**，
    # 不许拿当前版本/报告/最新版本补齐。否则试算报告的 schema_hash 会绑在一份没人
    # 声明过的结构上，发布时那道 test_stale 校对就成了自证。
    if not row.get("io_schema_sha256"):
        raise ApiError(
            "operator.test_stale",
            "这个版本的输入输出声明摘要缺失（未声明或历史数据），不能试算；"
            "请新建一个版本、显式声明输入输出后重新试算",
        )
    # 契约 §9.3.1：试算里的 input_schema/output_schema 是「对版本声明的一致性校验」，
    # 不得临时覆盖。声明落在版本行上，请求必须与之一致——否则报告里的 schema_hash 与
    # 发布冻结的版本内容对不上，publish 的 test_stale 检查就形同虚设。
    if input_schema != _schema_of(row.get("input_schema")):
        raise bad_param("input_spec", "与版本声明不一致；要改声明请用 PUT 出新版本")
    if output_schema != _schema_of(row.get("output_schema"), side="output"):
        raise bad_param("output_spec", "与版本声明不一致；要改声明请用 PUT 出新版本")

    # 契约 §9.3.1：平台隔离落实不了就**禁用试算入口**（fail-closed），不做「只有进程隔离」
    # 的静默降级；此时连用户代码副本都不恢复，绝不在没有隔离的进程里碰用户模块。
    if not sandbox.sandbox_available():
        raise ApiError("common.not_ready", sandbox.unavailable_detail())

    # 库是唯一真相：每次试算都按当前库行重写落盘副本。原先只在「文件不存在」时补写，
    # 于是上一次运行留下的旧副本（或回滚残留）会盖掉库里的代码——试算跑的是没人认可
    # 的那份代码（`tests/integration/test_model_canvas.py` 只能自己 unlink 绕开）。
    _write_code(
        op,
        version,
        row["code"],
        {"op": op, "version": _v(version), "refreshed": True},
    )
    code_path = op_dir(op, version) / "operator.py"

    started = time.perf_counter()
    checks, rows_in, rows_out = _run_checks(
        form=row["form"],
        rows_effect=row["rows_effect"],
        params_schema=_params_of(row["params_json"]),
        params=params,
        input_schema=input_schema,
        output_schema=output_schema,
        expected_scalar_schema=expected_scalar_schema,
        target_field=target_field,
        sample_rows=sample_rows,
        code_path=code_path,
    )
    elapsed = int((time.perf_counter() - started) * 1000)
    passed = all(item["ok"] for item in checks)

    schema_hash = _digest_of(
        {
            "input_schema": input_schema,
            "output_schema": output_schema,
            "expected_scalar_schema": expected_scalar_schema,
            "target_field": target_field,
        }
    )
    sample_hash = _digest_of(sample_rows)
    declared_digest = _digest_of(_params_of(row["params_json"]))
    run_params_digest = _digest_of(params)
    test_id = "ot_" + sha256_hex(
        f"{op}|{version}|{row['code_sha256']}|{schema_hash}|{sample_hash}"
        f"|{declared_digest}|{run_params_digest}"
    )[:16]
    report = {
        "op": op,
        "version": _v(version),
        "code_sha256": row["code_sha256"],
        "form": row["form"],
        "rows_effect": row["rows_effect"],
        "params_digest": declared_digest,
        "run_params_digest": run_params_digest,
        "schema_hash": schema_hash,
        "sample_hash": sample_hash,
        "input_schema": input_schema,
        "output_schema": output_schema,
        "expected_scalar_schema": expected_scalar_schema,
        "target_field": target_field,
        "checks": checks,
        "ok": passed,
        "rows_in": rows_in,
        "rows_out": rows_out,
        "ms": elapsed,
        "created_by": user.get("account"),
        "created_at": timeutil.fmt(),
    }

    async with db.transaction() as conn:
        await _store_report(conn, op, version, test_id, report, passed=passed)
        await audit_service.record_for(
            db=None,
            user=user,
            action="算子试算",
            target=f"{op}@{_v(version)}",
            result=audit_service.RESULT_OK if passed else audit_service.RESULT_ERROR,
            ip=ip,
            conn=conn,
        )

    payload = {
        "ok": True,
        "test_id": test_id,
        "code_sha256": row["code_sha256"],
        "schema_hash": schema_hash,
        "sample_hash": sample_hash,
        "checks": checks,
        "rows_out": rows_out,
        "ms": elapsed,
    }
    if passed:
        return payload, None
    # 契约 §9.3.1（`:1006`）：被拒仍是 422，且**按成功形状**返回逐项 `checks` 与安全
    # 失败原因（`ok` 是前端唯一判据，不能只在成功体里出现）。这里直接复用同形状的
    # payload 并翻转 `ok`——两侧键集一致，前端一套渲染逻辑即可。
    return payload, {**payload, "ok": False}


async def _store_report(
    conn: Any, op: str, version: int, test_id: str, report: dict[str, Any], *, passed: bool
) -> None:
    """登记报告；通过时 CAS 把 draft→tested（失败只留脱敏报告，不撤销旧报告）。"""
    await conn.execute(
        """
        UPDATE dfc_operator_version
           SET test_report = jsonb_set(
                   COALESCE(test_report, '{"reports":{}}'::jsonb),
                   %s::text[],
                   %s::jsonb,
                   true),
               status = CASE WHEN %s AND status IN ('draft', 'tested') THEN 'tested' ELSE status END
         WHERE op = %s AND version = %s
        """,
        (
            ["reports", test_id],
            json.dumps(report, ensure_ascii=False),
            passed,
            op,
            version,
        ),
    )


# ----------------------------------------------------------------------
# 发布 / 下线
# ----------------------------------------------------------------------
#: 客户可见文案里的状态词：库里存 draft/tested/published/offline，终端用户不该看到这些机器码。
_STATUS_CN = {
    "draft": "草稿",
    "tested": "已试算待发布",
    "published": "已发布",
    "offline": "已下线",
}


def _status_of_customer(status: Any) -> str:
    """把版本状态翻成客户能读的中文（未知状态不泄露内部的其它取值）。"""
    return _STATUS_CN.get(str(status or ""), "未知")


async def publish_operator(
    conn: Any, user: dict[str, Any], op: str, body: dict[str, Any], *, ip: str | None = None
) -> tuple[int, dict[str, Any]]:
    """`POST /operators/{op}/publish`：tested → published（报告失配 → `operator.test_stale`）。"""
    require_super(user)
    if "version" not in body:
        raise bad_param("version", "缺少版本号")
    version = _vnum(body.get("version"))
    test_id = body.get("test_id")
    if not isinstance(test_id, str) or not test_id.strip():
        raise bad_param("test_id", "缺少试算报告 id")
    test_id = test_id.strip()

    one, _all = _model_reader(conn)
    head = await one("SELECT op, deleted_at FROM dfc_operator WHERE op = %s", (op,))
    if head is None or head["deleted_at"] is not None:
        raise ApiError("operator.not_found", f"算子不存在：{op}")
    row = await one(
        "SELECT version, form, rows_effect, params_json, code_sha256, status,"
        "       test_report, published_test_id, input_schema, output_schema,"
        "       io_schema_sha256"
        "  FROM dfc_operator_version WHERE op = %s AND version = %s FOR UPDATE",
        (op, version),
    )
    if row is None:
        raise ApiError("operator.not_found", f"算子不存在：{op}@{_v(version)}")

    if row["status"] == "published" and row.get("published_test_id") == test_id:
        # 同一份报告重复发布：幂等返回（不重复写审计）
        return 200, {
            "op": op,
            "version": _v(version),
            "status": "published",
            "code_sha256": row["code_sha256"],
        }
    # 架构 :4314-4316：「历史摘要为 NULL 表示声明来源/摘要未确认……新试算、发布、构建
    # 及新执行绑定该版本均 fail closed」。所以 NULL 不再「回落按声明复算」——那等于用
    # 无人认可的声明给版本盖章。错误码复用既有的 not_publishable（不新增 operator.*）。
    # 放在隔离闸门之前：这是「版本数据不可信」，与环境能不能跑代码无关，环境换了也不该变。
    if not row.get("io_schema_sha256"):
        raise ApiError(
            "operator.not_publishable",
            "这个版本没有输入输出声明摘要（未声明或历史数据），不能发布；"
            "请新建一个版本、显式声明输入输出并重新试算",
        )
    # 契约 :997 / §3.3 第 51 条：「旧非法声明原样保全，但不因此获准用于新试算/发布/构建」。
    # 发布是版本行的第一个「新用途」，所以裸 `string`/`decimal` 的老版本在这里就要明确
    # 失败（PASS 之后它还会被模型发布、构建当合规版本用）；文案要求生成新版本，不回填。
    legacy_declaration = version_declaration_problem(
        row.get("input_schema"), row.get("output_schema"), purpose="发布"
    )
    if legacy_declaration:
        raise ApiError("operator.not_publishable", legacy_declaration)
    # 契约 §9.3.1：发布同样要过隔离闸门——没有隔离执行环境就没法试算，发布也就无从核验，
    # 所以这里 fail-closed 明确拒绝，而不是让 operator 永远停在 tested。
    if not sandbox.sandbox_available():
        raise ApiError("common.not_ready", sandbox.unavailable_detail())
    if row["status"] != "tested":
        raise ApiError(
            "operator.not_publishable",
            f"算子不能发布（当前状态：{_status_of_customer(row['status'])}），"
            "只有试算通过、还没发布的版本可以发布",
        )

    reports = (row["test_report"] or {}).get("reports") or {}
    report = reports.get(test_id)
    if not isinstance(report, dict):
        raise ApiError("operator.test_stale", "试算报告不存在或已过期，请重新试算后再发布")
    declared_digest = _digest_of(_params_of(row["params_json"]))
    # 架构 :4258-4278：版本行同事务落 io_schema_sha256，发布时用**库里的列**核对
    # 「这个版本的声明有没有被就地改过」。上面已经挡掉 NULL（历史行 fail closed），
    # 所以这里摘要一定存在，比对是硬性的。
    io_schema_now = _io_schema_hash(
        _schema_of(row["input_schema"]), _schema_of(row["output_schema"], side="output")
    )
    io_schema_stored = row.get("io_schema_sha256") or None
    if (
        io_schema_stored is not None
        and io_schema_now is not None
        and io_schema_stored != io_schema_now
    ):
        raise ApiError(
            "operator.test_stale",
            "这个版本的输入输出声明与写入时记录的摘要对不上（版本行被改过），"
            "请新建一个版本、重新试算后再发布",
        )
    # 契约 §9.3.1：发布必须核对「同一版本、代码/参数/form/rows_effect 以及 schema/sample 摘要」。
    # schema 摘要按版本的声明重算；样例原文不落报告，靠重算 test_id 一并绑定
    # （test_id 由 op/版本/代码/schema/样例/声明参数/实跑参数共同签名，签名对不上即说明某段已改）。
    schema_hash_expected = _digest_of(
        {
            "input_schema": _schema_of(row["input_schema"]),
            "output_schema": _schema_of(row["output_schema"], side="output"),
            "expected_scalar_schema": report.get("expected_scalar_schema"),
            "target_field": report.get("target_field"),
        }
    )
    test_id_expected = (
        "ot_"
        + sha256_hex(
            f"{op}|{version}|{row['code_sha256']}|{report.get('schema_hash')}"
            f"|{report.get('sample_hash')}|{declared_digest}|{report.get('run_params_digest')}"
        )[:16]
    )
    mismatch = (
        report.get("code_sha256") != row["code_sha256"]
        or report.get("form") != row["form"]
        or report.get("rows_effect") != row["rows_effect"]
        or report.get("params_digest") != declared_digest
        or report.get("schema_hash") != schema_hash_expected
        or test_id_expected != test_id
        or not report.get("ok")
    )
    if mismatch:
        raise ApiError(
            "operator.test_stale",
            "试算报告与当前版本不一致（代码、参数或样例已改），请重新试算后再发布",
        )

    # 共享契约摘要与发布同事务落列（`dfc_operator_version.contract_hash`）：算法只有一个
    # ——`public_contract_hash`，输入就是本行已核过的输入输出声明，所以非成员读到的
    # `contract_hash` 与发布时写下的是同一个值，不存在「两套算法」。
    contract_hash = public_contract_hash(
        op,
        _v(version),
        {"fields": public_fields(_stored_schema(row["input_schema"]))},
        {"fields": public_fields(_stored_schema(row["output_schema"]))},
    )
    await conn.execute(
        "UPDATE dfc_operator_version SET status = 'published', published_test_id = %s,"
        " contract_hash = %s"
        " WHERE op = %s AND version = %s AND status = 'tested'",
        (test_id, contract_hash, op, version),
    )
    await audit_service.record_for(
        db=None,
        user=user,
        action="发布算子",
        target=f"{op}@{_v(version)}",
        ip=ip,
        conn=conn,
    )
    return 200, {
        "op": op,
        "version": _v(version),
        "status": "published",
        "code_sha256": row["code_sha256"],
    }


async def offline_operator(
    db: Any, user: dict[str, Any], op: str, body: dict[str, Any], *, ip: str | None = None
) -> tuple[int, dict[str, Any]]:
    """`POST /operators/{op}/offline`：published → offline；已 offline 幂等 200。"""
    require_super(user)
    version = _vnum(body.get("version"))
    message = f"算子 {_v(version)} 已下线，新建流程不再可选"
    async with db.transaction() as conn:
        one, _all = _model_reader(conn)
        head = await one(
            "SELECT op, deleted_at, workspace_id FROM dfc_operator WHERE op = %s", (op,)
        )
        if head is None or head["deleted_at"] is not None:
            raise ApiError("operator.not_found", f"算子不存在：{op}")
        if str(head["workspace_id"] or "") == BUILTIN_WORKSPACE_ID:
            # 内置算子随平台发布，只有平台升级能改它们的状态（契约 §9.3.1）。
            raise ApiError("operator.forbidden")
        row = await one(
            "SELECT version, status FROM dfc_operator_version WHERE op = %s AND version = %s",
            (op, version),
        )
        if row is None:
            raise ApiError("operator.not_found", f"算子不存在：{op}@{_v(version)}")
        status = row["status"]
        if status != "offline":
            # 契约 §9.3.1：只允许已发布版本下线。draft/tested 一旦下线就既不可选、
            # 也无法再被发布（_store_report 只把 draft/tested 置 tested），会留下死角。
            if status != "published":
                raise ApiError(
                    "operator.not_offlineable",
                    f"只有已发布的版本可以下线（当前状态：{_status_of_customer(status)}）",
                )
            await conn.execute(
                "UPDATE dfc_operator_version SET status = 'offline'"
                " WHERE op = %s AND version = %s AND status = 'published'",
                (op, version),
            )
            await audit_service.record_for(
                db=None,
                user=user,
                action="下线算子",
                target=f"{op}@{_v(version)}",
                ip=ip,
                conn=conn,
            )
    return 200, {"op": op, "version": _v(version), "status": "offline", "message": message}
