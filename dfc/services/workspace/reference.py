"""跨空间只读引用（`dfc_workspace_reference`）：目标空间借源空间的一个已发布版本。

**引用是「固定到一个不可变版本」，不是「订阅」。** 源空间后来改草稿、发新版本、
甚至归档，目标空间手上的引用都不动；只有显式撤销才置 `state='revoked'`，而且撤销
**只影响这一条**——同一源资产被别的空间引用着的其他行照旧 active（架构 A.1.R 的
部分唯一索引也只约束 active 行）。

**准入来源记账（`admission`）。** 建引用的人凭什么能拿到别人的资产，有三种互斥来源：

- `super`：平台内置管理员，跨空间能力来自账号本身；
- `source_member`：请求人是源空间的 active 成员，且对源资产所在模块有 `use`；
- `classification_shared`：源资产所在分类 `shared=true` 且资产已发布——这是「共享」
  的全部含义，不要求请求人进过源空间。

**资源（`resource`）是特例（契约 `:1597`、`:1612`）。** 资源源只接受「模块开启 +
active 成员 + `resource.read`」的私有准入：资源没有 `use` 动作，也不走分类共享
（共享只覆盖模型/算子）。资源版本必须已发布（版本行本身就是发布产物），引用只带
资源 id / 版本 id / 摘要，不携带数据源凭据，也不产生浏览源空间 rows 的能力。

**源成员只在建引用时核验一次。** 既有引用不随源成员/共享/分类变化隐式失效：
后续解析只核目标动作、引用状态、源未删除与版本/摘要（契约 `:1599`、`:1689`）。

**引用不要求两边方向不同**：同一个「模型」模块的空间之间也能互相引用，
判权只看目标空间拿哪个模块消费它（`target_module` 的 `update`）。

准入顺序 = super → source_member → classification_shared，取第一个成立者记账。
把来源写进行里，是为了事后回答「这条引用当初是合规的还是越权的」，而不是每次都
按当下成员关系重算（当下关系可能早就变了）。

**`source_contract_hash`。** 建引用时按源版本的不可变列算一次摘要（见
`contract.py`），撤销/审计时用它与源版本比对，能判断「借的东西后来变过没有」。

**这两列不出站。** `admission` 与 `source_contract_hash` 是内部记账：写入、复验、
审计照旧用它们，但引用响应只按契约 `:1612`/`:1613` 的白名单投影
（`REFERENCE_PUBLIC_FIELDS` / `REFERENCE_CREATED_FIELDS`，见 `_payload`），
不随响应交给客户端。
"""

from __future__ import annotations

from typing import Any

from psycopg import errors as pg_errors

from dfc.common.errors import ApiError, bad_param
from dfc.common.ids import new_id
from dfc.common.timeutil import fmt
from dfc.services.auth import audit as audit_service
from dfc.services.auth import perm
from dfc.services.workspace import contract as contract_service
from dfc.services.workspace import scope

#: `If-Match` 的实体名（强 ETag `"workspace-reference-<revision>"`）。
ETAG_REFERENCE = "workspace-reference"
#: 引用状态（架构 A.1.R 的 CHECK 枚举；`invalid` 是源资产被逻辑删除后的墓碑）。
REFERENCE_ACTIVE = "active"
REFERENCE_REVOKED = "revoked"
REFERENCE_INVALID = "invalid"
REFERENCE_STATES = (REFERENCE_ACTIVE, REFERENCE_REVOKED, REFERENCE_INVALID)
#: 准入来源（DB 里有 CHECK 约束，写错值会被拒）。
ADMISSIONS = ("source_member", "classification_shared", "super")
#: 引用能被谁消费：目标空间用哪个模块引用它，就按那个模块的 `update` 判权。
REFERENCE_TARGET_MODULES = ("model", "flow")
#: 可被引用的源资产：已发布的**模型**、**算子**与私有**资源**（数据源/流程不进引用）。
REFERENCE_SOURCE_KINDS = ("model", "operator", "resource")
#: 资产类 → 模块（资产按方向归属模块；FILE 输入继承数据源模块）。
ASSET_MODULE: dict[str, str] = {
    "datasource": "datasource",
    "file_input": "datasource",
    "resource": "resource",
    "model": "model",
    "flow": "flow",
    "operator": "operator",
}
#: 六类资产与其版本表：(表, 归属列, 版本列)。
VERSION_LOCATORS: dict[str, tuple[str, str, str]] = {
    "model": ("dfc_model_version", "model_id", "version"),
    "flow": ("dfc_flow_release", "flow_id", "release"),
    "operator": ("dfc_operator_version", "op", "version"),
    "resource": ("dfc_resource_version", "resource_id", "id"),
}
#: 版本「已发布」的判定：模型/流程/算子看版本行 status，资源看资产头 status。
PUBLISHED_STATUSES = ("published", "released")
_VERSION_NOT_FOUND = {
    "model": "model.version_not_found",
    "flow": "flow.release_not_found",
    "operator": "operator.not_found",
    "resource": "resource.version_not_found",
}
_ACTIVE_EXECUTION_STATUSES = ("queued", "running")


def _ts_text(value: Any) -> str:
    return fmt(value) if hasattr(value, "tzinfo") else str(value or "")


#: 列表项的白名单（契约 `:1612`）：正好 7 个键，顺序即契约书写顺序。
REFERENCE_PUBLIC_FIELDS = (
    "reference_id",
    "source_workspace_id",
    "source_asset_kind",
    "source_asset_id",
    "source_version_id",
    "revision",
    "state",
)
#: `POST` 回执（契约 `:1613`）：多一个目标空间 id，其余与列表项一致。
REFERENCE_CREATED_FIELDS = (
    "reference_id",
    "target_workspace_id",
    "source_workspace_id",
    "source_asset_kind",
    "source_asset_id",
    "source_version_id",
    "revision",
    "state",
)


def _payload(row: dict[str, Any], *, with_target: bool = False) -> dict[str, Any]:
    """按**公开白名单**投影引用行，不是「内部行去掉几个字段」。

    契约 `:1612` / `:1613` 逐字给出列表项与 `POST` 回执的键集，所以这里白名单
    正向构造：库里新增列（或内部记账列）不会顺着 `dict(row)` 漏出去。
    `admission`、`source_contract_hash` 属于内部记账（见模块头），只落库、参与
    复验，**不出站**——它们既不是客户判断「能不能用」所需要的，也是源资产的
    指纹信息，没必要跨空间暴露。
    """
    projected: dict[str, Any] = {
        "reference_id": str(row.get("id") or ""),
        "target_workspace_id": str(row.get("target_workspace_id") or ""),
        "source_workspace_id": str(row.get("source_workspace_id") or ""),
        "source_asset_kind": str(row.get("source_asset_kind") or ""),
        "source_asset_id": str(row.get("source_asset_id") or ""),
        "source_version_id": str(row.get("source_version_id") or ""),
        "revision": int(row.get("revision") or 0),
        # 契约 `:1613`（`POST` 201）与 `:1612`（列表）都带 `state`：新建必然是
        # active，重放既有行时给的是它当下的状态，客户不用再发一次 GET 才知道
        # 能不能用。
        "state": str(row.get("state") or REFERENCE_ACTIVE),
    }
    fields = REFERENCE_CREATED_FIELDS if with_target else REFERENCE_PUBLIC_FIELDS
    return {name: projected[name] for name in fields}


# --------------------------------------------------------------------------- #
# 源版本与准入
# --------------------------------------------------------------------------- #
async def _version_contract(
    db: Any, kind: str, asset_id: str, version_id: str
) -> dict[str, Any]:
    """查源版本行并返回它的合约列（同时完成「存在 + 已发布」校验）。"""
    locator = VERSION_LOCATORS.get(kind)
    if locator is None:
        raise bad_param("资产类型", "这类资产没有版本，不能作为只读引用")
    table, id_column, version_column = locator
    wanted = contract_service.CONTRACT_FIELDS.get(kind, ())
    # 资源版本表没有 status 列（版本行本身不可变），取常量避免 UndefinedColumn。
    columns = ", ".join(
        ("NULL::text AS status" if (name == "status" and kind == "resource") else name)
        for name in wanted
    )
    # 契约 :997 / §3.3 第 51 条：旧非法声明（写路径严格化之前的裸 `string`/`decimal`）
    # 原样保全、可读可列，但**新引用**必须合法适配。算子版本的声明只有这一行能给出，
    # 所以同一条 SELECT 顺带取回，缺长度/精度就明确失败——不迁移旧版本、不补猜测长度。
    extra = ", input_schema, output_schema" if kind == "operator" else ""
    found = await scope.row(
        db,
        f"SELECT {columns}{extra} FROM {table}"
        f" WHERE {id_column} = %s AND {version_column}::text = %s",
        (str(asset_id), str(version_id)),
    )
    if found is None:
        raise ApiError(_VERSION_NOT_FOUND.get(kind, "common.bad_param"), "没找到要引用的那个版本")
    if kind == "operator":
        # 延迟 import：算子服务依赖空间/模型模块，顶层 import 会成环。
        from dfc.services.operator import operator as operator_service

        problem = operator_service.version_declaration_problem(
            found.get("input_schema"), found.get("output_schema"), purpose="新引用"
        )
        if problem:
            raise ApiError("operator.not_publishable", problem)
    if kind == "model" and str(found.get("status") or "") not in PUBLISHED_STATUSES:
        raise ApiError(
            "model.version_not_found",
            "该模型版本还没有发布，只读引用只能指向已发布的版本。请先发布再重试。",
        )
    return dict(found)


async def _is_published(db: Any, kind: str, asset_id: str, version: dict[str, Any]) -> bool:
    """共享分类的准入额外要求「资产已发布」：只读引用不能把草稿共享出去。"""
    if kind == "resource":
        # 资源没有 `status` 列，也没有分类共享准入（契约 `:1612`）：版本行存在就是已发布。
        return bool(version)
    return str(version.get("status") or "") in PUBLISHED_STATUSES


async def _resolve_admission(
    db: Any,
    user: dict[str, Any] | None,
    *,
    kind: str,
    source_id: str,
    source_module: str,
    category_shared: bool,
    published: bool,
) -> str:
    """判定并返回这条引用的准入来源（都不成立则 403）。

    资源只认「active 成员 + `resource.read`」：没有 `use` 动作，也不开放分类共享。
    """
    if scope.is_global(str((user or {}).get("role") or "")):
        return "super"
    action = "read" if kind == "resource" else "use"
    # `assert_member` 成功时返回 `None`、失败直接抛 403，所以这里只能用「抛没抛」
    # 作判据；写成 `is not None` 会让源成员准入永不成立（回归测试会立刻发现）。
    try:
        await scope.assert_member(db, user, source_id, write=False)
    except ApiError:
        pass
    else:
        if perm.can_space(user, source_id, source_module, action):
            return "source_member"
    if kind != "resource" and category_shared and published:
        return "classification_shared"
    if kind == "resource":
        raise ApiError(
            "auth.forbidden",
            "要引用别的空间的资源，你必须是源空间的 active 成员，并对该空间的资源模块有读权限。",
        )
    raise ApiError(
        "auth.forbidden",
        "要引用别的空间的资产，你必须是源空间的成员，或该资产所在分类已设为共享。",
    )


async def active_reference_count(db: Any, workspace_id: str) -> int:
    """两个方向都算：被别人引用、或引用别人，删掉这一行都会让引用悬空。"""
    raw = await scope.value(
        db,
        "SELECT count(*) FROM dfc_workspace_reference"
        " WHERE state = %s AND (target_workspace_id = %s OR source_workspace_id = %s)",
        (REFERENCE_ACTIVE, str(workspace_id), str(workspace_id)),
    )
    return int(raw or 0)


async def _active_build_count(db: Any, workspace_id: str) -> int:
    """源空间里还没结束的执行数。库里没有 execution↔版本关联表，取保守判据。"""
    raw = await scope.value(
        db,
        "SELECT count(*) FROM dfc_execution WHERE workspace_id = %s AND status = ANY(%s)",
        (str(workspace_id), list(_ACTIVE_EXECUTION_STATUSES)),
    )
    return int(raw or 0)


# --------------------------------------------------------------------------- #
# 端点
# --------------------------------------------------------------------------- #
async def list_references(
    db: Any,
    user: dict[str, Any] | None,
    workspace_id: str,
    *,
    page: Any = None,
    size: Any = None,
) -> dict[str, Any]:
    """`GET /workspaces/{wid}/references`（目标空间成员可读）。

    撤销项只给 super/auditor 看：revoked 行带着源空间的身份，暴露它等于泄露别的
    空间存在性。
    """
    found = await scope.visible_workspace_row(db, user, workspace_id)
    workspace_id_text = str(found["id"])
    page_no, page_size = scope.page_args(page, size)

    where = ["target_workspace_id = %s"]
    params: list[Any] = [workspace_id_text]
    if not scope.is_global(str((user or {}).get("role") or "")):
        where.append("state = %s")
        params.append(REFERENCE_ACTIVE)
    clause = " AND ".join(where)

    total = int(
        await scope.value(
            db, f"SELECT count(*) FROM dfc_workspace_reference WHERE {clause}", tuple(params)
        )
        or 0
    )
    lines = await scope.rows(
        db,
        "SELECT id, target_workspace_id, source_workspace_id, source_asset_kind,"
        " source_asset_id, source_version_id, admission, source_contract_hash,"
        " state, revision"
        f" FROM dfc_workspace_reference WHERE {clause}"
        " ORDER BY created_at DESC, id DESC LIMIT %s OFFSET %s",
        (*params, page_size, (page_no - 1) * page_size),
    )
    return {
        "items": [_payload(line) for line in lines],
        "total": total,
        "page": page_no,
        "size": page_size,
    }


async def create_reference(
    db: Any,
    user: dict[str, Any] | None,
    workspace_id: str,
    payload: dict[str, Any] | None,
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`POST /workspaces/{wid}/references`：在目标空间登记一条只读引用。

    门槛：请求人是目标空间 active 成员、准入来源成立（见模块头）、源资产是已发布的
    模型或算子、版本不可变。**同一条 active 引用重复提交不报错**，返回 200 + 既有行
    （同一自然键的幂等重放，不新开行、不改 revision）。
    """
    body = payload or {}
    target = await scope.visible_workspace_row(db, user, workspace_id)
    target_id = str(target["id"])
    if str(target.get("status") or "") != "active":
        raise ApiError("workspace.not_active", "业务空间已归档，不能再建立引用")
    # 引用是给**使用方**的：目标空间拿哪个模块消费它，就按那个模块的 update 判权。
    target_module = str(body.get("target_module") or "").strip()
    if target_module not in REFERENCE_TARGET_MODULES:
        raise bad_param("目标模块", "只读引用只能被模型或流程使用")
    # `target_module` 必须与目标空间**方向**一致（契约 §9.9.2：八个业务方向与八个业务
    # 模块一一对应，引用只服务于该空间的模型/流程绑定）。缺少这一步的后果是把 flow
    # 引用写进 model 方向的空间：接口 201，之后该空间永远无法用它做任何一个合法动作，
    # 只能等下次解析时才发现——属于惰性违规加残留状态，所以在这里直接拒绝。
    target_direction = str(target.get("direction") or "")
    if target_direction != target_module:
        raise bad_param(
            "目标模块",
            f"该业务空间的方向是「{target_direction}」，不能作为「{target_module}」"
            "引用的目标；请改用同方向的业务空间",
        )
    perm.assert_space(user, target_id, target_module, "update")

    source_id = str(body.get("source_workspace_id") or "").strip()
    if not source_id:
        raise bad_param("源空间", "要说明这条引用来自哪个业务空间")
    if source_id == target_id:
        raise bad_param("源空间", "不能引用自己所在的业务空间；同一空间内的资产直接用就好")
    source = await scope.workspace_row(db, source_id)

    kind = str(body.get("source_asset_kind") or "").strip()
    spec = scope.ASSET_KINDS.get(kind)
    if spec is None or kind not in REFERENCE_SOURCE_KINDS:
        raise bad_param("资产类型", "只读引用只支持已发布的模型、算子，以及私有资源的具体版本")
    asset_id = str(body.get("source_asset_id") or "").strip()
    version_id = str(body.get("source_version_id") or "").strip()
    if not asset_id:
        raise bad_param("资产", "要说明引用哪一份资产")
    if not version_id:
        raise bad_param("版本", "只读引用必须指向一个具体版本")

    # 资源头与算子头都没有 `status` 列（版本行才是发布产物：算子头的状态在
    # `dfc_operator_version.status`，见 `_is_published`），SQL 列清单按资产类别拼。
    # 漏掉 operator 会让算子类引用在建引用时直接 `UndefinedColumn` → 500。
    status_column = "" if kind in ("resource", "operator") else ", status"
    owner = await scope.row(
        db,
        f"SELECT workspace_id, category_id{status_column} FROM {spec.table}"
        f" WHERE {spec.id_column} = %s AND deleted_at IS NULL",
        (asset_id,),
    )
    if owner is None or str(owner.get("workspace_id") or "") != source_id:
        raise ApiError(spec.not_found)

    version = await _version_contract(db, kind, asset_id, version_id)
    category_shared = bool(
        await scope.value(
            db,
            "SELECT shared FROM dfc_asset_classification WHERE workspace_id = %s AND id = %s",
            (source_id, str(owner.get("category_id") or "")),
        )
    )
    admission = await _resolve_admission(
        db,
        user,
        kind=kind,
        source_id=source_id,
        source_module=ASSET_MODULE[kind],
        category_shared=category_shared,
        published=await _is_published(db, kind, asset_id, version),
    )
    contract_hash = contract_service.contract_hash(kind, asset_id, version_id, version)

    existing = await scope.row(
        db,
        "SELECT id, target_workspace_id, source_workspace_id, source_asset_kind,"
        " source_asset_id, source_version_id, admission, source_contract_hash,"
        " state, revision FROM dfc_workspace_reference"
        " WHERE target_workspace_id = %s AND source_workspace_id = %s"
        " AND source_asset_kind = %s AND source_asset_id = %s"
        " AND source_version_id = %s AND state = %s",
        (target_id, source_id, kind, asset_id, version_id, REFERENCE_ACTIVE),
    )
    if existing is not None:
        return 200, _payload(existing, with_target=True)

    reference_id = new_id("wref_")
    try:
        created = await scope.row(
            db,
            "INSERT INTO dfc_workspace_reference ("
            " id, target_workspace_id, source_workspace_id, source_asset_kind,"
            " source_asset_id, source_version_id, admission, source_contract_hash,"
            " state, revision, created_by, created_at"
            ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 1, %s, now())"
            " RETURNING id, target_workspace_id, source_workspace_id, source_asset_kind,"
            " source_asset_id, source_version_id, admission, source_contract_hash,"
            " state, revision",
            (
                reference_id,
                target_id,
                source_id,
                kind,
                asset_id,
                version_id,
                admission,
                contract_hash,
                REFERENCE_ACTIVE,
                str((user or {}).get("id") or ""),
            ),
        )
    except pg_errors.UniqueViolation:
        # 部分唯一索引挡住并发重复：重查返回既有行，仍按缺省重放处理。
        created = await scope.row(
            db,
            "SELECT id, target_workspace_id, source_workspace_id, source_asset_kind,"
            " source_asset_id, source_version_id, admission, source_contract_hash,"
            " state, revision FROM dfc_workspace_reference"
            " WHERE target_workspace_id = %s AND source_workspace_id = %s"
            " AND source_asset_kind = %s AND source_asset_id = %s"
            " AND source_version_id = %s AND state = %s",
            (target_id, source_id, kind, asset_id, version_id, REFERENCE_ACTIVE),
        )
    if created is None:
        raise ApiError("workspace.not_found", "业务空间不存在")

    await audit_service.record_for(
        db=None,
        user=user,
        action="建立只读引用",
        target=f"{kind}:{asset_id}@{version_id} → {target_id}（源 {source_id}，准入 {admission}）",
        ip=ip,
        conn=db,
        target_kind="workspace",
        target_id=target_id,
    )
    return 201, _payload(created, with_target=True)


async def revoke_reference(
    db: Any,
    user: dict[str, Any] | None,
    workspace_id: str,
    reference_id: str,
    *,
    if_match: str | None = None,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """`DELETE /workspaces/{wid}/references/{rid}`：撤销即墓碑。

    只把这一条置 `revoked`：源资产不动、别的目标空间的引用不动、已经落到执行里的
    计划也不动（契约 `:1591`）。重复撤销按同一结果重放（200 + 原 `revoked_at`）。
    """
    scope.assert_super(user)
    found = await scope.workspace_row(db, workspace_id)
    target_id = str(found["id"])
    expected = scope.parse_if_match(if_match, ETAG_REFERENCE)

    row = await scope.row(
        db,
        "SELECT id, target_workspace_id, source_workspace_id, source_asset_kind,"
        " source_asset_id, source_version_id, state, revision, revoked_at"
        " FROM dfc_workspace_reference"
        " WHERE id = %s AND target_workspace_id = %s FOR UPDATE",
        (str(reference_id), target_id),
    )
    if row is None:
        raise bad_param("引用", "这个业务空间下没有这条只读引用；刷新后重新选择")
    scope.require_revision_match(expected, row["revision"], "workspace.version_conflict")

    reference_id_text = str(row["id"])
    if str(row.get("state") or "") == REFERENCE_REVOKED:
        return 200, {
            "reference_id": reference_id_text,
            "revision": int(row.get("revision") or 0),
            # 契约 §9.9.2（`:1582`）：撤销响应固定带 `state: revoked`，重复撤销同形。
            "state": REFERENCE_REVOKED,
            "revoked_at": _ts_text(row.get("revoked_at")),
        }

    if await _active_build_count(db, str(row["source_workspace_id"])) > 0:
        raise ApiError(
            "workspace.reference_in_use",
            "这条引用可能正被活动构建使用，现在不能撤销。请等活动结束或先完成对账，"
            "再回来重试。",
        )

    updated = await scope.row(
        db,
        "UPDATE dfc_workspace_reference SET state = %s, revoked_by = %s,"
        " revoked_at = now(), revision = revision + 1"
        " WHERE id = %s AND state = %s RETURNING revision, revoked_at",
        (
            REFERENCE_REVOKED,
            str((user or {}).get("id") or ""),
            reference_id_text,
            REFERENCE_ACTIVE,
        ),
    )
    if updated is None:
        current = await scope.row(
            db,
            "SELECT revision, revoked_at FROM dfc_workspace_reference WHERE id = %s",
            (reference_id_text,),
        )
        return 200, {
            "reference_id": reference_id_text,
            "revision": int((current or {}).get("revision") or 0),
            # 并发下被别人先撤销：回读结果与正常撤销同形（契约 §9.9.2 :1582）。
            "state": REFERENCE_REVOKED,
            "revoked_at": _ts_text((current or {}).get("revoked_at")),
        }

    await audit_service.record_for(
        db=None,
        user=user,
        action="撤销只读引用",
        target=f"{row.get('source_asset_kind')}:{row.get('source_asset_id')}"
        f"@{row.get('source_version_id')} → {target_id}",
        ip=ip,
        conn=db,
        target_kind="workspace",
        target_id=target_id,
    )
    return 200, {
        "reference_id": reference_id_text,
        "revision": int((updated or {}).get("revision") or 0),
        # 契约 §9.9.2（`:1582`）：正常撤销同样显式回 `state: revoked`。
        "state": REFERENCE_REVOKED,
        "revoked_at": _ts_text((updated or {}).get("revoked_at")),
    }


# --------------------------------------------------------------------------- #
# 源资产逻辑删除 / 消费侧判据
# --------------------------------------------------------------------------- #
async def invalidate_source_references(db: Any, kind: str, asset_id: str) -> list[str]:
    """源资产逻辑删除时把指向它的 `active` 引用改成 `invalid` 墓碑（契约 `:1665`）。

    调用方必须让本函数与删除写入、删除审计落在**同一个事务**里：引用失效与审计
    要么一起成功、要么一起回滚。

    * 只动 `source_asset_kind`/`source_asset_id` 精确命中的 `active` 行；
    * `revoked` 是目标空间的主动结论，不被改写；已 `invalid` 的行不重复处理；
    * 不改源版本、不换版本（引用固定的是不可变版本，解析失败就该明确失败）。

    返回被置为 `invalid` 的引用 id（升序），供调用方写审计；没有命中返回空列表。
    """
    if not kind or not asset_id:
        return []
    rows = await scope.rows(
        db,
        "UPDATE dfc_workspace_reference SET state = %s, revision = revision + 1"
        " WHERE source_asset_kind = %s AND source_asset_id = %s AND state = %s"
        " RETURNING id",
        (REFERENCE_INVALID, str(kind), str(asset_id), REFERENCE_ACTIVE),
    )
    return sorted(str(row["id"]) for row in rows)


async def active_reference_of(
    db: Any,
    *,
    target_workspace_id: str,
    source_asset_kind: str,
    source_asset_id: str,
    source_version_id: str | None = None,
) -> dict[str, Any] | None:
    """目标空间里指向「该类资产 + 该精确版本」的 `active` 引用，没有就返回 `None`。

    `source_version_id` 给 `None` 时退化成「该资产在本空间有任一版本的 active 引用」，
    只用于「这个资源整体能不能被我看见」这类列表/详情判定；精确版本判定（模型绑定、
    执行级资源更新）必须给出版本 id。

    消费侧（模型保存/发布、执行级资源更新）用它判断「跨空间资产是否已被本空间
    合法引用」：命中只看引用自身状态，**不重验源空间成员或分类共享**——源成员只在
    建引用时核验一次，既有引用不随源成员变化隐式失效（契约 `:1599`/`:1689`）。
    源资产是否已被逻辑删除由调用方在自己的查询里判（`deleted_at IS NULL`）。
    """
    if not target_workspace_id or not source_asset_id:
        return None
    version = str(source_version_id or "").strip()
    if source_version_id is not None and not version:
        return None
    where = (
        " WHERE target_workspace_id = %s AND source_asset_kind = %s"
        " AND source_asset_id = %s AND state = %s"
    )
    params: list[Any] = [
        str(target_workspace_id),
        str(source_asset_kind),
        str(source_asset_id),
        REFERENCE_ACTIVE,
    ]
    if version:
        where += " AND source_version_id = %s"
        params.append(version)
    return await scope.row(
        db,
        "SELECT id, source_workspace_id, source_asset_kind, source_asset_id,"
        " source_version_id, admission, source_contract_hash, revision"
        " FROM dfc_workspace_reference"
        f"{where}"
        " ORDER BY created_at, id LIMIT 1",
        tuple(params),
    )
