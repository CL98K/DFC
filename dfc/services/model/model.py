"""融合模型域：列表 / 详情 / 保存草稿（乐观锁）/ 单节点试算（契约 §8.3、§9.3、§6.1）。

数据级归属（架构设计 §9.6.5）：`dfc_model.owner` 存的是**账号**。

- `super`：全部模型；
- `auditor`：全部模型只读（写意图在路由层已被 `perm` 拒掉）；
- `normal`：自己的模型 + 自己所属业务空间里的模型，别人的模型 GET/PUT/preview 一律
  `404 model.not_found` —— 403 会告诉对方「这个 id 存在」，等于泄露他人模型清单。

可见性（契约 §9.9）：模型是**业务空间资产**，`owner` 只是归属人。判定口径是
「owner 本人 **或** 该 `workspace_id` 的 active 成员」，两者都不满足就当作不存在。

本模块**不感知 HTTP**：不 import tornado，只收普通参数 + 连接/用户 dict，抛 `ApiError`。
"""

from __future__ import annotations

import contextlib
import datetime as dt
import decimal
import json
import time
from typing import Any, Callable, NoReturn, Sequence

from psycopg import errors as pg_errors

from dfc.common import codec, fieldtype, timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.common.ids import new_id
from dfc.services.auth import audit as audit_service
from dfc.services.auth import perm
from dfc.services import asset_category
from dfc.services.model import io_tree
from dfc.services.model import shared as shared_contract
from dfc.services.workspace import reference as reference_guard
from dfc.services.workspace import scope as workspace_scope

#: 画布节点类型闭集（架构 §5.2，docs/design/数织云DFC架构设计.md:498-506）：
#: start（入口）| input（接入）| resource（资源）| vtable（虚拟表）| operator（算子）|
#: output（输出）| end（终点）。与 `dfc_model_node.node_type` 的 CHECK
#: `ck_model_node_type`（迁移 0069_model_node_type_closed_set）一致。
#: 旧闭集 start|source|structure|router|schema|transform|sink 已由 0069 定向映射为
#: start|input|vtable|operator|vtable|operator|output；`end` 不回填历史模型。
NODE_TYPES = ("start", "input", "resource", "vtable", "operator", "output", "end")

#: 画布连边的语义闭集（架构 §5.2 `docs/design/数织云DFC架构设计.md:484`、
#: §A.2 边表 DDL `:3205`）：stream（主链实线）| union（汇聚）| trigger（触发）|
#: table（资源节点指向虚拟表/算子的橙色虚线，只读整表依赖，不产块）。库侧 CHECK
#: `ck_model_edge_type` 由 0072_model_edge_type 建立；DTO 字段名沿用前端的 `kind`。
#: 旧实现的 source|structure|router|schema|transform|sink **不是**兼容输入（架构 `:3206`），
#: 传入即 `model.invalid_graph`。
EDGE_TYPES = ("stream", "union", "trigger", "table")

#: 连接矩阵（契约 :912「资源连线」、架构 :520-560）：`resource` 的出边只允许落到
#: 这些节点类型，且边的 `kind` 必须是 `table`——资源声明字段落成只读整表依赖，
#: 不占 DATA 块号、不算第二条 stream。vtable 与 operator 都按整表消费。
#: 与前端 `web/src/canvas/canvasKit.js` 的 `RESOURCE_OUT_TARGET_TYPES`
#: 必须逐项一致：服务端保存命中即 400 `model.invalid_graph`，画布拖线时提前拦。
RESOURCE_OUT_TARGET_TYPES: tuple[str, ...] = ("vtable", "operator")
DEFAULT_EDGE_TYPE = "stream"

#: 输入节点（input）的 spec 里**不许**出现的键：管道入口只声明第一层结构 + 测试样例，
#: 数据源/表名/SQL 属于 DAG 的源节点（架构 §5.2 `:508`、§5.3）。
INPUT_FORBIDDEN_SPEC_KEYS = (
    "datasource",
    "data_source",
    "source",
    "table",
    "table_name",
    "sql",
    "query",
    "dsn",
    "jdbc_url",
    "connector",
)

#: 兼容旧前端：这些类型专属字段会被折进 `spec`（契约 §9.3：不许平铺）
SPEC_KEYS = ("fields", "branches", "steps", "samples", "op", "params", "note")

#: `GET /models` 每项只允许这些键（列表不渲染画布）
#: 契约 §9.3：模型头 7 键 + 生产指针 3 键（未发布时 `current_version` /
#: `promoted_at` / `publication_operation_id` 均为 None）。
LIST_KEYS = (
    "id",
    "name",
    "version",
    "current_version",
    "promoted_at",
    "publication_operation_id",
    "status",
    "owner",
    "updated_at",
    "desc",
)

MAX_NAME = 64
MAX_DESC = 500
MAX_TITLE = 64
MAX_SUB = 200
MAX_NODES = 500
MAX_EDGES = 2000
PREVIEW_DEFAULT_LIMIT = 8
PREVIEW_MAX_LIMIT = 200

#: 请求体内联样例行（画布直传、只在本次请求的内存里用一次）的上限，
#: 与算子试算口径一致：`dfc/services/operator/operator.py` 的
#: `MAX_SAMPLE_ROWS` / `MAX_SAMPLE_BYTES`。
MAX_INLINE_SAMPLE_ROWS = 200
MAX_INLINE_SAMPLE_BYTES = 256 * 1024
#: 内联样例行可用的请求字段名：`sample_rows` 与算子试算同名，`rows` 与响应字段对齐。
INLINE_SAMPLE_FIELDS = ("sample_rows", "rows")

#: 视图坐标在契约里是**可选**的（§9.3 节点形状里的 `x/y/w/h` 只是展示位置，不是图结构）。
#: 缺省值必须稳定可复现（同一份请求每次得到同一组坐标，保存后回显就是存下的数），
#: 所以用固定值 + 按节点序号排一列，不用随机数，也不引入自动布局算法。
#: 取值与画布「新增节点」一致：宽 190、高 92，首列 x=40、y=80，列距 250。
VIEW_DEFAULT_SIZE = {"y": 80.0, "w": 190.0, "h": 92.0}
VIEW_X0 = 40.0
VIEW_COL_STEP = 250.0

#: 坐标键的客户词：报错时不能说 `x/w`（字段名不上屏）
VIEW_COORD_LABELS = {"x": "横坐标", "y": "纵坐标", "w": "宽度", "h": "高度"}

#: 字段声明的类型闭集（契约 §9.3 画布字段裁决 `docs/design/接口契约.md:914`、架构 §4.3.1
#: `docs/design/数织云DFC架构设计.md:527-537`）：七种标量 + 列表/对象两种中间结构。
#: 与 `_TYPE_ALIASES` 的六类运行期口径**刻意分开**：那里把 decimal 折成 float、date 折成
#: datetime；default 必须按声明类型校验，经浮点或时区隐式改型会吞掉精度与偏移。
FIELD_TYPES = (
    "string",
    "int",
    "float",
    "decimal",
    "bool",
    "date",
    "datetime",
    "list",
    "object",
)

#: 声明里的类型写法 → 上面九种（同义写法沿用 `_TYPE_ALIASES`，只把 decimal/date 拆出来）。
FIELD_TYPE_ALIASES: dict[str, str] = {
    "string": "string",
    "str": "string",
    "text": "string",
    "varchar": "string",
    "char": "string",
    "int": "int",
    "integer": "int",
    "bigint": "int",
    "smallint": "int",
    "long": "int",
    "float": "float",
    "double": "float",
    "number": "float",
    "decimal": "decimal",
    "numeric": "decimal",
    "bool": "bool",
    "boolean": "bool",
    "date": "date",
    "datetime": "datetime",
    "timestamp": "datetime",
    "time": "datetime",
    "json": "object",
    "object": "object",
    "map": "object",
    "array": "list",
    "list": "list",
}

#: 报错时列给客户的类型说法：不把英文 token 甩到页面上（`handler-conventions` §5）。
FIELD_TYPE_HINTS = "文本、整数、浮点、定精度十进制、布尔、日期、日期时间、列表、对象"

#: `default` 只接受这两种形状：`{present:false}` 与 `{present:true,value:<值>}`。
FIELD_DEFAULT_KEYS = ("present", "value")

#: 资源节点 spec 的统一形状（契约 :916）：资源、资源版本、摘要、别名。
RESOURCE_SPEC_KEYS = ("resource_id", "resource_version_id", "sha256", "alias")

#: 出现任意一个就说明这个资源节点「已经摆了引用」，必须按统一四键校验；一个都没有的
#: 资源节点是还没选资源（结构约束仍生效）。`:913` 的旧键一律定位拒绝、不双读/回填。
RESOURCE_REFERENCE_KEYS = RESOURCE_SPEC_KEYS + (
    "resource_kind",
    "datasource_id",
    "datasource_table",
    "resource_version",
)

#: 各节点类型 `spec` 的键闭集（契约 :913 输入/输出、:916 资源、:918 算子；架构
#: `docs/design/数织云DFC架构设计.md:495-530` 的节点分工）。闭集之外一律按
#: `common.bad_param` 定位拒绝、**不静默忽略**：新能力必须先改设计再接进闭集。
#: `note` 是画布备注（只展示），`params` 只留在开始节点作模型参数声明，都不授运行能力。
SPEC_KEYS_BY_TYPE: dict[str, tuple[str, ...]] = {
    "start": ("fields", "samples", "params", "note"),
    # 模型 I/O 走开放合同（架构 §4.2.1 :557-575、契约 :955-995）：输入收
    # `{structure,mapping,samples?}`、输出收 `{structure,mapping}`。旧扁平 `fields`
    # 与旧字段树 `fields[].children` 零兼容（裁决第 88 条第 8 项）：不提升、不双读、
    # 不回填，闭集直接拒并给定向说明（见 `SPEC_REMOVED_HINTS["fields"]`）。
    "input": io_tree.INPUT_SPEC_KEYS + ("note",),
    "vtable": ("fields", "columns", "pk_index", "cleaning", "source", "note"),
    "resource": RESOURCE_SPEC_KEYS,
    "operator": ("operator_ref", "param_bindings", "param_values", "branches", "note"),
    "output": io_tree.OUTPUT_SPEC_KEYS + ("note",),
    "end": ("note",),
}

#: 节点类型的中文说法，用在闭集报错里（不把英文 token 甩给客户）。
NODE_TYPE_LABELS = {
    "start": "开始节点",
    "input": "输入节点",
    "resource": "资源节点",
    "vtable": "虚拟表节点",
    "operator": "算子节点",
    "output": "输出节点",
    "end": "结束节点",
}

#: 已下线键的定向说明：比通用「不在闭集里」更能告诉客户怎么改。
SPEC_REMOVED_HINTS = {
    "transforms": "输入加工配置不再写入画布（Protobuf 解码尚未实现，见差异文档 §9.28.2）",
    "test_data": "测试样例请改用 samples",
    "sql_filter": "SQL 过滤属于 query 资源，请先把表物化为资源再引用版本",
    "datasource_id": "画布不再直读数据源表，请先把表物化为资源再引用版本",
    "fields": (
        "模型输入/输出改用 structure/mapping 声明（架构 §4.2.1）：旧 fields 及 "
        "fields[].children 不提升、不双读、不回填，请按新合同重建这一端的声明"
    ),
    "datasource_table": "画布不再直读数据源表，请先把表物化为资源再引用版本",
    "resource_kind": "请只写 resource_id/resource_version_id/sha256/alias",
    "resource_version": "请改用 resource_version_id 指定具体版本",
    "steps": "算子步骤请写在算子节点上",
}

#: 这些键由**专用**校验器负责报错（错误码/文案已对外），闭集不再重复拦，避免同一处
#: 违规命中两种码：资源旧键走 `_resource_spec_problems`，算子平铺 op 走
#: `flat_operator_problem`，输入节点的数据源键走 `_structure_problems` 的
#: `model.invalid_graph`。
SPEC_KEYS_CHECKED_ELSEWHERE: dict[str, tuple[str, ...]] = {
    "resource": ("resource_kind", "datasource_id", "datasource_table", "resource_version"),
    "operator": ("op", "op_version"),
    "input": INPUT_FORBIDDEN_SPEC_KEYS,
}

#: 资源版本 → 摘要与列名；保存时用来补齐 sha256、校验绑定字段存在。
_RESOURCE_VERSION_SQL = "SELECT resource_id, sha256, columns FROM dfc_resource_version WHERE id = %s"

#: 模型头查询：`_detail` / 发布门禁 / 乐观锁共用同一份列清单。
#: 生产指针（`current_version` / `promoted_at` / `publication_operation_id`）由
#: `publication.gate.promote` 写入，读路径必须一并带上（契约 §9.3）。
_HEAD_SQL = (
    "SELECT id, name, version, draft_revision, status, owner, descr, created_at, updated_at,"
    "       workspace_id, category_id, current_version, promoted_at, publication_operation_id,"
    "       deleted_at"
    "  FROM dfc_model WHERE id = %s"
)

Reader = Callable[..., Any]


# ----------------------------------------------------------------------
# 小工具
# ----------------------------------------------------------------------
def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _num(value: Any) -> int | float:
    """x/y/w/h 在库里是 REAL；整数就回整数，JSON 才好看（契约 §7.3 计数用整数）。"""
    number = float(value or 0.0)
    return int(number) if number.is_integer() else number


def _dt_text(value: Any) -> str | None:
    """TIMESTAMPTZ（如 `promoted_at`）→ 控制面时间字符串；响应体里不放 datetime 对象。

    迁移 0034 起 `dfc_model.created_at` / `updated_at` 也是 TIMESTAMPTZ，所以它们的
    读出值一律过本函数，保证契约里的 `YYYY-MM-DD HH:MM:SS` 形状不变。
    """
    if value is None or isinstance(value, str):
        return value
    return timeutil.fmt(value)


def _status_out(row: dict[str, Any]) -> str:
    """模型状态读侧归一化：没有线上指针的 ``published`` 一律当 ``draft``。

    构建成功只把版本推到 ``built``（`runtime/worker/build_consumer.py`），
    `status='published'` 与线上指针（`current_version` / `promoted_at` /
    `publication_operation_id`）由 `publication.gate.promote` 在同一事务里一起写
    （契约 §8.3 `:847`、§9.3 `:859`）。旧版 build_consumer 把构建成功写成
    ``published``，那些历史行 `status='published'` 但 `current_version` 仍为 NULL，
    直接回显会让列表宣称「已上线」而线上指针是空的。

    迁移 0024 只修了它之前的行，之后产生的脏行只能靠读侧兜底，所以这里不改库、
    不加迁移：只要没有线上指针，对外就报 ``draft``（此时也确实没有线上版本）。
    """
    status = str(row.get("status") or "draft")
    if status == "published" and not row.get("current_version"):
        return "draft"
    return status


def _unsafe_node_id(node_id: str) -> bool:
    """节点 id 是否会污染产物路径（B15，审计 §13 B15）。

    `dfc/build/compiler.py` 把算子节点 id 当 step_id，再拼成
    `schema/{step_id}.json` 落进冻结包；只要求「非空」时，带 `/`、反斜杠 或是 `..`
    的 id 能把文件写到产物根目录之外。这里在建模入口先拦，编译期与落盘期各有一道
    独立校验（纵深防御，不靠单点）。
    """
    if node_id in (".", ".."):
        return True
    return any(ch in node_id for ch in ("/", "\\", "\x00"))


def _invalid_graph(detail: str) -> NoReturn:
    """图结构非法（契约 §9.11 `model.invalid_graph`，400）。

    与 `common.bad_param` 的分界：**字段形状**问题（不是对象/数组、坐标不是数字、
    文本超长）仍走 `bad_param`，说的是「请求怎么写的」；**图结构**问题（节点 id 缺失或
    重复、节点类型不在白名单、边 id 重复、边指向不存在的节点）走本码，说的是
    「这张图不成立」。两者都是 400，前端按 `err` 分派提示。
    """
    raise ApiError("model.invalid_graph", f"模型图结构不合法：{detail}")


def _reader(target: Any) -> tuple[Reader, Reader]:
    """`Database` 与事务连接统一成 (fetch_one, fetch_all)。"""
    if hasattr(target, "fetch_all"):  # Database

        async def one(sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
            return await target.fetch_one(sql, params)

        async def all_(sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
            return await target.fetch_all(sql, params)

        return one, all_

    async def one(sql: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
        cursor = await target.execute(sql, params)
        return await cursor.fetchone()

    async def all_(sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        cursor = await target.execute(sql, params)
        return list(await cursor.fetchall())

    return one, all_


def can_view(user: dict[str, Any] | None, owner: Any) -> bool:
    """数据级归属判定：别人的模型对 normal 等于不存在。"""
    role = (user or {}).get("role")
    if role in ("super", "auditor"):
        return True
    return str(owner or "") == str((user or {}).get("account") or "")


async def visible_workspace_ids(db: Any, user: dict[str, Any] | None) -> set[str] | None:
    """当前账号的 active 成员空间集合；`None` 表示全局身份（`super` / `auditor`）。"""
    return await workspace_scope.member_workspace_ids(db, user)


def can_see(
    user: dict[str, Any] | None,
    row: dict[str, Any],
    workspace_ids: set[str] | None,
) -> bool:
    """模型可见性：owner 本人 **或** 所属空间的 active 成员（契约 §9.9）。

    模型是业务空间资产，空间成员可读可写；缺 `workspace_id` 的旧行不当作「全局共享」，
    仍然只有 owner 能看见。
    """
    if can_view(user, row.get("owner")):
        return True
    if workspace_ids is None:
        return True
    workspace_id = str(row.get("workspace_id") or "")
    return bool(workspace_id) and workspace_id in workspace_ids


def _conflict(current: int, expected: int) -> ApiError:
    """409 模板（契约 §3.2）：模型已被 %s 修改（当前 %s，你基于 %s）。

    `%s` 只写「另一个会话」——不暴露是谁改的（§6.1 不泄露他人身份）。
    """
    return ApiError(
        "model.version_conflict",
        f"模型已被另一个会话修改（当前 {current}，你基于 {expected}），请刷新后重试",
    )


def preview_rows(rows: list[list[Any]], limit: int) -> list[list[Any]]:
    """样例预览只回前 `limit` 行（默认 8）：预览是「样例」，不是全量校验。

    设计 `:9.28.3`：8 行可读性不能冒充 SQL 校验，预览阶段也不编译/执行任何写操作；
    行数截断只发生在这里，`total` 仍然报全部样例行数。
    """
    return list(rows[:limit])


def _parse_limit(raw: Any, default: int, cap: int, name: str) -> int:
    if raw is None:
        return default
    if not isinstance(raw, int) or isinstance(raw, bool) or raw <= 0:
        raise bad_param(name, "必须是正整数")
    return min(raw, cap)


def _asset_id_bytes(value: Any) -> bytes:
    """资产 id 的稳定字节序键（契约 :897：服务端一致字节序，不依赖数据库排序规则）。"""
    return str(value or "").encode("utf-8")


def _member_order_key(row: dict[str, Any]) -> tuple[int, float, bytes]:
    """成员组排序键（契约 :897）：`updated_at` 倒序、同时间按 id 字节序、无时间排组尾。

    `NULLS LAST` 与「无 updated_at」同义：先按是否有时间分档，再按时间倒序，最后按
    id 字节序打破并列。全量可见集合排好序之后才允许分页/计数。
    """
    updated = row.get("updated_at")
    if updated is None:
        return (1, 0.0, _asset_id_bytes(row.get("id")))
    stamp = updated.timestamp() if hasattr(updated, "timestamp") else 0.0
    return (0, -stamp, _asset_id_bytes(row.get("id")))


# ----------------------------------------------------------------------
# 读取
# ----------------------------------------------------------------------
async def list_models(
    db: Any,
    user: dict[str, Any],
    *,
    workspace_id: str | None = None,
    category_id: str | None = None,
) -> list[dict[str, Any]]:
    """`GET /models`：数组，每项是契约的 7 键 + 生产指针 3 键 + 归属 4 键，不含 nodes/edges。

    追加的 `workspace_id` / `category_id` / `category_name` / `revision` 供前端空间切换器
    与业务分类分组用；`revision` 取自 `dfc_model.draft_revision`，即
    `POST /assets/move` 的 `expected_revision` 取值。
    `workspace_id` 给了就按空间过滤；`category_id` 给了就按业务分类过滤。
    """
    conditions: list[str] = []
    params: list[Any] = []
    # 逻辑删除（契约 :932-940）：已删模型不进普通列表，也不占名字（部分唯一索引已按
    # `deleted_at IS NULL` 放行重名）。
    conditions.append("deleted_at IS NULL")
    if workspace_id:
        conditions.append("workspace_id = %s")
        params.append(workspace_id)
    if category_id:
        conditions.append("category_id = %s")
        params.append(category_id)
    where = f" WHERE {' AND '.join(conditions)}" if conditions else ""
    # 排序不在 SQL 做：契约 :897 要求先按可见性过滤再排序，且 id 用服务端一致字节序，
    # 不能依赖数据库本地化排序（`ORDER BY id` 受 collation 影响）。
    rows = await db.fetch_all(
        "SELECT id, name, version, current_version, promoted_at, publication_operation_id,"
        "       status, owner, created_at, updated_at, descr,"
        "       workspace_id, category_id, draft_revision"
        f"  FROM dfc_model{where}",
        tuple(params),
    )
    workspace_ids = await visible_workspace_ids(db, user)
    names = await asset_category.names_of(db, [row["category_id"] for row in rows])
    # 契约 :897：先过滤可见性，再排序。成员组按 updated_at 倒序、同时间按 id 字节序，
    # 无时间的排组尾；共享组随后、只按 id 字节序。total/分页都必须基于这个有序集合。
    visible_rows = [row for row in rows if can_see(user, row, workspace_ids)]
    visible_rows.sort(key=_member_order_key)
    members = [
        {
            "id": row["id"],
            "name": row["name"],
            "version": row["version"],
            "current_version": row["current_version"],
            "promoted_at": _dt_text(row["promoted_at"]),
            "publication_operation_id": row["publication_operation_id"],
            "status": _status_out(row),
            "owner": row["owner"],
            "created_at": _dt_text(row["created_at"]),
            "updated_at": _dt_text(row["updated_at"]),
            "desc": row["descr"],
            "workspace_id": row["workspace_id"],
            "category_id": row["category_id"],
            "category_name": names.get(str(row["category_id"]), ""),
            "revision": int(row["draft_revision"] or 0),
        }
        for row in visible_rows
    ]
    # 非成员发现：所属分类当前 shared=true 且存在已发布的不可变版本时，追加该版本的
    # 10 键安全契约投影（契约 §9.3 :896）。成员侧的 DTO 一个键都不变，共享项排在
    # 成员项之后、按 id 字节序，避免和 updated_at 排序混在一起。
    member_ids = {row["id"] for row in visible_rows}
    non_member_rows = [row for row in rows if row["id"] not in member_ids]
    if not non_member_rows:
        return members
    # 只对非成员行取共享投影：成员行即使分类 shared 也不得再以共享项重复出现。
    payloads = await shared_contract.shared_model_payloads(db, non_member_rows, user=user)
    shared_items = list(payloads.values())
    shared_items.sort(key=lambda item: _asset_id_bytes(item.get("id")))
    return members + shared_items


async def _category_name(one: Reader, category_id: Any) -> str:
    """业务分类名（详情回显用；分类名不存在时给空串，不掩盖头对象本身）。"""
    row = await one(
        "SELECT name FROM dfc_asset_classification WHERE id = %s", (category_id,)
    )
    return "" if row is None else str(row["name"])


async def _detail(one: Reader, all_: Reader, model_id: str) -> dict[str, Any]:
    """模型头 + nodes:[] + edges:[]。"""
    head = await one(_HEAD_SQL, (model_id,))
    if head is None or head.get("deleted_at") is not None:
        raise ApiError("model.not_found")
    node_rows = await all_(
        "SELECT node_id, node_type, title, sub, x, y, w, h, spec_json"
        "  FROM dfc_model_node WHERE model_id = %s ORDER BY node_id",
        (model_id,),
    )
    edge_rows = await all_(
        "SELECT edge_id, from_node, to_node, label, edge_type"
        "  FROM dfc_model_edge WHERE model_id = %s ORDER BY edge_id",
        (model_id,),
    )
    return {
        "id": head["id"],
        "name": head["name"],
        "version": head["version"],
        "status": _status_out(head),
        "owner": head["owner"],
        "created_at": _dt_text(head["created_at"]),
        "updated_at": _dt_text(head["updated_at"]),
        "desc": head["descr"],
        "draft_revision": int(head["draft_revision"]),
        "workspace_id": head["workspace_id"],
        "category_id": head["category_id"],
        "category_name": await _category_name(one, head["category_id"]),
        "current_version": head["current_version"],
        "promoted_at": _dt_text(head["promoted_at"]),
        "publication_operation_id": head["publication_operation_id"],
        "nodes": [_node_out(row) for row in node_rows],
        "edges": [
            {
                "id": row["edge_id"],
                "from": row["from_node"],
                "to": row["to_node"],
                "label": row["label"] or "",
                # 边语义闭集（架构 :484 / :3205）；0072 之前的历史行由 DEFAULT 落成 stream
                "kind": row.get("edge_type") or DEFAULT_EDGE_TYPE,
            }
            for row in edge_rows
        ],
    }


def _node_out(row: dict[str, Any]) -> dict[str, Any]:
    try:
        spec = json.loads(row["spec_json"] or "{}")
    except (TypeError, ValueError):
        spec = {}
    if not isinstance(spec, dict):
        spec = {}
    return {
        "id": row["node_id"],
        "type": row["node_type"],
        "title": row["title"] or "",
        "sub": row["sub"] or "",
        "x": _num(row["x"]),
        "y": _num(row["y"]),
        "w": _num(row["w"]),
        "h": _num(row["h"]),
        "spec": spec,
    }


async def get_model(db: Any, user: dict[str, Any], model_id: str) -> dict[str, Any]:
    """`GET /models/{id}`：详情（画布）。别人的模型 → 404。

    非成员（有 `model` 模块访问权但不是空间成员）在分类当前 `shared=true` 且存在
    已发布不可变版本时，拿到的是 10 键安全契约投影，而不是画布；其余情况一律
    `model.not_found`（不泄露存在性，契约 §9.3 `:900`）。
    """
    one, all_ = _reader(db)
    head = await one(_HEAD_SQL, (model_id,))
    if head is None or head.get("deleted_at") is not None:
        raise ApiError("model.not_found")
    if can_see(user, head, await visible_workspace_ids(db, user)):
        return await _detail(one, all_, model_id)
    payload = (await shared_contract.shared_model_payloads(db, [head], user=user)).get(str(model_id))
    if payload is None:
        raise ApiError("model.not_found")
    return payload


# ----------------------------------------------------------------------
# 保存草稿（乐观锁，契约 §6.1）
# ----------------------------------------------------------------------
def _parse_expected(body: dict[str, Any]) -> int:
    raw = body.get("expected_draft_revision")
    if raw is None:
        raise bad_param("expected_draft_revision", "缺少草稿版本号（整数，从详情接口的 draft_revision 取）")
    if not isinstance(raw, int) or isinstance(raw, bool) or raw <= 0:
        raise bad_param("expected_draft_revision", "必须是正整数")
    return int(raw)


def _parse_text(body: dict[str, Any], key: str, cap: int, label: str) -> str | None:
    if key not in body or body[key] is None:
        return None
    value = body[key]
    if not isinstance(value, str):
        raise bad_param(key, f"{label}必须是字符串")
    value = value.strip()
    if key == "name" and not value:
        raise bad_param("name", "模型名称不能为空")
    if len(value) > cap:
        raise bad_param(key, f"{label}不能超过 {cap} 个字符")
    return value


def _parse_node(index: int, raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise bad_param("nodes", f"第 {index} 个节点必须是对象")
    node_id = raw.get("id")
    if not isinstance(node_id, str) or not node_id.strip():
        _invalid_graph(f"第 {index} 个节点缺少 id")
    node_id = node_id.strip()
    if _unsafe_node_id(node_id):
        _invalid_graph(
            f"节点 id {node_id!r} 不能含路径分隔符，也不能是 `.` 或 `..`"
            "（节点 id 会作为 step 名进入冻结包的产物文件名）"
        )
    node_type = raw.get("type")
    if node_type not in NODE_TYPES:
        _invalid_graph(f"节点 {node_id} 的 type 不合法：{node_type!r}")
    title = raw.get("title") or ""
    sub = raw.get("sub") or ""
    if not isinstance(title, str) or not isinstance(sub, str):
        raise bad_param("nodes", f"节点 {node_id} 的 title/sub 必须是字符串")
    if len(title) > MAX_TITLE or len(sub) > MAX_SUB:
        raise bad_param("nodes", f"节点 {node_id} 的 title/sub 过长")
    coords: dict[str, float] = {}
    for key in ("x", "y", "w", "h"):
        raw_value = raw.get(key)
        if raw_value is None:
            # 契约 §9.3 里坐标是可选的：缺了就补稳定默认值，别拿 400 拦下整张画布。
            coords[key] = (
                VIEW_X0 + index * VIEW_COL_STEP if key == "x" else VIEW_DEFAULT_SIZE[key]
            )
            continue
        if not _is_number(raw_value):
            # 客户词：「横坐标 / 纵坐标 / 宽度 / 高度」，别把 x/w 这些字段名甩到页面上
            raise bad_param(
                f"节点 {title or node_id} 的位置", f"{VIEW_COORD_LABELS[key]}必须是数字"
            )
        coords[key] = float(raw_value)
    spec = raw.get("spec")
    if spec is None:
        spec = {}
    if not isinstance(spec, dict):
        raise bad_param("nodes", f"节点 {node_id} 的 spec 必须是对象")
    folded = dict(spec)
    for key in SPEC_KEYS:  # 兼容旧前端：类型专属字段折进 spec
        if key in raw and key not in folded:
            folded[key] = raw[key]
    _check_node_field_decls(node_id, title, node_type, folded)
    return {
        "node_id": node_id,
        "node_type": node_type,
        "title": title,
        "sub": sub,
        **coords,
        "spec_json": json.dumps(folded, ensure_ascii=False),
    }


def _parse_edges(raw_edges: Any, node_ids: set[str]) -> list[dict[str, Any]]:
    if not isinstance(raw_edges, list):
        raise bad_param("edges", "必须是数组")
    if len(raw_edges) > MAX_EDGES:
        raise bad_param("edges", f"边数不能超过 {MAX_EDGES}")
    edges: list[dict[str, Any]] = []
    seen: set[str] = set()
    for index, raw in enumerate(raw_edges):
        if not isinstance(raw, dict):
            raise bad_param("edges", f"第 {index} 条边必须是对象")
        edge_id = raw.get("id")
        if not isinstance(edge_id, str) or not edge_id.strip():
            _invalid_graph(f"第 {index} 条边缺少 id")
        edge_id = edge_id.strip()
        if edge_id in seen:
            _invalid_graph(f"边 id 重复：{edge_id}")
        seen.add(edge_id)
        source = raw.get("from") if raw.get("from") is not None else raw.get("from_node")
        target = raw.get("to") if raw.get("to") is not None else raw.get("to_node")
        for value, label in ((source, "起点"), (target, "终点")):
            if not isinstance(value, str) or not value.strip():
                raise bad_param("edges", f"边 {edge_id} 的{label}必须是节点 id")
            if value.strip() not in node_ids:
                _invalid_graph(f"边 {edge_id} 指向不存在的节点 {value.strip()}")
        label_text = raw.get("label") or ""
        if not isinstance(label_text, str):
            raise bad_param("edges", f"边 {edge_id} 的 label 必须是字符串")
        # 边语义：DTO/前端用 `kind`；也认库列名 `edge_type`。缺省 stream（主链实线）。
        # 闭集外的取值（含旧实现的 source|structure|router|schema|transform|sink）
        # 一律 `model.invalid_graph`，不做兼容映射（架构 :3206）。
        kind_raw = raw.get("kind")
        if kind_raw is None:
            kind_raw = raw.get("edge_type")
        if kind_raw is None:
            edge_kind = DEFAULT_EDGE_TYPE
        elif not isinstance(kind_raw, str):
            raise bad_param("edges", f"边 {edge_id} 的 kind 必须是字符串")
        else:
            edge_kind = kind_raw.strip() or DEFAULT_EDGE_TYPE
        if edge_kind not in EDGE_TYPES:
            _invalid_graph(
                f"边 {edge_id} 的 kind 不合法：{edge_kind!r}"
                f"（只能是 {'/'.join(EDGE_TYPES)}）"
            )
        edges.append(
            {
                "edge_id": edge_id,
                "from_node": source.strip(),
                "to_node": target.strip(),
                "label": label_text[:MAX_SUB],
                "edge_type": edge_kind,
            }
        )
    return edges


def _parse_optional_text(body: dict[str, Any], key: str) -> str | None:
    """可选归属字段（`workspace_id` / `category_id`）：缺失或空白 → None（不改归属）。"""
    raw = body.get(key)
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise bad_param(key, "必须是字符串")
    text = raw.strip()
    return text or None


async def _scope_target(
    source: Any,
    one: Reader,
    user: dict[str, Any],
    workspace_id: str | None,
    category_id: str | None,
    *,
    required: bool = False,
) -> tuple[bool, str | None, str | None]:
    """把请求里的 `workspace_id` / `category_id` 收敛成落库值（契约 §9.11）。

    返回 `(是否显式指定, workspace_id, category_id)`：

    - 两个都没给 → `required` 时 400（新建必须显式归属），否则 `(False, None, None)`；
    - 只给 `category_id` → 反查它所属的空间（分类不存在 → 404）；两个都给 → 核对是否
      属于同一空间（跨空间 → 400 `common.bad_param`），避免复合外键抛一个不可读的约束错；
    - 显式指定空间时要求当前账号是该空间的 active 成员（`super` 放行），与
      `POST /assets/move` 用同一套 `scope.assert_member`。
    """
    if workspace_id is None and category_id is None:
        if required:
            raise bad_param("workspace_id", "必须显式指定业务空间")
        return False, None, None
    if category_id is None:
        if required:
            raise bad_param(asset_category.FIELD, "必须指定业务分类")
    else:
        found = await one(
            "SELECT workspace_id FROM dfc_asset_classification WHERE id = %s",
            (category_id,),
        )
        if found is None:
            raise ApiError("category.not_found", "业务分类不存在")
        category_workspace = str(found["workspace_id"])
        if workspace_id is not None and workspace_id != category_workspace:
            raise bad_param(asset_category.FIELD, "业务分类不属于该业务空间")
        workspace_id = workspace_id or category_workspace
    if workspace_id is not None:
        await workspace_scope.assert_member(source, user, workspace_id, write=True)
    return True, workspace_id, category_id


def _parse_save_body(body: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(body, dict):
        raise bad_param("body", "请求体必须是 JSON 对象")
    payload: dict[str, Any] = {
        "expected": _parse_expected(body),
        "name": _parse_text(body, "name", MAX_NAME, "模型名称"),
        "desc": _parse_text(body, "desc", MAX_DESC, "模型说明"),
        "workspace_id": _parse_optional_text(body, "workspace_id"),
        "category_id": _parse_optional_text(body, "category_id"),
        "nodes": None,
        "edges_raw": None,
    }
    if "nodes" in body and body["nodes"] is not None:
        raw_nodes = body["nodes"]
        if not isinstance(raw_nodes, list):
            raise bad_param("nodes", "必须是数组")
        if len(raw_nodes) > MAX_NODES:
            raise bad_param("nodes", f"节点数不能超过 {MAX_NODES}")
        nodes = [_parse_node(index, raw) for index, raw in enumerate(raw_nodes)]
        ids = [node["node_id"] for node in nodes]
        if len(ids) != len(set(ids)):
            _invalid_graph("节点 id 必须唯一")
        if ids != sorted(ids):
            nodes.sort(key=lambda node: node["node_id"])
        payload["nodes"] = nodes
    if "edges" in body and body["edges"] is not None:
        payload["edges_raw"] = body["edges"]
    return payload


def _parse_create_body(body: dict[str, Any]) -> dict[str, Any]:
    """`POST /models` 的请求体：`{name!, desc?, nodes?, edges?}`（契约 §9.11 路由表已列该行）。

    `nodes` / `edges` 与 `PUT /models/{id}` 走同一套解析：形状问题 → `common.bad_param`，
    图结构问题（id 缺失或重复、type 不在闭集、边指向不存在的节点）→ `model.invalid_graph`
    （见 `_invalid_graph()`）。解析全部发生在开事务之前，所以这里报错时库里零残留。
    """
    if not isinstance(body, dict):
        raise bad_param("body", "请求体必须是 JSON 对象")
    name = _parse_text(body, "name", MAX_NAME, "模型名称")
    if not name:
        raise bad_param("name", "模型名称不能为空")
    payload: dict[str, Any] = {
        "name": name,
        "desc": _parse_text(body, "desc", MAX_DESC, "模型说明") or "",
        "workspace_id": _parse_optional_text(body, "workspace_id"),
        "category_id": _parse_optional_text(body, "category_id"),
        "nodes": None,
        "edges_raw": None,
    }
    if "nodes" in body and body["nodes"] is not None:
        raw_nodes = body["nodes"]
        if not isinstance(raw_nodes, list):
            raise bad_param("nodes", "必须是数组")
        if len(raw_nodes) > MAX_NODES:
            raise bad_param("nodes", f"节点数不能超过 {MAX_NODES}")
        nodes = [_parse_node(index, raw) for index, raw in enumerate(raw_nodes)]
        ids = [node["node_id"] for node in nodes]
        if len(ids) != len(set(ids)):
            _invalid_graph("节点 id 必须唯一")
        if ids != sorted(ids):
            nodes.sort(key=lambda node: node["node_id"])
        payload["nodes"] = nodes
    if "edges" in body and body["edges"] is not None:
        payload["edges_raw"] = body["edges"]
    return payload


def _unwrap_handle(handle: Any) -> Any:
    """取到能真正执行 SQL 的句柄。

    psycopg 的事务对象（`AsyncTransaction`）只有 `.connection`，没有 `execute/fetch_one`；
    新建模型既可能收到 `Database`、连接，也可能收到已经开着事务的句柄（幂等回调就是这种），
    统一在这里解包（与 `dfc/services/node/node.py:298` 同一写法）。
    """
    target = handle
    for _ in range(4):
        if hasattr(target, "execute") or hasattr(target, "fetch_one") or hasattr(target, "fetch_all"):
            return target
        inner = getattr(target, "connection", None)
        if inner is None:
            break
        target = inner
    return target


@contextlib.asynccontextmanager
async def _transaction(handle: Any) -> Any:
    """已有可用连接就直接用（沿用调用方事务），独立句柄（`Database`）就自己开一个事务。"""
    target = _unwrap_handle(handle)
    if hasattr(target, "transaction"):
        async with target.transaction() as conn:
            yield _unwrap_handle(conn)
    else:
        yield target


async def create_model(
    db: Any,
    user: dict[str, Any],
    body: dict[str, Any],
    *,
    ip: str | None = None,
) -> dict[str, Any]:
    """`POST /models`：新建模型草稿（201，返回完整模型对象，含 `draft_revision=1`）。"""
    payload = _parse_create_body(body)
    model_id = new_id("mdl_")
    now = timeutil.utcnow()
    nodes = payload["nodes"]
    node_ids = {node["node_id"] for node in nodes} if nodes is not None else set()
    edges = _parse_edges(payload["edges_raw"], node_ids) if payload["edges_raw"] is not None else None
    if edges is not None:
        # 契约 :912：resource→vtable/operator 是只读整表依赖，kind 一律落成 table。
        edges = _normalize_edge_kinds(
            edges, {node["node_id"]: node["node_type"] for node in nodes or ()}
        )
    async with _transaction(db) as conn:
        one, all_ = _reader(conn)
        # 契约 :919：资源摘要由客户端带上，服务端比对版本后持久化权威值
        await _pin_resource_sha256(conn, nodes)
        # 语义校验放在落库之前：图本身不合法就不建（D-127）。新建时 `nodes` 未带/为空
        # 表示「先建空草稿再画」，没有图可查完整性；一旦带了非空图就必须完整（契约 :912）。
        await _raise_graph_semantics(conn, nodes or [], edges or [], require_complete=bool(nodes))
        _, workspace_id, category_id = await _scope_target(
            conn, one, user, payload["workspace_id"], payload["category_id"], required=True
        )
        # 契约 :1689：跨空间资源必须持有指向**本模型空间**的精确版本引用；模型空间
        # 的引用不可转授（同空间资源不受影响，见 `_assert_resource_bindings`）。
        await _assert_resource_bindings(
            conn, one=one, workspace_id=workspace_id, nodes=nodes
        )
        try:
            await conn.execute(
                "INSERT INTO dfc_model"
                " (id, name, version, draft_revision, status, owner, descr, created_at, updated_at,"
                "  workspace_id, category_id)"
                " VALUES (%s, %s, 'v0', 1, 'draft', %s, %s, %s, %s, %s, %s)",
                (
                    model_id,
                    payload["name"],
                    str(user["account"]),
                    payload["desc"],
                    now,
                    now,
                    workspace_id,
                    category_id,
                ),
            )
        except pg_errors.UniqueViolation as exc:
            # 迁移 0034 的部分唯一索引：同一空间内未删除模型不得重名（契约 §9.11）
            raise ApiError("model.name_taken", f"模型名字「{payload['name']}」已存在") from exc
        for node in nodes or ():
            await conn.execute(
                "INSERT INTO dfc_model_node"
                " (model_id, node_id, node_type, title, sub, x, y, w, h, spec_json)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    model_id,
                    node["node_id"],
                    node["node_type"],
                    node["title"],
                    node["sub"],
                    node["x"],
                    node["y"],
                    node["w"],
                    node["h"],
                    node["spec_json"],
                ),
            )
        for edge in edges or ():
            await conn.execute(
                "INSERT INTO dfc_model_edge"
                " (model_id, edge_id, from_node, to_node, label, edge_type)"
                " VALUES (%s, %s, %s, %s, %s, %s)",
                (
                    model_id,
                    edge["edge_id"],
                    edge["from_node"],
                    edge["to_node"],
                    edge["label"],
                    edge.get("edge_type") or DEFAULT_EDGE_TYPE,
                ),
            )
        await audit_service.record_for(
            db=None,
            user=user,
            action="新建模型",
            target=model_id,
            ip=ip,
            conn=conn,
            # D-201 / D-189：一次新建只落一条审计，结构化快照只放「叫什么、画了多大」，
            # 整张图（节点 spec、样本行、边表）不进审计，避免把业务数据抄进只追加表。
            change_summary={
                "name": payload["name"],
                "node_count": len(nodes or ()),
                "edge_count": len(edges or ()),
            },
        )
        return await _detail(one, all_, model_id)


async def save_draft(
    db: Any,
    user: dict[str, Any],
    model_id: str,
    body: dict[str, Any],
    *,
    ip: str | None = None,
) -> dict[str, Any]:
    """`PUT /models/{id}`：保存草稿，成功返回完整模型对象（含新 draft_revision）。

    副作用：`status` 置 `draft`；已发布版本（`dfc_model_version`）不受影响。
    """
    payload = _parse_save_body(body)
    async with db.transaction() as conn:
        return await _save_draft_tx(conn, user, model_id, payload, ip=ip)


async def _save_draft_tx(
    conn: Any,
    user: dict[str, Any],
    model_id: str,
    payload: dict[str, Any],
    *,
    ip: str | None,
) -> dict[str, Any]:
    one, all_ = _reader(conn)
    expected = payload["expected"]
    head = await one(_HEAD_SQL + " FOR UPDATE", (model_id,))
    if (
        head is None
        or head.get("deleted_at") is not None
        or not can_see(user, head, await visible_workspace_ids(conn, user))
    ):
        raise ApiError("model.not_found")
    current = int(head["draft_revision"])
    if current != expected:
        raise _conflict(current, expected)

    nodes = payload["nodes"]
    # 契约 :919：资源摘要由客户端带上，服务端比对版本后持久化权威值
    await _pin_resource_sha256(conn, nodes)
    node_types: dict[str, str] = {}
    if nodes is None:
        existing = await all_(
            "SELECT node_id, node_type FROM dfc_model_node WHERE model_id = %s",
            (model_id,),
        )
        node_ids = {row["node_id"] for row in existing}
        node_types = {row["node_id"]: row["node_type"] for row in existing}
    else:
        node_ids = {node["node_id"] for node in nodes}
        node_types = {node["node_id"]: node["node_type"] for node in nodes}

    edges: list[dict[str, Any]] | None = None
    if payload["edges_raw"] is not None:
        # 契约 :912：资源连线一律 table；前端不写 kind 时不能按默认 stream 入库。
        edges = _normalize_edge_kinds(_parse_edges(payload["edges_raw"], node_ids), node_types)

    # 契约 :921「只改 name/desc 的 PUT 也按**合并后整图**校验」：请求没给节点或连线时
    # 从库里读当前画布补齐，校验对象始终是落库后的那一张图。D-127 的「只改名字不该被
    # 图上的历史遗留问题挡住」已被 :921 改成明确的反面：合并后仍不合法就该拒，否则一张
    # 历史脏图能靠改名/改说明继续保存下去。
    if nodes is not None:
        check_nodes: Sequence[dict[str, Any]] = nodes
    else:
        existing_nodes = await all_(
            "SELECT node_id, node_type, title, spec_json FROM dfc_model_node WHERE model_id = %s",
            (model_id,),
        )
        check_nodes = [
            {
                "id": row["node_id"],
                "type": row["node_type"],
                "title": row["title"],
                "spec_json": row["spec_json"],
            }
            for row in existing_nodes
        ]
    if edges is None:
        existing_edges = await all_(
            "SELECT edge_id, from_node, to_node, label, edge_type"
            "  FROM dfc_model_edge WHERE model_id = %s",
            (model_id,),
        )
        check_edges: Sequence[dict[str, Any]] = [
            {
                "id": row["edge_id"],
                "from": row["from_node"],
                "to": row["to_node"],
                "label": row["label"],
                "kind": row.get("edge_type") or DEFAULT_EDGE_TYPE,
            }
            for row in existing_edges
        ]
    else:
        check_edges = edges
    await _raise_graph_semantics(conn, check_nodes, check_edges)

    name = payload["name"] if payload["name"] is not None else head["name"]
    descr = payload["desc"] if payload["desc"] is not None else head["descr"]

    moved, target_ws, target_category = await _scope_target(
        conn, one, user, payload.get("workspace_id"), payload.get("category_id")
    )
    if moved:
        # 显式给空间/分类才改归属；分类列非空，没给就沿用原值
        workspace_id = target_ws or str(head["workspace_id"])
        category_id = target_category or head["category_id"]
    else:
        workspace_id, category_id = str(head["workspace_id"]), head["category_id"]

    # 契约 :1689：跨空间资源必须持有指向**本模型空间**的精确版本引用（模型可能刚
    # 被移动到别的空间，所以必须在归属定稿之后、落库之前判）。
    await _assert_resource_bindings(
        conn, one=one, workspace_id=workspace_id, nodes=check_nodes
    )

    try:
        cursor = await conn.execute(
            """
            UPDATE dfc_model
               SET name = %s, descr = %s, status = 'draft',
                   draft_revision = draft_revision + 1, updated_at = %s,
                   workspace_id = %s, category_id = %s
             WHERE id = %s AND draft_revision = %s
            """,
            (name, descr, timeutil.utcnow(), workspace_id, category_id, model_id, expected),
        )
    except pg_errors.UniqueViolation as exc:
        # 迁移 0034 的部分唯一索引：同一空间内未删除模型不得重名（契约 §9.11）
        raise ApiError("model.name_taken", f"模型名字「{name}」已存在") from exc
    if cursor.rowcount == 0:
        # 零行：区分「不存在 / 不可见」与「revision 冲突」
        latest = await one("SELECT draft_revision FROM dfc_model WHERE id = %s", (model_id,))
        if latest is None:
            raise ApiError("model.not_found")
        raise _conflict(int(latest["draft_revision"]), expected)

    if nodes is not None:
        await conn.execute("DELETE FROM dfc_model_node WHERE model_id = %s", (model_id,))
        for node in nodes:
            await conn.execute(
                "INSERT INTO dfc_model_node"
                " (model_id, node_id, node_type, title, sub, x, y, w, h, spec_json)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    model_id,
                    node["node_id"],
                    node["node_type"],
                    node["title"],
                    node["sub"],
                    node["x"],
                    node["y"],
                    node["w"],
                    node["h"],
                    node["spec_json"],
                ),
            )
    if edges is not None:
        await conn.execute("DELETE FROM dfc_model_edge WHERE model_id = %s", (model_id,))
        for edge in edges:
            await conn.execute(
                "INSERT INTO dfc_model_edge"
                " (model_id, edge_id, from_node, to_node, label, edge_type)"
                " VALUES (%s, %s, %s, %s, %s, %s)",
                (
                    model_id,
                    edge["edge_id"],
                    edge["from_node"],
                    edge["to_node"],
                    edge["label"],
                    edge.get("edge_type") or DEFAULT_EDGE_TYPE,
                ),
            )

    await audit_service.record_for(
        db=None,
        user=user,
        action="保存模型草稿",
        target=model_id,
        ip=ip,
        conn=conn,
    )
    return await _detail(one, all_, model_id)


#: 逻辑删除的「未完成构建/发布」口径（契约 :932-940 的 `model.busy`）。
#: 与 `publish._BLOCKING_VERSION_STATES` 同值：publish 在模块层 import 本模块，
#: 反向 import 会成环，所以这里重复一份**常量**；两边改动必须一起改。
_BLOCKING_VERSION_STATES = ("building", "grayscale")

#: `dfc_publication_operation.phase` 里尚未结束、或结果未知的阶段
#: （闭集见 base.sql 的 `ck_publication_phase`；`completed` / `failed` 是终态，不挡删除）。
_BUSY_OPERATION_PHASES = (
    "building",
    "awaiting_grayscale",
    "grayscale",
    "awaiting_confirmation",
    "ready",
    "unknown",
)

_DELETE_BUSY_OPERATION_SQL = (
    "SELECT id, phase FROM dfc_publication_operation"
    " WHERE asset_kind = 'model' AND asset_id = %s AND phase = ANY(%s)"
    " ORDER BY created_at DESC LIMIT 1"
)

_DELETE_BUSY_VERSION_SQL = (
    "SELECT version, status FROM dfc_model_version"
    " WHERE model_id = %s AND status = ANY(%s) LIMIT 1"
)


async def delete_model(
    db: Any,
    user: dict[str, Any],
    model_id: str,
    body: dict[str, Any],
    *,
    ip: str | None = None,
) -> None:
    """`DELETE /models/{id}`：逻辑删除（契约 §9.11 `:932-940`），成功 200 + `data=null`。

    授权两层（契约 §9.9.1）：先判可见性——不可见一律 **404** `model.not_found`，403 本身
    就是一条存在性泄露；再判该空间的 `model.delete` 动作——`super` 恒真，`auditor` 与
    没有该动作的成员 **403** `auth.forbidden`。`owner` 身份、`model.update`、共享只读都
    替代不了删除权限（不能用归属或写权限偷换动作）。

    落库只动两列：`deleted_at` 与 `draft_revision + 1`（其余字段、已发布版本行、快照、
    执行/共享历史都不动，契约要求它们按原冻结权限继续可读）。**不**新增
    `status=archived/deleted`：契约给了两处枚举却都禁改，语义由 `deleted_at` 承载。
    `dfc_model` 表没有 `deleted_by` 列，删的人记进审计的 `change_summary.deleted_by`
    （加列属于 schema 变更，本次不动库）。

    版本冲突与忙碌：`expected_draft_revision` 必须等于当前 `draft_revision`，否则 409
    `model.version_conflict`；有未结束/结果未知的构建、发布操作时 409 `model.busy`。
    """
    expected = _parse_expected(body)
    target = str(model_id or "").strip()
    if not target:
        raise ApiError("model.not_found")
    async with _transaction(db) as conn:
        one, all_ = _reader(conn)
        head = await one(_HEAD_SQL + " FOR UPDATE", (target,))
        if head is None or head.get("deleted_at") is not None:
            raise ApiError("model.not_found")
        if not can_see(user, head, await visible_workspace_ids(conn, user)):
            raise ApiError("model.not_found")
        perm.assert_space(user, head["workspace_id"], "model", "delete")
        current = int(head["draft_revision"])
        if current != expected:
            raise _conflict(current, expected)
        busy_operation = await one(
            _DELETE_BUSY_OPERATION_SQL, (target, list(_BUSY_OPERATION_PHASES))
        )
        if busy_operation is not None:
            raise ApiError("model.busy")
        busy_version = await one(
            _DELETE_BUSY_VERSION_SQL, (target, list(_BLOCKING_VERSION_STATES))
        )
        if busy_version is not None:
            raise ApiError("model.busy")
        now = timeutil.utcnow()
        cursor = await conn.execute(
            "UPDATE dfc_model"
            "   SET deleted_at = %s, updated_at = %s, draft_revision = draft_revision + 1"
            " WHERE id = %s AND draft_revision = %s AND deleted_at IS NULL",
            (now, now, target, expected),
        )
        if cursor.rowcount == 0:
            latest = await one(
                "SELECT draft_revision, deleted_at FROM dfc_model WHERE id = %s", (target,)
            )
            if latest is None or latest.get("deleted_at") is not None:
                raise ApiError("model.not_found")
            raise _conflict(int(latest["draft_revision"]), expected)
        await audit_service.record_for(
            db=None,
            user=user,
            action="删除模型",
            target=target,
            ip=ip,
            conn=conn,
            workspace_id=str(head["workspace_id"] or ""),
            target_kind="model",
            target_id=target,
            before_revision=expected,
            after_revision=expected + 1,
            change_summary={
                "name": head["name"],
                "status": _status_out(head),
                "deleted_by": str(user.get("id") or ""),
            },
        )


# ----------------------------------------------------------------------
# 图语义校验（D-127）：形状合法之后再看语义
#   保存草稿与发布前校验共用同一套规则；只把问题翻成中文交给上层，
#   由调用方决定包成保存错误还是发布门禁的检查项。
# ----------------------------------------------------------------------
_TYPE_ALIASES: dict[str, str] = {
    "string": "string",
    "str": "string",
    "text": "string",
    "varchar": "string",
    "char": "string",
    "int": "int",
    "integer": "int",
    "bigint": "int",
    "smallint": "int",
    "long": "int",
    "float": "float",
    "double": "float",
    "decimal": "float",
    "number": "float",
    "numeric": "float",
    "bool": "bool",
    "boolean": "bool",
    "datetime": "datetime",
    "date": "datetime",
    "timestamp": "datetime",
    "time": "datetime",
    "json": "json",
    "object": "json",
    "map": "json",
    "array": "json",
    "list": "json",
}

_OPERATOR_VERSION_SQL = (
    "SELECT v.version, v.form, v.rows_effect, v.params_json, v.status,"
    "       v.input_schema, v.output_schema,"
    "       (SELECT o.workspace_id FROM dfc_operator o WHERE o.op = v.op) AS workspace_id"
    "  FROM dfc_operator_version v WHERE v.op = %s AND v.version = %s"
)


def _base_type(text: Any) -> str:
    """把 schema 里的类型写法归一到六个基础类型；认不出就是 any。"""
    if not isinstance(text, str):
        return "any"
    token = text.strip().lower()
    for mark in ("(", "<", "["):
        index = token.find(mark)
        if index > 0:
            token = token[:index]
    return _TYPE_ALIASES.get(token.strip(), "any")


def _types_compatible(upstream: Any, downstream: Any) -> bool:
    """上游产出的类型能否直接喂给下游需要的类型。

    契约 `docs/design/接口契约.md:996` 把平台类型收成闭集（int/float/decimal(p,s)/
    string(n)/bool/date/datetime + 完整 list/object），**闭集里没有 `any`**，也不再
    「任一侧说不清就当兼容」：`_base_type` 认不出（含显式 `any`、缺 type、旧写法）
    返回 `any`，这种情况按**未声明**处理——调用方要报「没有可用的类型声明」，
    不能悄悄放行。旧行仍然原样可读（不迁移、不回填），但在新构建里不再因 `any`
    白拿一次兼容判定（契约 :997「旧非法声明……不因此获准用于新试算/发布/构建」）。
    """
    left = _base_type(upstream)
    right = _base_type(downstream)
    if left == "any" or right == "any":
        return False
    if left == right:
        return True
    # 整数可以当浮点用，反过来会丢精度
    return left == "int" and right == "float"


def _undeclared(text: Any) -> bool:
    """这一侧的声明是否「说不清」（`_base_type` 认不出 / 显式 any / 缺 type）。"""
    return _base_type(text) == "any"


# 类型说法给客户看时换成中文（`int`/`float` 是库里的写法，不该出现在提示里）
_TYPE_LABELS: dict[str, str] = {
    "string": "文本",
    "int": "整数",
    "float": "浮点",
    "bool": "布尔",
    "datetime": "时间",
    "json": "结构化数据",
    "any": "任意",
}


def _type_label(text: Any) -> str:
    return _TYPE_LABELS.get(_base_type(text), "任意")


# ----------------------------------------------------------------------
# 字段声明校验（契约 §9.3「画布字段与资源引用裁决」`docs/design/接口契约.md:914`、
# 架构 §4.3.1 `docs/design/数织云DFC架构设计.md:527-537`）
#
# 只做**形状与类型**校验：业务名称/key/index/default 都是保留声明，保存时能验真伪即可，
# 不得在这里把它们变成唯一约束、索引或 NULL 填充（契约原话「不得自动变成运行期约束」）。
# ----------------------------------------------------------------------
def _field_type_of(value: Any) -> str | None:
    """字段声明里的类型 → `FIELD_TYPES` 之一；认不出返回 None，由调用方拒绝。"""
    if not isinstance(value, str):
        return None
    token = value.strip().lower()
    for mark in ("(", "<", "["):
        index = token.find(mark)
        if index > 0:
            token = token[:index]
    return FIELD_TYPE_ALIASES.get(token.strip())


def _strict_datetime(text: str) -> dt.datetime | None:
    """按 C.4 的文本形状解析日期时间：只认带时分秒的写法，不补时区、不猜本地时区。"""
    if len(text) < 19 or text[10] not in " T" or text[13] != ":" or text[16] != ":":
        return None
    try:
        return dt.datetime.fromisoformat(text)
    except ValueError:
        return None


def _default_type_problem(kind: str, value: Any) -> str | None:
    """`default.value` 与声明类型是否匹配：返回客户可读说明，None 表示通过。"""
    if kind == "string":
        return None if isinstance(value, str) else "必须是文本"
    if kind == "int":
        if isinstance(value, bool) or not isinstance(value, int):
            return "必须是整数，不能写成带引号的文本"
        return None
    if kind == "float":
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return "必须是数字，不能写成带引号的文本"
        return None
    if kind == "decimal":
        # 定精度十进制：只收整数或十进制文本；浮点会丢精度，按契约不做隐式改型
        if isinstance(value, bool):
            return "必须是十进制数值"
        if isinstance(value, int):
            text = str(value)
        elif isinstance(value, str):
            text = value.strip()
        else:
            return "必须是十进制数值，不能是浮点数（会丢精度）"
        try:
            parsed = decimal.Decimal(text)
        except (decimal.InvalidOperation, ValueError):
            return "不是合法的十进制数"
        if not parsed.is_finite():
            return "不能是非有限的十进制数"
        try:
            canonical = codec.encode_value(parsed)
        except codec.CodecError:
            return "不能按规范 codec 表示"
        if text != canonical:
            return f"须按规范十进制写法写成 {canonical}"
        return None
    if kind == "bool":
        return None if isinstance(value, bool) else "必须是 true 或 false，不能写成文本或数字"
    if kind == "date":
        if not isinstance(value, str):
            return "必须是 YYYY-MM-DD 形式的文本"
        text = value.strip()
        if len(text) != 10 or text[4] != "-" or text[7] != "-":
            return "不是合法日期，须写成 YYYY-MM-DD"
        try:
            parsed_date = dt.date.fromisoformat(text)
        except ValueError:
            return "不是合法日期，须写成 YYYY-MM-DD"
        if codec.encode_value(parsed_date) != text:
            return f"须按规范日期写法写成 {codec.encode_value(parsed_date)}"
        return None
    if kind == "datetime":
        if not isinstance(value, str):
            return "必须是 YYYY-MM-DD HH:MM:SS 形式的文本"
        text = value.strip()
        parsed_time = _strict_datetime(text)
        if parsed_time is None:
            return "不是合法日期时间，须写成 YYYY-MM-DD HH:MM:SS"
        canonical = codec.encode_value(parsed_time)
        if text != canonical and text.replace("T", " ") != canonical:
            return f"须按规范日期时间写法写成 {canonical}（带时区先归一到 UTC）"
        return None
    if kind == "list":
        return None if isinstance(value, list) else "必须是数组"
    if kind == "object":
        return None if isinstance(value, dict) else "必须是对象"
    return None


def _default_problem(label: str, kind: str, nullable: bool, default: Any) -> str | None:
    """`default` 的三态校验：省略 / `{present:false}` / `{present:true,value:...}`。"""
    if not isinstance(default, dict):
        return f"{label}的默认值要写成说明有没有的两态对象，不能直接写值或用空文本表示未填"
    if set(default) - set(FIELD_DEFAULT_KEYS):
        return f"{label}的默认值只接受表示有没有与取值两项"
    present = default.get("present")
    if not isinstance(present, bool):
        return f"{label}的默认值必须先说明有没有（true 或 false）"
    if not present:
        if "value" in default:
            return f"{label}声明没有默认值时就不要再给取值"
        return None
    if "value" not in default:
        return f"{label}声明有默认值时必须给出取值"
    value = default["value"]
    if value is None:
        if nullable:
            return None
        return f"{label}不可为空，默认值不能取 null"
    problem = _default_type_problem(kind, value)
    return f"{label}的默认值{problem}" if problem else None


def _field_decls_problems(
    label: str, raw: Any, *, require_business_name: bool = True
) -> list[str]:
    """一组字段声明（`vtable.columns` / `input.fields` / `output.fields`）的问题列表。

    `label` 是给客户看的节点称呼（标题优先），错误要能定位到节点与字段。
    契约 §9.3（:915）：每个字段的 `name/business_name/type` 三项必填，不能拿
    `name` 回填业务名称；旧前端只写名字的 `["id","amount"]` 不再接受（:921 明确
    不因旧夹具放宽），必须补成对象声明。
    """
    if raw is None:
        return []
    fields = raw.get("fields") if isinstance(raw, dict) else raw
    if not isinstance(fields, list):
        return [f"{label}的字段声明必须是数组"]
    problems: list[str] = []
    for index, decl in enumerate(fields, 1):
        if not isinstance(decl, dict):
            problems.append(
                f"{label}的第 {index} 个字段要写成对象，含名称、业务名称和数据类型三项"
            )
            continue
        name = decl.get("name")
        if not isinstance(name, str) or not name.strip():
            problems.append(f"{label}的第 {index} 个字段还没有填物理名称")
            continue
        name = name.strip()
        field_label = f"{label}的字段「{name}」"
        if len(name) > MAX_TITLE:
            problems.append(f"{field_label}名称超过 {MAX_TITLE} 个字符")
        if "codec" in decl:
            # 契约 :914 末段：不新增任意 codec 编辑器，编码由声明类型与既有 codec 决定
            problems.append(f"{field_label}不支持单独指定编码方式，编码由声明类型与既有 codec 决定")
        kind = _field_type_of(decl.get("type"))
        if kind is None:
            problems.append(
                f"{field_label}的数据类型没填或不在支持范围（{FIELD_TYPE_HINTS}）"
            )
            continue
        business = decl.get("business_name")
        if business is None and not require_business_name:
            # 只读诊断（校验/发布）沿用既有口径：旧图缺业务名称不算错，
            # 但保存路径（契约 :921）必须拦下，见 require_business_name 的调用点。
            pass
        elif not isinstance(business, str) or not business.strip():
            # 契约 :915：业务名称必填，且不能用物理名称回填（:921 不放宽）
            problems.append(f"{field_label}的业务名称必填，不能用物理名称代替")
        elif len(business.strip()) > MAX_SUB:
            problems.append(f"{field_label}的业务名称超过 {MAX_SUB} 个字符")
        nullable = decl.get("nullable", True)
        if not isinstance(nullable, bool):
            # 字符串 "false" 不是假值：布尔属性必须是真布尔（契约 :914）
            problems.append(f"{field_label}的可空性必须是 true 或 false，不能写成文本")
            nullable = True
        for flag, word in (("key", "业务主键"), ("index", "关联索引")):
            if flag in decl and not isinstance(decl[flag], bool):
                problems.append(f"{field_label}的{word}必须是 true 或 false，不能写成文本")
        if "default" in decl:
            problem = _default_problem(field_label, kind, nullable, decl["default"])
            if problem:
                problems.append(problem)
        if "sample" in decl:
            # 字段样例只作说明（结构树节点属性），不参与类型校验；但必须是文本且不超长
            sample = decl["sample"]
            if not isinstance(sample, str):
                problems.append(f"{field_label}的字段样例必须是文本")
            elif len(sample.strip()) > MAX_SUB:
                problems.append(f"{field_label}的字段样例超过 {MAX_SUB} 个字符")
    return problems


def _spec_key_problems(label: str, node_type: str, spec: dict[str, Any]) -> list[str]:
    """节点 `spec` 的键闭集（契约 :913/:916/:918）。

    设计外键一律定位拒绝：保存时静默丢弃会让客户以为配置生效，冻结结果和画布不一致。
    已由专用校验器负责的键跳过（见 `SPEC_KEYS_CHECKED_ELSEWHERE`），保住既有错误码。
    """
    allowed = SPEC_KEYS_BY_TYPE.get(node_type, ())
    handled = SPEC_KEYS_CHECKED_ELSEWHERE.get(node_type, ())
    problems: list[str] = []
    for key in spec:
        if key in allowed or key in handled:
            continue
        hint = SPEC_REMOVED_HINTS.get(key)
        if hint is not None:
            problems.append(f"{label}的配置项「{key}」不再支持：{hint}")
            continue
        names = "、".join(allowed) if allowed else "无"
        problems.append(
            f"{label}的配置项「{key}」不在{NODE_TYPE_LABELS.get(node_type, '节点')}"
            f"的闭集里，只允许：{names}"
        )
    return problems


def _samples_problems(label: str, spec: dict[str, Any]) -> list[str]:
    """测试样例的形状（架构 :492、`:1060`：样例行只存字段值，不存数据源/表信息）。"""
    samples = spec.get("samples")
    if samples is None:
        return []
    if not isinstance(samples, list):
        return [f"{label}的测试样例应是一个列表，每项是一行「字段名→值」"]
    declared = {name for name, _kind in _declared_field_list(spec.get("fields"))}
    problems: list[str] = []
    for index, row in enumerate(samples, start=1):
        if not isinstance(row, dict):
            problems.append(f"{label}的第 {index} 行测试样例应是「字段名→值」的对象")
            continue
        if not declared:
            continue
        unknown = [key for key in row if key not in declared]
        if unknown:
            problems.append(f"{label}的第 {index} 行测试样例里有未声明的字段「{unknown[0]}」")
    return problems


def _merged_vtable_decls(spec: dict[str, Any]) -> list[Any]:
    """vtable 列声明并集：`fields` 优先，`columns` 补缺。

    vtable 的两个历史声明键都会被 `_field_decls_problems` 校验；主键/索引的
    key/index 投影必须按**并集**核对，否则只写在 `columns` 里的列能带着错误投影
    逃过保存门禁（接口契约 :1016「key/index 投影」）。
    """
    merged: list[Any] = []
    seen: set[str] = set()
    for key in ("fields", "columns"):
        raw = spec.get(key)
        if not isinstance(raw, list):
            continue
        for decl in raw:
            name = decl.get("name") if isinstance(decl, dict) else None
            if not isinstance(name, str) or not name or name in seen:
                continue
            seen.add(name)
            merged.append(decl)
    return merged


def _node_field_problems(
    node_id: str,
    title: Any,
    node_type: str,
    spec: dict[str, Any],
    *,
    require_business_name: bool = True,
    require_declaration: bool = True,
) -> list[str]:
    """按节点类型收集字段声明问题（形状与类型，不建唯一/索引约束）。

    两个调用点共用：解析本次提交的节点时（`_check_node_field_decls` 直接 400），
    以及合并后的整图校验（`_graph_semantics_problems`，PUT 仅改名也要拦旧坏图）。
    """
    label = (
        f"节点「{title.strip()}」"
        if isinstance(title, str) and title.strip()
        else f"节点 {node_id}"
    )
    problems: list[str] = []
    if node_type == "vtable":
        # vtable 的列声明有 fields/columns 两种历史键，两边都写时都要验
        problems.extend(
            _field_decls_problems(
                label, spec.get("columns"), require_business_name=require_business_name
            )
        )
        problems.extend(
            _field_decls_problems(
                label, spec.get("fields"), require_business_name=require_business_name
            )
        )
        # 主键/索引按接口契约 :1007-1050 的 dfc-vtable-index-v1 合同校验：列必须是
        # 已声明字段，key/index 布尔投影必须与主键组/二级索引组一致；旧形状
        # （columns/type/column）不迁移、不双读，`$primary` 保留值不许占用。
        from dfc.build import vtable_index as _vtable_index

        for item in _vtable_index.index_problems(spec, _merged_vtable_decls(spec)):
            problems.append(f"{label}的主键/索引：{item}")
    elif node_type == "start":
        # 源节点仍用行内字段声明（`fields` + 样例），它不属于模型开放 I/O 合同
        problems.extend(
            _field_decls_problems(
                label, spec.get("fields"), require_business_name=require_business_name
            )
        )
    # 闭集对所有节点类型一律先查：旧扁平 `fields`、旧 `fields[].children` 零兼容
    # （裁决第 88 条第 8 项），`SPEC_REMOVED_HINTS` 给出「改用 structure/mapping」的说明。
    problems.extend(_spec_key_problems(label, node_type, spec))
    if node_type == "input":
        problems.extend(
            io_tree.input_spec_problems(
                spec,
                node_id=node_id,
                title=title,
                require_declaration=require_declaration,
            )
        )
    elif node_type == "output":
        problems.extend(
            io_tree.output_spec_problems(
                spec,
                node_id=node_id,
                title=title,
                require_declaration=require_declaration,
            )
        )
    if node_type == "start":
        problems.extend(_samples_problems(label, spec))
    return problems


def _check_node_field_decls(
    node_id: str, title: str, node_type: str, spec: dict[str, Any]
) -> None:
    """按节点类型校验本次提交的字段声明：命中即 `bad_param("nodes", ...)`。

    这是**保存**路径（单节点提交/PUT 合并），所以未声明的 I/O 节点照样放过，发布受理
    的完整性由 `publication.gate` 那一侧要求。
    """
    problems = _node_field_problems(
        node_id, title, node_type, spec, require_declaration=False
    )
    if problems:
        raise bad_param("nodes", problems[0])


def _declared_field_list(raw: Any) -> list[tuple[str, str]]:
    """节点上的字段/列声明 → (名称, 类型)：兼容对象数组与旧前端的纯名称数组。"""
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return []
    if isinstance(raw, dict):
        raw = raw.get("fields")
    if not isinstance(raw, list):
        return []
    declared: list[tuple[str, str]] = []
    for item in raw:
        if isinstance(item, str):
            if item.strip():
                declared.append((item.strip(), "any"))
            continue
        if not isinstance(item, dict):
            continue
        name = item.get("name")
        if isinstance(name, str) and name.strip():
            declared.append((name.strip(), str(item.get("type") or "any")))
    return declared


def _normalized_type(value: Any) -> str:
    """声明里的类型写法 → 九种基础类型之一；认不出就保留原样（空值返回空串）。"""
    if value in (None, ""):
        return ""
    kind = _field_type_of(value)
    return kind if kind is not None else str(value)


def _spec_declared_fields(spec: dict[str, Any]) -> list[tuple[str, str]]:
    """节点声明的输出字段：先看 `fields`，再看 vtable 的 `columns`（契约 :916）。

    模型输入/输出没有 `fields`：它们的列名在 `mapping.bindings[].column` 里，
    类型取 `structure` 同名列（table 结构），取不到就是 `any`。
    """
    fields = _declared_field_list(spec.get("fields"))
    if fields:
        return fields
    columns = _declared_field_list(spec.get("columns"))
    if columns:
        return columns
    structure = spec.get("structure")
    typed: dict[str, str] = {}
    if isinstance(structure, dict) and isinstance(structure.get("fields"), list):
        for item in structure["fields"]:
            if isinstance(item, dict) and isinstance(item.get("name"), str):
                typed[item["name"]] = str(item.get("type") or "any")
    return [
        (name, typed.get(name, "any")) for name in io_tree.mapping_columns(spec)
    ]


def _declared_fields(raw: Any) -> list[tuple[str, str]]:
    """把 schema（`{"fields": [...]}`、数组或 JSON 文本）读成 (字段名, 类型) 列表。"""
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return []
    fields = raw.get("fields") if isinstance(raw, dict) else raw
    if not isinstance(fields, list):
        return []
    declared: list[tuple[str, str]] = []
    for field in fields:
        if not isinstance(field, dict):
            continue
        name = field.get("name")
        if not isinstance(name, str) or not name:
            continue
        declared.append((name, str(field.get("type") or "any")))
    return declared


def _declared_field_specs(raw: Any) -> dict[str, dict[str, Any]]:
    """schema → {字段名: 原始声明}：控件 / 选项 / 可空性都在这份声明里。"""
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return {}
    fields = raw.get("fields") if isinstance(raw, dict) else raw
    if not isinstance(fields, list):
        return {}
    specs: dict[str, dict[str, Any]] = {}
    for field in fields:
        if not isinstance(field, dict):
            continue
        name = field.get("name")
        if isinstance(name, str) and name:
            specs[name] = field
    return specs


def _field_control(spec: dict[str, Any]) -> str:
    """控件口径：省略按冻结规范化规则当 input（契约 :995），不回填旧版本。"""
    control = spec.get("control")
    return control if control in fieldtype.CONTROLS else "input"


def _closed_set_problems(row: dict[str, Any], op: str, pinned: int) -> list[str]:
    """引用的算子版本声明是否落在 C.4 类型闭集里。

    只查**客户算子**：内置 9 原语 + 64 DCG 的声明是播种数据（含 `any`/`json`），属于
    平台自带合同的内部写法，不该被「客户写路径」的闭集规则反向否掉（见差异文档）。
    内置算子在上面的 resolved 循环里已经 `continue` 掉，不会走到这里。
    """
    problems: list[str] = []
    for label, key in (("入参", "input_schema"), ("出参", "output_schema")):
        for name, kind in _declared_fields(row[key]):
            try:
                fieldtype.parse_type(kind)
            except fieldtype.TypeSpecError as exc:
                problems.append(
                    f"算子 {op} 第 {pinned} 版的{label}字段 {name} 类型不合规：{exc}"
                )
    return problems


def _params_declared(raw: Any) -> dict[str, Any]:
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return {}
    if not isinstance(raw, dict):
        return {}
    # DCG 内置算子的 params_json 是「form + call_spec」封装，参数名在 call_spec.parameters
    # 里（number/…），而节点绑定按**入参名**（value/…）保存（契约 :918）。
    # 两套名字都要认：绑定查 input_schema 入参名，固定值查这里声明的调用参数。
    call_spec = raw.get("call_spec")
    if isinstance(call_spec, dict):
        params = call_spec.get("parameters")
        out: dict[str, Any] = {}
        if isinstance(params, list):
            for item in params:
                if isinstance(item, dict) and isinstance(item.get("name"), str) and item["name"]:
                    out[item["name"]] = item
        return out
    return raw


def _param_type(decl: Any) -> Any:
    if isinstance(decl, dict):
        if decl.get("type") is not None:
            return decl.get("type")
        nested = decl.get("schema")
        if isinstance(nested, dict) and nested.get("type") is not None:
            return nested.get("type")
    return None


def _version_number(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, str):
        text = value.strip().lower()
        if text.startswith("v"):
            text = text[1:]
        if text.isdigit():
            return int(text)
    return None


def _node_id_of(node: dict[str, Any]) -> str | None:
    value = node.get("id")
    if not isinstance(value, str) or not value:
        value = node.get("node_id")
    return value if isinstance(value, str) and value else None


def _node_spec_of(node: dict[str, Any]) -> dict[str, Any]:
    spec = node.get("spec")
    if isinstance(spec, dict):
        return spec
    raw = node.get("spec_json")
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except ValueError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _edge_id_of(edge: dict[str, Any]) -> str | None:
    value = edge.get("id")
    if not isinstance(value, str) or not value:
        value = edge.get("edge_id")
    return value if isinstance(value, str) and value else None


def _node_type_of(node: dict[str, Any]) -> str:
    """节点类型：请求体里是 `type`，从库里重建的字典是 `node_type`（见 `model.py` 两处 INSERT）。"""
    value = node.get("type")
    if not isinstance(value, str) or not value:
        value = node.get("node_type")
    return value if isinstance(value, str) else ""


def _edge_head_of(edge: dict[str, Any]) -> str | None:
    value = edge.get("from")
    if not isinstance(value, str) or not value:
        value = edge.get("from_node")
    return value if isinstance(value, str) and value else None


def _edge_tail_of(edge: dict[str, Any]) -> str | None:
    value = edge.get("to")
    if not isinstance(value, str) or not value:
        value = edge.get("to_node")
    return value if isinstance(value, str) and value else None


def _edge_kind_of(edge: dict[str, Any]) -> str:
    """边的语义 kind：请求体里是 `kind`，从库里重建的字典是 `edge_type`（列名）。"""
    value = edge.get("kind")
    if not isinstance(value, str) or not value:
        value = edge.get("edge_type")
    if not isinstance(value, str) or not value:
        return DEFAULT_EDGE_TYPE
    return value


def _normalize_edge_kinds(
    edges: Sequence[dict[str, Any]], node_types: dict[str, str]
) -> list[dict[str, Any]]:
    """保存时按**出边源节点类型**规范化 kind（契约 :912「资源连线」）。

    `resource` 引出的边一律落成 `table`：前端保存时常常不写 kind（请求体里没有，
    `_parse_edges` 会按默认 `stream` 填），资源边若按 stream 入库就会被当成第二条
    流，绕过「同 step 内不做两条流 join」的限制。其余源节点保持请求里的 kind，
    显式写的 `union` / `trigger` 不在这里改写。
    """
    normalized: list[dict[str, Any]] = []
    for edge in edges:
        head = _edge_head_of(edge)
        if head is not None and node_types.get(head) == "resource":
            edge = {**edge, "edge_type": "table"}
        normalized.append(edge)
    return normalized


def _edge_label_of(edge: dict[str, Any]) -> str:
    label = edge.get("label")
    return label if isinstance(label, str) else ""


#: 旧版把算子与版本平铺在 `spec` 上的键（接口契约 :915 / :919）：只用于拒绝，不参与读取。
FLAT_OPERATOR_KEYS = ("op", "op_version")


def flat_operator_problem(spec: dict[str, Any], label: str) -> str | None:
    """旧 flat `op`/`op_version` 一律拒绝（接口契约 :915）。

    无论单独出现还是与 `operator_ref` 并存都拒绝：并存时若只取 `operator_ref`，
    客户端会以为平铺键也生效，两份值可能指向不同版本，冻结结果就和画布上看到的不同。
    """
    for key in FLAT_OPERATOR_KEYS:
        if key in spec:
            return (
                f"算子节点「{label}」的旧键 {key} 已不再支持，"
                "请在 spec.operator_ref 里写 {op, version}"
            )
    return None


def _operator_pin(spec: dict[str, Any]) -> tuple[str, int | None] | None:
    """节点钉住的算子与版本：只认 `operator_ref={op,version}`（接口契约 :919）。"""
    ref = spec.get("operator_ref")
    if not isinstance(ref, dict):
        return None
    op = ref.get("op")
    if not isinstance(op, str) or not op.strip():
        return None
    return op.strip(), _version_number(ref.get("version"))


def operator_pin(spec: dict[str, Any]) -> tuple[str, int | None] | None:
    """节点钉住的算子与版本（契约 §9.3：`operator_ref={op,version}` 是规范形状）。

    保存校验、试算、发布冻结、发布门禁（`publication.gate`）必须用**同一个**解析结果，
    否则一处认 `operator_ref`、另一处只认平铺 `op`，带 `operator_ref` 的节点就会被
    整段跳过：既不校验算子是否已发布，也不冻结版本与代码指纹。
    """
    return _operator_pin(spec)

#: 运行期是否已经有 lookup 的维表解析器与真实索引接线（`C.2.4.3` / 架构 :318）。
#:
#: 现状（2026-12-08）：D2 的**代码链路**已落地——发布受理走
#: `dfc/build/lookup_bindings.py:collect` 物化唯一索引并写八键 `lookup_bindings`，
#: `dfc/build/compiler.py` 把它纳入 manifest/`package_id`，`dfc/services/release/release.py`
#: 派生九键 `resources`，`dfc/services/publication/gate.py` 投影进发布快照，
#: `dfc/runtime/worker/placement.py:build_plan` 填四键 `lookup_pins`，
#: `dfc/runtime/worker/child.py:107` 注入 `worker_lookup.BlockingLookupBridge`。
#: 但差异文档 §8 D2 明确要求「全链证据完整前保持 False」：build→manifest→
#: release.resources→execution→placement→StepPlan→runner/resolver 的生产写入、同版本多
#: 绑定、跨 step 隔离、缺绑定/摘要不符拒绝与重启恢复尚未整体取证。故仍置 False，
#: 由设计在证据齐备后裁定翻转；缺 pin 时放置期按 `lookup_unfrozen` 拒绝，不降级空表。
LOOKUP_RESOLVER_WIRED = False

_LOOKUP_KEYS = ("base", "table", "key")


def _frozen_resource_names(nodes: Sequence[dict[str, Any]]) -> dict[str, bool]:
    """画布上资源节点的可引用名（节点编号或 `alias`）→ 是否已冻结到精确版本。"""
    names: dict[str, bool] = {}
    for node in nodes or ():
        if not isinstance(node, dict) or _node_type_of(node) != "resource":
            continue
        spec = _node_spec_of(node)
        frozen = bool(str(spec.get("resource_id") or "").strip()) and bool(
            str(spec.get("resource_version_id") or "").strip()
        )
        node_id = _node_id_of(node)
        if isinstance(node_id, str) and node_id.strip():
            names[node_id.strip()] = frozen
        alias = spec.get("alias")
        if isinstance(alias, str) and alias.strip():
            names[alias.strip()] = frozen
    return names


def _strings_in(value: Any) -> list[str]:
    """深度取一段 spec 里所有字符串（表达式可能藏在 `param_values`/`branches`/`default`）。"""
    found: list[str] = []
    stack = [value]
    while stack:
        current = stack.pop()
        if isinstance(current, str):
            found.append(current)
        elif isinstance(current, dict):
            stack.extend(current.values())
        elif isinstance(current, (list, tuple)):
            stack.extend(current)
    return found


def _label_of(node: dict[str, Any]) -> str:
    title = node.get("title") if isinstance(node, dict) else None
    if isinstance(title, str) and title.strip():
        return title.strip()
    return _node_id_of(node) or "未知节点"


def lookup_gate_problems(
    nodes: Sequence[dict[str, Any]], *, resolver_wired: bool | None = None
) -> list[str]:
    """发布/受理前的 lookup 能力门禁：返回中文问题列表，空表示没有 lookup 或已具备能力。

    覆盖两处（架构 :318「不能只检查算子名称而漏掉嵌套表达式」）：

    * 节点的 `operator_ref.op == "lookup"`：核 `base`/`table`/`key` 完整、`base` 指向画布上
      已冻结到精确版本的资源节点；
    * 任意节点 spec 里表达式出现的 `$lookup(`：核运行期能力已接线。

    能力没接线（`LOOKUP_RESOLVER_WIRED=False`）时一律拒绝，**不降级为空维表**。
    """
    wired = LOOKUP_RESOLVER_WIRED if resolver_wired is None else bool(resolver_wired)
    names = _frozen_resource_names(nodes)
    problems: list[str] = []
    capability = (
        "需要维表解析器与真实索引，当前发布版还没有接线；按「lookup 支持范围不降级」"
        "在这里拒绝，不降级为空维表或无匹配（C.2.4.3）"
    )
    for node in nodes or ():
        if not isinstance(node, dict):
            continue
        spec = _node_spec_of(node)
        pin = _operator_pin(spec)
        label = _label_of(node)
        if pin is not None and pin[0] == "lookup":
            values = spec.get("param_values")
            values = values if isinstance(values, dict) else {}
            missing = [
                key
                for key in _LOOKUP_KEYS
                if not str(values.get(key) or "").strip()
            ]
            base = str(values.get("base") or "").strip()
            if missing:
                problems.append(
                    f"节点「{label}」的 lookup 配置不完整：缺少 {'/'.join(missing)}"
                )
            elif not wired:
                problems.append(f"节点「{label}」的 lookup {capability}")
            elif base not in names:
                problems.append(
                    f"节点「{label}」的 lookup 绑定的维表资源（base={base}）不在画布上，"
                    "也没有选定资源版本"
                )
            elif not names[base]:
                problems.append(
                    f"节点「{label}」的 lookup 绑定的资源「{base}」还没有冻结到精确版本，"
                    "不能发布"
                )
            continue
        if not wired and any("$lookup(" in text for text in _strings_in(spec)):
            problems.append(f"节点「{label}」的表达式里用了 $lookup，{capability}")
    return problems


def lookup_gate_problem(
    nodes: Sequence[dict[str, Any]], *, resolver_wired: bool | None = None
) -> str | None:
    """门禁的单行说法（发布受理与发布预检共用），没有问题时返回 None。"""
    problems = lookup_gate_problems(nodes, resolver_wired=resolver_wired)
    return "；".join(problems[:3]) if problems else None


def _has_cycle(node_ids: Sequence[str], edges: Sequence[dict[str, Any]]) -> bool:
    out: dict[str, list[str]] = {node_id: [] for node_id in node_ids}
    indegree = {node_id: 0 for node_id in node_ids}
    for edge in edges:
        head, tail = _edge_head_of(edge), _edge_tail_of(edge)
        if head in indegree and tail in indegree:
            out[head].append(tail)
            indegree[tail] += 1
    queue = [node_id for node_id, count in indegree.items() if count == 0]
    visited = 0
    while queue:
        current = queue.pop(0)
        visited += 1
        for nxt in out[current]:
            indegree[nxt] -= 1
            if indegree[nxt] == 0:
                queue.append(nxt)
    return visited != len(indegree)


def _upstream_ids(node_id: str, upstream: dict[str, list[str]]) -> set[str]:
    """沿入边向上游走一圈，拿到所有能给它供数的节点 id。"""
    seen: set[str] = set()
    queue = list(upstream.get(node_id, []))
    while queue:
        current = queue.pop(0)
        if current in seen:
            continue
        seen.add(current)
        queue.extend(upstream.get(current, []))
    return seen


def _structure_problems(
    nodes: Sequence[dict[str, Any]], edges: Sequence[dict[str, Any]]
) -> list[str]:
    """画布结构不变量（架构 §5.2，docs/design/数织云DFC架构设计.md:498-506）。

    与 `_graph_semantics_problems` 的分工：这里只看**节点类型与连线形状**（不查库、
    不碰算子版本），命中即以 `model.invalid_graph` 拒绝；语义问题仍走原来的中文提示。

    六条不变量（架构 §5.2 四条 + 资源入边/输入禁项/算子流三条形状规则，其中环检测
    与第 4 条合并）：
      1) `start` / `input` / `end` / `output` 的数量不在这里判：保存门禁要求
         「恰好一个开始/输入/结束、至少一个输出」，由 `_raise_required_nodes`
         以 400 `common.bad_param`（`data` 定位节点）拒绝，见契约 :912；发布门禁
         另由 `publish._canvas_problem` 复核同一规则。这里只看连线形状；
      2) 有 `start` 时，它的出边数必须等于 1 + `resource` 节点数（资源节点由 start
         引出的那条线之外各自再接一条到虚拟表/算子）；
      3) `resource` 节点的出边只允许连 `RESOURCE_OUT_TARGET_TYPES` 里的类型
         （`vtable` 或 `operator`：资源声明字段必须落成只读整表依赖），且边的
         `kind` 必须是 `table`——把资源边写成 stream 会绕过「同 step 不做两条流
         join」的限制（契约 :912）；与画布 `web/src/canvas/canvasKit.js` 的
         `RESOURCE_OUT_TARGET_TYPES` 同矩阵；
      4) 不回边：环检测沿用 `_has_cycle`（在 `_graph_semantics_problems` 里已覆盖）；
      5) `resource` 节点的入边只能来自 `start`（架构 :510「资源节点除了开始节点没有
         别的入边来源」），且 `input` 节点的 spec 里不许出现数据源/表名/SQL
         （架构 :508「不配数据源、表名、SQL——那些在 DAG 源节点上（§5.3）」）；
      6) 算子的 stream 入边最多一条：`table` 入边是资源节点的只读整表依赖，
         不计入流（契约 :912）。多条 stream 在编译期仍由 `multi_chain` 拒绝，
         这里提前给出保存期提示。
    """
    problems: list[str] = []
    kinds: dict[str, str] = {}
    for node in nodes:
        node_id = _node_id_of(node)
        if node_id is None:
            continue
        kinds[node_id] = _node_type_of(node)

    # 出边存 `(tail, kind)`：资源边必须是 table，形状错误要能指向边语义。
    out_edges: dict[str, list[tuple[str, str]]] = {}
    in_edges: dict[str, list[str]] = {}
    for edge in edges:
        head, tail = _edge_head_of(edge), _edge_tail_of(edge)
        if head is None or tail is None:
            continue
        out_edges.setdefault(head, []).append((tail, _edge_kind_of(edge)))
        in_edges.setdefault(tail, []).append(head)

    resources = [node_id for node_id, kind in kinds.items() if kind == "resource"]
    starts = [node_id for node_id, kind in kinds.items() if kind == "start"]
    # 出边数只在「恰好一个 start」时判：0 个 / 多个 start 是数量问题，交给
    # `_required_node_problems` 用 common.bad_param 定位，别让它被形状错误码盖住。
    if len(starts) == 1:
        start_id = starts[0]
        expected = 1 + len(resources)
        actual = len(out_edges.get(start_id, []))
        if actual != expected:
            problems.append(
                f"入口节点「{start_id}」出边应为 {expected} 条，现有 {actual} 条；"
                "资源节点各连一条到虚拟表或算子"
            )

    for node_id in resources:
        for tail, edge_kind in out_edges.get(node_id, []):
            kind = kinds.get(tail, "")
            if kind not in RESOURCE_OUT_TARGET_TYPES:
                problems.append(
                    f"资源节点「{node_id}」只能连到虚拟表或算子，不能连「{tail}」"
                )
            elif edge_kind != "table":
                problems.append(
                    f"资源节点「{node_id}」到「{tail}」的连线必须是 table 依赖，"
                    f"不能计作「{edge_kind}」流"
                )

    # 5a) 资源节点的入边只能来自 start（架构 :510）。放在既有四条之后，保证错误文案
    #     的先后与既有断言一致（既有文案优先命中）。
    for node_id in resources:
        for head in in_edges.get(node_id, []):
            head_kind = kinds.get(head, "")
            if head_kind != "start":
                problems.append(
                    f"资源节点「{node_id}」的入边来自「{head}」，只能由开始节点引出"
                )

    # 6) 算子的 stream 入边只能有一条（契约 :912「算子入边」：1 条 stream + 0..N 条
    #    table）。table 入边来自资源节点，是只读整表依赖，不参与算子链，因此**不**
    #    计入流；若把 table 也算进来，resource→operator 会被误判成两条流。
    #    资源节点来的边即使被写成 stream 也不在这里重复计数：上一条不变量已经
    #    明确报了「必须是 table 依赖」，同一根因只报一次。
    for node_id, kind in kinds.items():
        if kind != "operator":
            continue
        streams = [
            head
            for edge in edges
            if _edge_tail_of(edge) == node_id
            for head in (_edge_head_of(edge),)
            if head is not None
            and _edge_kind_of(edge) != "table"
            and kinds.get(head) != "resource"
        ]
        if len(streams) > 1:
            problems.append(
                f"算子节点「{node_id}」有 {len(streams)} 条 stream 入边，只能有一条；"
                "资源连到算子的 table 依赖不计入流"
            )

    # 5b) 输入节点只声明第一层结构与测试样例，不配数据源/表名/SQL（架构 :508）。
    for node in nodes:
        node_id = _node_id_of(node)
        if node_id is None or kinds.get(node_id) != "input":
            continue
        spec = _node_spec_of(node)
        hits = sorted(
            key
            for key in INPUT_FORBIDDEN_SPEC_KEYS
            if key in spec and spec.get(key) not in (None, "", [], {})
        )
        if hits:
            problems.append(
                f"输入节点「{node_id}」只能声明入口结构与测试样例，"
                "数据源请设在上游源节点"
            )

    return problems


#: 保存门禁里必须恰好一个的节点类型 → 客户可见的中文说法。输出只要求「至少一个」，
#: 单独判（契约 :912：恰有一个 start/input/end，至少一个 output）。
_REQUIRED_SINGLE_NODES: tuple[tuple[str, str], ...] = (
    ("start", "开始"),
    ("input", "输入"),
    ("end", "结束"),
)


def _required_node_problems(
    nodes: Sequence[dict[str, Any]],
) -> tuple[list[str], dict[str, Any]]:
    """保存门禁的必需节点完整性（契约 :912）：start/input/end 各 1，output ≥1。

    返回「问题文案 + `data`」。文案给客户看（不出现请求字段名），`data` 把违规定位到
    节点：`missing` 是缺的类型，`duplicate` 是重复的类型及其节点 id；另给两列定位数组
    `nodes`（`[{"id", "type", "problem"}]`，缺失的类型 `id` 为 null）与 `edges`（完整性
    只看节点集合，故恒为空；边层面的问题由连通/环校验以 `param=edges` 定位）。调用方把
    它挂到 400 `common.bad_param` 上；缺失时不自动补节点，由客户自己画（§9.31.2）。
    """
    by_kind: dict[str, list[str]] = {}
    for node in nodes:
        node_id = _node_id_of(node)
        if node_id is None:
            continue
        by_kind.setdefault(_node_type_of(node), []).append(node_id)

    problems: list[str] = []
    missing: list[str] = []
    duplicated: dict[str, list[str]] = {}
    for kind, label in _REQUIRED_SINGLE_NODES:
        ids = by_kind.get(kind, [])
        if not ids:
            missing.append(kind)
            problems.append(
                f"画布缺少{label}节点：开始、输入、结束各要一个、输出至少一个，补齐后再保存"
            )
        elif len(ids) > 1:
            duplicated[kind] = list(ids)
            problems.append(
                f"画布里有 {len(ids)} 个{label}节点（{'、'.join(ids)}），只允许 1 个"
            )
    if not by_kind.get("output"):
        missing.append("output")
        problems.append("画布至少需要一个输出节点，补齐后再保存")

    data: dict[str, Any] = {"param": "nodes"}
    if missing:
        data["missing"] = missing
    if duplicated:
        data["duplicate"] = duplicated
    # 画布按 id 高亮时可以直接用这两列：重复的类型指认实际节点，缺失的类型只给类型名。
    data["nodes"] = [
        {"id": node_id, "type": kind, "problem": "duplicate"}
        for kind, ids in duplicated.items()
        for node_id in ids
    ] + [
        {"id": None, "type": kind, "problem": "missing"} for kind in missing
    ]
    data["edges"] = []
    return problems, data


def _raise_required_nodes(nodes: Sequence[dict[str, Any]]) -> None:
    """必需节点不齐时按 `common.bad_param` 拒绝，`data` 定位节点（契约 :912）。"""
    problems, data = _required_node_problems(nodes)
    if problems:
        raise ApiError("common.bad_param", "；".join(problems[:3]), data=data)


def _branch_ports(spec: dict[str, Any]) -> set[str]:
    """路由类节点声明的分支端口名。"""
    branches = spec.get("branches")
    if not isinstance(branches, list):
        return set()
    ports: set[str] = set()
    for branch in branches:
        if not isinstance(branch, dict):
            continue
        for key in ("to", "label", "port", "name"):
            value = branch.get(key)
            if isinstance(value, str) and value.strip():
                ports.add(value.strip())
    return ports


async def _resource_version_row(one: Reader, version_id: str) -> dict[str, Any] | None:
    """按 id 查一个资源版本（摘要 + 列名）；不存在返回 None，由调用方决定怎么报。"""
    row = await one(_RESOURCE_VERSION_SQL, (version_id,))
    return None if row is None else dict(row)


async def _pin_resource_sha256(conn: Any, nodes: Sequence[dict[str, Any]] | None) -> None:
    """资源节点的摘要以资源版本为准（契约 :919）：比对后**持久化权威值**。

    客户端必须带 `sha256`（缺了由语义校验定位拒绝）；带了对不上，说明页面上的版本
    和库里已经换过，直接 `bad_param` 让客户重选，不替客户「更正」成另一个摘要。
    只写 `sha256`，不改 `resource_id` / `resource_version_id`。
    """
    if not nodes:
        return
    one, _all = _reader(conn)
    for node in nodes:
        if _node_type_of(node) != "resource":
            continue
        spec_json = node.get("spec_json")
        if not isinstance(spec_json, str):
            continue
        try:
            spec = json.loads(spec_json)
        except ValueError:
            continue
        if not isinstance(spec, dict):
            continue
        version_id = spec.get("resource_version_id")
        if not isinstance(version_id, str) or not version_id.strip():
            continue
        version_row = await _resource_version_row(one, version_id.strip())
        if version_row is None or not version_row.get("sha256"):
            # 版本查不到：交给语义校验去定位（文案统一在 `_resource_spec_problems`）
            continue
        authoritative = str(version_row["sha256"])
        sha = spec.get("sha256")
        if not isinstance(sha, str) or not sha.strip():
            # 契约 :919：四键不可省摘要——没有客户端带来的摘要就没有可比对的东西，
            # 服务端不能凭版本行替客户补一个（那样页面上的版本和库里换过也发现不了）。
            raise bad_param(
                "nodes",
                f"资源节点「{_node_id_of(node) or ''}」缺少资源摘要 sha256，"
                "请重新选一次资源版本",
            )
        if sha.strip() != authoritative:
            raise bad_param(
                "nodes",
                f"资源节点「{_node_id_of(node) or ''}」的资源摘要和所选版本不一致，"
                "请重新选一次资源版本",
            )
        spec["sha256"] = authoritative
        node["spec_json"] = json.dumps(spec, ensure_ascii=False)


def _resource_spec_problems(
    nodes: Sequence[dict[str, Any]], label_of: Callable[[Any], str]
) -> list[str]:
    """资源节点的引用校验：只认资源版本，不认数据源表，也不再读旧版本键（契约 :916）。"""
    problems: list[str] = []
    seen_alias: dict[str, str] = {}
    for node in nodes:
        if _node_type_of(node) != "resource":
            continue
        label = label_of(_node_id_of(node))
        spec = _node_spec_of(node)
        if not any(key in spec for key in RESOURCE_REFERENCE_KEYS):
            # 契约 :921：空 `resource.spec` 不能作为合法草稿保存
            problems.append(f"资源节点「{label}」还没有选择资源")
            continue
        if "datasource_id" in spec or "datasource_table" in spec:
            problems.append(
                f"资源节点「{label}」不能直接用数据源表当来源，请先把它物化为资源，再选一个资源版本"
            )
            continue
        if "resource_version" in spec:
            problems.append(
                f"资源节点「{label}」的旧键 resource_version 已不再支持，请改用 resource_version_id"
            )
            continue
        if "resource_kind" in spec:
            problems.append(
                f"资源节点「{label}」的旧键 resource_kind 已不再支持，"
                "请只写 resource_id/resource_version_id/sha256/alias"
            )
            continue
        resource_id = spec.get("resource_id")
        if not isinstance(resource_id, str) or not resource_id.strip():
            problems.append(f"资源节点「{label}」还没有选择资源")
            continue
        version_id = spec.get("resource_version_id")
        if not isinstance(version_id, str) or not version_id.strip():
            problems.append(
                f"资源节点「{label}」缺少资源版本引用，请选一个具体版本（不能用最新版本代替）"
            )
            continue
        alias = spec.get("alias")
        if not isinstance(alias, str) or not alias.strip():
            problems.append(f"资源节点「{label}」的别名不能为空")
            continue
        alias = alias.strip()
        if len(alias) > MAX_TITLE:
            problems.append(f"资源节点「{label}」的别名超过 {MAX_TITLE} 个字符")
        owner = seen_alias.get(alias)
        if owner is not None:
            problems.append(
                f"资源节点「{label}」的别名「{alias}」和节点「{owner}」重复，同一层不能重名"
            )
        else:
            seen_alias[alias] = label
        sha = spec.get("sha256")
        if not isinstance(sha, str) or not sha.strip():
            # 契约 :919（2026-12-05）：「资源四键不可省略 sha256，服务端比对后
            # 持久化权威值，不能仅补摘要」——少了摘要就没有东西可比对。
            problems.append(
                f"资源节点「{label}」缺少资源摘要 sha256，请重新选一次资源版本"
            )
    return problems


def _operator_ref_problems(
    nodes: Sequence[dict[str, Any]],
    label_of: Callable[[Any], str],
    *,
    require_configured: bool = False,
    pin_status: bool = True,
) -> list[str]:
    """算子引用形状：`{op, version}` 两项都要，版本必须是具体整数（契约 :918）。

    版本是否已发布、算子是否存在由下面的 `_OPERATOR_VERSION_SQL` 查询继续把关；
    这里只把「缺版本 / 版本写成非数」这类形状问题说清楚，避免客户只看到「没选定版本」。

    ``pin_status=False`` 是发布受理的口径：那里「没给版本」按契约 :951 是 409
    `model.not_publishable`（由 `publish._frozen_candidates` 的「还没有选定算子版本」报出），
    不在这一步报 400；保存门禁与发布预检仍用默认 True。
    """
    problems: list[str] = []
    for node in nodes:
        if _node_type_of(node) != "operator":
            continue
        spec = _node_spec_of(node)
        label = label_of(_node_id_of(node))
        # 接口契约 :915：旧 flat 键无论单独出现还是与 operator_ref 并存都按 400 定位拒绝，
        # 不提升、不双读、不回填、不静默忽略。
        legacy = flat_operator_problem(spec, label)
        if legacy is not None:
            problems.append(legacy)
            continue
        ref = spec.get("operator_ref")
        if ref is None:
            # 契约 :921：尚未配置算子的节点不能作为合法草稿保存。
            if require_configured:
                problems.append(f"算子节点「{label}」还没有选择算子和版本")
            continue
        if not isinstance(ref, dict):
            problems.append(f"算子节点「{label}」的算子引用必须是对象，含算子与版本两项")
            continue
        op = ref.get("op")
        if not isinstance(op, str) or not op.strip():
            problems.append(f"算子节点「{label}」的算子引用缺少算子标识")
            continue
        if "version" not in ref:
            if pin_status:
                problems.append(
                    f"算子节点「{label}」的算子引用缺少版本，必须指定一个已发布的版本"
                )
            continue
        if _version_number(ref.get("version")) is None:
            problems.append(f"算子节点「{label}」的算子版本必须是正整数")
    return problems


#: 资源版本 → 归属空间（同时完成「资源没被逻辑删除」的校验）。
_RESOURCE_OWNER_SQL = (
    "SELECT v.resource_id, r.workspace_id"
    "  FROM dfc_resource_version v JOIN dfc_resource r ON r.id = v.resource_id"
    " WHERE v.id = %s AND r.deleted_at IS NULL"
)


async def _assert_resource_bindings(
    conn: Any,
    *,
    one: Any,
    workspace_id: str,
    nodes: Sequence[dict[str, Any]] | None,
) -> None:
    """跨空间资源节点必须有指向**本模型空间**的精确版本引用（契约 `:1689`）。

    判据只有三条：

    * 资源版本归属本模型空间 → 放行（同空间资源按资源空间成员判权，由资源服务负责）；
    * 资源版本属于别的空间 → 本空间必须持有 `(resource_id, resource_version_id)`
      精确匹配的 `active` 引用，否则 403；
    * 版本行/资源头缺失 → 不在这里报错（`_resource_spec_problems` 与语义校验会给出
      更准确的定位），这里不抢答。

    **模型空间的引用不可转授**：这里查的是「目标空间 = 本模型空间」的引用，流程
    执行空间要自己持有指向 execution 冻结 flow 空间的引用（契约 `:1720`）。
    """
    target = str(workspace_id or "")
    if not target:
        return
    for node in nodes or ():
        if not isinstance(node, dict) or _node_type_of(node) != "resource":
            continue
        spec = _node_spec_of(node)
        resource_id = str(spec.get("resource_id") or "").strip()
        version_id = str(spec.get("resource_version_id") or "").strip()
        if not resource_id or not version_id:
            continue
        owner = await one(_RESOURCE_OWNER_SQL, (version_id,))
        if owner is None:
            continue
        if str(owner.get("workspace_id") or "") == target:
            continue
        found = await reference_guard.active_reference_of(
            conn,
            target_workspace_id=target,
            source_asset_kind="resource",
            source_asset_id=resource_id,
            source_version_id=version_id,
        )
        if found is None:
            label = str(node.get("title") or "") or (_node_id_of(node) or "")
            raise ApiError(
                "auth.forbidden",
                f"资源节点「{label}」用的是别的业务空间里的资源，而本空间没有指向"
                "这个精确版本的只读引用。请先在本空间为它建立引用；引用不能从别的"
                "空间转授过来。",
                data={"workspace_id": target, "resource_id": resource_id},
            )


async def _graph_semantics_problems(
    source: Any,
    nodes: Sequence[dict[str, Any]],
    edges: Sequence[dict[str, Any]],
    *,
    for_save: bool = False,
    operator_pin_status: bool = True,
) -> list[str]:
    """返回按发现顺序排列的中文问题列表；空列表表示语义通过。

    ``operator_pin_status=False`` 只给**发布受理**用：那时「算子版本没选定/没发布/闭集不合」
    不该变成 400 —— 契约 :951 规定 `POST /models/{id}/publish` 的画布校验失败是
    `409 model.not_publishable`，而这几条在发布侧由 `publish._frozen_candidates`（钉版本
    复核，:157-210）与 `publication.gate._operator_pins`（契约 :997）以 409 报出。保存门禁
    与发布预检仍走默认 True（400 `common.bad_param` / checks 列表）。
    """
    one, _all = _reader(source)
    problems: list[str] = []

    by_id: dict[str, dict[str, Any]] = {}
    for node in nodes:
        node_id = _node_id_of(node)
        if node_id is not None:
            by_id[node_id] = node

    def label_of(node_id: Any) -> str:
        """提示里给客户看的节点称呼：先认标题，没有标题才用编号。"""
        key = node_id if isinstance(node_id, str) else ""
        node = by_id.get(key)
        if node is not None:
            title = node.get("title")
            if isinstance(title, str) and title.strip():
                return title.strip()
        return key or "未知节点"

    # 契约 §9.3（:915）与 :921：POST 的完整图、PUT 合并后的整图都要过字段声明形状。
    # 只写在解析请求节点那一处不够：仅改名/改说明的 PUT 不带 nodes，旧坏图会漏过。
    for node in nodes:
        node_id = _node_id_of(node)
        if node_id is None:
            continue
        problems.extend(
            _node_field_problems(
                node_id,
                node.get("title"),
                _node_type_of(node),
                _node_spec_of(node),
                # 保存门禁只顾形状：还没声明 I/O 的草稿节点要能存；发布预检（
                # `for_save=False`）才要求两端都按 structure/mapping 声明。
                require_declaration=not for_save,
            )
        )

    seen_pairs: set[tuple[str | None, str | None]] = set()
    upstream: dict[str, list[str]] = {}
    for edge in edges:
        head, tail = _edge_head_of(edge), _edge_tail_of(edge)
        if head is not None and tail is not None and head == tail:
            problems.append(f"节点「{label_of(head)}」连到了它自己，请删掉这条线")
        pair = (head, tail)
        if pair in seen_pairs:
            problems.append(f"节点「{label_of(head)}」到「{label_of(tail)}」之间有两根一样的线")
        seen_pairs.add(pair)
        if head is not None and tail is not None:
            upstream.setdefault(tail, []).append(head)

    if _has_cycle(list(by_id), list(edges)):
        problems.append("画布里的连线绕成了环，顺着箭头走会回到原来的节点")

    # 节点引用算子时，必须存在且用的是已发布版本
    from dfc.services.operator import operator as operator_service

    # 契约 §9.3（:916）：资源节点只认资源版本引用。先把版本里的列名查出来，下游
    # 参数绑定与连边才能校验「上游输出里有没有这个字段」。
    resource_columns: dict[str, list[tuple[str, str]]] = {}
    for node_id, node in by_id.items():
        if _node_type_of(node) != "resource":
            continue
        version_id = _node_spec_of(node).get("resource_version_id")
        if not isinstance(version_id, str) or not version_id.strip():
            continue
        version_row = await _resource_version_row(one, version_id.strip())
        if version_row is not None:
            resource_columns[node_id] = _declared_field_list(version_row.get("columns"))

    problems.extend(_resource_spec_problems(list(by_id.values()), label_of))
    problems.extend(
        _operator_ref_problems(
            list(by_id.values()),
            label_of,
            require_configured=for_save,
            pin_status=operator_pin_status,
        )
    )

    resolved: dict[str, dict[str, Any]] = {}
    seen_declared: set[tuple[str, int]] = set()
    for node_id, node in by_id.items():
        spec = _node_spec_of(node)
        pin = _operator_pin(spec)
        if pin is None:
            continue
        op, pinned = pin
        if op in operator_service.BUILTIN_BY_OP:
            continue
        if pinned is None:
            # 契约 §9.3：节点必须绑定**具体**算子版本；「取最新已发布」不是不可变绑定，
            # 发布后 runner 拿到的代码可能和画布上看到的不是同一份，这里直接拒绝。
            if operator_pin_status:
                problems.append(
                    f"节点「{label_of(node_id)}」还没有选定算子版本，请先选一个已发布的版本"
                )
            continue
        row = await one(_OPERATOR_VERSION_SQL, (op, pinned))
        if row is None:
            if operator_pin_status:
                problems.append(
                    f"节点「{label_of(node_id)}」引用的算子 {op} 没有第 {pinned} 版，"
                    "请重新选一个版本"
                )
            continue
        if row["status"] != "published":
            if operator_pin_status:
                problems.append(
                    f"节点「{label_of(node_id)}」引用的算子 {op} 第 {pinned} 版还没有发布，"
                    "请只用已发布的版本"
                )
            continue
        resolved[node_id] = row
        # 平台内置算子（含 64 个 DCG 函数）的 schema 是播种合同，允许 any/json；
        # C.4 闭集只约束客户算子（与 operator._closed_set_problems 的说明同源）。
        if str(row.get("workspace_id") or "") == operator_service.BUILTIN_WORKSPACE_ID:
            continue
        if not operator_pin_status:
            continue
        if (op, pinned) not in seen_declared:
            seen_declared.add((op, pinned))
            problems.extend(_closed_set_problems(row, op, pinned))

    def output_fields(node_id: str) -> list[tuple[str, str]]:
        columns = resource_columns.get(node_id)
        if columns:
            return columns
        row = resolved.get(node_id)
        if row is not None:
            fields = _declared_fields(row["output_schema"])
            if fields:
                return fields
        return _spec_declared_fields(_node_spec_of(by_id[node_id]))

    def input_fields(node_id: str) -> list[tuple[str, str]]:
        row = resolved.get(node_id)
        if row is not None:
            fields = _declared_fields(row["input_schema"])
            if fields:
                return fields
        return _spec_declared_fields(_node_spec_of(by_id[node_id]))

    # 契约 :955-995：模型 I/O 的列只认实际相连内部表的列。`mapping` 里凭空多出一列
    # 说明画布与上游对不上，落库前拒（`:919`）。输入侧「structure 字段 ↔ mapping 覆盖」
    # 由 `io_tree` 在节点级校验，这里只补「上游末表有没有这一列」。
    # 列集口径按裁决第 88 条第 1 项：table 输入绑定**实际连接的首张 vtable**，不另造
    # 隐式内部表；连了多张时以首张（`upstream` 顺序）为准，与冻结计划取同一张。
    for node_id, node in by_id.items():
        node_type = _node_type_of(node)
        if node_type not in ("input", "output"):
            continue
        bound = io_tree.mapping_columns(_node_spec_of(node))
        if not bound:
            continue
        previous = [
            head
            for head in upstream.get(node_id, [])
            if by_id.get(head) is not None and _node_type_of(by_id[head]) == "vtable"
        ]
        if not previous:
            continue
        bound_head = previous[0]
        available: dict[str, str] = {}
        for name, kind in output_fields(bound_head):
            available.setdefault(name, _normalized_type(kind))
        if not available:
            continue
        kind_label = "输入" if node_type == "input" else "输出"
        for name in bound:
            if name in available:
                continue
            if node_type == "output":
                problems.append(
                    f"输出节点「{label_of(node_id)}」的字段「{name}」在上游虚拟表里没有，"
                    "输出只能是末表字段的子集"
                )
            else:
                problems.append(
                    f"输入节点「{label_of(node_id)}」映射的列「{name}」在上游虚拟表里没有"
                )
        # table 结构的列类型要跟末表一致：类型对不上说明两端理解的结构不同。
        structure = _node_spec_of(node).get("structure")
        if isinstance(structure, dict) and structure.get("kind") == "table":
            for field in structure.get("fields") or []:
                if not isinstance(field, dict):
                    continue
                name = field.get("name")
                known = available.get(name) if isinstance(name, str) else None
                mine = _normalized_type(field.get("type"))
                if known and mine and known != mine:
                    problems.append(
                        f"{kind_label}节点「{label_of(node_id)}」的字段「{name}」"
                        "类型和上游虚拟表不一致"
                    )

    # 参数取值：上游绑定（param_bindings）与固定值（param_values）二选一，控件决定允许哪种
    for node_id, node in by_id.items():
        label = label_of(node_id)
        spec = _node_spec_of(node)
        row = resolved.get(node_id)
        declared = _params_declared(row["params_json"]) if row is not None else {}
        # 契约 :918：绑定按**入参名**保存；算子只在输入 schema 里声明入参时以它为准
        input_specs = _declared_field_specs(row["input_schema"]) if row is not None else {}
        input_names = set(input_specs)
        bindings = spec.get("param_bindings")
        if bindings is None:
            bindings = {}
        if not isinstance(bindings, dict):
            problems.append(
                f"节点「{label}」的参数绑定格式不对，应逐项记录来源节点与字段"
            )
            bindings = {}
        values = spec.get("param_values")
        if values is None:
            values = {}
        if not isinstance(values, dict):
            problems.append(
                f"节点「{label}」的参数固定值格式不对，应逐项记录参数名与取值"
            )
            values = {}
        params = spec.get("params")
        if not isinstance(params, dict):
            params = {}
        reachable = _upstream_ids(node_id, upstream)

        def _known(name: str) -> bool:
            """入参名或调用参数名是否被算子声明过；两边都没声明时不做限制（历史算子）。"""
            if name in declared or name in input_names:
                return True
            return not declared and not input_names

        def _unknown(name: str) -> str:
            if declared:
                return f"参数 {name} 不在算子的参数声明里"
            return f"参数 {name} 不在算子的入参声明里"

        for name, binding in bindings.items():
            if not _known(name):
                problems.append(f"节点「{label}」的{_unknown(name)}")
                continue
            # 契约 :919：select/iselect 只能固定取值，提交绑定就是 400，不能前端禁用而后端放行
            control = _field_control(input_specs.get(name, {}))
            if control in ("select", "iselect"):
                problems.append(
                    f"节点「{label}」的参数 {name} 是下拉取值，只能填固定值，不能绑定上游字段"
                )
                continue
            if name in values:
                problems.append(
                    f"节点「{label}」的参数 {name} 既绑定了上游又填了固定值，只能选一种"
                )
                continue
            if not isinstance(binding, dict):
                problems.append(
                    f"节点「{label}」的参数 {name} 需要记录来源节点与字段"
                )
                continue
            source_id = binding.get("from_node")
            field = binding.get("output_field")
            if not isinstance(source_id, str) or not source_id:
                problems.append(f"节点「{label}」的参数 {name} 还没有选择来源节点")
                continue
            if source_id not in by_id:
                problems.append(
                    f"节点「{label}」的参数 {name} 绑定的来源节点不在画布上"
                )
                continue
            if source_id == node_id or source_id not in reachable:
                problems.append(
                    f"节点「{label}」的参数 {name} 绑定的来源节点"
                    f"「{label_of(source_id)}」不在它的上游"
                )
                continue
            if not isinstance(field, str) or not field:
                problems.append(f"节点「{label}」的参数 {name} 还没有选择字段")
                continue
            offered = dict(output_fields(source_id))
            if field not in offered:
                problems.append(
                    f"节点「{label}」的参数 {name} 绑定的字段 {field}"
                    f" 在节点「{label_of(source_id)}」的输出里不存在"
                )
                continue
            wanted = _param_type(declared.get(name)) or input_specs.get(name, {}).get("type")
            if wanted is not None and _undeclared(wanted):
                problems.append(
                    f"节点「{label}」的参数 {name} 的类型声明「{wanted}」不是平台类型"
                    "（契约 :996 的闭集里没有 any），请改成显式类型"
                )
            elif wanted is not None and _undeclared(offered[field]):
                problems.append(
                    f"节点「{label_of(source_id)}」的 {field} 没有可用的类型声明，"
                    f"不能作为参数 {name} 的来源；请补成显式类型"
                )
            elif wanted is not None and not _types_compatible(offered[field], wanted):
                problems.append(
                    f"节点「{label}」的参数 {name} 需要{_type_label(wanted)}类型，"
                    f"节点「{label_of(source_id)}」的 {field} 是{_type_label(offered[field])}类型"
                )

        # 固定取值：类型 / 可空 / select 候选集都要在这里拦（构建、试算、发布会重验）
        for name, value in values.items():
            if not _known(name):
                problems.append(f"节点「{label}」的{_unknown(name)}")
                continue
            if name in bindings:
                problems.append(
                    f"节点「{label}」的参数 {name} 既绑定了上游又填了固定值，只能选一种"
                )
                continue
            if name in params:
                problems.append(
                    f"节点「{label}」的参数 {name} 同时出现在固定值与参数里，只能留一处"
                )
                continue
            decl = input_specs.get(name, {})
            decl_type = decl.get("type") or _param_type(declared.get(name))
            if not isinstance(decl_type, str) or not decl_type.strip():
                continue
            try:
                type_desc = fieldtype.parse_type(decl_type)
            except fieldtype.TypeSpecError:
                continue  # 声明本身不合规由算子写路径把关，这里不重复报
            problem = fieldtype.value_problem(
                type_desc, value, nullable=decl.get("nullable") is True
            )
            if problem is not None:
                problems.append(f"节点「{label}」的参数 {name} 的取值{problem}")
                continue
            if _field_control(decl) == "select":
                options = decl.get("options")
                allowed: list[str] = []
                if isinstance(options, list):
                    for option in options:
                        if not isinstance(option, dict) or "value" not in option:
                            continue
                        try:
                            allowed.append(fieldtype.option_key(type_desc, option["value"]))
                        except fieldtype.TypeSpecError:
                            continue
                if fieldtype.option_key(type_desc, value) not in allowed:
                    problems.append(
                        f"节点「{label}」的参数 {name} 只能用下拉里给出的选项"
                    )

        for name, decl in declared.items():
            if not isinstance(decl, dict):
                continue
            if decl.get("required") is True and "default" not in decl and name not in params:
                if name not in bindings and name not in values:
                    problems.append(
                        f"节点「{label}」的必填参数 {name} 还没有绑定来源"
                    )
        # 契约 :919：nullable 只允许显式 null，不使必填入参可省略
        for name, decl in input_specs.items():
            if decl.get("nullable") is not False:
                continue
            if name in bindings or name in values or name in params:
                continue
            problems.append(
                f"节点「{label}」的入参 {name} 不允许空值，请绑定来源或填固定值"
            )


    # 连边：路由端口要对得上，上下游字段类型要兼容，必填输入要被上游覆盖
    for edge in edges:
        head, tail = _edge_head_of(edge), _edge_tail_of(edge)
        if head not in by_id or tail not in by_id:
            continue
        head_spec = _node_spec_of(by_id[head])
        ports = _branch_ports(head_spec)
        label = _edge_label_of(edge)
        if ports and label and label not in ports:
            problems.append(
                f"节点「{label_of(head)}」没有名为「{label}」的分支，请检查连线上选的端口"
            )
        offered = dict(output_fields(head))
        wanted_fields = dict(input_fields(tail))
        for name, want in wanted_fields.items():
            if name not in offered:
                continue
            if _undeclared(offered[name]) or _undeclared(want):
                # 契约 :996 的闭集里没有 `any`：说不清就不算兼容，也不许悄悄接上
                problems.append(
                    f"节点「{label_of(head)}」的 {name} 与节点「{label_of(tail)}」的 {name} "
                    "有一侧没有可用的类型声明，不能判断能否接上；请补成显式类型"
                )
            elif not _types_compatible(offered[name], want):
                problems.append(
                    f"节点「{label_of(head)}」输出的 {name} 是{_type_label(offered[name])}类型，"
                    f"节点「{label_of(tail)}」需要{_type_label(want)}类型"
                )
        row = resolved.get(tail)
        if row is not None:
            offered_names = set(offered)
            if not offered_names:
                continue
            tail_specs = _declared_field_specs(row["input_schema"])
            for field in _declared_fields(row["input_schema"]):
                name = field[0]
                if name in offered_names:
                    continue
                # 契约 :919：select/iselect 只吃固定值，不接受外部绑定，
                # 因此不能指望上游输出里出现同名字段。
                if _field_control(tail_specs.get(name, {})) != "input":
                    continue
                problems.append(f"节点「{label_of(tail)}」需要的输入 {name} 没有从上游接进来")
                break

    return problems


async def graph_semantics_problem(
    source: Any,
    nodes: Sequence[dict[str, Any]],
    edges: Sequence[dict[str, Any]],
    *,
    operator_pin_status: bool = True,
) -> str | None:
    """发布门禁用：语义问题拼成一句中文，没有则 None。

    ``operator_pin_status=False`` 只给发布受理用（把钉版本相关的问题留给那之后的 409
    复核），见 :func:`_graph_semantics_problems`。
    """
    problems = await _graph_semantics_problems(
        source, nodes, edges, operator_pin_status=operator_pin_status
    )
    return "；".join(problems[:3]) if problems else None


async def _raise_graph_semantics(
    source: Any,
    nodes: Sequence[dict[str, Any]],
    edges: Sequence[dict[str, Any]],
    *,
    require_complete: bool = True,
) -> None:
    """保存门禁（契约 :912）：结构形状 → 图语义 → 必需节点完整性。

    `require_complete=False` 只给「新建空白草稿」用：`POST /models` 连 `nodes` 都不带
    时还没有图可校验，仍要能建出空模型；一旦提交或合并出非空图，就必须完整。
    """
    # 先判结构不变量（节点类型与连线形状）：命中即 `model.invalid_graph`，
    # 与「字段形状」问题的 `common.bad_param` 分开（见 `_invalid_graph` 注释）。
    structure = _structure_problems(nodes, edges)
    if structure:
        raise ApiError("model.invalid_graph", "；".join(structure[:3]))

    problems = await _graph_semantics_problems(source, nodes, edges, for_save=True)
    if problems:
        # 直接用可读文案做 message：`bad_param` 会拼上「参数 nodes 不合法」，
        # 字段名不该出现在客户可见的提示里（handler-conventions §5）。
        raise ApiError("common.bad_param", "；".join(problems[:3]))

    # 完整性放在最后：旧图里先暴露出来的语义问题（坏绑定、缺算子版本）文案不变，
    # 客户先修具体配置；图本身语义没问题时再报缺/重必需节点。
    if require_complete:
        _raise_required_nodes(nodes)


# ----------------------------------------------------------------------
# 单节点试算（纯计算，不落库、不产生包）
# ----------------------------------------------------------------------
def _structure_columns(spec: dict[str, Any]) -> list[dict[str, str]]:
    """新 I/O 合同（structure+mapping）的列展示：table 用结构字段，其余用映射列。

    列名是**来源列名**（`mapping.bindings[].column`），它才是落表/交接时的列标签；
    json 结构的叶子名只存在于路径里，不能当列名用。
    """
    structure = spec.get("structure")
    kind = structure.get("kind") if isinstance(structure, dict) else None
    if kind == "table":
        fields = structure.get("fields")
        if isinstance(fields, list):
            columns: list[dict[str, str]] = []
            for field in fields:
                if isinstance(field, dict) and isinstance(field.get("name"), str):
                    columns.append({"name": field["name"], "type": str(field.get("type") or "unknown")})
            if columns:
                return columns
    return [{"name": name, "type": "unknown"} for name in io_tree.mapping_columns(spec)]


def _columns_of(spec: dict[str, Any], rows: list[list[Any]]) -> list[dict[str, str]]:
    fields = spec.get("fields")
    if not isinstance(fields, list):
        structured = _structure_columns(spec)
        if structured:
            return structured
    columns: list[dict[str, str]] = []
    if isinstance(fields, list):
        for field in fields:
            if not isinstance(field, dict):
                continue
            name = field.get("name")
            if not isinstance(name, str) or not name:
                continue
            columns.append({"name": name, "type": str(field.get("type") or "unknown")})
    if columns:
        return columns
    if rows and rows[0]:
        for index in range(len(rows[0])):
            columns.append({"name": f"c{index + 1}", "type": "unknown"})
    return columns


def _sample_rows(spec: dict[str, Any]) -> list[list[Any]]:
    """把 `spec.samples` 归一成行数组：支持 [[...]] 与 [{...}] 两种写法。"""
    samples = spec.get("samples")
    if not isinstance(samples, list):
        return []
    rows: list[list[Any]] = []
    for item in samples:
        if isinstance(item, dict):
            rows.append(list(item.values()))
        elif isinstance(item, (list, tuple)):
            rows.append(list(item))
    return rows


def _inline_sample_rows(body: dict[str, Any]) -> list[dict[str, Any]] | None:
    """请求体内联样例行：画布直接把几行数据带上来试算，**不落库**。

    返回 `None` 表示调用方没给（按节点上冻结的样例算）；给了就必须是非空的对象
    数组，不超过 `MAX_INLINE_SAMPLE_ROWS` 行、`MAX_INLINE_SAMPLE_BYTES` 字节。
    这些行只在这个请求的内存里存在：不写库、不进日志、不进审计，本函数也不记录内容。
    """
    raw: Any = None
    for field in INLINE_SAMPLE_FIELDS:
        value = body.get(field)
        if value is None:
            continue
        if raw is not None:
            raise ApiError(
                "common.bad_param",
                "内联样例行只接受一处，请不要同时提供两种写法。",
            )
        raw = value
    if raw is None:
        return None
    if not isinstance(raw, list) or not raw:
        raise ApiError(
            "common.bad_param", "内联样例行必须是非空数组，每行是一个对象（列名 → 值）。"
        )
    if len(raw) > MAX_INLINE_SAMPLE_ROWS:
        raise ApiError(
            "common.bad_param", f"内联样例行数不能超过 {MAX_INLINE_SAMPLE_ROWS} 行。"
        )
    for index, item in enumerate(raw):
        if not isinstance(item, dict):
            raise ApiError(
                "common.bad_param", f"内联样例第 {index + 1} 行必须是对象（列名 → 值）。"
            )
    try:
        size = len(json.dumps(raw, ensure_ascii=False, default=str).encode("utf-8"))
    except (TypeError, ValueError):
        raise ApiError("common.bad_param", "内联样例行里有无法序列化的值。") from None
    if size > MAX_INLINE_SAMPLE_BYTES:
        raise ApiError(
            "common.bad_param",
            "内联样例数据过大：请只带前 200 行，总量不要超过约 256 KB。",
        )
    return [dict(item) for item in raw]


def _inline_order(spec: dict[str, Any], rows: list[dict[str, Any]]) -> list[str]:
    """内联样例的列顺序：先按声明字段，再补上样例里多出来的键（按出现顺序）。"""
    names = _field_names(spec)
    for item in rows:
        for key in item:
            text = str(key)
            if text not in names:
                names.append(text)
    return names


def _inline_columns(spec: dict[str, Any], names: list[str]) -> list[dict[str, str]]:
    """内联样例的列定义：类型优先取声明字段，没声明就写 unknown。"""
    declared = dict(_declared_fields(spec))
    return [
        {"name": name, "type": str(declared.get(name) or "unknown")} for name in names
    ]


def _field_names(spec: dict[str, Any]) -> list[str]:
    fields = spec.get("fields")
    names: list[str] = []
    if isinstance(fields, list):
        for field in fields:
            if isinstance(field, dict) and isinstance(field.get("name"), str):
                names.append(field["name"])
    if not names:
        # 新 I/O 合同：列名在 mapping 里（`structure` 的叶子名不是列标签）
        names = io_tree.mapping_columns(spec)
    return names


async def _collect_rows(one: Reader, all_: Reader, model_id: str, node: dict[str, Any]) -> list[list[Any]]:
    """节点试算取数：本节点有样例就用本节点，否则沿入边回溯到最近的带样例节点。"""
    spec = _node_out(node)["spec"]
    rows = _sample_rows(spec)
    if rows:
        return rows
    edge_rows = await all_(
        "SELECT from_node, to_node FROM dfc_model_edge WHERE model_id = %s", (model_id,)
    )
    node_rows = await all_(
        "SELECT node_id, node_type, title, sub, x, y, w, h, spec_json"
        "  FROM dfc_model_node WHERE model_id = %s",
        (model_id,),
    )
    by_id = {row["node_id"]: row for row in node_rows}
    upstream: dict[str, list[str]] = {}
    for edge in edge_rows:
        upstream.setdefault(edge["to_node"], []).append(edge["from_node"])
    seen: set[str] = {node["node_id"]}
    queue = list(upstream.get(node["node_id"], []))
    while queue:
        current = queue.pop(0)
        if current in seen:
            continue
        seen.add(current)
        candidate = by_id.get(current)
        if candidate is not None:
            found = _sample_rows(_node_out(candidate)["spec"])
            if found:
                return found
        queue.extend(upstream.get(current, []))
    return []


# 单节点试算里的真执行（D-128）：节点绑了算子就在隔离沙箱里跑一遍。
# 环境不具备或执行失败都按 fail-closed 抛可读原因，绝不用样例数据冒充结果。

_PREVIEW_OPERATOR_SQL = (
    "SELECT version, form, rows_effect, params_json, code, code_sha256, status,"
    " input_schema, output_schema FROM dfc_operator_version"
)

MAX_PREVIEW_SAMPLE_ROWS = 200


def _sample_dicts(spec: dict[str, Any], names: Sequence[str]) -> list[dict[str, Any]]:
    """把节点样例按字段名整理成算子沙箱要的行对象。"""
    raw = spec.get("samples")
    if not isinstance(raw, list):
        return []
    rows: list[dict[str, Any]] = []
    for item in raw[:MAX_PREVIEW_SAMPLE_ROWS]:
        if isinstance(item, dict):
            rows.append({name: item.get(name) for name in names})
        elif isinstance(item, (list, tuple)):
            rows.append(
                {name: item[index] if index < len(item) else None for index, name in enumerate(names)}
            )
    return rows


async def _upstream_sample_source(
    all_: Reader,
    model_id: str,
    node: dict[str, Any],
) -> tuple[list[str], dict[str, Any]]:
    """本节点没声明字段时，沿入边找最近一个既有字段又有样例的上游节点。"""
    edge_rows = await all_(
        "SELECT from_node, to_node FROM dfc_model_edge WHERE model_id = %s", (model_id,)
    )
    node_rows = await all_(
        "SELECT node_id, node_type, title, sub, x, y, w, h, spec_json"
        "  FROM dfc_model_node WHERE model_id = %s",
        (model_id,),
    )
    by_id = {row["node_id"]: row for row in node_rows}
    upstream: dict[str, list[str]] = {}
    for edge in edge_rows:
        upstream.setdefault(edge["to_node"], []).append(edge["from_node"])
    seen = {node["node_id"]}
    queue = list(upstream.get(node["node_id"], []))
    while queue:
        current = queue.pop(0)
        if current in seen:
            continue
        seen.add(current)
        candidate = by_id.get(current)
        if candidate is None:
            continue
        candidate_spec = _node_out(candidate)["spec"]
        names = _field_names(candidate_spec)
        if names and isinstance(candidate_spec.get("samples"), list) and candidate_spec["samples"]:
            return names, candidate_spec
        queue.extend(upstream.get(current, []))
    return [], {}


async def _preview_with_operator(
    one: Reader,
    all_: Reader,
    model_id: str,
    node: dict[str, Any],
    spec: dict[str, Any],
    samples: list[dict[str, Any]] | None = None,
) -> tuple[list[dict[str, Any]], list[list[Any]]]:
    """在隔离沙箱里真跑这个节点绑定的算子，返回 (列定义, 行)。

    任何一环走不通都抛可读的 ApiError；不返回样例数据冒充执行结果。
    `samples` 是请求体带上来的一次性行（不落库）：给了就用它算，不再回落到节点上
    冻结的样例。
    """
    pin = _operator_pin(spec)
    assert pin is not None
    op, pinned = pin
    # 延迟 import：算子服务反向引用本模块的 _reader，顶层 import 会成环
    from dfc.services.operator import operator as operator_service
    from dfc.services.operator import sandbox

    title = node.get("title")
    node_label = title.strip() if isinstance(title, str) and title.strip() else node["node_id"]
    builtin = op in operator_service.BUILTIN_BY_OP
    if builtin:
        raise ApiError(
            "common.not_ready",
            f"节点 {node_label} 用的是平台内置算子「{op}」，目前还不支持单独试算。"
            "请先用完整模型发布运行，或换用自己发布的算子。",
        )
    if not sandbox.sandbox_available():
        raise ApiError("common.not_ready", sandbox.unavailable_detail())

    if pinned is None:
        # 契约 §9.3：试算也要按画布上钉住的那一版跑，没有版本就没有可复现的执行
        raise ApiError(
            "common.not_ready",
            f"节点 {node_label} 还没有选定算子版本，请先选一个已发布的版本再试算。",
        )
    row = await one(_PREVIEW_OPERATOR_SQL + " WHERE op = %s AND version = %s", (op, pinned))
    if row is None:
        raise ApiError(
            "common.not_ready",
            f"节点 {node_label} 引用的算子 {op} 找不到第 {pinned} 版，请重新选一个版本。",
        )
    if row["status"] != "published":
        raise ApiError(
            "common.not_ready",
            f"节点 {node_label} 引用的算子 {op} 第 {pinned} 版还没有发布，不能试算。",
        )

    version = int(row["version"])
    code_path = operator_service.op_dir(op, version) / "operator.py"
    if not code_path.exists():
        try:
            operator_service._write_code(
                op,
                version,
                row["code"],
                {"op": op, "version": f"v{version}", "restored": True},
            )
        except ApiError:
            raise
        except Exception as exc:  # noqa: BLE001 - 落盘失败按环境未就绪处理
            raise ApiError(
                "common.not_ready",
                f"节点 {node_label} 的算子代码取不到（{type(exc).__name__}），稍后再试。",
            ) from exc

    names = _field_names(spec)
    if samples:
        # 请求体带了行：按声明字段整理成算子要的对象行，不再回落到节点样例
        sample_rows = (
            [{name: item.get(name) for name in names} for item in samples]
            if names
            else [dict(item) for item in samples]
        )
    else:
        sample_source = spec
        if not names:
            names, sample_source = await _upstream_sample_source(all_, model_id, node)
        sample_rows = _sample_dicts(sample_source, names) if names else []
    if not sample_rows:
        raise ApiError(
            "common.bad_param",
            f"节点 {node_label} 还没有测试数据，先在节点上填几行样例再试算。",
        )

    params: dict[str, Any] = {}
    raw_params = spec.get("params")
    if isinstance(raw_params, dict):
        params = dict(raw_params)

    result = sandbox.run_operator(
        code_path,
        form=str(row["form"]),
        sample_rows=sample_rows,
        params=params,
    )
    if not result.ok:
        raise ApiError(
            "common.not_ready",
            f"节点 {node_label} 试算没有跑通：{result.detail}",
        )

    declared = _declared_fields(row["output_schema"])
    if not declared:
        declared = _declared_fields(spec)
    out_names = [name for name, _type in declared]
    out_types = {name: type_text for name, type_text in declared}

    raw_out = result.out
    items: list[Any]
    if isinstance(raw_out, list):
        items = raw_out
    elif isinstance(raw_out, dict):
        items = [raw_out]
    else:
        items = []

    rows: list[list[Any]] = []
    for item in items:
        if isinstance(item, dict):
            if out_names:
                rows.append([item.get(name) for name in out_names])
            else:
                rows.append(list(item.values()))
        elif isinstance(item, (list, tuple)):
            rows.append(list(item))
        else:
            rows.append([item])

    if not out_names:
        width = len(rows[0]) if rows else 0
        out_names = [f"c{index + 1}" for index in range(width)]

    columns = [
        {"name": name, "type": str(out_types.get(name) or "unknown")} for name in out_names
    ]
    return columns, rows


async def preview(
    db: Any,
    user: dict[str, Any],
    model_id: str,
    body: dict[str, Any],
) -> dict[str, Any]:
    """`POST /models/{id}/preview`：点一个节点看结果（纯计算，不落库）。

    节点绑了算子（`spec.operator_ref`）时在隔离沙箱里真执行一遍，
    跑不通就把原因如实返回，不用样例数据顶替；没绑算子的节点回显样例数据。
    `columns` 取算子声明的输出字段，其次取 `spec.fields`。

    请求体可以带内联样例行（`sample_rows` 或 `rows`，最多
    `MAX_INLINE_SAMPLE_ROWS` 行 / `MAX_INLINE_SAMPLE_BYTES` 字节）：给了就用它当输入，
    没给才回落到节点上冻结的样例。这些行只在本次请求的内存里，不写库、不进日志、
    不进审计。
    """
    node_id = body.get("node_id")
    if not isinstance(node_id, str) or not node_id.strip():
        raise bad_param("node_id", "必须是非空字符串")
    node_id = node_id.strip()
    limit = _parse_limit(body.get("limit"), PREVIEW_DEFAULT_LIMIT, PREVIEW_MAX_LIMIT, "limit")
    # 画布可以直传几行数据试算：只在本次请求的内存里用，不落库、不进日志、不进审计
    inline = _inline_sample_rows(body)

    started = time.perf_counter()
    one, all_ = _reader(db)
    head = await one(_HEAD_SQL, (model_id,))
    if head is None or not can_see(user, head, await visible_workspace_ids(db, user)):
        raise ApiError("model.not_found")
    node = await one(
        "SELECT node_id, node_type, title, sub, x, y, w, h, spec_json"
        "  FROM dfc_model_node WHERE model_id = %s AND node_id = %s",
        (model_id, node_id),
    )
    if node is None:
        raise ApiError("model.node_not_found")

    node_view = _node_out(node)
    spec = node_view["spec"]
    # 接口契约 :915：试算也按当前图合同读，旧平铺 op/op_version 一律 400 定位拒绝。
    # 不能落到下面「没有 operator_ref 就回显样例」的分支：那等于把旧键静默忽略，
    # 还会用样例数据冒充执行结果。
    legacy = flat_operator_problem(spec, node_view.get("title") or node_id)
    if legacy is not None:
        raise bad_param("nodes", legacy)
    # 接口契约 :1038/:1046：试算与保存/发布走同一套合同。vtable 主键与索引若
    # 还是旧形状或 key/index 投影不一致，说明这张图存下去也建不出索引，直接 400
    # 定位拒绝，不拿样例/算子输出冒充可运行结果。
    if node_view.get("type") == "vtable":
        _check_node_field_decls(
            node_view["id"], node_view.get("title") or "", "vtable", spec
        )
    if _operator_pin(spec) is not None:
        # 节点绑了算子：真在沙箱里跑，跑不通就说清楚为什么，不回显样例
        columns, all_rows = await _preview_with_operator(
            one, all_, model_id, node, spec, samples=inline
        )
    elif inline is not None:
        # 请求里带了行：直接拿它当输入回显（纯内存，不落库、不读节点样例）
        ordered = _inline_order(spec, inline)
        all_rows = [[item.get(name) for name in ordered] for item in inline]
        columns = _inline_columns(spec, ordered)
    else:
        all_rows = await _collect_rows(one, all_, model_id, node)
        columns = _columns_of(spec, all_rows)
        names = _field_names(spec)
        if names and all_rows and len(all_rows[0]) == len(names) and _sample_rows(spec):
            # samples 是对象数组时，按 fields 顺序输出，不要依赖 dict 顺序
            raw = spec.get("samples")
            if isinstance(raw, list) and raw and isinstance(raw[0], dict):
                all_rows = [
                    [item.get(name) for name in names] for item in raw if isinstance(item, dict)
                ]
    rows = preview_rows(all_rows, limit)
    elapsed_ms = int((time.perf_counter() - started) * 1000)
    return {
        "node_id": node_view["id"],
        "node_title": node_view["title"],
        "columns": columns,
        "rows": rows,
        "total": len(all_rows),
        "ms": elapsed_ms,
    }
