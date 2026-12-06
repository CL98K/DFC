"""数据源服务层（接口契约 §9.2 / 架构 §9.6.5）。

职责：CRUD、凭据加解密、脱敏回显、`datasource.in_use` 反查、能力（capabilities）拼装。

纪律：
- 凭据只经 `dfc.services.crypto`（AES-256-GCM，AAD = 数据源 id）落库；**任何返回值都不
  含凭据，也不含「已设置」之类的旁证**，审计 target 里不出现地址、凭据或 DSN。
- 合法键、必填、类型能力全部问 `dfc/services/meta/drivers.py`，本模块不复制 type → 字段映射。
- 服务层不 import tornado；外部 IO（探测、预览）不在这里做，见 `probe.py`。
"""

from __future__ import annotations

import logging
from typing import Any

from psycopg import errors as pg_errors
from psycopg.types.json import Jsonb

from dfc.common.errors import ApiError, bad_param
from dfc.common.ids import new_id
from dfc.common.timeutil import fmt
from dfc.services import asset_category, crypto
from dfc.services.auth import audit as audit_service
from dfc.services.auth import perm
from dfc.services.meta import drivers
from dfc.services.workspace import scope

log = logging.getLogger(__name__)

STATUS_UNKNOWN = "unknown"
STATUS_CONNECTED = "connected"
STATUS_ERROR = "error"

#: 名称长度上限（与前端输入框一致）。
MAX_NAME_LENGTH = 128
#: 备注长度上限。
MAX_REMARK_LENGTH = 500

_COLUMNS = (
    "id, name, type, type_label, host, db_name, db_user, cred_cipher, status,"
    " table_count, last_probe, created_at, remark, source_class, config, created_by,"
    " workspace_id, category_id, revision"
)

#: 兼容字段：请求体里平铺出现的旧 SQL 形状。
_LEGACY_KEYS = ("host", "port", "db_name", "user")


# --------------------------------------------------------------------------- #
# 行 → 响应
# --------------------------------------------------------------------------- #
def _ts(value: Any) -> str | None:
    """TIMESTAMPTZ → 控制面时间串（`YYYY-MM-DD HH:MM:SS`，Asia/Shanghai）。

    不能直接 `fmt(value)`：`timeutil.fmt(None)` 会返回**当前时刻**，把「从未探测」
    变成「刚探测过」。NULL 必须原样保留。
    """
    return None if value is None else fmt(value)


#: 驱动未登记时的「能力未知」形状：六键齐全，但一律不报可用（契约 §9.2
#: 「能力未知不能报 true」）。列表不能因为库里某行存着已下线/未知的类型就整页 400。
_UNKNOWN_CAPABILITIES: dict[str, Any] = {
    "can_read": False,
    "can_write": False,
    "stable_order": False,
    "checkpoint_kind": None,
    "block_atomic": False,
    "driver_installed": False,
}


def _row_object(row: dict[str, Any], category_names: dict[str, str] | None = None) -> dict[str, Any]:
    """列表/详情/创建更新回显**共用**的数据源对象（契约 §9.2 第 803-830 行）。

    契约要求列表、详情、创建/更新回显共用同一目标形状：`type/type_label/source_class`
    由已登记驱动派生、`config` 是当前类别的**脱敏**配置、`capabilities` 固定六键
    （能力未知不能报 true）。契约第 822 行点名「列表不含 config/capabilities、详情缺
    source_class」是实现与合同的差异，故三者都在这里统一给出，不再只挂在详情上。
    末尾追加 `workspace_id` / `category_id` / `category_name` / `revision`：
    `category_id` 是该数据源所属的**业务分类**，`revision` 即 `POST /assets/move` 的
    `expected_revision` 取值。

    `host/port/db_name/user` 是**过渡期兼容字段**（前端列表仍读它们，web 由另一批次
    改造）：契约「列表不退回顶层 host/port/db_name/user」的最终形态是只留 `config`，
    删字段要等前端切到 `config` 后单独一批做，这里不提前拆。
    """
    host, port = drivers.split_target(row["host"])
    category_id = row["category_id"]
    try:
        spec = drivers.spec_of(row["type"])
    except ApiError:
        # 库里存着已下线/未知类型（登记改过、或历史数据）：只降级这一行的派生字段，
        # 不让整页列表变成 400。类别照库里原样给，不回退去猜。
        spec = None
    return {
        "id": row["id"],
        "name": row["name"],
        "type": row["type"],
        "type_label": row["type_label"],
        # 契约：类别来自驱动登记，不从旧 SQL 字段猜；库里为空时用同一份登记回填。
        "source_class": row.get("source_class") or (spec.source_class if spec else None),
        "host": host,
        "port": port,
        "db_name": row["db_name"] or "",
        "user": row["db_user"] or "",
        "status": row["status"],
        "table_count": int(row["table_count"] or 0),
        "last_probe": _ts(row["last_probe"]),
        # 列清单「创建时间」：与 last_probe 同样输出墙钟串；老数据 NULL 原样保留。
        "created_at": _ts(row["created_at"]),
        "remark": row["remark"] or "",
        "config": drivers.desensitize_config(row.get("config")),
        "capabilities": drivers.capabilities(spec.key) if spec else dict(_UNKNOWN_CAPABILITIES),
        "workspace_id": row["workspace_id"],
        "category_id": category_id,
        "category_name": (category_names or {}).get(str(category_id), ""),
        "revision": int(row["revision"] or 0),
    }


async def _row_payload(db: Any, row: dict[str, Any]) -> dict[str, Any]:
    """详情/创建/更新回显：共用对象 + 该行所属业务分类的展示名。"""
    names = await asset_category.names_of(db, [row["category_id"]])
    return _row_object(row, names)


# --------------------------------------------------------------------------- #
# 读取
# --------------------------------------------------------------------------- #
async def require_row(db, ds_id: str) -> dict[str, Any]:
    """按 id 取数据源行；不存在 → 404 `datasource.not_found`。"""
    row = await db.fetch_one(
        f"SELECT {_COLUMNS} FROM dfc_datasource WHERE id = %s AND deleted_at IS NULL", (ds_id,)
    )
    if row is None:
        raise ApiError("datasource.not_found")
    return row


async def visible_row(db, user: dict[str, Any] | None, ds_id: str) -> dict[str, Any]:
    """可见数据源行：不属于当前账号可见空间 → 404 `datasource.not_found`。

    契约 §9.9.1「不可见对象按统一 404 规则隐藏」：403 本身就是一条存在性泄露，
    所以非成员看到的是「不存在」而不是「无权访问」。
    """
    row = await require_row(db, ds_id)
    if not scope.is_global((user or {}).get("role")):
        ids = await scope.member_workspace_ids(db, user)
        if not scope.filter_visible(ids, str(row["workspace_id"] or "")):
            raise ApiError("datasource.not_found")
    return row


async def writable_row(db, user: dict[str, Any] | None, ds_id: str) -> dict[str, Any]:
    """写路径：可见 + active 成员 + 空间未归档（归档写 → 409 `workspace.not_active`）。"""
    row = await visible_row(db, user, ds_id)
    await scope.assert_member(db, user, str(row["workspace_id"] or ""), write=True)
    return row


async def readable_row(db, user: dict[str, Any] | None, ds_id: str) -> dict[str, Any]:
    """读路径：可见 + 该业务空间 `datasource.read` 动作。

    契约 §9.2「数据源意图矩阵」与 §8.2：列表/详情/已缓存 tables/columns 都是
    `datasource.read`∩active 成员。可见（`visible_row`）只保证是空间 active 成员，
    不保证具备本条动作；这里补「模块位 ∧ 成员 read 动作」的空间级判定（§9.7 L3）。

    顺序：先 `visible_row`（不可见 → 404 `datasource.not_found`，不泄露存在性），
    再做动作判定（可见但动作不足 → 403 `auth.forbidden`，data 含 module_id/action）。
    `perm.assert_space` 对 SUPER 恒真，不会改变超级管理员行为。
    """
    row = await visible_row(db, user, ds_id)
    perm.assert_space(user, str(row["workspace_id"] or ""), "datasource", "read")
    return row


async def probe_row(db, user: dict[str, Any] | None, ds_id: str) -> dict[str, Any]:
    """探测路径：可见 + 该业务空间 `datasource.probe` 动作。

    契约 §9.2：「POST /datasources/{id}/test，以及确实发起连接/结构发现的探测任务」
    用独立 `datasource.probe`∩active 成员，**不隐含 read**；授权先于外部 I/O。
    与 `readable_row` 分开，避免把 probe 与 read 混为一档。
    """
    row = await visible_row(db, user, ds_id)
    perm.assert_space(user, str(row["workspace_id"] or ""), "datasource", "probe")
    return row


async def list_all(
    db,
    *,
    user: dict[str, Any] | None = None,
    workspace_id: str | None = None,
    category_id: str | None = None,
) -> list[dict[str, Any]]:
    """当前账号可见的数据源（数组接口，不套分页）。

    `user` 决定可见范围：super / auditor 看全部；其余账号只看自己 active 空间的数据源
    （契约 §8.2「动作 ∩ 成员」）。`workspace_id` 给了就按空间过滤，且该空间不可见时
    按 `workspace.not_found` 404（§9.9.1 统一 404）。`category_id` 给了就按业务分类过滤。

    空间级动作门（§9.2「列表 = `datasource.read`∩active 成员」）：
    - 显式 `workspace_id`：先可见（不可见 404），再判该空间 `datasource.read`
      （可见但动作不足 403）。
    - 未给 `workspace_id`（多空间聚合）：按成员空间逐个判 `datasource.read`，只保留
      其中有 read 动作的空间——只看到自己能读的那部分，不因某一空间缺 read 而整体报错。
    """
    conditions: list[str] = ["deleted_at IS NULL"]
    params: list[Any] = []
    if workspace_id:
        await scope.visible_workspace_row(db, user, workspace_id)
        # 显式空间：先可见（不可见 404），再判该空间 datasource.read（可见但动作不足 403）。
        perm.assert_space(user, str(workspace_id), "datasource", "read")
        conditions.append("workspace_id = %s")
        params.append(workspace_id)
    else:
        visible = await scope.member_workspace_ids(db, user)
        if visible is not None:
            # 多空间聚合：只保留当前账号具备 datasource.read 的成员空间；一个都没有就回空表，
            # 不因为某个空间缺 read 动作而整体报错（每个空间各自独立判权）。
            readable = sorted(
                ws
                for ws in visible
                if "read" in perm.space_actions(user, str(ws), "datasource")
            )
            if not readable:
                return []
            conditions.append("workspace_id = ANY(%s)")
            params.append(readable)
    if category_id:
        conditions.append("category_id = %s")
        params.append(category_id)
    where = f" WHERE {' AND '.join(conditions)}" if conditions else ""
    rows = await db.fetch_all(
        f"SELECT {_COLUMNS} FROM dfc_datasource{where} ORDER BY created_at DESC, id DESC",
        tuple(params),
    )
    names = await asset_category.names_of(db, [row["category_id"] for row in rows])
    return [_row_object(row, names) for row in rows]


def table_display_name(schema_name: str | None, table_name: str) -> str:
    """`schema.table` 展示名：默认 schema 用裸表名，其余带前缀。"""
    schema = (schema_name or "").strip()
    if schema in ("", "public"):
        return table_name
    return f"{schema}.{table_name}"


#: 平台自建表前缀：本系统的元数据表与运行面表，探测数据源时一律不登记、不展示
#: （用户裁决 2026-11-22「过滤平台自建表」）。
PLATFORM_TABLE_PREFIX = "dfc_"
#: 唯一不带 `dfc_` 前缀的平台表（历史命名遗留，见架构 A.1 的 `task_state`）。
PLATFORM_EXTRA_TABLES = ("task_state",)


def is_platform_table(table_name: str | None) -> bool:
    """是否为平台自建表（`dfc_*` 或 `task_state`）。"""
    name = (table_name or "").strip()
    return name.startswith(PLATFORM_TABLE_PREFIX) or name in PLATFORM_EXTRA_TABLES


async def tables_of(db, ds_id: str) -> list[dict[str, Any]]:
    """探测缓存里的表结构（`dfc_ds_table` + `dfc_ds_column`）。

    平台自建表（`dfc_*` 与历史遗留的 `task_state`）一律不返回：内部数据集如果指向
    平台自己的库，用户看到的应该是业务表，不是 DFC 的元数据表（用户裁决 2026-11-22）。
    探测侧已在 SQL 源头过滤，这里再兜一层防旧缓存行。
    """
    table_rows = await db.fetch_all(
        "SELECT schema_name, table_name, comment, row_est, primary_key"
        " FROM dfc_ds_table WHERE ds_id = %s ORDER BY schema_name, table_name",
        (ds_id,),
    )
    tables = [row for row in table_rows if not is_platform_table(row["table_name"])]
    columns = await db.fetch_all(
        "SELECT schema_name, table_name, col_name, data_type, nullable, key_kind, comment"
        " FROM dfc_ds_column WHERE ds_id = %s ORDER BY schema_name, table_name, ordinal",
        (ds_id,),
    )
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for column in columns:
        key = (column["schema_name"] or "", column["table_name"])
        grouped.setdefault(key, []).append(
            {
                "name": column["col_name"],
                "type": column["data_type"],
                "nullable": bool(column["nullable"]),
                "key": column["key_kind"] or "",
                "comment": column["comment"] or "",
            }
        )
    return [
        {
            "name": table_display_name(table["schema_name"], table["table_name"]),
            "comment": table["comment"] or "",
            "row_est": int(table["row_est"]) if table["row_est"] is not None else None,
            "primary_key": table["primary_key"] or "",
            "columns": grouped.get((table["schema_name"] or "", table["table_name"]), []),
        }
        for table in tables
    ]


#: 「列举对象」不支持时的客户可见原因（`docs/impl/handler-conventions.md` §5：不写字段名/错误码）。
NO_READ_REASON = "这类数据源只写不读，没有可列举的对象。"
DRIVER_MISSING_REASON = (
    "服务端没有安装这类数据源的驱动，探测不出对象清单；"
    "请联系管理员安装驱动后重新探测。"
)


def catalog_capability(ds_type: str) -> tuple[bool, str | None]:
    """这个类型能不能列举对象清单 → `(supported, reason)`。

    依据 `drivers.capabilities` 的 `can_read` 与 `driver_installed`，**不看缓存里有没有
    数据**：缓存空只说明还没探测过（`object_catalog` 的 `probed=false`），不代表这个
    类型不支持。两者必须分开说，否则「还没探测」会被误读成「这个库没有表」。
    """
    caps = drivers.capabilities(ds_type)
    if not caps["can_read"]:
        return False, NO_READ_REASON
    if not caps["driver_installed"]:
        return False, DRIVER_MISSING_REASON
    return True, None


def _catalog_item(item: dict[str, Any]) -> dict[str, Any]:
    """对象清单的一项：只给列数，列由单表端点取（一个库几百列，列表不该全带）。"""
    return {
        "name": item["name"],
        "comment": item["comment"],
        "row_est": item["row_est"],
        "primary_key": item["primary_key"],
        "column_count": len(item["columns"]),
    }


async def object_catalog(
    db, ds_id: str, *, user: dict[str, Any] | None = None
) -> dict[str, Any]:
    """`GET /datasources/{id}/tables`：已探测缓存里的对象清单 + 能力。

    只读 `dfc_ds_table` / `dfc_ds_column` 缓存，**不发起外部连接、不因缓存缺失自动
    探测**（契约 `:788`）。三种状态分开给，不让「没有」冒充「不支持」：

    - `supported=false` + `reason`：这个类型本身列不出来（驱动未安装、只写不读）；
    - `probed=false`：类型支持，但还没有探测过，所以清单为空；
    - 其余情况 `tables` 就是缓存里的真实清单（可能是空数组，代表探测过但确实没有表）。
    """
    row = await readable_row(db, user, ds_id)
    spec = drivers.spec_of(row["type"])
    supported, reason = catalog_capability(row["type"])
    tables = [_catalog_item(item) for item in await tables_of(db, ds_id)]
    probed_at = _ts(row["last_probe"])
    return {
        "datasource_id": row["id"],
        "type": row["type"],
        "type_label": row["type_label"],
        "source_class": row["source_class"] or spec.source_class,
        "supported": supported,
        "reason": reason,
        "probed": probed_at is not None,
        "probed_at": probed_at,
        "count": len(tables),
        "tables": tables,
    }


def _find_table(tables: list[dict[str, Any]], requested: str) -> dict[str, Any] | None:
    """按展示名找表：`users` 与 `public.users` 都认（默认 schema 的展示名是裸表名）。"""
    for item in tables:
        if item["name"] == requested:
            return item
    if "." in requested:
        schema, bare = requested.split(".", 1)
        if schema.lower() == "public" and bare:
            for item in tables:
                if item["name"] == bare:
                    return item
    return None


async def table_columns(
    db, ds_id: str, table: Any, *, user: dict[str, Any] | None = None
) -> dict[str, Any]:
    """`GET /datasources/{id}/tables/{table}/columns`：单表的缓存列清单。

    表不在缓存里 → 404 `datasource.table_not_found`（与 `probe.preview` 同一口径，
    不返回空列冒充「这张表没有列」）。
    """
    row = await readable_row(db, user, ds_id)
    spec = drivers.spec_of(row["type"])
    requested = str(table or "").strip()
    if not requested:
        raise ApiError("datasource.table_not_found")
    matched = _find_table(await tables_of(db, ds_id), requested)
    if matched is None:
        raise ApiError("datasource.table_not_found")
    return {
        "datasource_id": row["id"],
        "type": row["type"],
        "type_label": row["type_label"],
        "source_class": row["source_class"] or spec.source_class,
        "probed_at": _ts(row["last_probe"]),
        "table": {
            "name": matched["name"],
            "comment": matched["comment"],
            "row_est": matched["row_est"],
            "primary_key": matched["primary_key"],
        },
        "count": len(matched["columns"]),
        "columns": matched["columns"],
    }


async def detail(
    db, ds_id: str, *, user: dict[str, Any] | None = None
) -> dict[str, Any]:
    """`GET /datasources/{id}`：对象 + 已探测表结构；不可见 → 404。"""
    row = await readable_row(db, user, ds_id)
    payload = await _row_payload(db, row)
    payload["tables"] = await tables_of(db, ds_id)
    return payload


# --------------------------------------------------------------------------- #
# 凭据
# --------------------------------------------------------------------------- #
def _pack(keyring, ds_id: str, credentials: dict[str, str]) -> str | None:
    if not credentials:
        return None
    if keyring is None:  # 没配 `DFC_SECRET_KEY` 时不允许把口令落成明文
        raise ApiError("common.bad_param", "服务端未配置凭据加密密钥，无法保存凭据")
    return crypto.pack_credentials(keyring, ds_id, credentials)


def _unpack(keyring, ds_id: str, blob: str | None) -> dict[str, str]:
    if not blob:
        return {}
    if keyring is None:
        raise ApiError("common.bad_param", "服务端未配置凭据加密密钥，无法读取该数据源的凭据")
    try:
        return crypto.unpack_credentials(keyring, ds_id, blob)
    except crypto.CredentialError:
        log.warning("数据源凭据无法解密，按空凭据继续：%s", ds_id)
        return {}


async def credentials_of(row: dict[str, Any], keyring) -> dict[str, str]:
    """探测/预览用的明文凭据（只在进程内使用，绝不回显）。"""
    return _unpack(keyring, row["id"], row.get("cred_cipher"))


# --------------------------------------------------------------------------- #
# 请求体解析
# --------------------------------------------------------------------------- #
def _clean_name(body: dict[str, Any]) -> str:
    raw = body.get("name")
    if not isinstance(raw, str) or not raw.strip():
        raise ApiError("datasource.name_required", "数据源名称必填")
    name = raw.strip()
    if len(name) > MAX_NAME_LENGTH:
        raise bad_param("name", f"长度不能超过 {MAX_NAME_LENGTH} 个字符")
    return name


def _clean_remark(body: dict[str, Any], fallback: str = "") -> str:
    if "remark" not in body:
        return fallback
    raw = body["remark"]
    if raw is None:
        return ""
    if not isinstance(raw, str):
        raise bad_param("remark", "必须是字符串")
    remark = raw.strip()
    if len(remark) > MAX_REMARK_LENGTH:
        raise bad_param("remark", f"长度不能超过 {MAX_REMARK_LENGTH} 个字符")
    return remark


def _legacy_of(body: dict[str, Any]) -> dict[str, Any]:
    """兼容旧的平铺 SQL 输入（host/port/db_name/user/database）。"""
    legacy: dict[str, Any] = {}
    for key in _LEGACY_KEYS:
        value = body.get(key)
        if value is not None and value != "":
            legacy[key] = value
    if "db_name" not in legacy:
        value = body.get("database")
        if value is not None and value != "":
            legacy["db_name"] = value
    return legacy


def _config_of(body: dict[str, Any]) -> dict[str, Any]:
    raw = body.get("config")
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise bad_param("config", "必须是对象")
    return raw


def _credentials_of(body: dict[str, Any]) -> dict[str, str]:
    raw = body.get("credentials")
    if raw is None or raw == "":
        return {}
    if not isinstance(raw, dict):
        raise bad_param("credentials", "必须是对象")
    credentials: dict[str, str] = {}
    for key, value in raw.items():
        if value is None or value == "":
            continue
        if not isinstance(value, (str, int, float)):
            raise bad_param("credentials", "取值必须是字符串")
        credentials[str(key)] = str(value)
    return credentials


def _clear_flag(body: dict[str, Any]) -> bool:
    """`clear` 标志：**显式**清除已存凭据（契约 :743）。

    只认布尔真值或非空数组（数组表示「列出要清除的凭据键」，语义同为清空已存口令）。
    缺省、`null`、`false`、空数组都表示「不清除」——凭据省略或空串一律保留，
    这是契约里凭据不清空规则的默认分支。
    """
    raw = body.get("clear")
    if raw is None or raw is False:
        return False
    if raw is True:
        return True
    if isinstance(raw, list):
        return bool(raw)
    raise bad_param("clear", "必须是布尔值或凭据键数组")


def _expected_revision(body: dict[str, Any]) -> int | None:
    """`expected_revision`：给出即做 CAS（§9.2 统一资产版本号）。"""
    raw = body.get("expected_revision")
    if raw is None or raw == "":
        return None
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise bad_param("expected_revision", "必须是整数")
    if raw < 0:
        raise bad_param("expected_revision", "不能为负数")
    return raw


def _host_column(spec: drivers.DriverSpec, config: dict[str, Any], columns: dict[str, str]) -> str:
    """`host` 列的落库形状（§3.4：SQL 带端口，其余存端点或 input_id）。"""
    if spec.source_class == drivers.SOURCE_CLASS_SQL:
        return f"{config['host']}:{config['port']}"
    return columns.get("host") or ""


async def _workspace_of(db, user: dict[str, Any] | None, body: dict[str, Any]) -> str:
    """新建数据源落在哪个业务空间（契约 §9.2 / `:98`）。

    必须由请求显式给出：没有默认空间可兜底（`dfc_datasource.workspace_id` 的列默认值已
    随设计取消）。这里先取空间再校验成员身份（写权限），越权在建连接、写库之前就拒绝。
    """
    workspace_id = asset_category.require_workspace_id(body)
    await scope.assert_member(db, user, workspace_id, write=True)
    return workspace_id


async def _assert_file_binding(
    db, spec: drivers.DriverSpec, config: dict[str, Any], ds_id: str
) -> None:
    """FILE 数据源绑定文件时的校验（契约 §9.2.1：只有 ready 的受控输入可被引用）。

    绑定必须是**本数据源下**已就绪的文件：跨数据源借用会让占用反查、删除裁决与发布
    依赖（pin）指向两个不同的对象；未就绪的文件读出来只有半截内容，所以保存时就拒绝，
    而不是等到执行期才发现。
    """
    if spec.source_class != drivers.SOURCE_CLASS_FILE:
        return
    input_id = (config or {}).get("input_id")
    if not input_id:
        return
    row = await db.fetch_one(
        "SELECT id, state FROM dfc_file_input WHERE id = %s AND ds_id = %s",
        (input_id, ds_id),
    )
    if row is None:
        raise bad_param(
            "config",
            "选中的文件不在这个数据源下，请先在这个数据源里上传文件，校验通过后再选",
        )
    if row["state"] == "ready":
        return
    if row["state"] == "failed":
        raise ApiError(
            "file_input.state_conflict",
            "这个文件没有通过校验，请重新上传，校验通过后再保存数据源",
        )
    raise ApiError(
        "file_input.state_conflict",
        "这个文件还在校验中，等校验通过后再保存数据源",
    )


# --------------------------------------------------------------------------- #
# 写
# --------------------------------------------------------------------------- #
async def create(db, *, keyring, user, body: Any, ip: str | None = None) -> dict[str, Any]:
    """`POST /datasources`：创建数据源，返回回显对象。"""
    if not isinstance(body, dict):
        raise bad_param("body", "必须是 JSON 对象")
    name = _clean_name(body)
    spec = drivers.spec_of(body.get("type"))
    config, secrets, columns = drivers.normalize_config(
        spec.key, _config_of(body), legacy=_legacy_of(body)
    )
    credentials = dict(secrets)
    credentials.update(_credentials_of(body))
    workspace_id = await _workspace_of(db, user, body)
    perm.assert_space(user, workspace_id, "datasource", "create")
    category_id = await asset_category.category_of(
        db, workspace_id, body.get(asset_category.FIELD), required=True
    )
    if spec.source_class == drivers.SOURCE_CLASS_FILE and config.get("input_id"):
        # 新建时还没有 ds_id，任何已存在的文件输入都不属于这个新数据源
        raise bad_param(
            "config",
            "文件输入数据源要先保存，再在它下面上传文件；文件校验通过后才能选为来源",
        )

    ds_id = new_id("ds_")
    now = fmt()
    params = (
        ds_id,
        name,
        spec.key,
        spec.label,
        _host_column(spec, config, columns),
        columns.get("db_name") or "",
        columns.get("db_user") or "",
        _pack(keyring, ds_id, credentials),
        STATUS_UNKNOWN,
        0,
        _clean_remark(body),
        now,
        now,
        spec.source_class,
        Jsonb(config),
        (user or {}).get("id"),
        workspace_id,
        category_id,
    )
    async with db.transaction() as conn:
        try:
            await conn.execute(
                "INSERT INTO dfc_datasource"
                " (id, name, type, type_label, host, db_name, db_user, cred_cipher, status,"
                "  table_count, remark, created_at, updated_at, source_class, config, created_by,"
                "  workspace_id, category_id)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                params,
            )
        except pg_errors.UniqueViolation as exc:
            # 迁移 0034 的部分唯一索引：同一空间内未删除数据源不得重名
            raise ApiError("datasource.name_taken", f"数据源名字「{name}」已存在") from exc
        await audit_service.record_for(
            db, user, "新建数据源", f"{name}（{ds_id}）", ip=ip, conn=conn
        )
    return await _row_payload(db, await require_row(db, ds_id))


async def update(db, *, keyring, user, ds_id: str, body: Any, ip: str | None = None) -> dict[str, Any]:
    """`PUT /datasources/{id}`：部分更新，config 合并后整体重校验。

    凭据省略或空串**保留**已存口令；要清除必须显式给 `clear`（契约 :743）。
    给出 `expected_revision` 时按它做 CAS：库内版本已变 → 409 `asset.version_conflict`。
    """
    if not isinstance(body, dict):
        raise bad_param("body", "必须是 JSON 对象")
    row = await writable_row(db, user, ds_id)
    perm.assert_space(user, str(row["workspace_id"] or ""), "datasource", "update")
    expected = _expected_revision(body)
    if expected is not None:
        scope.require_revision_match(expected, row["revision"], "asset.version_conflict")
    spec = drivers.spec_of(row["type"])

    new_type = row["type"]
    if body.get("type") not in (None, ""):
        requested = str(body["type"]).strip().lower()
        if requested != row["type"]:
            target = drivers.spec_of(requested)
            if target.source_class != spec.source_class:
                raise bad_param(
                    "type",
                    "不允许跨类变更数据源类型（当前为"
                    f"「{drivers.CLASS_LABELS.get(spec.source_class, spec.source_class)}」）",
                )
            spec = target
            new_type = target.key

    name = _clean_name(body) if "name" in body else row["name"]
    remark = _clean_remark(body, fallback=row["remark"] or "")

    merged = dict(row["config"] or {})
    if body.get("config") is not None:
        merged.update(_config_of(body))
    config, secrets, columns = drivers.normalize_config(
        new_type, merged, legacy=_legacy_of(body)
    )
    await _assert_file_binding(db, spec, config, ds_id)

    wanted = _credentials_of(body)
    clearing = _clear_flag(body)
    if clearing and wanted:
        raise bad_param("credentials", "clear 与 credentials 不能同时给出")
    stored = _unpack(keyring, ds_id, row["cred_cipher"])
    if clearing:
        # 只清「已存」口令；config 里显式给出的密钥仍然按本次请求落库。
        credentials: dict[str, str] = dict(secrets)
    else:
        credentials = dict(stored)
        credentials.update(secrets)
        credentials.update(wanted)

    changed = (
        new_type != row["type"]
        or config != (row["config"] or {})
        or credentials != stored
    )
    status = STATUS_UNKNOWN if changed else row["status"]
    # 业务分类可以单独改（不重新探测）：键缺失保持原值，显式给出则校验归属后改。
    category_id = await asset_category.category_of(
        db, str(row["workspace_id"] or ""), body.get(asset_category.FIELD), required=False
    )
    now = fmt()
    params: list[Any] = [
        name,
        new_type,
        spec.label,
        _host_column(spec, config, columns),
        columns.get("db_name") or "",
        columns.get("db_user") or "",
        _pack(keyring, ds_id, credentials),
        status,
        remark,
        Jsonb(config),
        category_id or row["category_id"],
        now,
    ]
    where = "id = %s"
    params.append(ds_id)
    if expected is not None:
        where += " AND COALESCE(revision, 0) = %s"
        params.append(expected)
    async with db.transaction() as conn:
        try:
            cursor = await conn.execute(
                "UPDATE dfc_datasource SET name = %s, type = %s, type_label = %s, host = %s,"
                " db_name = %s, db_user = %s, cred_cipher = %s, status = %s, remark = %s,"
                " config = %s, category_id = %s, updated_at = %s,"
                " revision = COALESCE(revision, 0) + 1"
                f" WHERE {where}",
                tuple(params),
            )
        except pg_errors.UniqueViolation as exc:
            # 改名撞上同空间其它未删除数据源（迁移 0034 的部分唯一索引）
            raise ApiError("datasource.name_taken", f"数据源名字「{name}」已存在") from exc
        if cursor.rowcount == 0:
            # 读到行之后被并发改动或删除：CAS 失败，整笔回滚。
            raise ApiError("asset.version_conflict", "数据源已被其他会话修改，请刷新后重试")
        await audit_service.record_for(
            db, user, "修改数据源", f"{name}（{ds_id}）", ip=ip, conn=conn
        )
    return await _row_payload(db, await require_row(db, ds_id))


async def delete(db, *, user, ds_id: str, ip: str | None = None) -> None:
    """`DELETE /datasources/{id}`；不可见 → 404，仍被引用 → 409 `datasource.in_use`。"""
    row = await writable_row(db, user, ds_id)
    perm.assert_space(user, str(row["workspace_id"] or ""), "datasource", "delete")
    async with db.transaction() as conn:
        # 行锁内「核验引用 → 删除」：否则核验刚通过就可能被执行注册抢先引用（契约 :749）
        locked = await conn.execute(
            "SELECT id FROM dfc_datasource WHERE id = %s AND deleted_at IS NULL FOR UPDATE",
            (ds_id,),
        )
        if await locked.fetchone() is None:
            raise ApiError("datasource.not_found")
        reasons = await in_use_reasons(db, ds_id, conn=conn)
        if reasons:
            raise ApiError(
                "datasource.in_use", "数据源仍被引用，请先解除引用：" + "；".join(reasons)
            )
        await conn.execute("DELETE FROM dfc_datasource WHERE id = %s", (ds_id,))
        await audit_service.record_for(
            db, user, "删除数据源", f"{row['name']}（{ds_id}）", ip=ip, conn=conn
        )


# --------------------------------------------------------------------------- #
# 引用反查（`datasource.in_use`）
# --------------------------------------------------------------------------- #
async def in_use_reasons(db, ds_id: str, *, conn: Any = None) -> list[str]:
    """列出阻止删除的引用；空列表表示可以删（架构 §9.2 的 409 语义）。

    传 `conn` 时全部计数都走这条连接，从而与删除路径的行锁同处一个事务
    （契约 :749「核验引用与删除在同一把数据源行锁下完成」）。
    """
    reasons: list[str] = []

    async def fetch(sql: str, params: tuple[Any, ...]) -> Any:
        if conn is None:
            return await db.fetch_value(sql, params)
        cursor = await conn.execute(sql, params)
        row = await cursor.fetchone()
        return None if row is None else next(iter(row.values()))

    steps = await fetch(
        "SELECT count(*) FROM dfc_flow_step"
        " WHERE (read_json::jsonb ->> 'ds_id') = %s OR (write_json::jsonb ->> 'ds_id') = %s",
        (ds_id, ds_id),
    )
    if steps:
        reasons.append(f"{int(steps)} 个流程步骤引用了它")

    releases = await fetch(
        "SELECT count(*) FROM dfc_flow_release WHERE snapshot_json LIKE %s",
        (f"%{ds_id}%",),
    )
    if releases:
        reasons.append(f"{int(releases)} 个已发布流程版本引用了它")

    # 执行面：`dfc_exec_step` 没有数据源列（迁移 0008:64-86），执行与数据源的关系只体现
    # 在它引用的那份发布快照里，所以按 (flow_id, release) 关联进行中的执行反查。
    running = await fetch(
        "SELECT count(*) FROM dfc_execution e"
        " JOIN dfc_flow_release r ON r.flow_id = e.flow_id AND r.release = e.release"
        " WHERE e.status = 'running' AND r.snapshot_json LIKE %s",
        (f"%{ds_id}%",),
    )
    if running:
        reasons.append(f"有 {int(running)} 个执行正在使用它，请等执行结束后再删除")

    file_inputs = await fetch(
        "SELECT count(*) FROM dfc_file_input WHERE ds_id = %s AND state <> 'deleted'",
        (ds_id,),
    )
    if file_inputs:
        reasons.append(f"{int(file_inputs)} 个文件输入挂在它上面")

    resources = await fetch(
        "SELECT count(*) FROM dfc_resource WHERE source_ds_id = %s", (ds_id,)
    )
    if resources:
        reasons.append(f"{int(resources)} 个数据资源引用了它")

    lineage = await fetch(
        "SELECT count(*) FROM dfc_lineage_field WHERE src_ds_id = %s", (ds_id,)
    )
    if lineage:
        reasons.append(f"{int(lineage)} 条血缘字段引用了它")

    # 恢复 / 备份引用（契约 §9.2：恢复/备份引用同样不隐式级联）。备份运行表本身不记数据源，
    # 备份对数据的占用体现为 `dfc_file_input_pin.holder_kind='backup'`，所以按「本数据源下的
    # 文件输入 + 备份 pin」反查；已软删的输入不进上面的 FILE 输入计数，只剩这条理由，不会被
    # 当成「没人用了」而删掉数据源。
    backups = await fetch(
        "SELECT count(*) FROM dfc_file_input_pin p"
        " JOIN dfc_file_input i ON i.id = p.input_id"
        " WHERE i.ds_id = %s AND p.holder_kind = 'backup'",
        (ds_id,),
    )
    if backups:
        reasons.append(f"{int(backups)} 个备份引用了它")
    return reasons