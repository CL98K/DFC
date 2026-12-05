"""目标 schema 初始化与校验（架构 §10.5.2、契约 §9.9.1）。

全新初始化不执行历史迁移：`schema/base.sql` 是冻结起点的表结构基线（仅结构、无数据），
`schema/delta.sql` 把它收敛到设计目标；两者合成唯一的 manifest 摘要，登记在
`dfc_schema_version`（`version=1`、`name='target_schema'`）。

纪律（对应设计 §10.5.2 的启动检查表）：
- 只由单初始化者在 schema 级 advisory 锁内建表，其他进程等待后只读复核；
- 结构一致即 ready；不一致默认拒绝启动，**不执行任何 DDL**；
- 仅当显式 `DFC_ENV ∈ {dev,test}`、显式 `DFC_SCHEMA_REBUILD` 授权、且目标 schema
  对象归属与外部依赖核验全部通过时，才允许逐对象重建；生产与未声明环境（默认
  production）一律拒绝；
- 重建从不 `DROP SCHEMA`：只删除 manifest 显式描述且已核验的对象，未知对象与非
  DFC 对象出现即拒绝，避免误删同库其他应用的数据；
- 不做历史迁移、回填、双读，也不提供页面清库入口。
"""

from __future__ import annotations

import hashlib
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

import psycopg
from psycopg import sql

from dfc.common.timeutil import utcnow

SCHEMA_DIR = Path(__file__).resolve().parent / "schema"

#: 组成目标结构的文件，按顺序执行；顺序本身就是依赖顺序
SCHEMA_FILES = ("base.sql", "delta.sql")

#: 目标 manifest 的身份：版本号进 `dfc_schema_version.version`，摘要进 `checksum`
MANIFEST_VERSION = 1
MANIFEST_NAME = "target_schema"

#: 目标 schema：base.sql/delta.sql 已冻结为 public，重建只在这个 schema 内逐对象进行
TARGET_SCHEMA = "public"

#: schema 级 advisory 锁（'dfc_sch' 的 ASCII + 序号），与数据面锁互不相干
ADVISORY_LOCK_KEY = 0x6466635F73636800

MIN_SERVER_VERSION = 15

#: 允许重建的环境变量与取值；未声明 `DFC_ENV` 时按 production（最严格）处理
ENV_VAR = "DFC_ENV"
DEFAULT_ENV = "production"
REBUILD_ENVS = frozenset({"dev", "test"})

#: 显式重建授权开关（生产环境有它也不放行）
REBUILD_FLAG = "DFC_SCHEMA_REBUILD"

#: manifest 里显式 CREATE 的对象种类（其余对象一律视为「未知对象」）
_KIND_TABLE = "table"
_KIND_VIEW = "view"
_KIND_MATVIEW = "materialized view"
_KIND_SEQUENCE = "sequence"
_KIND_FOREIGN_TABLE = "foreign table"
_KIND_FUNCTION = "function"
_KIND_PROCEDURE = "procedure"
_KIND_TYPE = "type"
_KIND_DOMAIN = "domain"

#: 重建时的删除顺序：先删依赖方，再删被依赖方；类型/域最后（列会引用它们）
_DROP_ORDER = (
    _KIND_VIEW,
    _KIND_MATVIEW,
    _KIND_TABLE,
    _KIND_FOREIGN_TABLE,
    _KIND_SEQUENCE,
    _KIND_FUNCTION,
    _KIND_PROCEDURE,
    _KIND_TYPE,
    _KIND_DOMAIN,
)

#: 每种对象的 DROP 模板；CASCADE 只在「外部依赖 + 未知对象」两轮核验通过后使用，
#: 因此级联只会带走本 schema 内、且已被 manifest 核验的从属对象。
_DROP_TEMPLATES = {
    _KIND_VIEW: "DROP VIEW IF EXISTS {} CASCADE",
    _KIND_MATVIEW: "DROP MATERIALIZED VIEW IF EXISTS {} CASCADE",
    _KIND_TABLE: "DROP TABLE IF EXISTS {} CASCADE",
    _KIND_FOREIGN_TABLE: "DROP FOREIGN TABLE IF EXISTS {} CASCADE",
    _KIND_SEQUENCE: "DROP SEQUENCE IF EXISTS {} CASCADE",
    _KIND_FUNCTION: "DROP FUNCTION IF EXISTS {} CASCADE",
    _KIND_PROCEDURE: "DROP PROCEDURE IF EXISTS {} CASCADE",
    _KIND_TYPE: "DROP TYPE IF EXISTS {} CASCADE",
    _KIND_DOMAIN: "DROP DOMAIN IF EXISTS {} CASCADE",
}

#: 解析 manifest SQL 里显式 CREATE 的对象；主键/唯一/外键/索引/触发器/列等从属对象不算。
_MANIFEST_OBJECT_RE = re.compile(
    r"^CREATE[ \t]+(?:OR[ \t]+REPLACE[ \t]+)?"
    r"(TABLE|VIEW|MATERIALIZED[ \t]+VIEW|SEQUENCE|FUNCTION|PROCEDURE|TYPE|DOMAIN|"
    r"FOREIGN[ \t]+TABLE)"
    r"[ \t]+(?:IF[ \t]+NOT[ \t]+EXISTS[ \t]+)?"
    r"public\.(?:\"([^\"]+)\"|([A-Za-z_][A-Za-z0-9_$]*))",
    re.IGNORECASE | re.MULTILINE,
)

#: 枚举目标 schema 内所有「非从属」对象；从属对象（索引、约束、触发器、TOAST、
#: 表行类型、自动数组类型）不参与归属判定，避免把 manifest 表自身的附属物报成未知。
_SCHEMA_OBJECTS_SQL = """
WITH ns AS (
    SELECT oid FROM pg_namespace WHERE nspname = %(schema)s
), objs AS (
    SELECT 'table' AS kind, c.relname AS name, c.oid AS oid,
           'pg_class'::regclass AS classid
      FROM pg_class c JOIN ns ON c.relnamespace = ns.oid
     WHERE c.relkind IN ('r', 'p')
    UNION ALL
    SELECT 'view', c.relname, c.oid, 'pg_class'::regclass
      FROM pg_class c JOIN ns ON c.relnamespace = ns.oid
     WHERE c.relkind = 'v'
    UNION ALL
    SELECT 'materialized view', c.relname, c.oid, 'pg_class'::regclass
      FROM pg_class c JOIN ns ON c.relnamespace = ns.oid
     WHERE c.relkind = 'm'
    UNION ALL
    SELECT 'sequence', c.relname, c.oid, 'pg_class'::regclass
      FROM pg_class c JOIN ns ON c.relnamespace = ns.oid
     WHERE c.relkind = 'S'
       -- serial/identity 列隐式创建的序列是表的从属对象（pg_depend a/i），
       -- manifest 里没有显式 CREATE SEQUENCE；归属跟随其表，不能算「未知对象」。
       AND NOT EXISTS (
             SELECT 1 FROM pg_depend d
              WHERE d.classid = 'pg_class'::regclass
                AND d.objid = c.oid
                AND d.deptype IN ('a', 'i'))
    UNION ALL
    SELECT 'foreign table', c.relname, c.oid, 'pg_class'::regclass
      FROM pg_class c JOIN ns ON c.relnamespace = ns.oid
     WHERE c.relkind = 'f'
    UNION ALL
    SELECT CASE WHEN t.typtype = 'd' THEN 'domain' ELSE 'type' END,
           t.typname, t.oid, 'pg_type'::regclass
      FROM pg_type t JOIN ns ON t.typnamespace = ns.oid
     WHERE t.typrelid = 0
       AND NOT (t.typelem <> 0 AND EXISTS (
             SELECT 1 FROM pg_type el
              WHERE el.oid = t.typelem AND el.typnamespace = t.typnamespace))
    UNION ALL
    SELECT CASE WHEN p.prokind = 'p' THEN 'procedure' ELSE 'function' END,
           p.proname, p.oid, 'pg_proc'::regclass
      FROM pg_proc p JOIN ns ON p.pronamespace = ns.oid
)
SELECT o.kind, o.name, e.extname
  FROM objs o
  LEFT JOIN pg_depend d
         ON d.classid = o.classid AND d.objid = o.oid AND d.deptype = 'e'
  LEFT JOIN pg_extension e ON e.oid = d.refobjid
 ORDER BY o.kind, o.name
"""

#: 其他 schema / 其他应用的表通过外键引用 manifest 表：外部依赖，拒绝重建。
_EXTERNAL_FK_SQL = """
SELECT src_ns.nspname, src.relname, con.conname, tgt.relname
  FROM pg_constraint con
  JOIN pg_class src ON src.oid = con.conrelid
  JOIN pg_namespace src_ns ON src_ns.oid = src.relnamespace
  JOIN pg_class tgt ON tgt.oid = con.confrelid
  JOIN pg_namespace tgt_ns ON tgt_ns.oid = tgt.relnamespace
 WHERE con.contype = 'f'
   AND tgt_ns.nspname = %(schema)s
   AND src_ns.nspname <> %(schema)s
 ORDER BY 1, 2, 3
"""

#: 其他 schema 的视图/函数/类型等依赖 manifest 对象：用 pg_identify_object 解析依赖方与
#: 被引用对象，凡依赖方落在目标 schema 之外即拒绝。`deptype` 只取 n/a——internal
#: 依赖（如 TOAST 表）是对象的内部从属物，随对象一起删除，不算外部依赖。
_EXTERNAL_DEPENDENT_SQL = """
WITH expected_class AS (
    SELECT c.oid, 'pg_class'::regclass AS classid
      FROM pg_class c
      JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE n.nspname = %(schema)s
       AND c.relname = ANY(%(relations)s)
       AND c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f')
), expected_routine AS (
    SELECT p.oid, 'pg_proc'::regclass
      FROM pg_proc p
      JOIN pg_namespace n ON n.oid = p.pronamespace
     WHERE n.nspname = %(schema)s AND p.proname = ANY(%(routines)s)
), expected_type AS (
    SELECT t.oid, 'pg_type'::regclass
      FROM pg_type t
      JOIN pg_namespace n ON n.oid = t.typnamespace
     WHERE n.nspname = %(schema)s AND t.typname = ANY(%(types)s) AND t.typrelid = 0
), expected AS (
    SELECT * FROM expected_class
    UNION ALL SELECT * FROM expected_routine
    UNION ALL SELECT * FROM expected_type
)
, dep AS (
    -- `pg_identify_object` 对视图重写规则（pg_rewrite）返回 schema=NULL、名字
    -- `"_RETURN" on other_app.v`，直接按它判归属会漏掉「其他 schema 的视图」。
    -- 这里按依赖对象的实际类别回溯到它的命名空间：视图规则→ev_class、约束→conrelid、
    -- 触发器→tgrelid、列默认值→adrelid，其余直接从系统目录取。
    SELECT d.classid, d.objid, d.refclassid, d.refobjid,
           COALESCE(
               CASE WHEN d.classid = 'pg_class'::regclass THEN (
                   SELECT n.nspname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE c.oid = d.objid) END,
               CASE WHEN d.classid = 'pg_proc'::regclass THEN (
                   SELECT n.nspname FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
                    WHERE p.oid = d.objid) END,
               CASE WHEN d.classid = 'pg_type'::regclass THEN (
                   SELECT n.nspname FROM pg_type t JOIN pg_namespace n ON n.oid = t.typnamespace
                    WHERE t.oid = d.objid) END,
               CASE WHEN d.classid = 'pg_rewrite'::regclass THEN (
                   SELECT n.nspname FROM pg_rewrite r JOIN pg_class c ON c.oid = r.ev_class
                     JOIN pg_namespace n ON n.oid = c.relnamespace WHERE r.oid = d.objid) END,
               CASE WHEN d.classid = 'pg_constraint'::regclass THEN (
                   SELECT n.nspname FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid
                     JOIN pg_namespace n ON n.oid = c.relnamespace WHERE k.oid = d.objid) END,
               CASE WHEN d.classid = 'pg_trigger'::regclass THEN (
                   SELECT n.nspname FROM pg_trigger g JOIN pg_class c ON c.oid = g.tgrelid
                     JOIN pg_namespace n ON n.oid = c.relnamespace WHERE g.oid = d.objid) END,
               CASE WHEN d.classid = 'pg_attrdef'::regclass THEN (
                   SELECT n.nspname FROM pg_attrdef a JOIN pg_class c ON c.oid = a.adrelid
                     JOIN pg_namespace n ON n.oid = c.relnamespace WHERE a.oid = d.objid) END
           ) AS dep_schema,
           COALESCE(
               CASE WHEN d.classid = 'pg_class'::regclass THEN (
                   SELECT c.relname FROM pg_class c WHERE c.oid = d.objid) END,
               CASE WHEN d.classid = 'pg_proc'::regclass THEN (
                   SELECT p.proname FROM pg_proc p WHERE p.oid = d.objid) END,
               CASE WHEN d.classid = 'pg_type'::regclass THEN (
                   SELECT t.typname FROM pg_type t WHERE t.oid = d.objid) END,
               CASE WHEN d.classid = 'pg_rewrite'::regclass THEN (
                   SELECT c.relname FROM pg_rewrite r JOIN pg_class c ON c.oid = r.ev_class
                    WHERE r.oid = d.objid) END,
               CASE WHEN d.classid = 'pg_constraint'::regclass THEN (
                   SELECT k.conname FROM pg_constraint k WHERE k.oid = d.objid) END,
               CASE WHEN d.classid = 'pg_trigger'::regclass THEN (
                   SELECT g.tgname FROM pg_trigger g WHERE g.oid = d.objid) END
           ) AS dep_name
      FROM pg_depend d
      JOIN expected x ON x.classid = d.refclassid AND x.oid = d.refobjid
     WHERE d.deptype IN ('n', 'a')
)
SELECT DISTINCT dep.dep_schema, dep.dep_name, ref_io.name
  FROM dep
  CROSS JOIN LATERAL pg_catalog.pg_identify_object(dep.refclassid, dep.refobjid, 0) AS ref_io
 WHERE dep.dep_schema IS NOT NULL
   AND dep.dep_schema NOT IN (%(schema)s, 'pg_catalog', 'pg_toast', 'information_schema')
 ORDER BY 1, 2, 3
"""


class SchemaError(RuntimeError):
    """目标 schema 缺失或与 manifest 不一致：启动器必须据此拒绝就绪。"""


@dataclass(frozen=True)
class SchemaObject:
    """目标 schema 内的一个非从属对象；`extension` 非空表示它由扩展创建。"""

    kind: str
    name: str
    extension: str | None = None

    @property
    def key(self) -> tuple[str, str]:
        return (self.kind, self.name)

    def label(self) -> str:
        base = f"{TARGET_SCHEMA}.{self.name}（{self.kind}）"
        return base if not self.extension else f"{base}，由扩展 {self.extension} 拥有"


def _read(name: str) -> str:
    path = SCHEMA_DIR / name
    try:
        return path.read_text(encoding="utf-8")
    except OSError as exc:
        raise SchemaError(f"目标 schema 文件不可读：{path}（{exc}）") from exc


def manifest_checksum() -> str:
    """base.sql + delta.sql 的规范化摘要；任一文件改动即 manifest 失配。"""
    digest = hashlib.sha256()
    for name in SCHEMA_FILES:
        raw = _read(name).encode("utf-8")
        digest.update(name.encode("utf-8"))
        digest.update(b"\0")
        digest.update(hashlib.sha256(raw).hexdigest().encode("ascii"))
        digest.update(b"\n")
    return digest.hexdigest()


def manifest_objects() -> set[tuple[str, str]]:
    """manifest 显式 CREATE 的 `(种类, 对象名)` 集合；重建的归属白名单。"""
    expected: set[tuple[str, str]] = set()
    for name in SCHEMA_FILES:
        text = _read(name)
        for match in _MANIFEST_OBJECT_RE.finditer(text):
            kind = re.sub(r"\s+", " ", match.group(1).strip().lower())
            # 去掉引号的标识符保留原始大小写；未加引号的按 PG 规则折叠成小写。
            obj = match.group(2) if match.group(2) is not None else match.group(3).lower()
            expected.add((kind, obj))
    return expected


def schema_env() -> str:
    """当前运行环境（`DFC_ENV` 闭集，未声明按 production）。

    非法值抛 `ConfigError`（fail closed）：不能把拼错的值当 production，
    更不能归一成 dev/test 让重建闸门误开。
    """

    from dfc.config import environment

    return environment()


def rebuild_env_allowed() -> bool:
    """环境是否允许重建：只有显式 dev/test 才算，生产/未声明一律拒绝。"""
    return schema_env() in REBUILD_ENVS


def rebuild_allowed() -> bool:
    """是否显式允许在 dev/test 重建专用 DFC schema（默认拒绝）。"""
    return os.environ.get(REBUILD_FLAG, "").strip().lower() in {"1", "true", "yes", "on"}


def _server_major(conn: psycopg.Connection) -> int:
    raw = conn.execute("SHOW server_version").fetchone()[0]
    return int(str(raw).split(".")[0], 10)


def _table_exists(conn: psycopg.Connection, name: str) -> bool:
    row = conn.execute("SELECT to_regclass(%s)", (f"{TARGET_SCHEMA}.{name}",)).fetchone()
    return row is not None and row[0] is not None


def _registered_checksum(conn: psycopg.Connection) -> str | None:
    if not _table_exists(conn, "dfc_schema_version"):
        return None
    row = conn.execute(
        "SELECT checksum FROM public.dfc_schema_version WHERE version = %s AND name = %s",
        (MANIFEST_VERSION, MANIFEST_NAME),
    ).fetchone()
    return None if row is None else str(row[0])


def _schema_objects(conn: psycopg.Connection) -> dict[tuple[str, str], SchemaObject]:
    """枚举目标 schema 内全部非从属对象；只读，不产生任何 DDL。"""
    rows = conn.execute(_SCHEMA_OBJECTS_SQL, {"schema": TARGET_SCHEMA}).fetchall()
    present: dict[tuple[str, str], SchemaObject] = {}
    for kind, name, extension in rows:
        obj = SchemaObject(str(kind), str(name), None if extension is None else str(extension))
        present[obj.key] = obj
    return present


def _fingerprint(conn: psycopg.Connection) -> set[tuple[str, str]]:
    """目标 schema 内 manifest 对象的现状（用于「缺表」判定与重建后复核）。"""
    return set(_schema_objects(conn)) & manifest_objects()


def _unexpected(present: dict[tuple[str, str], SchemaObject]) -> list[SchemaObject]:
    """目标 schema 内不在 manifest 白名单里的对象（含其他应用对象、扩展成员）。"""
    expected = manifest_objects()
    return [present[key] for key in sorted(present) if key not in expected]


def _external_dependencies(conn: psycopg.Connection) -> list[str]:
    """manifest 对象被目标 schema 之外的对象引用时返回中文描述；空列表表示安全。"""
    expected = manifest_objects()
    relations = sorted(
        name
        for kind, name in expected
        if kind in (_KIND_TABLE, _KIND_VIEW, _KIND_MATVIEW, _KIND_SEQUENCE, _KIND_FOREIGN_TABLE)
    )
    routines = sorted(
        name for kind, name in expected if kind in (_KIND_FUNCTION, _KIND_PROCEDURE)
    )
    types = sorted(name for kind, name in expected if kind in (_KIND_TYPE, _KIND_DOMAIN))
    found: list[str] = []
    for dep_schema, dep_name, ref_name in conn.execute(_EXTERNAL_DEPENDENT_SQL, {
        "schema": TARGET_SCHEMA,
        "relations": relations,
        "routines": routines,
        "types": types,
    }).fetchall():
        found.append(f"{dep_schema}.{dep_name} 依赖 {TARGET_SCHEMA}.{ref_name}")
    for src_schema, src_table, constraint, tgt_table in conn.execute(
        _EXTERNAL_FK_SQL, {"schema": TARGET_SCHEMA}
    ).fetchall():
        found.append(
            f"{src_schema}.{src_table} 的外键 {constraint} 引用 {TARGET_SCHEMA}.{tgt_table}"
        )
    return found


def _install_locked(conn: psycopg.Connection, checksum: str) -> None:
    """在调用方事务内建全目标结构并登记 manifest；失败由外层整体回滚。"""
    for name in SCHEMA_FILES:
        conn.execute(_read(name))
    # pg_dump 头会把 search_path 置空；登记语句与后续会话都要回到 public。
    conn.execute("SELECT pg_catalog.set_config('search_path', 'public', false)")
    conn.execute(
        "INSERT INTO public.dfc_schema_version(version, name, checksum, applied_at)"
        " VALUES (%s, %s, %s, %s)"
        " ON CONFLICT (version) DO UPDATE"
        " SET name = EXCLUDED.name, checksum = EXCLUDED.checksum,"
        "     applied_at = EXCLUDED.applied_at",
        (MANIFEST_VERSION, MANIFEST_NAME, checksum, utcnow()),
    )


def _install(conn: psycopg.Connection, checksum: str) -> None:
    """在一个事务里建全目标结构并登记 manifest；失败整体回滚，不留半就绪。"""
    with conn.transaction():
        _install_locked(conn, checksum)


def _drop_manifest_objects(
    conn: psycopg.Connection,
    present: dict[tuple[str, str], SchemaObject],
) -> int:
    """逐对象删除 manifest 已核验且实际存在的对象，返回删除个数。

    调用方必须已完成外部依赖与未知对象核验；本函数不使用 `DROP SCHEMA`，
    也绝不删除 manifest 之外的对象。
    """
    expected = manifest_objects()
    targets = [key for key in present if key in expected]
    dropped = 0
    for kind in _DROP_ORDER:
        for key in sorted(key for key in targets if key[0] == kind):
            template = _DROP_TEMPLATES[kind]
            conn.execute(
                sql.SQL(template).format(sql.Identifier(TARGET_SCHEMA, key[1]))
            )
            dropped += 1
    remaining = _fingerprint(conn)
    if remaining:
        names = ", ".join(f"{TARGET_SCHEMA}.{name}" for _, name in sorted(remaining))
        raise SchemaError(f"重建后复核失败：目标 schema 仍残留 manifest 对象（{names}）；已整体回滚")
    return dropped


def apply_schema(
    dsn: str,
    *,
    rebuild: bool = False,
    log: Callable[[str], None] = lambda message: None,
) -> str:
    """确保库内结构与冻结 manifest 一致，返回 `ready` / `initialized` / `rebuilt`。

    安全门（架构 §10.5.2）：
    - 结构一致：直接 ready，零 DDL；
    - 结构不一致：默认拒绝且零 DDL；只有显式 dev/test + 显式重建授权 + 对象归属
      与外部依赖核验全部通过，才逐对象重建；
    - 生产与未声明环境永远不走重建分支。
    """
    checksum = manifest_checksum()
    with psycopg.connect(dsn, connect_timeout=10, autocommit=True) as conn:
        major = _server_major(conn)
        if major < MIN_SERVER_VERSION:
            raise SchemaError(f"PostgreSQL 版本过低：{major}，要求 >= {MIN_SERVER_VERSION}")
        conn.execute("SELECT pg_advisory_lock(%s)", (ADVISORY_LOCK_KEY,))
        try:
            registered = _registered_checksum(conn)
            if registered == checksum:
                return "ready"
            present = _schema_objects(conn)
            has_manifest = bool(set(present) & manifest_objects())
            outcome = "initialized"
            if registered is not None or has_manifest:
                detail = "manifest 摘要不一致" if registered is not None else "存在未登记的结构"
                if not rebuild:
                    raise SchemaError(
                        f"目标 schema 校验失败：{detail}"
                        f"（库内 {len(set(present) & manifest_objects())} 个 manifest 对象）；"
                        "生产与未明确环境拒绝启动，仅显式 dev/test 且 DFC_SCHEMA_REBUILD 授权可重建；"
                        "本次未执行任何 DDL"
                    )
                if not rebuild_env_allowed():
                    raise SchemaError(
                        f"目标 schema 校验失败：{detail}（当前 DFC_ENV={schema_env()}）；"
                        "仅显式 dev/test 环境允许重建，生产与未声明环境一律拒绝；"
                        "本次未执行任何 DDL"
                    )
                unexpected = _unexpected(present)
                if unexpected:
                    raise SchemaError(
                        "目标 schema 中存在 manifest 未描述的对象，拒绝重建；本次未执行任何 DDL："
                        + "；".join(item.label() for item in unexpected)
                    )
                external = _external_dependencies(conn)
                if external:
                    raise SchemaError(
                        "目标 schema 已被外部对象依赖，拒绝重建；本次未执行任何 DDL："
                        + "；".join(external)
                    )
                log(
                    f"目标 schema 与 manifest 不一致，按显式 {schema_env()} 授权逐对象重建"
                    f"（不 DROP SCHEMA，删除 {len(set(present) & manifest_objects())} 个受控对象）"
                )
                with conn.transaction():
                    _drop_manifest_objects(conn, present)
                    _install_locked(conn, checksum)
                log(f"目标 schema 已重建（manifest {checksum[:12]}）")
                return "rebuilt"
            unexpected = _unexpected(present)
            if unexpected:
                raise SchemaError(
                    "目标 schema 中已存在非 DFC 对象，拒绝初始化；本次未执行任何 DDL："
                    + "；".join(item.label() for item in unexpected)
                )
            log(f"初始化目标 schema（manifest {checksum[:12]}）")
            _install(conn, checksum)
            return outcome
        finally:
            try:
                if conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
                    conn.rollback()
                conn.execute("SELECT pg_advisory_unlock(%s)", (ADVISORY_LOCK_KEY,))
            except psycopg.Error:
                conn.rollback()


def manifest_query() -> str:
    """异步探针用的最小查询：读目标 manifest 摘要（不带参数，适配任何 repo 接口）。"""
    return (
        "SELECT checksum FROM public.dfc_schema_version"
        f" WHERE version = {MANIFEST_VERSION} AND name = '{MANIFEST_NAME}'"
    )


def check_manifest(registered: str | None, *, expected: str | None = None) -> str:
    """冻结值核对：登记的 manifest 摘要必须与代码 base.sql+delta.sql 一致。

    返回期望摘要；`registered is None`（未初始化）或缺对象都抛 `SchemaError`。
    这是启动门禁的纯函数核心，不连库、不自动重建。
    """
    want = expected if expected is not None else manifest_checksum()
    if registered is None:
        raise SchemaError("数据库尚未初始化：缺少目标 schema manifest，请先执行 --migrate-only")
    if str(registered) != str(want):
        raise SchemaError(
            "目标 schema 摘要与代码 manifest 不一致，拒绝启动（不自动重建）："
            f"db={str(registered)[:12]} code={str(want)[:12]}"
        )
    return want


def verify_schema(dsn: str, *, deep: bool = False) -> None:
    """只校验不改结构；checksum 不符即抛 `SchemaError`。

    `deep=True` 时再核对 manifest 声明的对象是否齐全（新增/删表未重跑迁移会在这里
    暴露），缺失对象同样拒绝就绪；不检查白名单外对象（那属于重建前置检查）。
    """
    checksum = manifest_checksum()
    with psycopg.connect(dsn, connect_timeout=10, autocommit=True) as conn:
        registered = _registered_checksum(conn)
        check_manifest(registered, expected=checksum)
        if deep:
            present = set(_schema_objects(conn))
            missing = sorted(manifest_objects() - present)
            if missing:
                names = "、".join(f"{kind} {name}" for kind, name in missing[:12])
                more = "" if len(missing) <= 12 else f" 等 {len(missing)} 个"
                raise SchemaError(
                    f"目标 schema 缺少 manifest 声明的对象{more}：{names}；拒绝就绪"
                )
