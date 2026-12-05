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
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Mapping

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

#: 等待初始化锁的有界时长（秒）：非初始化者不得无限阻塞，超时即拒绝就绪
LOCK_TIMEOUT_ENV = "DFC_SCHEMA_LOCK_TIMEOUT"
DEFAULT_LOCK_TIMEOUT_S = 30.0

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

#: 解析 manifest SQL 里显式 DROP 的对象：delta.sql 先建后删，被删的对象属于
#: 「manifest 已描述但目标结构不应存在」，既不算预期对象，也不算未知对象。
_MANIFEST_DROP_RE = re.compile(
    r"^DROP[ \t]+(TABLE|VIEW|MATERIALIZED[ \t]+VIEW|SEQUENCE|FUNCTION|PROCEDURE|TYPE|DOMAIN|"
    r"FOREIGN[ \t]+TABLE)"
    r"[ \t]+(?:IF[ \t]+EXISTS[ \t]+)?"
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


def _manifest_created_objects() -> set[tuple[str, str]]:
    """manifest 里所有显式 CREATE 的对象（含随后被 DROP 掉的历史对象）。"""
    created: set[tuple[str, str]] = set()
    for name in SCHEMA_FILES:
        text = _read(name)
        for match in _MANIFEST_OBJECT_RE.finditer(text):
            kind = re.sub(r"\s+", " ", match.group(1).strip().lower())
            # 去掉引号的标识符保留原始大小写；未加引号的按 PG 规则折叠成小写。
            obj = match.group(2) if match.group(2) is not None else match.group(3).lower()
            created.add((kind, obj))
    return created


def _manifest_dropped_objects() -> set[tuple[str, str]]:
    """manifest 里显式 DROP 的对象（先建后删，目标结构最终不应存在）。"""
    dropped: set[tuple[str, str]] = set()
    for name in SCHEMA_FILES:
        for match in _MANIFEST_DROP_RE.finditer(_read(name)):
            kind = re.sub(r"\s+", " ", match.group(1).strip().lower())
            obj = match.group(2) if match.group(2) is not None else match.group(3).lower()
            dropped.add((kind, obj))
    return dropped


def manifest_retired_objects() -> set[tuple[str, str]]:
    """manifest 明确删除过的历史对象：存在即属 manifest 归属，可安全逐对象删除。"""
    return _manifest_created_objects() & _manifest_dropped_objects()


def manifest_owned_objects() -> set[tuple[str, str]]:
    """manifest 归属的全部对象（预期对象 + 已退役对象）；重建/补建的删除白名单。"""
    return _manifest_created_objects()


def manifest_objects() -> set[tuple[str, str]]:
    """目标结构应有的 `(种类, 对象名)` 集合：CREATE 集合减去 manifest 内的 DROP。

    base.sql 是历史最终态快照，delta.sql 会把 `dfc_perm`、`dfc_asset_folder` 等
    旧对象删掉；若在这里不减掉 DROP，`verify_schema(deep=True)` 会把这些
    「manifest 自己删掉的表」当成缺失对象，全新库永远无法就绪。
    """
    return _manifest_created_objects() - _manifest_dropped_objects()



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


def lock_timeout() -> float:
    """等待初始化锁的有界时长（秒），默认 30s；非法值 fail closed。"""
    raw = os.environ.get(LOCK_TIMEOUT_ENV)
    if raw is None or raw.strip() == "":
        return DEFAULT_LOCK_TIMEOUT_S
    try:
        value = float(raw.strip())
    except ValueError as exc:
        raise SchemaError(
            f"{LOCK_TIMEOUT_ENV} 非法值 {raw!r}：应为非负秒数（如 30）；拒绝就绪"
        ) from exc
    if value < 0 or value != value or value in (float("inf"),):
        raise SchemaError(f"{LOCK_TIMEOUT_ENV} 非法值 {raw!r}：应为有限非负秒数；拒绝就绪")
    return value


def _acquire_lock(conn: psycopg.Connection) -> None:
    """有界等待 schema 初始化锁；拿不到锁即拒绝就绪，绝不做无界阻塞。

    其他角色在有界等待后只读复核（拿到锁后注册摘要已一致就直接 ready）。
    持锁进程崩溃时 PG 会随会话释放会话级 advisory 锁，等待方仍受超时保护。
    """
    timeout = lock_timeout()
    deadline = time.monotonic() + timeout
    while True:
        row = conn.execute("SELECT pg_try_advisory_lock(%s)", (ADVISORY_LOCK_KEY,)).fetchone()
        if row is not None and row[0]:
            return
        if time.monotonic() >= deadline:
            raise SchemaError(
                f"等待 schema 初始化锁超时（{timeout:g}s 内未获得锁）："
                "可能有其他实例正在初始化/重建，或持锁进程异常；"
                "本次未执行任何 DDL，拒绝就绪"
            )
        time.sleep(0.05)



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
    """目标 schema 内不在 manifest 归属里的对象（含其他应用对象、扩展成员）。

    归属 = manifest 显式 CREATE 的对象（含随后被 DROP 的历史对象）：退役对象仍由
    manifest 描述，不算「未知」，重建时会被逐对象删除。
    """
    owned = manifest_owned_objects()
    return [present[key] for key in sorted(present) if key not in owned]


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
    也绝不删除 manifest 之外的对象（退役对象同样在 manifest 里，可一并删除）。
    """
    owned = manifest_owned_objects()
    targets = [key for key in present if key in owned]
    dropped = 0
    for kind in _DROP_ORDER:
        for key in sorted(key for key in targets if key[0] == kind):
            template = _DROP_TEMPLATES[kind]
            conn.execute(
                sql.SQL(template).format(sql.Identifier(TARGET_SCHEMA, key[1]))
            )
            dropped += 1
    remaining = set(_schema_objects(conn)) & owned
    if remaining:
        names = ", ".join(f"{TARGET_SCHEMA}.{name}" for _, name in sorted(remaining))
        raise SchemaError(f"重建后复核失败：目标 schema 仍残留 manifest 对象（{names}）；已整体回滚")
    return dropped


_DOLLAR_TAG_RE = re.compile(r"\$[A-Za-z_][A-Za-z0-9_]*\$|\$\$")

#: 受控补建时可容忍的「已收敛」错误：对象/列/约束已存在，或 delta 的 DROP/RENAME 已生效
_TOLERATED_SQLSTATES = frozenset(
    {
        "42701",  # duplicate_column：列已在
        "42703",  # undefined_column：delta 的 DROP/RENAME COLUMN 已生效
        "42704",  # undefined_object：delta 的 DROP CONSTRAINT 已生效
        "42710",  # duplicate_object：索引/约束/触发器已在
        "42723",  # duplicate_function：函数已在
        "42P01",  # undefined_table：manifest 先建后删的表已不存在
        "42P04",  # duplicate_database
        "42P05",  # duplicate_prepared_statement
        "42P06",  # duplicate_schema
        "42P07",  # duplicate_table：表已在
        "42P16",  # invalid_table_definition：重复的主键/唯一约束名
    }
)

_TRANSACTION_CONTROL = frozenset({"BEGIN", "COMMIT", "END", "ROLLBACK", "START", "ABORT"})


def _split_statements(text: str) -> list[str]:
    """把 manifest SQL 拆成单条语句：识别引号、`$$` 引用与注释，不切坏语句内部。

    补建需要逐条执行并逐条容忍「已收敛」错误，因此不能简单 `split(";")`。
    """
    statements: list[str] = []
    buf: list[str] = []
    index = 0
    length = len(text)
    dollar: str | None = None
    while index < length:
        char = text[index]
        if dollar is not None:
            if text.startswith(dollar, index):
                buf.append(dollar)
                index += len(dollar)
                dollar = None
            else:
                buf.append(char)
                index += 1
            continue
        if char == "'" or char == '"':
            quote = char
            cursor = index + 1
            while cursor < length:
                if text[cursor] == quote:
                    if cursor + 1 < length and text[cursor + 1] == quote:
                        cursor += 2
                        continue
                    cursor += 1
                    break
                cursor += 1
            buf.append(text[index:cursor])
            index = cursor
            continue
        if char == "$":
            match = _DOLLAR_TAG_RE.match(text, index)
            if match is not None:
                dollar = match.group(0)
                buf.append(dollar)
                index = match.end()
                continue
        if char == "-" and text.startswith("--", index):
            cursor = text.find("\n", index)
            cursor = length if cursor < 0 else cursor
            buf.append(text[index:cursor])
            index = cursor
            continue
        if char == "/" and text.startswith("/*", index):
            cursor = text.find("*/", index + 2)
            cursor = length if cursor < 0 else cursor + 2
            buf.append(text[index:cursor])
            index = cursor
            continue
        if char == ";":
            statement = "".join(buf).strip()
            if statement:
                statements.append(statement)
            buf = []
            index += 1
            continue
        buf.append(char)
        index += 1
    tail = "".join(buf).strip()
    if tail:
        statements.append(tail)
    return statements


def _is_transaction_control(statement: str) -> bool:
    """BEGIN/COMMIT 等事务控制语句由调用方管理，重放时跳过以免提前提交外层事务。"""
    head = statement.lstrip().split(None, 1)
    return bool(head) and head[0].upper() in _TRANSACTION_CONTROL


def _fill_manifest_objects(conn: psycopg.Connection, log: Callable[[str], None]) -> int:
    """受控补建：在调用方事务内逐条重放 manifest DDL，已收敛的语句跳过。

    只用于「摘要一致、但 manifest 对象缺失」且归属/外部依赖均已核验的场景：
    已有的表/列/索引/约束保持原样（不删数据、不回填历史数据），缺的按 manifest
    补上；执行结果由调用方复核对象齐全后才提交，任何非「已收敛」错误整体回滚。
    """
    applied = 0
    skipped = 0
    for name in SCHEMA_FILES:
        for statement in _split_statements(_read(name)):
            if _is_transaction_control(statement):
                continue
            try:
                with conn.transaction():
                    conn.execute(statement)
                applied += 1
            except psycopg.Error as exc:
                if exc.sqlstate not in _TOLERATED_SQLSTATES:
                    raise
                skipped += 1
    log(f"目标结构受控补建：执行 {applied} 条 manifest 语句，跳过已收敛 {skipped} 条")
    return applied


def apply_schema(
    dsn: str,
    *,
    rebuild: bool = False,
    log: Callable[[str], None] = lambda message: None,
) -> str:
    """确保库内结构与冻结 manifest 一致，返回 `ready` / `initialized` / `rebuilt` / `repaired`。

    安全门（架构 §10.5.2、设计 §20 W-SCHEMA-*）：
    - 结构一致：只读放行 ready，零 DDL；
    - 摘要一致但缺表：唯一初始化者在锁内受控补建（只补不删、不回填历史数据），
      复核齐全才提交，否则整体回滚并拒绝就绪；
    - 摘要不一致：默认拒绝且零 DDL；只有显式 dev/test + 显式重建授权 + 对象归属
      与外部依赖核验全部通过，才逐对象重建；
    - 生产与未声明环境永远不走重建分支；等锁有界，超时拒绝就绪。
    """
    checksum = manifest_checksum()
    with psycopg.connect(dsn, connect_timeout=10, autocommit=True) as conn:
        major = _server_major(conn)
        if major < MIN_SERVER_VERSION:
            raise SchemaError(f"PostgreSQL 版本过低：{major}，要求 >= {MIN_SERVER_VERSION}")
        _acquire_lock(conn)
        try:
            registered = _registered_checksum(conn)
            present = _schema_objects(conn)
            expected = manifest_objects()
            missing = sorted(expected - set(present))
            if registered == checksum and not missing:
                # 摘要与对象都一致：纯只读放行（并发启动的其他实例也停在这里，不重复 DDL）
                return "ready"
            if registered == checksum:
                # 摘要一致但对象缺失：唯一初始化者受控补建，不删数据、不迁移历史数据。
                unexpected = _unexpected(present)
                if unexpected:
                    raise SchemaError(
                        "目标 schema 摘要一致但存在 manifest 未描述的对象，拒绝补建；"
                        "本次未执行任何 DDL："
                        + "；".join(item.label() for item in unexpected)
                    )
                external = _external_dependencies(conn)
                if external:
                    raise SchemaError(
                        "目标 schema 摘要一致但已被外部对象依赖，拒绝补建；"
                        "本次未执行任何 DDL："
                        + "；".join(external)
                    )
                non_table = sorted(key for key in missing if key[0] != _KIND_TABLE)
                if non_table:
                    raise SchemaError(
                        "目标 schema 缺少非表对象，超出受控补建范围，拒绝启动"
                        "（本次未执行任何 DDL）："
                        + "、".join(f"{kind} {name}" for kind, name in non_table)
                    )
                log(
                    f"目标 schema 摘要一致但缺少 {len(missing)} 个 manifest 表，"
                    "按受控补建逐条重放 manifest DDL（不删数据、不回填历史数据）"
                )
                with conn.transaction():
                    _fill_manifest_objects(conn, log)
                    _restore_missing_structure(conn, log)
                    still = sorted(expected - set(_schema_objects(conn)))
                    if still:
                        names = "、".join(f"{kind} {name}" for kind, name in still[:12])
                        raise SchemaError(
                            f"受控补建后复核失败：仍缺少 manifest 对象（{names}）；已整体回滚"
                        )
                    remaining = structure_differences(
                        manifest_structure(), _catalog_structure(conn)
                    )
                    if remaining:
                        names = "；".join(remaining[:12])
                        raise SchemaError(
                            f"受控补建后结构复核失败：{names}；已整体回滚"
                        )
                log(f"目标 schema 受控补建完成（manifest {checksum[:12]}）")
                return "repaired"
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
                # 重建资格只由「显式 dev/test 环境 + 显式授权」决定：不按库名放行，
                # 也不保留任何生产例外开关（设计 §20：不按数量/前缀/库名等启发式放行）。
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


def check_manifest(
    registered: str | None,
    *,
    expected: str | None = None,
    conn: Any | None = None,
    manifest: dict[str, Any] | str | None = None,
    deep: bool = True,
    include_owner: bool = True,
) -> str:
    """冻结值核对 + 语义投影深检（设计 §5.1.1，D3）。

    第一层（始终执行、纯函数、不连库）：登记的 manifest 摘要必须与代码
    `base.sql`+`delta.sql` 一致，`registered is None`（未初始化）即拒绝启动。

    第二层（`deep=True` 且调用方显式传入 `conn` 时执行）：对现库做
    `dfc-schema-manifest-v1` 语义投影（`dfc.store.manifest_projection`），
    与可信 `manifest` 比较列序/类型/约束/索引/函数/ACL/owner 与依赖；注释、
    OID、时间、统计不参与比较（因此加注释不会误报）。差异以确定性顺序返回
    前若干条明细并抛 `SchemaError`。

    `manifest` 可以是完整的投影 dict，也可以是投影摘要（64 位十六进制）；
    `deep=True` 却没有 `manifest` 时 fail closed（拒绝在没有可信目标的情况下
    放行），`conn is None` 时深检惰性跳过（纯函数调用方保持原行为）。
    """
    want = expected if expected is not None else manifest_checksum()
    if registered is None:
        raise SchemaError("数据库尚未初始化：缺少目标 schema manifest，请先执行 --migrate-only")
    if str(registered) != str(want):
        raise SchemaError(
            "目标 schema 摘要与代码 manifest 不一致，拒绝启动（不自动重建）："
            f"db={str(registered)[:12]} code={str(want)[:12]}"
        )
    if deep and conn is not None:
        _check_manifest_projection(conn, manifest, include_owner=include_owner)
    return want


def _check_manifest_projection(
    conn: Any,
    manifest: dict[str, Any] | str | None,
    *,
    include_owner: bool,
) -> None:
    """语义投影深检：任何“无法完整表示”都 fail closed，不做降级放行。"""
    # 延迟导入：纯摘要调用方（tests/启动门禁）不因投影模块的 psycopg 依赖变慢。
    from dfc.store import manifest_projection as mp

    if manifest is None:
        raise SchemaError(
            "目标 schema 深度校验缺少可信 manifest（dfc-schema-manifest-v1），"
            "拒绝在没有可信目标的情况下放行；请用 --migrate-only 重新生成"
        )
    if isinstance(manifest, str):
        try:
            actual = mp.manifest_digest(conn, include_owner=include_owner)
        except mp.ManifestProjectionError as exc:
            raise SchemaError(f"目标 schema 无法完整投影，拒绝启动：{exc}") from exc
        if actual != manifest.strip().lower():
            raise SchemaError(
                "目标 schema 语义投影摘要与可信 manifest 不一致，拒绝启动："
                f"db={actual[:12]} manifest={manifest.strip()[:12]}"
            )
        return
    if not isinstance(manifest, Mapping):
        raise SchemaError(
            f"可信 manifest 类型非法：{type(manifest).__name__}（只接受对象或摘要字符串）"
        )
    try:
        actual = mp.project_manifest(conn, include_owner=include_owner)
        differences = mp.manifest_differences(manifest, actual)
    except mp.ManifestProjectionError as exc:
        raise SchemaError(f"目标 schema 无法完整投影，拒绝启动：{exc}") from exc
    if differences:
        head = differences[:12]
        more = f"；另有 {len(differences) - len(head)} 项差异" if len(differences) > len(head) else ""
        raise SchemaError(
            "目标 schema 语义投影与可信 manifest 不一致，拒绝启动："
            + "；".join(head)
            + more
        )


# --------------------------------------------------------------------------
# S-28 列级深度校验：从冻结 DDL 推导期望结构（列/类型/NOT NULL/约束/索引）
#
# 只解释 manifest 自身声明的 DDL，纯文本、不连库、不执行任何语句；与目录
# （pg_attribute / pg_constraint / pg_index）按「名称」比对，避免 pg 反解析
# 文本（pg_get_indexdef 等）格式差异带来的假告警。
#
# 已知残余（见 docs/impl/文档与实现差异.md §9.28）：未命名表级约束、delta.sql
# 中 DO $$ 动态创建的约束（文本不可见，因此「实际多出的约束」不报）、列顺序、
# CHECK 表达式与列默认值、视图与权限。
# --------------------------------------------------------------------------

#: 表/列/约束/索引标识符：双引号形式保留原样（小写比较），裸标识符按 PG 折叠小写
_DDL_IDENT = r'("([^"]+)"|([A-Za-z_][A-Za-z0-9_]*))'
_DDL_CREATE_TABLE_RE = re.compile(
    rf"^CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?(?:public\.)?{_DDL_IDENT}\s*\(",
    re.IGNORECASE | re.DOTALL,
)
_DDL_CREATE_INDEX_RE = re.compile(
    r"^CREATE\s+(UNIQUE\s+)?INDEX\s+(?:CONCURRENTLY\s+)?(?:IF\s+NOT\s+EXISTS\s+)?"
    rf"(?:public\.)?{_DDL_IDENT}\s+ON\s+(?:ONLY\s+)?(?:public\.)?{_DDL_IDENT}",
    re.IGNORECASE | re.DOTALL,
)
_DDL_ALTER_TABLE_RE = re.compile(
    rf"^ALTER\s+TABLE\s+(?:ONLY\s+)?(?:public\.)?{_DDL_IDENT}\s+(.+)$",
    re.IGNORECASE | re.DOTALL,
)
_DDL_DROP_TABLE_RE = re.compile(
    rf"^DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?(?:public\.)?{_DDL_IDENT}", re.IGNORECASE
)
_DDL_DROP_INDEX_RE = re.compile(
    rf"^DROP\s+INDEX\s+(?:CONCURRENTLY\s+)?(?:IF\s+EXISTS\s+)?(?:public\.)?{_DDL_IDENT}",
    re.IGNORECASE,
)
_DDL_ADD_CONSTRAINT_RE = re.compile(
    rf"^ADD\s+CONSTRAINT\s+{_DDL_IDENT}\s+(.*)$", re.IGNORECASE | re.DOTALL
)
_DDL_DROP_CONSTRAINT_RE = re.compile(
    rf"^DROP\s+CONSTRAINT\s+(?:IF\s+EXISTS\s+)?{_DDL_IDENT}", re.IGNORECASE
)
_DDL_ADD_COLUMN_RE = re.compile(
    r"^ADD\s+(?:COLUMN\s+)?(?:IF\s+NOT\s+EXISTS\s+)?(.+)$", re.IGNORECASE | re.DOTALL
)
_DDL_DROP_COLUMN_RE = re.compile(
    rf"^DROP\s+(?:COLUMN\s+)?(?:IF\s+EXISTS\s+)?{_DDL_IDENT}", re.IGNORECASE
)
_DDL_RENAME_COLUMN_RE = re.compile(
    rf"^RENAME\s+(?:COLUMN\s+)?{_DDL_IDENT}\s+TO\s+{_DDL_IDENT}", re.IGNORECASE
)
_DDL_ALTER_COLUMN_RE = re.compile(
    rf"^ALTER\s+(?:COLUMN\s+)?{_DDL_IDENT}\s+(SET|DROP)\s+NOT\s+NULL", re.IGNORECASE
)
_DDL_INDEX_BODY_RE = re.compile(r"^CREATE\s+(UNIQUE\s+)?INDEX\b", re.IGNORECASE)
_DDL_ADD_CONSTRAINT_KINDS = (
    ("PRIMARY KEY", "p"),
    ("UNIQUE", "u"),
    ("FOREIGN KEY", "f"),
    ("CHECK", "c"),
)

#: `format_type()` 与 DDL 书写形式的别名归一（只覆盖 manifest 实际使用的类型）
_DDL_TYPE_ALIASES = {
    "int": "integer",
    "int4": "integer",
    "integer": "integer",
    "int2": "smallint",
    "smallint": "smallint",
    "int8": "bigint",
    "bigint": "bigint",
    "serial": "integer",
    "serial4": "integer",
    "bigserial": "bigint",
    "serial8": "bigint",
    "bool": "boolean",
    "boolean": "boolean",
    "float4": "real",
    "real": "real",
    "float8": "double precision",
    "decimal": "numeric",
    "numeric": "numeric",
    "varchar": "character varying",
    "char": "character",
    "character": "character",
    "timestamptz": "timestamp with time zone",
    "timestamp": "timestamp without time zone",
    "timetz": "time with time zone",
    "time": "time without time zone",
}
_DDL_PRECISION_RE = re.compile(r"^(timestamp|timestamptz|time|timetz)\s*\(\s*(\d+)\s*\)$", re.I)
_DDL_WORD_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def _ddl_ident(match: re.Match[str], group: int) -> str:
    """取 `_DDL_IDENT` 命中的标识符（引用形态取引号内，裸形态按 PG 折叠小写）。"""
    return (match.group(group + 1) or match.group(group + 2)).lower()


def canonical_type(text: str) -> str:
    """把 `format_type()` 或 DDL 里的类型文本归一成同一写法，便于严格比较。"""
    raw = " ".join(text.split()).lower()
    match = _DDL_PRECISION_RE.match(raw)
    if match:
        return f"{_DDL_TYPE_ALIASES[match.group(1).lower()]}({match.group(2)})"
    array = ""
    if raw.endswith("[]"):
        array, raw = "[]", raw[:-2].strip()
    modifier = ""
    parts = re.match(r"^(.*?)\s*\((.*)\)$", raw)
    if parts:
        base, modifier = parts.group(1).strip(), re.sub(r"\s+", "", parts.group(2))
    else:
        base = raw
    base = _DDL_TYPE_ALIASES.get(base, base)
    return base + (f"({modifier})" if modifier else "") + array


@dataclass(frozen=True)
class _ExpectedConstraint:
    """manifest 声明的约束：类型、列、被引用表，以及定义文本里出现的标识符。"""

    kind: str
    columns: tuple[str, ...]
    reference: str | None
    names: frozenset[str]


@dataclass(frozen=True)
class _ExpectedIndex:
    """manifest 声明的索引：唯一性与索引列。"""

    unique: bool
    columns: tuple[str, ...]


@dataclass
class _Structure:
    """期望/实际结构的统一容器（表名 → 列、约束、索引）。"""

    columns: dict[tuple[str, str], tuple[str, bool]] = field(default_factory=dict)
    constraints: dict[tuple[str, str], _ExpectedConstraint] = field(default_factory=dict)
    indexes: dict[tuple[str, str], _ExpectedIndex] = field(default_factory=dict)
    # (表名, 列/约束/索引名) → 可原样重放的 DDL 片段：
    # 列与约束为 `ALTER TABLE` 的动作文本（`ADD COLUMN ...` / `ADD CONSTRAINT ...`），
    # 索引为完整 `CREATE INDEX ...` 语句。补建时用它修补「表已存在但列/约束缺失」。
    clauses: dict[tuple[str, str], str] = field(default_factory=dict)


def _split_top_level(text: str) -> list[str]:
    """按顶层逗号切分（忽略括号内逗号）。"""
    out: list[str] = []
    buf: list[str] = []
    depth = 0
    for char in text:
        if char in "([":
            depth += 1
        elif char in ")]":
            depth -= 1
        if char == "," and depth == 0:
            out.append("".join(buf))
            buf = []
            continue
        buf.append(char)
    if "".join(buf).strip():
        out.append("".join(buf))
    return [item.strip() for item in out if item.strip()]


def _first_paren(text: str) -> str:
    """取第一对括号内的内容（索引列、约束列、CHECK 表达式都用它）。"""
    start = text.find("(")
    if start < 0:
        return ""
    depth = 0
    for index in range(start, len(text)):
        if text[index] == "(":
            depth += 1
        elif text[index] == ")":
            depth -= 1
            if depth == 0:
                return text[start + 1:index]
    return ""


def _ident_list(text: str) -> tuple[str, ...]:
    """取第一对括号里的标识符列表（索引/主键/唯一/外键列）。"""
    out: list[str] = []
    for part in _split_top_level(_first_paren(text)):
        match = re.match(rf"^{_DDL_IDENT}", part.strip())
        if match:
            out.append(_ddl_ident(match, 1))
    return tuple(out)


def _parse_column(item: str) -> tuple[str, str, bool] | None:
    """解析列定义 → (列名, 归一类型, NOT NULL)；表级约束项返回 None。"""
    match = re.match(rf"^{_DDL_IDENT}\s+(.+)$", item, re.DOTALL)
    if not match:
        return None
    name = _ddl_ident(match, 1)
    rest = " ".join(match.group(4).split())
    cut = len(rest)
    for keyword in (
        " NOT NULL",
        " DEFAULT ",
        " PRIMARY KEY",
        " UNIQUE",
        " REFERENCES",
        " CHECK",
        " COLLATE ",
        " CONSTRAINT ",
        " GENERATED ",
    ):
        position = rest.upper().find(keyword)
        if 0 <= position < cut:
            cut = position
    type_text = rest[:cut].rstrip()
    if not type_text:
        return None
    upper = rest.upper()
    # 列级 PRIMARY KEY 隐含 NOT NULL（PG 的 attnotnull 为真）；不显式写 NOT NULL
    # 时也要按 NOT NULL 期望，否则深校验会把任何新建库判成「列 NOT NULL 不符」。
    not_null = bool(re.search(r"\bNOT\s+NULL\b", upper)) or bool(
        re.search(r"\bPRIMARY\s+KEY\b", upper)
    )
    return name, canonical_type(type_text), not_null


def _constraint_kind(text: str) -> str | None:
    """识别约束类型；必须整词匹配，避免把 `CHECKSUM_SHA256` 当成 CHECK。"""
    upper = " ".join(text.split()).upper()
    for keyword, code in _DDL_ADD_CONSTRAINT_KINDS:
        if re.match(rf"^{keyword}\b", upper):
            return code
    return None


def _implied_not_null(
    structure: _Structure, table: str, constraint: _ExpectedConstraint
) -> None:
    """主键列隐含 NOT NULL：把期望结构里已登记的主键列标成 NOT NULL。"""
    if constraint.kind != "p":
        return
    for column in constraint.columns:
        key = (table, column)
        if key in structure.columns:
            column_type, _ = structure.columns[key]
            structure.columns[key] = (column_type, True)


def _parse_constraint(text: str) -> _ExpectedConstraint | None:
    """解析表级/ALTER 约束定义；`text` 为约束类型起始部分。"""
    kind = _constraint_kind(text)
    if not kind:
        return None
    plain = " ".join(text.split())
    columns: tuple[str, ...] = ()
    reference: str | None = None
    if kind in ("p", "u"):
        columns = _ident_list(plain)
    elif kind == "f":
        columns = _ident_list(plain)
        match = re.search(rf"REFERENCES\s+(?:public\.)?{_DDL_IDENT}", plain, re.IGNORECASE)
        if match:
            reference = _ddl_ident(match, 1)
    names = frozenset(word.lower() for word in _DDL_WORD_RE.findall(plain))
    if reference:
        names = names | {reference}
    return _ExpectedConstraint(kind=kind, columns=columns, reference=reference, names=names)


def _strip_leading_comments(statement: str) -> str:
    """去掉语句开头的空行与 `--` 注释行（`_split_statements` 保留它们）。"""
    lines = statement.splitlines()
    start = 0
    for index, line in enumerate(lines):
        text = line.strip()
        if not text or text.startswith("--"):
            start = index + 1
            continue
        break
    return "\n".join(lines[start:]).strip()


def _purge_table(structure: _Structure, table: str) -> None:
    """manifest 先建后删的表：连列、约束（含引用它的外键）与索引一起移除。"""
    for key in [item for item in structure.columns if item[0] == table]:
        del structure.columns[key]
    for key, constraint in list(structure.constraints.items()):
        if key[0] == table or constraint.reference == table:
            del structure.constraints[key]
            structure.clauses.pop(key, None)
    for key in [item for item in structure.indexes if item[0] == table]:
        del structure.indexes[key]
    for key in [item for item in structure.clauses if item[0] == table]:
        del structure.clauses[key]


def _drop_column(structure: _Structure, table: str, column: str) -> None:
    """DROP COLUMN 会连带删掉含该列的约束与索引，期望侧同步。"""
    structure.columns.pop((table, column), None)
    structure.clauses.pop((table, column), None)
    for key, constraint in list(structure.constraints.items()):
        if key[0] == table and (column in constraint.names or column in constraint.columns):
            del structure.constraints[key]
            structure.clauses.pop(key, None)
    for key, index in list(structure.indexes.items()):
        if key[0] == table and column in index.columns:
            del structure.indexes[key]
            structure.clauses.pop(key, None)


def _rename_column(structure: _Structure, table: str, old: str, new: str) -> None:
    """RENAME COLUMN：列键与约束/索引里的列名同步改名。"""
    if (table, old) in structure.columns:
        structure.columns[(table, new)] = structure.columns.pop((table, old))
    if (table, old) in structure.clauses:
        structure.clauses[(table, new)] = structure.clauses.pop((table, old))
    for key, constraint in list(structure.constraints.items()):
        if key[0] != table:
            continue
        structure.constraints[key] = _ExpectedConstraint(
            kind=constraint.kind,
            columns=tuple(new if item == old else item for item in constraint.columns),
            reference=constraint.reference,
            names=frozenset(new if item == old else item for item in constraint.names),
        )
    for key, index in list(structure.indexes.items()):
        if key[0] == table:
            structure.indexes[key] = _ExpectedIndex(
                unique=index.unique,
                columns=tuple(new if item == old else item for item in index.columns),
            )


def _apply_alter_action(table: str, action: str, structure: _Structure) -> None:
    """解析 `ALTER TABLE` 的单个动作。"""
    upper = action.upper()
    if upper.startswith("ADD CONSTRAINT"):
        match = _DDL_ADD_CONSTRAINT_RE.match(action)
        if match:
            constraint = _parse_constraint(match.group(4))
            if constraint:
                name = _ddl_ident(match, 1)
                structure.constraints[(table, name)] = constraint
                structure.clauses[(table, name)] = action
                _implied_not_null(structure, table, constraint)
    elif upper.startswith("DROP CONSTRAINT"):
        match = _DDL_DROP_CONSTRAINT_RE.match(action)
        if match:
            name = _ddl_ident(match, 1)
            structure.constraints.pop((table, name), None)
            structure.clauses.pop((table, name), None)
    elif upper.startswith("ADD COLUMN") or re.match(r"^ADD\b", upper):
        match = _DDL_ADD_COLUMN_RE.match(action)
        if match:
            column = _parse_column(match.group(1))
            if column:
                structure.columns[(table, column[0])] = (column[1], column[2])
                structure.clauses[(table, column[0])] = f"ADD COLUMN {match.group(1)}"
    elif upper.startswith("DROP COLUMN"):
        match = _DDL_DROP_COLUMN_RE.match(action)
        if match:
            _drop_column(structure, table, _ddl_ident(match, 1))
    elif upper.startswith("RENAME COLUMN"):
        match = _DDL_RENAME_COLUMN_RE.match(action)
        if match:
            _rename_column(structure, table, _ddl_ident(match, 1), _ddl_ident(match, 4))
    elif upper.startswith("ALTER COLUMN"):
        match = _DDL_ALTER_COLUMN_RE.match(action)
        if match:
            key = (table, _ddl_ident(match, 1))
            if key in structure.columns:
                column_type, _ = structure.columns[key]
                structure.columns[key] = (column_type, match.group(4).upper() == "SET")


def _apply_create_index(statement: str, structure: _Structure) -> None:
    """`CREATE [UNIQUE] INDEX name ON public.t (...)` → 索引期望。"""
    match = _DDL_CREATE_INDEX_RE.match(statement)
    if not match:
        return
    name = _ddl_ident(match, 2)
    table = _ddl_ident(match, 5)
    rest = statement[match.end():]
    columns = _ident_list(rest[rest.find("("):] if "(" in rest else "")
    structure.indexes[(table, name)] = _ExpectedIndex(unique=bool(match.group(1)), columns=columns)
    structure.clauses[(table, name)] = statement


def _apply_create_table(statement: str, structure: _Structure) -> None:
    """`CREATE TABLE public.t (...)` → 列与具名表级约束期望。"""
    match = _DDL_CREATE_TABLE_RE.match(statement)
    if not match:
        return
    table = _ddl_ident(match, 1)
    body = statement[statement.index("(", match.end() - 1) + 1: statement.rindex(")")]
    for item in _split_top_level(body):
        head = " ".join(item.split())
        if head.upper().startswith("CONSTRAINT "):
            constraint_match = re.match(
                rf"^CONSTRAINT\s+{_DDL_IDENT}\s+(.*)$", head, re.IGNORECASE | re.DOTALL
            )
            if not constraint_match:
                continue
            constraint = _parse_constraint(constraint_match.group(4))
            if constraint:
                name = _ddl_ident(constraint_match, 1)
                structure.constraints[(table, name)] = constraint
                structure.clauses[(table, name)] = f"ADD {head}"
                _implied_not_null(structure, table, constraint)
            continue
        if _constraint_kind(head):
            continue  # 未命名表级约束：文本无名称，暂不比对（残余项）
        column = _parse_column(head)
        if column:
            structure.columns[(table, column[0])] = (column[1], column[2])
            structure.clauses[(table, column[0])] = f"ADD COLUMN {head}"


def structure_from_statements(statements: list[str]) -> _Structure:
    """按顺序解释给定 DDL 语句，推导期望结构（纯文本，不连库、不执行）。"""
    structure = _Structure()
    for raw in statements:
        statement = _strip_leading_comments(raw)
        upper = statement.upper()
        if upper.startswith("CREATE TABLE"):
            _apply_create_table(statement, structure)
        elif _DDL_INDEX_BODY_RE.match(upper):
            _apply_create_index(statement, structure)
        elif upper.startswith("ALTER TABLE"):
            match = _DDL_ALTER_TABLE_RE.match(statement)
            if match:
                table = _ddl_ident(match, 1)
                for action in _split_top_level(match.group(4)):
                    _apply_alter_action(table, " ".join(action.split()), structure)
        elif upper.startswith("DROP TABLE"):
            match = _DDL_DROP_TABLE_RE.match(statement)
            if match:
                _purge_table(structure, _ddl_ident(match, 1))
        elif upper.startswith("DROP INDEX"):
            match = _DDL_DROP_INDEX_RE.match(statement)
            if match:
                name = _ddl_ident(match, 1)
                for key in [item for item in structure.indexes if item[1] == name]:
                    del structure.indexes[key]
    return structure


def manifest_structure() -> _Structure:
    """从 manifest 的冻结 DDL 推导期望结构（先拆语句，再交给解释器）。"""
    statements: list[str] = []
    for name in SCHEMA_FILES:
        statements.extend(_split_statements(_read(name)))
    return structure_from_statements(statements)


_COLUMNS_SQL = """
SELECT c.relname, a.attname,
       pg_catalog.format_type(a.atttypid, a.atttypmod),
       a.attnotnull
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_attribute a ON a.attrelid = c.oid
WHERE n.nspname = %s AND c.relkind IN ('r', 'p')
  AND a.attnum > 0 AND NOT a.attisdropped
"""

_CONSTRAINTS_SQL = """
SELECT c.relname, k.conname, k.contype
FROM pg_constraint k
JOIN pg_class c ON c.oid = k.conrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = %s AND k.contype IN ('p', 'u', 'f', 'c')
"""

_INDEXES_SQL = """
SELECT c.relname, i.relname, ix.indisunique
FROM pg_index ix
JOIN pg_class i ON i.oid = ix.indexrelid
JOIN pg_class c ON c.oid = ix.indrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = %s
  AND NOT EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conindid = ix.indexrelid)
"""


def _catalog_structure(conn: psycopg.Connection) -> _Structure:
    """从系统目录读出目标 schema 的实际结构（只读 SELECT）。"""
    structure = _Structure()
    with conn.cursor() as cur:
        cur.execute(_COLUMNS_SQL, (TARGET_SCHEMA,))
        for table, column, type_text, not_null in cur.fetchall():
            structure.columns[(table, column)] = (canonical_type(type_text), bool(not_null))
        cur.execute(_CONSTRAINTS_SQL, (TARGET_SCHEMA,))
        for table, name, kind in cur.fetchall():
            structure.constraints[(table, name)] = _ExpectedConstraint(
                kind=kind, columns=(), reference=None, names=frozenset()
            )
        cur.execute(_INDEXES_SQL, (TARGET_SCHEMA,))
        for table, name, unique in cur.fetchall():
            structure.indexes[(table, name)] = _ExpectedIndex(unique=bool(unique), columns=())
    return structure


def structure_differences(expected: _Structure, actual: _Structure) -> list[str]:
    """对比期望与实际结构，返回中文差异条目（只报期望缺失，不报实际多出）。"""
    out: list[str] = []
    for key, (column_type, not_null) in sorted(expected.columns.items()):
        if key not in actual.columns:
            out.append(f"缺少列：{key[0]}.{key[1]}")
            continue
        actual_type, actual_not_null = actual.columns[key]
        if column_type != actual_type:
            out.append(f"列类型不符：{key[0]}.{key[1]} 期望 {column_type} 实际 {actual_type}")
        if not_null != actual_not_null:
            out.append(
                f"列 NOT NULL 不符：{key[0]}.{key[1]} 期望 {not_null} 实际 {actual_not_null}"
            )
    for key, constraint in sorted(expected.constraints.items()):
        if key not in actual.constraints:
            out.append(f"缺少约束：{key[0]}.{key[1]}（{constraint.kind}）")
        elif actual.constraints[key].kind != constraint.kind:
            out.append(
                f"约束类型不符：{key[0]}.{key[1]} 期望 {constraint.kind}"
                f" 实际 {actual.constraints[key].kind}"
            )
    for key, index in sorted(expected.indexes.items()):
        if key not in actual.indexes:
            out.append(f"缺少索引：{key[0]}.{key[1]}")
        elif actual.indexes[key].unique != index.unique:
            out.append(f"索引唯一性不符：{key[0]}.{key[1]}")
    return out


def _quote_ident(name: str) -> str:
    """安全引用标识符（双引号转义）。"""
    return '"' + name.replace('"', '""') + '"'


def _restore_missing_structure(conn: psycopg.Connection, log: Callable[[str], None]) -> int:
    """受控补建的第二阶段：修补「表已存在但列/约束/索引缺失」的结构缺口。

    `CREATE TABLE IF NOT EXISTS` 对已存在的表是空操作，表级内联约束（外键/唯一等）
    因此不会被重放补回；这里按 manifest 推导出的原样 DDL 片段逐项补齐，
    只做「补缺失」，不删列不删约束、不改类型。无法安全补齐的差异（类型不符、
    NOT NULL 不符、非受控对象变化）直接拒绝并回滚，由人工处理。
    """
    expected = manifest_structure()
    actual = _catalog_structure(conn)
    fixable_prefixes = ("缺少列：", "缺少约束：", "缺少索引：")
    unsafe = [
        item for item in structure_differences(expected, actual)
        if not item.startswith(fixable_prefixes)
    ]
    if unsafe:
        raise SchemaError(
            "目标 schema 存在无法自动补齐的结构差异（类型/NOT NULL/唯一性等），"
            "拒绝受控补建；本次未提交任何变更：" + "；".join(unsafe[:12])
        )
    applied = 0
    missing_columns = [key for key in expected.columns if key not in actual.columns]
    # 约束按「主键/唯一 → CHECK → 外键」补齐：外键依赖被引用表的主键先就位。
    kind_order = {"p": 0, "u": 1, "c": 2, "f": 3}
    missing_constraints = sorted(
        (key for key in expected.constraints if key not in actual.constraints),
        key=lambda key: (kind_order.get(expected.constraints[key].kind, 9), key),
    )
    missing_indexes = [key for key in expected.indexes if key not in actual.indexes]
    try:
        for table, name in sorted(missing_columns) + missing_constraints:
            clause = expected.clauses.get((table, name))
            if not clause:
                raise SchemaError(
                    f"目标 schema 缺少 {table}.{name}，但 manifest 中没有可重放的原始定义；"
                    "拒绝自动补建，请人工核对"
                )
            conn.execute(f"ALTER TABLE {TARGET_SCHEMA}.{_quote_ident(table)} {clause}")
            applied += 1
        for table, name in sorted(missing_indexes):
            statement = expected.clauses.get((table, name))
            if not statement:
                raise SchemaError(
                    f"目标 schema 缺少索引 {table}.{name}，但 manifest 中没有可重放的原始定义；"
                    "拒绝自动补建，请人工核对"
                )
            conn.execute(statement)
            applied += 1
    except psycopg.Error as exc:
        raise SchemaError(
            f"受控补建结构失败（{applied} 项已应用，将整体回滚）：{exc}"
        ) from exc
    if applied:
        log(
            f"目标结构受控补建：修补 {len(missing_columns)} 列、"
            f"{len(missing_constraints)} 约束、{len(missing_indexes)} 索引"
        )
    return applied


def verify_schema(dsn: str, *, deep: bool = False) -> None:
    """只校验不改结构；checksum 不符即抛 `SchemaError`。

    `deep=True` 时再核对 manifest 声明的对象是否齐全、目标 schema 内是否有
    manifest 未描述的对象，并进一步比对列（名称/类型/NOT NULL）、约束与索引
    （§20 W-SCHEMA-MANIFEST：表/列/类型/约束/索引都要对上）；这里只读，
    不做任何 DDL，也不自动补建。
    """
    checksum = manifest_checksum()
    with psycopg.connect(dsn, connect_timeout=10, autocommit=True) as conn:
        registered = _registered_checksum(conn)
        check_manifest(registered, expected=checksum)
        if deep:
            present = _schema_objects(conn)
            missing = sorted(manifest_objects() - set(present))
            if missing:
                names = "、".join(f"{kind} {name}" for kind, name in missing[:12])
                more = "" if len(missing) <= 12 else f" 等 {len(missing)} 个"
                raise SchemaError(
                    f"目标 schema 缺少 manifest 声明的对象{more}：{names}；拒绝就绪"
                )
            unexpected = _unexpected(present)
            if unexpected:
                raise SchemaError(
                    "目标 schema 中存在 manifest 未描述的对象，拒绝就绪："
                    + "；".join(item.label() for item in unexpected)
                )
            differences = structure_differences(manifest_structure(), _catalog_structure(conn))
            if differences:
                shown = "；".join(differences[:12])
                more = "" if len(differences) <= 12 else f" 等 {len(differences)} 处"
                raise SchemaError(
                    f"目标 schema 结构（列/约束/索引）与 manifest 不一致{more}：{shown}；拒绝就绪"
                )

