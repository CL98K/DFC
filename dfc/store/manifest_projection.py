"""目标 schema 的语义投影与摘要（设计 §5.1.1，D3 裁决）。

冻结的 `base.sql`+`delta.sql` 摘要（`schema.manifest_checksum`）只覆盖“代码打算
建什么”，不覆盖“数据库里实际长什么样”。本模块把 `pg_catalog` 的**语义**收敛成
`dfc-schema-manifest-v1`：

* 表/分区/视图/物化视图/序列：拥有者、持久化、行安全、父关系/分区边界、视图
  定义、序列参数、列（序号、限定类型、typmod、数组、collation、NOT NULL、
  默认值/生成表达式、identity）、约束、索引、ACL；
* 函数：限定参数类型、返回类型、语言、易变性、SECURITY DEFINER、STRICT、
  LEAKPROOF、并行度、`search_path`（含完整 `proconfig`）、源码/SQL 体、ACL；
* schema 自身：owner 与展开后的有效 ACL；
* 函数/视图之外的显式对象级依赖：外键边、视图→关系边（区分受管/外部目标）。

**不入摘要**：COMMENT、OID、创建/修改时间、统计信息、物理存储参数、行数据。
因此“加注释不改摘要”，而列序、类型、约束、索引、ACL、owner 任何语义变化都会
改摘要。

表示纪律：
- 集合按规范身份排序（`objects` 用 `identity` 的元组序，ACL 用
  `(grantee, privilege, grantor, grantable)`），重复身份直接 fail closed；
- 根对象精确 7 个字段：`format`/`pg_major`/`schema`/`owner`/`acl`/`objects`/
  `dependencies`；
- 不落 PG 反解析文本里的“排版”：索引/约束/函数均拆成结构化字段；无法完整表示
  的对象（未知 `relkind`/`contype`/`prokind`、外键目标缺失）抛
  `ManifestProjectionError`，不做降级猜测；
- 摘要 = RFC 8785 JCS（复用 `dfc.common.jsonx`）→ SHA-256 小写十六进制。

调用方式::

    from dfc.store import manifest_projection as mp

    digest = mp.manifest_digest(conn)                  # 现库语义摘要
    diffs = mp.manifest_differences(release_manifest, mp.project_manifest(conn))

`projection_from_rows()` 是纯函数，测试可注入“行集合”（键与 SQL 别名一致）而
不依赖真实数据库；连接只允许读，本模块不执行任何 DDL/DML。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Mapping, Sequence

from psycopg.rows import dict_row

from dfc.common.jsonx import canonical_digest

#: 投影格式名（根字段 `format`，也是 manifest 的身份）
FORMAT = "dfc-schema-manifest-v1"

#: 根对象精确字段（顺序即文档顺序；JCS 会按键排序，不依赖插入顺序）
ROOT_FIELDS = ("format", "pg_major", "schema", "owner", "acl", "objects", "dependencies")

#: `_read_catalog()` / `projection_from_rows()` 必须提供的目录区段
_REQUIRED_SECTIONS = (
    "meta",
    "relations",
    "columns",
    "constraints",
    "indexes",
    "functions",
    "acl",
    "default_acl",
    "view_dependencies",
)

#: `pg_class.relkind` → 语义 kind；未知值 fail closed（含外键表 'f'，暂不表示）
_RELKIND = {
    "r": "table",
    "p": "partitioned_table",
    "v": "view",
    "m": "materialized_view",
    "S": "sequence",
}

#: `pg_constraint.contype` → 语义 kind；'n'（NOT NULL，PG18+）由列属性承载，忽略
_CONSTRAINT_KIND = {
    "p": "primary_key",
    "u": "unique",
    "f": "foreign_key",
    "c": "check",
    "x": "exclusion",
}

#: `confupdtype`/`confdeltype` → 语义动作
_FK_ACTION = {
    "a": "no_action",
    "r": "restrict",
    "c": "cascade",
    "n": "set_null",
    "d": "set_default",
}

#: `confmatchtype` → 语义匹配方式
_FK_MATCH = {"f": "full", "p": "partial", "s": "simple"}

_VOLATILITY = {"i": "immutable", "s": "stable", "v": "volatile"}
_PARALLEL = {"u": "unsafe", "r": "restricted", "s": "safe"}
_PERSISTENCE = {"p": "permanent", "u": "unlogged", "t": "temporary"}
_FUNCTION_KIND = {"f": "function", "p": "procedure"}
_DEFAULT_ACL_OBJTYPE = {
    "r": "table",
    "S": "sequence",
    "f": "function",
    "T": "type",
    "n": "schema",
}


class ManifestProjectionError(RuntimeError):
    """目标 schema 无法被完整表示，或投影/清单结构不合法（fail closed）。"""


# ---------------------------------------------------------------------------
# 目录查询：只读 pg_catalog，按区段返回“行集合”（dict）
# ---------------------------------------------------------------------------

_SQL_META = """
SELECT current_setting('server_version_num')::int AS server_version_num,
       n.nspname AS schema,
       pg_get_userbyid(n.nspowner) AS schema_owner
  FROM pg_namespace n
 WHERE n.nspname = %s
"""

_SQL_RELATIONS = """
SELECT c.oid AS oid,
       n.nspname AS schema,
       c.relname AS name,
       c.relkind::text AS relkind,
       pg_get_userbyid(c.relowner) AS owner,
       c.relpersistence::text AS persistence,
       c.relrowsecurity AS row_security,
       c.relforcerowsecurity AS force_row_security,
       c.relispartition AS is_partition,
       pg_get_expr(c.relpartbound, c.oid) AS partition_bound,
       CASE WHEN c.relkind IN ('v', 'm') THEN pg_get_viewdef(c.oid, false) END AS view_definition,
       s.seqstart::text AS seq_start,
       s.seqincrement::text AS seq_increment,
       s.seqmin::text AS seq_min,
       s.seqmax::text AS seq_max,
       s.seqcache::text AS seq_cache,
       s.seqcycle AS seq_cycle,
       (SELECT COALESCE(json_agg(json_build_object(
                   'schema', pn.nspname,
                   'name', pc.relname,
                   'relkind', pc.relkind::text
               ) ORDER BY pn.nspname, pc.relname), '[]'::json)
          FROM pg_inherits i
          JOIN pg_class pc ON pc.oid = i.inhparent
          JOIN pg_namespace pn ON pn.oid = pc.relnamespace
         WHERE i.inhrelid = c.oid) AS parents,
       (SELECT json_build_object(
                   'schema', ons.nspname,
                   'table', oc.relname,
                   'column', oa.attname
               )
          FROM pg_depend d
          JOIN pg_class oc ON oc.oid = d.refobjid
          JOIN pg_namespace ons ON ons.oid = oc.relnamespace
          JOIN pg_attribute oa ON oa.attrelid = d.refobjid AND oa.attnum = d.refobjsubid
         WHERE d.classid = 'pg_class'::regclass
           AND d.objid = c.oid
           AND d.refclassid = 'pg_class'::regclass
           AND d.deptype IN ('a', 'i')
         LIMIT 1) AS owned_by
  FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
  LEFT JOIN pg_sequence s ON s.seqrelid = c.oid
 WHERE n.nspname = %s
   AND c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f')
 ORDER BY c.relname
"""

_SQL_COLUMNS = """
SELECT c.relname AS relation,
       a.attnum AS ordinal,
       a.attname AS name,
       tn.nspname AS type_schema,
       t.typname AS type_name,
       a.atttypmod AS typmod,
       a.attndims AS array_dims,
       etn.nspname AS element_schema,
       et.typname AS element_name,
       cn.nspname AS collation_schema,
       col.collname AS collation_name,
       a.attnotnull AS not_null,
       pg_get_expr(d.adbin, d.adrelid) AS default_text,
       a.attgenerated::text AS generated,
       a.attidentity::text AS identity,
       CASE WHEN a.attacl IS NULL THEN '[]'::json
            ELSE COALESCE((SELECT json_agg(json_build_object(
                       'grantee', CASE WHEN x.grantee = 0 THEN 'PUBLIC'
                                       ELSE pg_get_userbyid(x.grantee) END,
                       'grantor', pg_get_userbyid(x.grantor),
                       'privilege', x.privilege_type,
                       'grantable', x.is_grantable
                   ))
                   FROM aclexplode(a.attacl) AS x), '[]'::json)
       END AS acl
  FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
  JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
  JOIN pg_type t ON t.oid = a.atttypid
  JOIN pg_namespace tn ON tn.oid = t.typnamespace
  LEFT JOIN pg_type et ON et.oid = t.typelem AND t.typcategory = 'A'
  LEFT JOIN pg_namespace etn ON etn.oid = et.typnamespace
  LEFT JOIN pg_collation col ON col.oid = a.attcollation
  LEFT JOIN pg_namespace cn ON cn.oid = col.collnamespace
  LEFT JOIN pg_attrdef d ON d.adrelid = c.oid AND d.adnum = a.attnum
 WHERE n.nspname = %s
   AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
 ORDER BY c.relname, a.attnum
"""

_SQL_CONSTRAINTS = """
SELECT c.relname AS relation,
       k.conname AS name,
       k.contype::text AS kind,
       COALESCE((SELECT array_agg(a.attname ORDER BY x.ord)
                   FROM unnest(k.conkey) WITH ORDINALITY AS x(attnum, ord)
                   JOIN pg_attribute a ON a.attrelid = k.conrelid AND a.attnum = x.attnum),
                ARRAY[]::text[]) AS keys,
       rn.nspname AS ref_schema,
       rc.relname AS ref_relation,
       rc.relkind::text AS ref_relkind,
       COALESCE((SELECT array_agg(a.attname ORDER BY x.ord)
                   FROM unnest(k.confkey) WITH ORDINALITY AS x(attnum, ord)
                   JOIN pg_attribute a ON a.attrelid = k.confrelid AND a.attnum = x.attnum),
                ARRAY[]::text[]) AS ref_keys,
       k.confupdtype::text AS on_update,
       k.confdeltype::text AS on_delete,
       k.confmatchtype::text AS match_type,
       k.condeferrable AS deferrable,
       k.condeferred AS deferred,
       k.convalidated AS validated,
       k.connoinherit AS no_inherit,
       k.conislocal AS is_local,
       k.coninhcount AS inherit_count,
       pg_get_constraintdef(k.oid, false) AS definition
  FROM pg_constraint k
  JOIN pg_class c ON c.oid = k.conrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
  LEFT JOIN pg_class rc ON rc.oid = k.confrelid
  LEFT JOIN pg_namespace rn ON rn.oid = rc.relnamespace
 WHERE n.nspname = %s
   AND k.contype <> 'n'
 ORDER BY c.relname, k.conname
"""

_SQL_INDEXES = """
SELECT c.relname AS relation,
       i.relname AS name,
       con.conname AS constraint_name,
       ix.indisunique AS is_unique,
       ix.indisvalid AS is_valid,
       ix.indisready AS is_ready,
       ix.indisprimary AS is_primary,
       am.amname AS method,
       pg_get_expr(ix.indpred, ix.indrelid, false) AS predicate,
       (SELECT COALESCE(json_agg(json_build_object(
                   'position', k.pos,
                   'column', CASE WHEN ix.indkey[k.pos - 1] = 0 THEN NULL
                                  ELSE a.attname END,
                   'expression', CASE WHEN ix.indkey[k.pos - 1] = 0
                                      THEN pg_get_indexdef(ix.indexrelid, k.pos, true)
                                      ELSE NULL END,
                   'descending', (ix.indoption[k.pos - 1] & 1) = 1,
                   'nulls_first', (ix.indoption[k.pos - 1] & 2) = 2,
                   'opclass_schema', opcn.nspname,
                   'opclass', opc.opcname
               ) ORDER BY k.pos), '[]'::json)
          FROM generate_series(1, ix.indnkeyatts) AS k(pos)
          LEFT JOIN pg_attribute a
                 ON a.attrelid = ix.indrelid AND a.attnum = ix.indkey[k.pos - 1]
          LEFT JOIN pg_opclass opc ON opc.oid = ix.indclass[k.pos - 1]
          LEFT JOIN pg_namespace opcn ON opcn.oid = opc.opcnamespace) AS keys,
       (SELECT COALESCE(json_agg(a.attname ORDER BY k.pos), '[]'::json)
          FROM generate_series(ix.indnkeyatts + 1, ix.indnatts) AS k(pos)
          JOIN pg_attribute a
            ON a.attrelid = ix.indrelid AND a.attnum = ix.indkey[k.pos - 1]) AS include_columns
  FROM pg_index ix
  JOIN pg_class i ON i.oid = ix.indexrelid
  JOIN pg_class c ON c.oid = ix.indrelid
  JOIN pg_namespace n ON n.oid = c.relnamespace
  JOIN pg_am am ON am.oid = i.relam
  LEFT JOIN pg_constraint con
         ON con.conindid = ix.indexrelid
        AND con.conrelid = ix.indrelid
        AND con.contype IN ('p', 'u', 'x')
 WHERE n.nspname = %s
   AND c.relkind IN ('r', 'p', 'm')
 ORDER BY c.relname, i.relname
"""

_SQL_FUNCTIONS = """
SELECT p.oid AS oid,
       n.nspname AS schema,
       p.proname AS name,
       p.prokind::text AS kind,
       l.lanname AS language,
       (SELECT COALESCE(json_agg(json_build_object(
                   'schema', atn.nspname, 'name', at.typname
               ) ORDER BY a.ord), '[]'::json)
          FROM unnest(p.proargtypes::oid[]) WITH ORDINALITY AS a(typoid, ord)
          JOIN pg_type at ON at.oid = a.typoid
          JOIN pg_namespace atn ON atn.oid = at.typnamespace) AS arguments,
       rtn.nspname AS returns_schema,
       rt.typname AS returns_name,
       p.proretset AS returns_set,
       p.provolatile::text AS volatility,
       p.prosecdef AS security_definer,
       p.proisstrict AS strict,
       p.proleakproof AS leakproof,
       p.proparallel::text AS parallel,
       p.proconfig AS config,
       p.prosrc AS source,
       CASE WHEN p.prosqlbody IS NULL THEN NULL
            ELSE pg_get_function_sqlbody(p.oid) END AS sql_body,
       CASE WHEN p.proargdefaults IS NULL THEN NULL
            ELSE pg_get_expr(p.proargdefaults, 0) END AS argument_defaults,
       pg_get_userbyid(p.proowner) AS owner
  FROM pg_proc p
  JOIN pg_namespace n ON n.oid = p.pronamespace
  JOIN pg_language l ON l.oid = p.prolang
  JOIN pg_type rt ON rt.oid = p.prorettype
  JOIN pg_namespace rtn ON rtn.oid = rt.typnamespace
 WHERE n.nspname = %s
 ORDER BY p.proname, p.oid
"""

_SQL_ACL = """
WITH targets AS (
    SELECT 'schema'::text AS object_kind,
           n.oid AS object_oid,
           n.nspname AS object_schema,
           n.nspname AS object_name,
           n.nspacl AS acl,
           n.nspowner AS owner_oid,
           'n'::"char" AS default_code
      FROM pg_namespace n
     WHERE n.nspname = %s
    UNION ALL
    SELECT 'relation'::text, c.oid, n.nspname, c.relname, c.relacl, c.relowner, 'r'::"char"
      FROM pg_class c
      JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE n.nspname = %s AND c.relkind IN ('r', 'p', 'v', 'm', 'S')
    UNION ALL
    SELECT 'function'::text, p.oid, n.nspname, p.proname, p.proacl, p.proowner, 'f'::"char"
      FROM pg_proc p
      JOIN pg_namespace n ON n.oid = p.pronamespace
     WHERE n.nspname = %s
)
SELECT t.object_kind,
       t.object_oid,
       t.object_schema,
       t.object_name,
       CASE WHEN x.grantee = 0 THEN 'PUBLIC' ELSE pg_get_userbyid(x.grantee) END AS grantee,
       pg_get_userbyid(x.grantor) AS grantor,
       x.privilege_type AS privilege,
       x.is_grantable AS grantable
  FROM targets t
 CROSS JOIN LATERAL aclexplode(COALESCE(t.acl, acldefault(t.default_code, t.owner_oid))) AS x
 ORDER BY 1, 2, 5, 7
"""

_SQL_DEFAULT_ACL = """
SELECT pg_get_userbyid(d.defaclrole) AS role,
       n.nspname AS schema,
       d.defaclobjtype::text AS objtype,
       CASE WHEN x.grantee = 0 THEN 'PUBLIC' ELSE pg_get_userbyid(x.grantee) END AS grantee,
       pg_get_userbyid(x.grantor) AS grantor,
       x.privilege_type AS privilege,
       x.is_grantable AS grantable
  FROM pg_default_acl d
  LEFT JOIN pg_namespace n ON n.oid = d.defaclnamespace
 CROSS JOIN LATERAL aclexplode(COALESCE(d.defaclacl,
                                         acldefault(d.defaclobjtype, d.defaclrole))) AS x
 ORDER BY 2, 1, 3, 4, 6
"""

_SQL_VIEW_DEPENDENCIES = """
SELECT vn.nspname AS view_schema,
       v.relname AS view_name,
       v.relkind::text AS view_relkind,
       rn.nspname AS ref_schema,
       rc.relname AS ref_name,
       rc.relkind::text AS ref_relkind
  FROM pg_depend d
  JOIN pg_rewrite rw ON rw.oid = d.objid
  JOIN pg_class v ON v.oid = rw.ev_class
  JOIN pg_namespace vn ON vn.oid = v.relnamespace
  JOIN pg_class rc ON rc.oid = d.refobjid
  JOIN pg_namespace rn ON rn.oid = rc.relnamespace
 WHERE d.classid = 'pg_rewrite'::regclass
   AND d.refclassid = 'pg_class'::regclass
   AND d.deptype = 'n'
   AND vn.nspname = %s
   AND rc.oid <> v.oid
 ORDER BY 1, 2, 4, 5
"""


def _read_catalog(conn: Any, schema: str) -> dict[str, list[dict[str, Any]]]:
    """只读查询 `pg_catalog`，返回与 `projection_from_rows()` 约定一致的行集合。"""
    queries = (
        ("meta", _SQL_META, (schema,)),
        ("relations", _SQL_RELATIONS, (schema,)),
        ("columns", _SQL_COLUMNS, (schema,)),
        ("constraints", _SQL_CONSTRAINTS, (schema,)),
        ("indexes", _SQL_INDEXES, (schema,)),
        ("functions", _SQL_FUNCTIONS, (schema,)),
        ("acl", _SQL_ACL, (schema, schema, schema)),
        ("default_acl", _SQL_DEFAULT_ACL, ()),
        ("view_dependencies", _SQL_VIEW_DEPENDENCIES, (schema,)),
    )
    rows: dict[str, list[dict[str, Any]]] = {}
    with conn.cursor(row_factory=dict_row) as cur:
        for section, sql_text, params in queries:
            cur.execute(sql_text, params)
            rows[section] = cur.fetchall()
    return rows


# ---------------------------------------------------------------------------
# 纯函数：行集合 → 规范化投影
# ---------------------------------------------------------------------------


def _enum(mapping: Mapping[str, str], value: Any, where: str) -> str:
    key = value if isinstance(value, str) else str(value)
    try:
        return mapping[key]
    except KeyError as exc:
        raise ManifestProjectionError(
            f"{where} 出现无法表示的取值 {value!r}，拒绝生成降级投影（设计 §5.1.1 fail closed）"
        ) from exc


def _text(value: Any, where: str) -> str:
    if not isinstance(value, str):
        raise ManifestProjectionError(f"{where} 应为字符串，实际为 {type(value).__name__}")
    return value


def _optional_text(value: Any) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ManifestProjectionError(f"期望字符串或 null，实际为 {type(value).__name__}")
    return value


def _optional_int(value: Any, where: str) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise ManifestProjectionError(f"{where} 应为整数或 null，实际为 {type(value).__name__}")
    return value


def _bool(value: Any, where: str) -> bool:
    if not isinstance(value, bool):
        raise ManifestProjectionError(f"{where} 应为布尔值，实际为 {type(value).__name__}")
    return value


def _acl_entries(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """规范化 ACL 项：按 `(grantee, privilege, grantor, grantable)` 排序。"""
    entries = []
    for row in rows:
        entries.append(
            {
                "grantee": _text(row["grantee"], "ACL grantee"),
                "grantor": _text(row["grantor"], "ACL grantor"),
                "privilege": _text(row["privilege"], "ACL privilege"),
                "grantable": _bool(row["grantable"], "ACL grantable"),
            }
        )
    entries.sort(key=lambda e: (e["grantee"], e["privilege"], e["grantor"], e["grantable"]))
    return entries


def _column_definition(row: Mapping[str, Any], where: str) -> dict[str, Any]:
    element_schema = row.get("element_schema")
    element_name = row.get("element_name")
    type_def: dict[str, Any] = {
        "schema": _text(row["type_schema"], f"{where}.type_schema"),
        "name": _text(row["type_name"], f"{where}.type_name"),
        "typmod": _optional_int(row["typmod"], f"{where}.typmod"),
        "array_dims": _optional_int(row["array_dims"], f"{where}.array_dims"),
        "collation": None,
    }
    if (element_schema is None) != (element_name is None):
        raise ManifestProjectionError(f"{where} 数组元素类型只投影出一半，拒绝生成降级投影")
    if element_name is not None:
        type_def["element"] = {
            "schema": _text(element_schema, f"{where}.element_schema"),
            "name": _text(element_name, f"{where}.element_name"),
        }
    collation_schema = row.get("collation_schema")
    collation_name = row.get("collation_name")
    if (collation_schema is None) != (collation_name is None):
        raise ManifestProjectionError(f"{where} collation 只投影出一半，拒绝生成降级投影")
    if collation_name is not None:
        type_def["collation"] = {
            "schema": _text(collation_schema, f"{where}.collation_schema"),
            "name": _text(collation_name, f"{where}.collation_name"),
        }
    generated = row.get("generated")
    identity = row.get("identity")
    if generated not in (None, "", "s"):
        raise ManifestProjectionError(f"{where}.attgenerated 无法表示：{generated!r}")
    if identity not in (None, "", "a", "d"):
        raise ManifestProjectionError(f"{where}.attidentity 无法表示：{identity!r}")
    return {
        "ordinal": _optional_int(row["ordinal"], f"{where}.ordinal"),
        "name": _text(row["name"], f"{where}.name"),
        "type": type_def,
        "not_null": _bool(row["not_null"], f"{where}.not_null"),
        "default": _optional_text(row.get("default_text")),
        "generated": {"s": "stored"}.get(generated) if generated else None,
        "identity": {"a": "always", "d": "by_default"}.get(identity) if identity else None,
        "acl": _acl_entries(row.get("acl") or []),
    }


def _constraint_definition(row: Mapping[str, Any], where: str) -> dict[str, Any]:
    kind = _enum(_CONSTRAINT_KIND, row["kind"], f"{where}.contype")
    referenced = None
    on_update = None
    on_delete = None
    match = None
    if kind == "foreign_key":
        ref_schema = row.get("ref_schema")
        ref_relation = row.get("ref_relation")
        if ref_schema is None or ref_relation is None:
            raise ManifestProjectionError(f"{where} 外键缺少目标表，拒绝生成降级投影")
        referenced = {
            "schema": _text(ref_schema, f"{where}.ref_schema"),
            "table": _text(ref_relation, f"{where}.ref_relation"),
            "columns": [_text(c, f"{where}.ref_keys") for c in (row.get("ref_keys") or [])],
        }
        on_update = _FK_ACTION.get(row.get("on_update") or "")
        on_delete = _FK_ACTION.get(row.get("on_delete") or "")
        match = _FK_MATCH.get(row.get("match_type") or "")
        if on_update is None or on_delete is None or match is None:
            raise ManifestProjectionError(
                f"{where} 外键动作/匹配方式无法表示（{row.get('on_update')!r}/"
                f"{row.get('on_delete')!r}/{row.get('match_type')!r}）"
            )
    return {
        "name": _text(row["name"], f"{where}.name"),
        "kind": kind,
        "keys": [_text(c, f"{where}.keys") for c in (row.get("keys") or [])],
        "referenced": referenced,
        "on_update": on_update,
        "on_delete": on_delete,
        "match": match,
        "deferrable": _bool(row["deferrable"], f"{where}.deferrable"),
        "initially_deferred": _bool(row["deferred"], f"{where}.deferred"),
        "validated": _bool(row["validated"], f"{where}.validated"),
        "no_inherit": _bool(row.get("no_inherit", False), f"{where}.no_inherit"),
        "definition": _optional_text(row.get("definition")),
    }


def _index_definition(row: Mapping[str, Any], where: str) -> dict[str, Any]:
    keys = []
    for key_row in row.get("keys") or []:
        opclass_schema = key_row.get("opclass_schema")
        opclass = key_row.get("opclass")
        if (opclass_schema is None) != (opclass is None):
            raise ManifestProjectionError(f"{where} 索引 opclass 只投影出一半，拒绝生成降级投影")
        column = _optional_text(key_row.get("column"))
        expression = _optional_text(key_row.get("expression"))
        if (column is None) == (expression is None):
            raise ManifestProjectionError(f"{where} 索引键必须且只能有一个列或表达式")
        keys.append(
            {
                "position": _optional_int(key_row["position"], f"{where}.keys.position"),
                "column": column,
                "expression": expression,
                "descending": _bool(key_row["descending"], f"{where}.keys.descending"),
                "nulls_first": _bool(key_row["nulls_first"], f"{where}.keys.nulls_first"),
                "opclass": (
                    None
                    if opclass is None
                    else {
                        "schema": _text(opclass_schema, f"{where}.opclass_schema"),
                        "name": _text(opclass, f"{where}.opclass"),
                    }
                ),
            }
        )
    keys.sort(key=lambda k: k["position"] or 0)
    return {
        "name": _text(row["name"], f"{where}.name"),
        "constraint": _optional_text(row.get("constraint_name")),
        "unique": _bool(row["is_unique"], f"{where}.is_unique"),
        "valid": _bool(row["is_valid"], f"{where}.is_valid"),
        "ready": _bool(row["is_ready"], f"{where}.is_ready"),
        "primary": _bool(row["is_primary"], f"{where}.is_primary"),
        "method": _text(row["method"], f"{where}.method"),
        "keys": keys,
        "include": [_text(c, f"{where}.include") for c in (row.get("include_columns") or [])],
        "predicate": _optional_text(row.get("predicate")),
    }


def _function_definition(row: Mapping[str, Any], where: str, include_owner: bool) -> dict[str, Any]:
    kind = _enum(_FUNCTION_KIND, row["kind"], f"{where}.prokind")
    arguments = []
    for arg in row.get("arguments") or []:
        arguments.append(
            f"{_text(arg['schema'], f'{where}.arguments.schema')}."
            f"{_text(arg['name'], f'{where}.arguments.name')}"
        )
    config = [_text(item, f"{where}.proconfig") for item in (row.get("config") or [])]
    config.sort()
    search_path = None
    for item in config:
        if item.startswith("search_path="):
            search_path = item.split("=", 1)[1]
            break
    return {
        "owner": _text(row["owner"], f"{where}.owner") if include_owner else None,
        "language": _text(row["language"], f"{where}.language"),
        "kind": kind,
        "arguments": arguments,
        "returns": (
            f"{_text(row['returns_schema'], where + '.returns_schema')}."
            f"{_text(row['returns_name'], where + '.returns_name')}"
        ),
        "returns_set": _bool(row["returns_set"], f"{where}.returns_set"),
        "volatility": _enum(_VOLATILITY, row["volatility"], f"{where}.provolatile"),
        "security_definer": _bool(row["security_definer"], f"{where}.prosecdef"),
        "strict": _bool(row["strict"], f"{where}.proisstrict"),
        "leakproof": _bool(row["leakproof"], f"{where}.proleakproof"),
        "parallel": _enum(_PARALLEL, row["parallel"], f"{where}.proparallel"),
        "config": config,
        "search_path": search_path,
        "argument_defaults": _optional_text(row.get("argument_defaults")),
        "source": _optional_text(row.get("source")),
        "sql_body": _optional_text(row.get("sql_body")),
        "acl": [],
    }


def _parents(row: Mapping[str, Any], where: str) -> list[list[str]]:
    parents = []
    for parent in row.get("parents") or []:
        parent_kind = _enum(_RELKIND, parent["relkind"], f"{where}.parents.relkind")
        if parent_kind == "sequence":
            raise ManifestProjectionError(f"{where} 的父关系不能是序列")
        parents.append(
            [
                parent_kind,
                _text(parent["schema"], f"{where}.parents.schema"),
                _text(parent["name"], f"{where}.parents.name"),
            ]
        )
    parents.sort()
    return parents


def _owned_by(row: Mapping[str, Any] | None, where: str) -> dict[str, str] | None:
    if row is None:
        return None
    return {
        "schema": _text(row["schema"], f"{where}.owned_by.schema"),
        "table": _text(row["table"], f"{where}.owned_by.table"),
        "column": _text(row["column"], f"{where}.owned_by.column"),
    }


def _sequence_parameters(row: Mapping[str, Any], where: str) -> dict[str, Any]:
    params = {}
    for field, key in (
        ("start", "seq_start"),
        ("increment", "seq_increment"),
        ("min", "seq_min"),
        ("max", "seq_max"),
        ("cache", "seq_cache"),
    ):
        value = row.get(key)
        if value is None:
            raise ManifestProjectionError(f"{where} 缺少序列参数 {key}，拒绝生成降级投影")
        params[field] = _text(value, f"{where}.{key}")
    params["cycle"] = _bool(row["seq_cycle"], f"{where}.seq_cycle")
    return params


def _validate_sections(rows: Mapping[str, Any]) -> None:
    for section in _REQUIRED_SECTIONS:
        if section not in rows:
            raise ManifestProjectionError(
                f"目录行集合缺少区段 {section!r}：投影必须完整，不能按缺失区段降级"
            )
        if not isinstance(rows[section], list):
            raise ManifestProjectionError(f"目录区段 {section!r} 必须是行列表")


def projection_from_rows(
    rows: Mapping[str, Any],
    *,
    schema: str = "public",
    include_owner: bool = True,
) -> dict[str, Any]:
    """把 `pg_catalog` 行集合规范化为 `dfc-schema-manifest-v1` 投影（纯函数）。

    `include_owner=False` 时根 owner 与对象 owner 置 null，用于跨环境比对结构；
    ACL 仍保留（grantor/grantee 是部署身份的一部分，设计明确要求绑定）。
    """
    _validate_sections(rows)

    meta_rows = rows["meta"]
    if len(meta_rows) != 1:
        raise ManifestProjectionError(
            f"目标 schema {schema!r} 不存在（pg_namespace 投影到 {len(meta_rows)} 行）"
        )
    meta = meta_rows[0]
    if _text(meta["schema"], "meta.schema") != schema:
        raise ManifestProjectionError("meta.schema 与请求的目标 schema 不一致")
    server_version = _optional_int(meta["server_version_num"], "meta.server_version_num")
    if server_version is None or server_version < 100000:
        raise ManifestProjectionError(f"无法识别的 server_version_num={server_version!r}")
    pg_major = server_version // 10000

    # 1) 关系对象骨架
    relations: dict[str, dict[str, Any]] = {}
    by_oid: dict[int, dict[str, Any]] = {}
    for row in rows["relations"]:
        rel_schema = _text(row["schema"], "relations.schema")
        if rel_schema != schema:
            raise ManifestProjectionError(
                f"关系投影越界：{rel_schema}.{row['name']} 不属于目标 schema {schema!r}"
            )
        rel_name = _text(row["name"], "relations.name")
        if rel_name in relations:
            raise ManifestProjectionError(f"关系投影重复：{schema}.{rel_name}")
        kind = _enum(_RELKIND, row["relkind"], f"关系 {schema}.{rel_name} 的 relkind")
        oid = _optional_int(row["oid"], "relations.oid")
        if oid is None:
            raise ManifestProjectionError("关系投影缺少 oid（无法关联列/约束/索引）")
        definition: dict[str, Any] = {
            "owner": _text(row["owner"], "relations.owner") if include_owner else None,
            "persistence": _enum(_PERSISTENCE, row["persistence"], "relations.relpersistence"),
        }
        if kind == "sequence":
            definition["owned_by"] = _owned_by(row.get("owned_by"), f"序列 {schema}.{rel_name}")
            definition["parameters"] = _sequence_parameters(row, f"序列 {schema}.{rel_name}")
            definition["acl"] = []
        else:
            if kind == "table" and row.get("view_definition") is not None:
                raise ManifestProjectionError(
                    f"表 {schema}.{rel_name} 投影出视图定义，目录行自相矛盾"
                )
            definition.update(
                {
                    "row_security": _bool(row["row_security"], "relations.row_security"),
                    "force_row_security": _bool(
                        row["force_row_security"], "relations.force_row_security"
                    ),
                    "parents": _parents(row, f"关系 {schema}.{rel_name}"),
                    "is_partition": _bool(row["is_partition"], "relations.is_partition"),
                    "partition_bound": _optional_text(row.get("partition_bound")),
                    "view_definition": _optional_text(row.get("view_definition")),
                    "columns": [],
                    "constraints": [],
                    "indexes": [],
                    "acl": [],
                }
            )
        obj = {"kind": kind, "identity": [kind, schema, rel_name], "definition": definition}
        relations[rel_name] = obj
        by_oid[oid] = obj

    # 2) 列（按 ordinal，缺列/重复序号 fail closed）
    columns_by_relation: dict[str, list[dict[str, Any]]] = {name: [] for name in relations}
    for row in rows["columns"]:
        rel_name = _text(row["relation"], "columns.relation")
        obj = relations.get(rel_name)
        if obj is None:
            raise ManifestProjectionError(f"列引用了未投影的关系 {schema}.{rel_name}")
        if obj["kind"] == "sequence":
            raise ManifestProjectionError(f"序列 {schema}.{rel_name} 不应有列")
        column = _column_definition(row, f"列 {schema}.{rel_name}.{row.get('name')}")
        if column["ordinal"] is None or column["ordinal"] < 1:
            raise ManifestProjectionError(f"列 {schema}.{rel_name} 的 ordinal 非法")
        columns_by_relation[rel_name].append(column)
    for rel_name, columns in columns_by_relation.items():
        if relations[rel_name]["kind"] == "sequence":
            continue
        if not columns:
            raise ManifestProjectionError(f"关系 {schema}.{rel_name} 没有任何列，投影不完整")
        columns.sort(key=lambda c: c["ordinal"])
        ordinals = [c["ordinal"] for c in columns]
        if len(set(ordinals)) != len(ordinals):
            raise ManifestProjectionError(f"关系 {schema}.{rel_name} 的列序号重复")
        names = [c["name"] for c in columns]
        if len(set(names)) != len(names):
            raise ManifestProjectionError(f"关系 {schema}.{rel_name} 的列名重复")
        relations[rel_name]["definition"]["columns"] = columns

    # 3) 约束（按名称）
    constraints_by_relation: dict[str, list[dict[str, Any]]] = {name: [] for name in relations}
    for row in rows["constraints"]:
        rel_name = _text(row["relation"], "constraints.relation")
        obj = relations.get(rel_name)
        if obj is None:
            raise ManifestProjectionError(f"约束引用了未投影的关系 {schema}.{rel_name}")
        if obj["kind"] not in ("table", "partitioned_table"):
            raise ManifestProjectionError(
                f"关系 {schema}.{rel_name}（{obj['kind']}）上出现约束，无法表示"
            )
        constraints_by_relation[rel_name].append(
            _constraint_definition(row, f"关系 {schema}.{rel_name} 的约束 {row.get('name')}")
        )
    for rel_name, constraints in constraints_by_relation.items():
        constraints.sort(key=lambda c: c["name"])
        names = [c["name"] for c in constraints]
        if len(set(names)) != len(names):
            raise ManifestProjectionError(f"关系 {schema}.{rel_name} 的约束名重复")
        relations[rel_name]["definition"]["constraints"] = constraints

    # 4) 索引（按名称）
    indexes_by_relation: dict[str, list[dict[str, Any]]] = {name: [] for name in relations}
    for row in rows["indexes"]:
        rel_name = _text(row["relation"], "indexes.relation")
        obj = relations.get(rel_name)
        if obj is None:
            raise ManifestProjectionError(f"索引引用了未投影的关系 {schema}.{rel_name}")
        if obj["kind"] not in ("table", "partitioned_table", "materialized_view"):
            raise ManifestProjectionError(
                f"关系 {schema}.{rel_name}（{obj['kind']}）上出现索引，无法表示"
            )
        indexes_by_relation[rel_name].append(
            _index_definition(row, f"关系 {schema}.{rel_name} 的索引 {row.get('name')}")
        )
    for rel_name, indexes in indexes_by_relation.items():
        indexes.sort(key=lambda i: i["name"])
        names = [i["name"] for i in indexes]
        if len(set(names)) != len(names):
            raise ManifestProjectionError(f"关系 {schema}.{rel_name} 的索引名重复")
        relations[rel_name]["definition"]["indexes"] = indexes

    # 5) 函数（必须早于 ACL：ACL 按 oid 关联，函数 oid 必须已在 by_oid 中）
    functions: dict[int, dict[str, Any]] = {}
    for row in rows["functions"]:
        func_schema = _text(row["schema"], "functions.schema")
        if func_schema != schema:
            raise ManifestProjectionError(
                f"函数投影越界：{func_schema}.{row['name']} 不属于目标 schema {schema!r}"
            )
        oid = _optional_int(row["oid"], "functions.oid")
        if oid is None:
            raise ManifestProjectionError("函数投影缺少 oid")
        if oid in functions:
            raise ManifestProjectionError(f"函数投影重复 oid={oid}")
        func_name = _text(row["name"], "functions.name")
        definition = _function_definition(row, f"函数 {schema}.{func_name}", include_owner)
        functions[oid] = {
            "kind": "function",
            "identity": ["function", schema, func_name, *definition["arguments"]],
            "definition": definition,
        }
        by_oid[oid] = functions[oid]

    # 6) ACL：schema/关系/函数，按 oid 分组后关联；绝不按文本名猜对象
    schema_acl_rows: list[Mapping[str, Any]] = []
    acl_groups: dict[int, list[Mapping[str, Any]]] = {}
    for row in rows["acl"]:
        kind = _text(row["object_kind"], "acl.object_kind")
        if kind == "schema":
            if _text(row["object_schema"], "acl.object_schema") != schema:
                raise ManifestProjectionError("schema ACL 投影越界")
            schema_acl_rows.append(row)
            continue
        if kind not in ("relation", "function"):
            raise ManifestProjectionError(f"ACL 投影出现未知对象类型 {kind!r}，拒绝生成降级投影")
        oid = _optional_int(row["object_oid"], "acl.object_oid")
        if oid is None:
            raise ManifestProjectionError("ACL 投影缺少对象 oid")
        target = by_oid.get(oid)
        if target is None:
            raise ManifestProjectionError(
                f"ACL 引用了未投影的 {kind} oid={oid}，拒绝生成缺失权限的投影"
            )
        expect_kind = "function" if target["kind"] == "function" else "relation"
        if kind != expect_kind:
            raise ManifestProjectionError(
                f"ACL 对象类型 {kind!r} 与投影对象 {target['identity'][0]!r} 不一致"
            )
        acl_groups.setdefault(oid, []).append(row)
    for oid, group in acl_groups.items():
        by_oid[oid]["definition"]["acl"] = _acl_entries(group)
    if not schema_acl_rows:
        raise ManifestProjectionError(
            "schema ACL 投影为空：无法证明目标 schema 的有效权限，拒绝放行"
        )
    schema_acl = _acl_entries(schema_acl_rows)

    # 7) 默认 ACL（仅当部署方显式设置了 pg_default_acl）
    default_acl_groups: dict[tuple[str, str, str], list[Mapping[str, Any]]] = {}
    for row in rows["default_acl"]:
        role = _text(row["role"], "default_acl.role")
        objtype = _enum(_DEFAULT_ACL_OBJTYPE, row["objtype"], "default_acl.objtype")
        acl_schema = row.get("schema") or ""
        default_acl_groups.setdefault((acl_schema, role, objtype), []).append(row)
    default_acl_objects: list[dict[str, Any]] = []
    for (acl_schema, role, objtype), group in default_acl_groups.items():
        default_acl_objects.append(
            {
                "kind": "default_acl",
                "identity": ["default_acl", acl_schema, role, objtype],
                "definition": {"acl": _acl_entries(group)},
            }
        )

    # 8) 依赖：外键边 + 视图→关系边（去重后排序）
    dependencies: list[dict[str, Any]] = []
    for rel_name, constraints in constraints_by_relation.items():
        dependent = relations[rel_name]["identity"]
        for constraint in constraints:
            if constraint["kind"] != "foreign_key":
                continue
            referenced = constraint["referenced"]
            assert referenced is not None
            ref_schema = referenced["schema"]
            ref_name = referenced["table"]
            external = ref_schema != schema
            if external:
                ref_identity = ["table", ref_schema, ref_name]
            else:
                ref_obj = relations.get(ref_name)
                if ref_obj is None:
                    raise ManifestProjectionError(
                        f"外键 {schema}.{rel_name}.{constraint['name']} 指向未投影的 "
                        f"{schema}.{ref_name}，拒绝生成缺失依赖的投影"
                    )
                ref_identity = list(ref_obj["identity"])
            dependencies.append(
                {
                    "dependent": list(dependent),
                    "referenced": ref_identity,
                    "kind": "foreign_key",
                    "external": external,
                }
            )
    for row in rows["view_dependencies"]:
        view_name = _text(row["view_name"], "view_dependencies.view_name")
        view_obj = relations.get(view_name)
        if view_obj is None or view_obj["kind"] not in ("view", "materialized_view"):
            raise ManifestProjectionError(
                f"视图依赖引用了未投影的视图 {schema}.{view_name}"
            )
        ref_schema = _text(row["ref_schema"], "view_dependencies.ref_schema")
        ref_name = _text(row["ref_name"], "view_dependencies.ref_name")
        external = ref_schema != schema
        if external:
            ref_kind = _enum(_RELKIND, row["ref_relkind"], "view_dependencies.ref_relkind")
            ref_identity = [ref_kind, ref_schema, ref_name]
        else:
            ref_obj = relations.get(ref_name)
            if ref_obj is None:
                raise ManifestProjectionError(
                    f"视图 {schema}.{view_name} 依赖未投影的 {schema}.{ref_name}"
                )
            ref_identity = list(ref_obj["identity"])
        dependencies.append(
            {
                "dependent": list(view_obj["identity"]),
                "referenced": ref_identity,
                "kind": "view_dependency",
                "external": external,
            }
        )
    dependencies = _dedupe_dependencies(dependencies)

    objects = [*relations.values(), *functions.values(), *default_acl_objects]
    objects.sort(key=lambda obj: _identity_key(obj["identity"]))
    _reject_duplicate_identities(objects)

    manifest = {
        "format": FORMAT,
        "pg_major": pg_major,
        "schema": schema,
        "owner": _text(meta["schema_owner"], "meta.schema_owner") if include_owner else None,
        "acl": schema_acl,
        "objects": objects,
        "dependencies": dependencies,
    }
    _validate_manifest_shape(manifest)
    return manifest


# ---------------------------------------------------------------------------
# 投影入口 / 摘要
# ---------------------------------------------------------------------------


def _identity_key(identity: Sequence[Any]) -> str:
    """身份排序键：JCS 编码后按码位排序，跨语言一致且不受 locale 影响。"""
    return _canonical_text(list(identity))


def _canonical_text(value: Any) -> str:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    )


def _label(identity: Sequence[Any]) -> str:
    return " / ".join(str(part) for part in identity)


def _dedupe_dependencies(
    dependencies: Sequence[dict[str, Any]],
) -> list[dict[str, Any]]:
    seen: set[str] = set()
    unique: list[dict[str, Any]] = []
    for dependency in dependencies:
        key = _canonical_text(dependency)
        if key in seen:
            continue
        seen.add(key)
        unique.append(dependency)
    unique.sort(
        key=lambda dep: (
            _identity_key(dep["dependent"]),
            _identity_key(dep["referenced"]),
            dep["kind"],
        )
    )
    return unique


def _reject_duplicate_identities(objects: Sequence[Mapping[str, Any]]) -> None:
    seen: dict[str, Mapping[str, Any]] = {}
    for obj in objects:
        identity = obj.get("identity")
        if not isinstance(identity, list) or not all(
            isinstance(part, str) for part in identity
        ):
            raise ManifestProjectionError(f"对象身份必须是字符串数组：{identity!r}")
        key = _canonical_text(identity)
        if key in seen:
            raise ManifestProjectionError(f"对象身份重复：{_label(identity)}")
        seen[key] = obj


def _validate_manifest_shape(manifest: Mapping[str, Any]) -> None:
    if not isinstance(manifest, Mapping):
        raise ManifestProjectionError("manifest 必须是 JSON 对象")
    keys = set(manifest)
    if keys != set(ROOT_FIELDS):
        raise ManifestProjectionError(
            "manifest 根字段必须是精确的 "
            f"{', '.join(ROOT_FIELDS)}；实际多出 {sorted(keys - set(ROOT_FIELDS))}、"
            f"缺少 {sorted(set(ROOT_FIELDS) - keys)}"
        )
    if manifest["format"] != FORMAT:
        raise ManifestProjectionError(
            f"manifest.format 必须是 {FORMAT!r}，实际 {manifest['format']!r}"
        )
    if not isinstance(manifest["schema"], str) or not manifest["schema"]:
        raise ManifestProjectionError("manifest.schema 必须是非空字符串")
    pg_major = manifest["pg_major"]
    if isinstance(pg_major, bool) or not isinstance(pg_major, int) or pg_major < 10:
        raise ManifestProjectionError("manifest.pg_major 必须是整数主版本号")
    if not isinstance(manifest["acl"], list):
        raise ManifestProjectionError("manifest.acl 必须是数组")
    if not isinstance(manifest["objects"], list):
        raise ManifestProjectionError("manifest.objects 必须是数组")
    if not isinstance(manifest["dependencies"], list):
        raise ManifestProjectionError("manifest.dependencies 必须是数组")
    _reject_duplicate_identities(manifest["objects"])


def project_manifest(
    conn: Any, *, schema: str = "public", include_owner: bool = True
) -> dict[str, Any]:
    """从连接读取目录并生成规范化 manifest（只读，不修改数据库）。"""
    rows = _read_catalog(conn, schema)
    return projection_from_rows(rows, schema=schema, include_owner=include_owner)


def digest_of(manifest: Mapping[str, Any]) -> str:
    """manifest → RFC 8785 JCS → SHA-256 小写十六进制。"""
    _validate_manifest_shape(manifest)
    try:
        return canonical_digest(manifest)
    except (ValueError, TypeError) as exc:
        raise ManifestProjectionError(f"manifest 无法按 JCS 规范化：{exc}") from exc


def manifest_digest(
    conn: Any, *, schema: str = "public", include_owner: bool = True
) -> str:
    """现库语义摘要（只读）。"""
    return digest_of(project_manifest(conn, schema=schema, include_owner=include_owner))


def load_manifest(path: str | Path) -> dict[str, Any]:
    """读取并做形状校验；损坏/漂移的 manifest 一律 fail closed。"""
    try:
        raw = Path(path).read_text(encoding="utf-8")
    except OSError as exc:
        raise ManifestProjectionError(f"无法读取目标 schema manifest {path}: {exc}") from exc
    try:
        data = json.loads(raw)
    except ValueError as exc:
        raise ManifestProjectionError(f"目标 schema manifest {path} 不是合法 JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise ManifestProjectionError(f"目标 schema manifest {path} 根值必须是对象")
    _validate_manifest_shape(data)
    return data


# ---------------------------------------------------------------------------
# 差异明细：确定性、人类可读
# ---------------------------------------------------------------------------

_MISSING = object()


def _objects_by_identity(
    objects: Any, side: str
) -> dict[str, Mapping[str, Any]]:
    if not isinstance(objects, list):
        raise ManifestProjectionError(f"{side}的 manifest.objects 必须是数组")
    index: dict[str, Mapping[str, Any]] = {}
    for obj in objects:
        if not isinstance(obj, Mapping):
            raise ManifestProjectionError(f"{side}的 manifest.objects 含非对象条目")
        identity = obj.get("identity")
        if not isinstance(identity, list) or not all(
            isinstance(part, str) for part in identity
        ):
            raise ManifestProjectionError(f"{side}的 manifest 对象缺少合法 identity")
        key = _canonical_text(identity)
        if key in index:
            raise ManifestProjectionError(
                f"{side}的 manifest 存在重复对象身份：{_label(identity)}"
            )
        index[key] = obj
    return index


def _named_index(items: Sequence[Any]) -> dict[str, Any] | None:
    if not all(isinstance(item, Mapping) for item in items):
        return None
    names = [item.get("name") for item in items]
    if not all(isinstance(name, str) for name in names):
        return None
    if len(set(names)) != len(names):
        return None
    return {name: item for name, item in zip(names, items)}


def _all_scalars(items: Sequence[Any]) -> bool:
    return all(not isinstance(item, (Mapping, list)) for item in items)


def _show(value: Any) -> str:
    if value is _MISSING:
        return "<未声明>"
    try:
        text = _canonical_text(value)
    except (TypeError, ValueError):  # pragma: no cover - 防御性
        text = repr(value)
    return text if len(text) <= 240 else text[:237] + "..."


def _diff_multiset(path: str, expected: Sequence[Any], actual: Sequence[Any], out: list[str]) -> None:
    exp_counts: dict[str, int] = {}
    act_counts: dict[str, int] = {}
    exp_repr: dict[str, Any] = {}
    act_repr: dict[str, Any] = {}
    for item in expected:
        key = _canonical_text(item)
        exp_counts[key] = exp_counts.get(key, 0) + 1
        exp_repr.setdefault(key, item)
    for item in actual:
        key = _canonical_text(item)
        act_counts[key] = act_counts.get(key, 0) + 1
        act_repr.setdefault(key, item)
    for key in sorted(set(exp_counts) | set(act_counts)):
        delta = exp_counts.get(key, 0) - act_counts.get(key, 0)
        if delta > 0:
            shown = _show(exp_repr[key])
            suffix = f"（缺 {delta} 项）" if delta > 1 else ""
            out.append(f"{path} 缺少条目：{shown}{suffix}")
        elif delta < 0:
            shown = _show(act_repr[key])
            suffix = f"（多 {-delta} 项）" if delta < -1 else ""
            out.append(f"{path} 多出条目：{shown}{suffix}")


def _diff_value(path: str, expected: Any, actual: Any, out: list[str]) -> None:
    if expected is _MISSING and actual is _MISSING:
        return
    if expected is _MISSING:
        out.append(f"{path} 多出（数据库投影 {_show(actual)}，可信 manifest 未声明）")
        return
    if actual is _MISSING:
        out.append(f"{path} 缺失（可信 manifest 期望 {_show(expected)}）")
        return
    if isinstance(expected, Mapping) and isinstance(actual, Mapping):
        for key in sorted(set(expected) | set(actual)):
            _diff_value(
                f"{path}.{key}",
                expected.get(key, _MISSING),
                actual.get(key, _MISSING),
                out,
            )
        return
    if isinstance(expected, list) and isinstance(actual, list):
        exp_named = _named_index(expected)
        act_named = _named_index(actual)
        if exp_named is not None and act_named is not None:
            for name in sorted(set(exp_named) | set(act_named)):
                _diff_value(
                    f"{path}[name={name}]",
                    exp_named.get(name, _MISSING),
                    act_named.get(name, _MISSING),
                    out,
                )
            return
        if _all_scalars(expected) and _all_scalars(actual):
            if len(expected) != len(actual):
                out.append(
                    f"{path} 长度不一致：期望 {len(expected)} 项，实际 {len(actual)} 项"
                )
                return
            for position, (exp_item, act_item) in enumerate(zip(expected, actual)):
                if type(exp_item) is not type(act_item) or exp_item != act_item:
                    out.append(
                        f"{path}[{position}] 不一致：期望 {_show(exp_item)}，"
                        f"实际 {_show(act_item)}"
                    )
            return
        _diff_multiset(path, expected, actual, out)
        return
    if type(expected) is not type(actual) or expected != actual:
        out.append(f"{path} 不一致：期望 {_show(expected)}，实际 {_show(actual)}")


def manifest_differences(
    expected: Mapping[str, Any], actual: Mapping[str, Any]
) -> list[str]:
    """比较可信 manifest 与现库投影，返回确定性顺序的中文差异明细。

    `expected` 声明而现库缺失 → “缺少”；现库多出 → “多出”。两者都必须是
    `dfc-schema-manifest-v1` 形状；损坏一侧直接抛 `ManifestProjectionError`
    （fail closed），而不是返回空差异。
    """
    if not isinstance(expected, Mapping) or not isinstance(actual, Mapping):
        raise ManifestProjectionError("manifest 比对双方都必须是 JSON 对象")
    out: list[str] = []

    for key in ("format", "pg_major", "schema", "owner"):
        _diff_value(
            f"manifest.{key}", expected.get(key, _MISSING), actual.get(key, _MISSING), out
        )

    _diff_value(
        "manifest.acl",
        expected.get("acl", _MISSING),
        actual.get("acl", _MISSING),
        out,
    )

    exp_raw = expected.get("objects", _MISSING)
    act_raw = actual.get("objects", _MISSING)
    if exp_raw is _MISSING or act_raw is _MISSING:
        _diff_value("manifest.objects", exp_raw, act_raw, out)
    else:
        exp_objects = _objects_by_identity(exp_raw, "可信")
        act_objects = _objects_by_identity(act_raw, "数据库")
        for key in sorted(set(exp_objects) | set(act_objects)):
            exp_obj = exp_objects.get(key, _MISSING)
            act_obj = act_objects.get(key, _MISSING)
            chosen = exp_obj if exp_obj is not _MISSING else act_obj
            assert chosen is not _MISSING
            identity = chosen["identity"]
            label = _label(identity)
            if exp_obj is _MISSING:
                out.append(f"manifest.objects 多出对象：{label}（数据库投影声明，可信 manifest 未声明）")
            elif act_obj is _MISSING:
                out.append(f"manifest.objects 缺少对象：{label}（可信 manifest 声明，数据库投影缺失）")
            else:
                _diff_value(f"对象[{label}]", exp_obj, act_obj, out)

    _diff_value(
        "manifest.dependencies",
        expected.get("dependencies", _MISSING),
        actual.get("dependencies", _MISSING),
        out,
    )
    return out


__all__ = [
    "FORMAT",
    "ROOT_FIELDS",
    "ManifestProjectionError",
    "digest_of",
    "load_manifest",
    "manifest_differences",
    "manifest_digest",
    "project_manifest",
    "projection_from_rows",
]
