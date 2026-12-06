"""资源源 SQL 过滤校验（契约 §9.10.2 `:1686`、差异文档 §9.28.3 `:1499`）。

`query` 型资源的 `source.sql` 只允许**单条只读 SELECT**。本模块是
`dfc.services.resource.sources._read_only_sql` 的深水区检查，在**保存期**
（`normalize_source`）调用：非法 SQL 在写进 `source_sql` 之前就被拒，运行期不会
再有语句被发到外部库；刷新期仍由驱动只读模式、连接器超时与块预算兜底。

规则与错误码分工（沿用 `dfc/common/errors.py` 里「形状走 400、语义走 422」的既有口径）：

1. 形状/语法 → 400 `common.bad_param`：空、超长、引号/注释未闭合、多语句、不以
   `SELECT`/`WITH` 开头、含写操作或管理语句关键字。这些文案与
   `sources.sql_syntax_problem`、`tests/integration/test_resource_sql_stage.py`
   的历史断言一致。
2. 只读语义 → 422 `resource.source_invalid`：`UNION`/`INTERSECT`/`EXCEPT`、子查询
   （`(SELECT …)`，CTE 体除外）、函数黑名单（文件、命令、休眠、序列写入）。
3. 授权面 → 422 `resource.source_invalid`：表/列白名单。**只在探测缓存**
   （`dfc_ds_table` / `dfc_ds_column`）里已经有该数据源的结构时生效；未探测到结构
   时不下发 schema 级放行结论，交给刷新期的驱动只读模式与表授权。平台自建表
   （`dfc_*`、`task_state`）任何情况下都拒绝。

`resource.source_invalid` 是契约 §3.2 已登记的码（`dfc/common/errors.py:262`），
所以这里不新增错误码，也不改 `tests/unit/test_errors.py` 的 `EXTRA_REGISTERED_ERRS`。
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Mapping

from dfc.common.errors import ApiError, bad_param

__all__ = [
    "MAX_SQL_LENGTH",
    "authorized_tables",
    "statement_count",
    "validate_sql",
]

#: SQL 文本长度上限。与 `sources.SQL_MAX_LENGTH` 同值；两边各有一道闸（`_text` 的
#: `max_length` 与这里的自校验），`tests/unit/test_sql_guard.py` 断言两者相等以防漂移。
MAX_SQL_LENGTH = 20000

#: 平台自建表前缀与历史遗留名（与 `dfc/services/meta/datasource.py:225-233`
#: 的 `is_platform_table` 同口径；此处本地实现，避免纯文本模块引入 psycopg 依赖链）。
PLATFORM_TABLE_PREFIX = "dfc_"
PLATFORM_EXTRA_TABLES = ("task_state",)

#: 语句必须以这两个关键字之一开头（`WITH` 的 CTE 体另行放行，见 `_ctes`）。
_STATEMENT_LEAD = frozenset({"SELECT", "WITH"})

#: 写操作/管理语句关键字：出现即拒（400）。比 `sources._SQL_FORBIDDEN_RE` 更宽，
#: 覆盖 `SELECT … INTO`、事务控制、锁与 MySQL/SQLServer 的导出语句。真实列名若与这些
#: 词冲突，写 SQL 时用双引号包成标识符即可（引号标识符不走本表）。
_WRITE_KEYWORDS = frozenset(
    {
        "ALTER",
        "ANALYZE",
        "ATTACH",
        "BACKUP",
        "BEGIN",
        "CALL",
        "CLUSTER",
        "COMMIT",
        "COPY",
        "CREATE",
        "DEALLOCATE",
        "DELETE",
        "DETACH",
        "DISCARD",
        "DO",
        "DROP",
        "DUMPFILE",
        "EXEC",
        "EXECUTE",
        "GRANT",
        "INSERT",
        "INTO",
        "KILL",
        "LISTEN",
        "LOAD",
        "LOCK",
        "MERGE",
        "NOTIFY",
        "OUTFILE",
        "PRAGMA",
        "PREPARE",
        "REFRESH",
        "REINDEX",
        "RELEASE",
        "RENAME",
        "REPLACE",
        "RESET",
        "RESTORE",
        "REVOKE",
        "ROLLBACK",
        "SAVEPOINT",
        "SET",
        "SHUTDOWN",
        "TRUNCATE",
        "UNLISTEN",
        "UPDATE",
        "UPSERT",
        "VACUUM",
    }
)

#: 结果集合并（422）：接口契约只允许「单条只读 SELECT」，不接受合并/差集。
_SET_KEYWORDS = frozenset({"UNION", "INTERSECT", "EXCEPT", "MINUS"})

#: 函数黑名单（422）：文件/命令/休眠/锁/序列写入/大对象/扩展连接等副作用函数。
#: 宽松取黑名单而不是白名单，避免把 `date_trunc`、`coalesce` 这类常用函数误杀。
_FUNC_BLACKLIST = frozenset(
    {
        # PostgreSQL：文件与目录
        "PG_READ_FILE",
        "PG_READ_BINARY_FILE",
        "PG_WRITE_FILE",
        "PG_LS_DIR",
        "PG_STAT_FILE",
        "PG_READ_SERVER_FILES",
        "LO_IMPORT",
        "LO_EXPORT",
        "LO_CREAT",
        "LO_UNLINK",
        # PostgreSQL：命令/进程/复制/配置
        "DBLINK",
        "DBLINK_EXEC",
        "DBLINK_CONNECT",
        "PG_SLEEP",
        "PG_SLEEP_FOR",
        "PG_SLEEP_UNTIL",
        "PG_TERMINATE_BACKEND",
        "PG_CANCEL_BACKEND",
        "PG_RELOAD_CONF",
        "PG_ROTATE_LOGFILE",
        "PG_SWITCH_WAL",
        "PG_CREATE_RESTORE_POINT",
        "PG_PROMOTE",
        "PG_START_BACKUP",
        "PG_BACKUP_START",
        "PG_STOP_BACKUP",
        "PG_BACKUP_STOP",
        "SET_CONFIG",
        "PG_LOGICAL_EMIT_MESSAGE",
        "PG_STAT_RESET",
        "PG_LS_WALDIR",
        # PostgreSQL：序列写入
        "NEXTVAL",
        "SETVAL",
        # MySQL / MariaDB
        "LOAD_FILE",
        "BENCHMARK",
        "SLEEP",
        "GET_LOCK",
        "RELEASE_LOCK",
        "RELEASE_ALL_LOCKS",
        "IS_FREE_LOCK",
        "IS_USED_LOCK",
        "MASTER_POS_WAIT",
        "SOURCE_POS_WAIT",
        "SYS_EXEC",
        "SYS_EVAL",
        # SQL Server
        "XP_CMDSHELL",
        "SP_EXECUTESQL",
        "OPENROWSET",
        "OPENDATASOURCE",
        "OPENQUERY",
        "BULK_INSERT",
        # Oracle
        "UTL_HTTP",
        "UTL_FILE",
        "UTL_INADDR",
        "DBMS_LOCK",
    }
)

#: 裸列名判定时跳过的保留字/类型/字面量（避免把 `date '2026-01-01'` 当列名）。
_SQL_KEYWORDS = frozenset(
    """
    ALL AND ANY ARRAY AS ASC BETWEEN BOTH BY CASE CAST COLLATE COLUMN CROSS
    CURRENT_DATE CURRENT_TIME CURRENT_TIMESTAMP CURRENT_USER DESC DISTINCT ELSE END
    ESCAPE EXCEPT EXISTS EXTRACT FALSE FETCH FILTER FIRST FOLLOWING FOR FROM FULL
    GREATEST GROUP GROUPING HAVING ILIKE IN INNER INTERSECT INTERVAL INTO IS ISNULL
    JOIN LAST LATERAL LEADING LEAST LEFT LIKE LIMIT LOCALDATE LOCALTIME
    LOCALTIMESTAMP NATURAL NOT NOTNULL NULL NULLIF NULLS OFFSET ON ONLY OR ORDER
    OUTER OVER PARTITION PLACING POSITION PRECISION PRIMARY RANGE RECURSIVE
    REFERENCES RETURNING RIGHT ROW ROWS SELECT SESSION_USER SIMILAR SOME SYMMETRIC
    TABLE TABLESAMPLE THEN TO TRAILING TRUE UNION UNIQUE USER USING VALUES
    VARIADIC WHEN WHERE WINDOW WITH WITHIN WITHOUT
    BOOLEAN BIGINT BLOB CHAR DATE DECIMAL DOUBLE FLOAT INTEGER INT JSON JSONB
    NUMERIC REAL SMALLINT TEXT TIME TIMESTAMP TIMESTAMPTZ UUID VARCHAR BYTEA
    """.split()
)

#: 表引用后面出现即表示「引用结束」的词（不是别名）。
_NAMED_TABLE_STOP = frozenset(
    {
        "CROSS",
        "EXCEPT",
        "FETCH",
        "FOR",
        "FULL",
        "GROUP",
        "HAVING",
        "INNER",
        "INTERSECT",
        "INTO",
        "JOIN",
        "LEFT",
        "LIMIT",
        "NATURAL",
        "OFFSET",
        "ON",
        "ORDER",
        "OUTER",
        "RETURNING",
        "RIGHT",
        "SET",
        "TABLESAMPLE",
        "UNION",
        "USING",
        "VALUES",
        "WHERE",
        "WINDOW",
        "WITH",
    }
)

_DOLLAR_TAG_RE = re.compile(r"\$([A-Za-z_][A-Za-z0-9_]*)?\$")
_SEMICOLONS_RE = re.compile(r";")


@dataclass(frozen=True)
class _Tok:
    """一个词法单元。`kind` ∈ {word, qident, str, num, punct, op, param}。"""

    kind: str
    text: str
    upper: str


def _tok(kind: str, text: str) -> _Tok:
    return _Tok(kind, text, text.upper() if kind in ("word", "qident") else "")


def _ident(token: _Tok) -> str:
    """标识符归一（小写、去引号）后的比较键。"""
    return token.text.lower()


def _bad_param(detail: str) -> ApiError:
    return bad_param("source.sql", detail)


def _source_invalid(detail: str) -> ApiError:
    return ApiError("resource.source_invalid", f"资源源配置未通过校验：{detail}")


# --------------------------------------------------------------------------- #
# 词法：把字符串/注释/引号标识符/美元引号整体吃掉，剩下的才是可判定的 token
# --------------------------------------------------------------------------- #
def _tokenize(sql: str) -> tuple[list[_Tok], str | None]:
    """扫描 SQL。返回 `(tokens, 未闭合原因)`；未闭合时 tokens 不完整，调用方报 400。"""
    tokens: list[_Tok] = []
    i, n = 0, len(sql)
    while i < n:
        ch = sql[i]
        if ch in " \t\r\n\f\v":
            i += 1
            continue
        if sql.startswith("--", i):
            end = sql.find("\n", i + 2)
            i = n if end < 0 else end + 1
            continue
        if sql.startswith("/*", i):
            depth, j = 1, i + 2
            while j < n and depth:
                if sql.startswith("/*", j):
                    depth += 1
                    j += 2
                elif sql.startswith("*/", j):
                    depth -= 1
                    j += 2
                else:
                    j += 1
            if depth:
                return tokens, "注释没有闭合（/*）"
            i = j
            continue
        if ch == "'":
            j, closed = i + 1, False
            while j < n:
                cur = sql[j]
                if cur == "\\":
                    j += 2
                    continue
                if cur == "'":
                    if j + 1 < n and sql[j + 1] == "'":
                        j += 2
                        continue
                    j += 1
                    closed = True
                    break
                j += 1
            if not closed:
                return tokens, "字符串没有闭合（'）"
            tokens.append(_tok("str", sql[i:j]))
            i = j
            continue
        if ch == "$":
            tag_match = _DOLLAR_TAG_RE.match(sql, i)
            if tag_match:
                tag = tag_match.group(0)
                close = sql.find(tag, tag_match.end())
                if close < 0:
                    return tokens, f"美元引号没有闭合（{tag}）"
                tokens.append(_tok("str", sql[i : close + len(tag)]))
                i = close + len(tag)
                continue
            if i + 1 < n and sql[i + 1].isdigit():
                j = i + 1
                while j < n and sql[j].isdigit():
                    j += 1
                tokens.append(_tok("param", sql[i:j]))
                i = j
                continue
            tokens.append(_tok("op", "$"))
            i += 1
            continue
        if ch == '"':
            j, closed = i + 1, False
            while j < n:
                if sql[j] == '"':
                    if j + 1 < n and sql[j + 1] == '"':
                        j += 2
                        continue
                    j += 1
                    closed = True
                    break
                j += 1
            if not closed:
                return tokens, '标识符没有闭合（"）'
            tokens.append(_tok("qident", sql[i + 1 : j - 1].replace('""', '"')))
            i = j
            continue
        if ch.isdigit() or (ch == "." and i + 1 < n and sql[i + 1].isdigit()):
            j = i
            while j < n and (sql[j].isdigit() or sql[j] == "."):
                j += 1
            if j < n and sql[j] in "eE":
                k = j + 1
                if k < n and sql[k] in "+-":
                    k += 1
                if k < n and sql[k].isdigit():
                    j = k
                    while j < n and sql[j].isdigit():
                        j += 1
            tokens.append(_tok("num", sql[i:j]))
            i = j
            continue
        if ch.isalpha() or ch == "_" or ord(ch) > 127:
            j = i
            while j < n and (sql[j].isalnum() or sql[j] in "_$" or ord(sql[j]) > 127):
                j += 1
            tokens.append(_tok("word", sql[i:j]))
            i = j
            continue
        if ch == "%" and i + 1 < n and sql[i + 1] in "sS":
            tokens.append(_tok("param", sql[i : i + 2]))
            i += 2
            continue
        if sql.startswith("::", i):
            tokens.append(_tok("op", "::"))
            i += 2
            continue
        if ch in "(),;.":
            tokens.append(_tok("punct", ch))
            i += 1
            continue
        tokens.append(_tok("op", ch))
        i += 1
    return tokens, None


def _split_statements(tokens: list[_Tok]) -> list[list[_Tok]]:
    statements: list[list[_Tok]] = [[]]
    for token in tokens:
        if token.kind == "punct" and token.text == ";":
            statements.append([])
        else:
            statements[-1].append(token)
    return [stmt for stmt in statements if stmt]


def statement_count(sql: str) -> int:
    """按真实的 `;` 分隔符数语句（字符串/注释/引号标识符里的 `;` 不算）。"""
    if not isinstance(sql, str) or not sql.strip():
        return 0
    tokens, problem = _tokenize(sql)
    if problem:
        # 词法都不完整（引号没闭合），退回到「分号计数」的保守口径。
        return len([p for p in _SEMICOLONS_RE.split(sql.rstrip(";")) if p.strip()]) or 1
    return len(_split_statements(tokens))


# --------------------------------------------------------------------------- #
# 结构解析：CTE、表引用与别名
# --------------------------------------------------------------------------- #
def _ctes(tokens: list[_Tok]) -> tuple[set[str], set[int]]:
    """解析开头的 `WITH` → `(CTE 名集合, CTE 体内 '(' 的下标集合)`。

    CTE 体本身是 `(SELECT …)`，属于「合法的括号」，据此把子查询规则里放行。
    """
    if not tokens or tokens[0].kind != "word" or tokens[0].upper != "WITH":
        return set(), set()
    names: set[str] = set()
    bodies: set[int] = set()
    i, n = 1, len(tokens)
    if i < n and tokens[i].kind == "word" and tokens[i].upper == "RECURSIVE":
        i += 1
    while i < n and tokens[i].kind in ("word", "qident"):
        name = _ident(tokens[i])
        i += 1
        if i < n and tokens[i].kind == "punct" and tokens[i].text == "(":  # 可选列清单
            depth = 0
            while i < n:
                if tokens[i].kind == "punct" and tokens[i].text == "(":
                    depth += 1
                elif tokens[i].kind == "punct" and tokens[i].text == ")":
                    depth -= 1
                    if depth == 0:
                        i += 1
                        break
                i += 1
        if i < n and tokens[i].kind == "word" and tokens[i].upper == "AS":
            i += 1
        while i < n and tokens[i].kind == "word" and tokens[i].upper in ("NOT", "MATERIALIZED"):
            i += 1
        if not (i < n and tokens[i].kind == "punct" and tokens[i].text == "("):
            break
        bodies.add(i)
        names.add(name)
        depth = 0
        while i < n:
            if tokens[i].kind == "punct" and tokens[i].text == "(":
                depth += 1
            elif tokens[i].kind == "punct" and tokens[i].text == ")":
                depth -= 1
                if depth == 0:
                    i += 1
                    break
            i += 1
        if i < n and tokens[i].kind == "punct" and tokens[i].text == ",":
            i += 1
            continue
        break
    return names, bodies


def _parse_table_ref(tokens: list[_Tok], start: int) -> tuple[str | None, str | None, int]:
    """读 `[schema.]table` → `(schema, table, next_index)`；不是表引用时表名为 None。"""
    n = len(tokens)
    if start >= n or tokens[start].kind not in ("word", "qident"):
        return None, None, start
    first = _ident(tokens[start])
    if (
        start + 2 < n
        and tokens[start + 1].kind == "punct"
        and tokens[start + 1].text == "."
        and tokens[start + 2].kind in ("word", "qident")
    ):
        return first, _ident(tokens[start + 2]), start + 3
    return None, first, start + 1


def _collect_tables(tokens: list[_Tok]) -> tuple[list[tuple[str | None, str]], dict[str, str]]:
    """收集 `FROM`/`JOIN` 后的表引用与别名映射（`别名/表名 → 表名`）。"""
    refs: list[tuple[str | None, str]] = []
    aliases: dict[str, str] = {}
    n = len(tokens)
    i = 0
    while i < n:
        token = tokens[i]
        if token.kind == "word" and token.upper in ("FROM", "JOIN"):
            j = i + 1
            while True:
                if j < n and tokens[j].kind == "word" and tokens[j].upper == "ONLY":
                    j += 1
                schema, name, k = _parse_table_ref(tokens, j)
                if name is None:
                    break
                if k < n and tokens[k].kind == "punct" and tokens[k].text == "(":
                    break  # 函数或子查询占位，交给函数/子查询规则
                refs.append((schema, name))
                aliases.setdefault(name, name)
                j = k
                if j < n and tokens[j].kind == "word" and tokens[j].upper == "AS":
                    j += 1
                if j < n and tokens[j].kind in ("word", "qident") and not (
                    tokens[j].kind == "word" and tokens[j].upper in _NAMED_TABLE_STOP
                ):
                    aliases[_ident(tokens[j])] = name
                    j += 1
                if not (j < n and tokens[j].kind == "punct" and tokens[j].text == ","):
                    break
                j += 1
            i = j
            continue
        i += 1
    return refs, aliases


def _defined_aliases(tokens: list[_Tok]) -> set[str]:
    """`AS <name>` 定义的输出列别名：`ORDER BY 别名` 不应被当成列检查。"""
    names: set[str] = set()
    for idx in range(len(tokens) - 1):
        here, nxt = tokens[idx], tokens[idx + 1]
        if here.kind == "word" and here.upper == "AS" and nxt.kind in ("word", "qident"):
            names.add(_ident(nxt))
    return names


# --------------------------------------------------------------------------- #
# 各条规则
# --------------------------------------------------------------------------- #
def _check_shape(tokens: list[_Tok], sql: str) -> None:
    if statement_count(sql) > 1:
        raise _bad_param("只允许单条只读查询")
    lead = tokens[0] if tokens else None
    if lead is None or lead.kind != "word" or lead.upper not in _STATEMENT_LEAD:
        raise _bad_param("只允许单条只读查询（SELECT / WITH）")
    for token in tokens:
        if token.kind == "word" and token.upper in _WRITE_KEYWORDS:
            raise _bad_param("查询里不能包含写操作或管理语句")


def _check_read_only(tokens: list[_Tok], cte_bodies: set[int]) -> None:
    for idx, token in enumerate(tokens):
        if token.kind == "word" and token.upper in _SET_KEYWORDS:
            raise _source_invalid("查询里不能包含 UNION / INTERSECT / EXCEPT，需要合并请拆成多条资源")
        if token.kind == "punct" and token.text == "(" and idx not in cte_bodies:
            nxt = tokens[idx + 1] if idx + 1 < len(tokens) else None
            if nxt is not None and nxt.kind == "word" and nxt.upper in ("SELECT", "WITH"):
                raise _source_invalid("查询里不能包含子查询")
    for idx, token in enumerate(tokens):
        if token.kind not in ("word", "qident"):
            continue
        nxt = tokens[idx + 1] if idx + 1 < len(tokens) else None
        if nxt is not None and nxt.kind == "punct" and nxt.text == "(" and token.upper in _FUNC_BLACKLIST:
            raise _source_invalid(f"查询里不能调用函数 {_ident(token)}")


def _is_platform_table(name: str) -> bool:
    lowered = (name or "").strip().lower()
    return lowered.startswith(PLATFORM_TABLE_PREFIX) or lowered in PLATFORM_EXTRA_TABLES


def _check_tables(
    refs: list[tuple[str | None, str]], cte_names: set[str], authorized: Mapping[str, frozenset[str]] | None
) -> None:
    for schema, name in refs:
        shown = f"{schema}.{name}" if schema else name
        if _is_platform_table(name):
            raise _source_invalid(f"查询里不能读平台自建表 {shown}")
        if name in cte_names:
            continue
        if not authorized:
            continue
        if name not in authorized:
            raise _source_invalid(f"表 {shown} 不在该数据源的授权表集合内")


def _check_columns(
    tokens: list[_Tok],
    refs: list[tuple[str | None, str]],
    aliases: dict[str, str],
    cte_names: set[str],
    authorized: Mapping[str, frozenset[str]] | None,
) -> None:
    """列白名单：`别名.列` 必查；裸列名按查询涉及表的授权列并集校验。

    审计 Q01：此前「被转换的表达式」（`x::text` 里的 `x`）与多表查询里的裸列都被
    直接跳过，`orders={id}` 因此接受 `SELECT password::text FROM orders`。
    """
    if not authorized:
        return
    scoped = [name for _, name in refs if name not in cte_names]
    known = [name for name in scoped if name in authorized]
    skip = _defined_aliases(tokens)
    for idx, token in enumerate(tokens):
        if token.kind not in ("word", "qident"):
            continue
        nxt = tokens[idx + 1] if idx + 1 < len(tokens) else None
        prev = tokens[idx - 1] if idx else None
        qualified_next = nxt is not None and nxt.kind == "punct" and nxt.text == "."
        # 限定引用 `t.col`：t 能解析成表/别名时校验列
        if qualified_next and idx + 2 < len(tokens) and tokens[idx + 2].kind in ("word", "qident"):
            target = aliases.get(_ident(token))
            column = _ident(tokens[idx + 2])
            if target is not None and target in authorized and column not in authorized[target]:
                raise _source_invalid(f"列 {column} 不在表 {target} 的授权列集合内")
            continue
        if not known:
            continue
        if token.kind == "word" and token.upper in _SQL_KEYWORDS:
            continue
        if nxt is not None and nxt.kind == "punct" and (nxt.text == "(" or nxt.text == ";"):
            continue  # 函数名
        if prev is not None and (
            (prev.kind == "punct" and prev.text == ".") or (prev.kind == "op" and prev.text == "::")
        ):
            continue  # 限定名的后半段 / 类型转换目标
        if token.kind == "word" and token.upper == "AS":
            continue
        name = _ident(token)
        if name in skip or name in cte_names or name in aliases or name in scoped:
            continue
        if len(known) == 1:
            table = known[0]
            if name not in authorized[table]:
                raise _source_invalid(f"列 {name} 不在表 {table} 的授权列集合内")
            continue
        allowed = frozenset().union(*(authorized[item] for item in known))
        if name not in allowed:
            raise _source_invalid(f"列 {name} 不在查询涉及的表 {', '.join(known)} 的授权列集合内")


def validate_sql(sql: Any, *, authorized: Mapping[str, frozenset[str]] | None = None) -> str:
    """校验 `source.sql` 并返回去掉尾部空白的 SQL；不合规抛 `ApiError`。

    `authorized` 是「表名（小写、裸名）→ 授权列集合」。`None` 或空表示探测缓存里
    还没有这个数据源的结构，此时只做结构/语义检查，不做表列白名单（fail-open 的理由
    见模块文档：未探测就没有「授权表集合」可依，刷新期的驱动只读模式才是兜底）。
    """
    if not isinstance(sql, str):
        raise _bad_param("只允许单条只读查询（SELECT / WITH）")
    cleaned = sql.strip().rstrip(";").strip()
    if not cleaned:
        raise _bad_param("只允许单条只读查询（SELECT / WITH）")
    if len(cleaned) > MAX_SQL_LENGTH:
        raise _bad_param(f"SQL 长度不能超过 {MAX_SQL_LENGTH} 个字符")
    tokens, problem = _tokenize(cleaned)
    if problem:
        raise _bad_param(f"SQL 语法错误：{problem}")
    _check_shape(tokens, cleaned)
    cte_names, cte_bodies = _ctes(tokens)
    _check_read_only(tokens, cte_bodies)
    refs, aliases = _collect_tables(tokens)
    _check_tables(refs, cte_names, authorized)
    _check_columns(tokens, refs, aliases, cte_names, authorized)
    return cleaned


async def _fetch(db: Any, sql: str, args: tuple[Any, ...]) -> list[Any]:
    """兼容两种 `db`：`dfc.store.pg.PgStore` 包装（有 `fetch_all`）与裸 `AsyncConnection`。

    `normalize_source` 的调用方（HTTP handler、集成测试）传进来的是 psycopg 连接，
    而 `dfc/services/meta/datasource.py` 传的是 PgStore，两条路径都要能读探测缓存。
    """
    fetch_all = getattr(db, "fetch_all", None)
    if fetch_all is not None:
        return list(await fetch_all(sql, args))
    async with db.cursor() as cur:
        await cur.execute(sql, args)
        return list(await cur.fetchall())


def _cell(row: Any, name: str, index: int) -> str:
    """PgStore 返回 dict 行，裸连接返回元组行。"""
    try:
        value = row[name]
    except (TypeError, KeyError, IndexError):
        value = row[index]
    return str(value or "")


def _cache_missing(exc: BaseException) -> bool:
    """探测缓存表还没建（老库/未迁移）时按「结构未知」处理，而不是 500。"""
    # psycopg 的 UndefinedTable / UndefinedColumn 都带 sqlstate：42P01 / 42703
    if getattr(exc, "sqlstate", None) in {"42P01", "42703"}:
        return True
    return type(exc).__name__ in {"UndefinedTable", "UndefinedColumn"}


async def authorized_tables(db: Any, ds_id: str) -> dict[str, frozenset[str]]:
    """探测缓存里的「表 → 列」授权面；返回空 dict 表示结构未知（白名单不生效）。

    只读 `dfc_ds_table` / `dfc_ds_column`（`dfc/services/meta/probe.py` 写入的缓存），
    不触发任何外部数据源 I/O。平台自建表在这里就被剔除，不进白名单。
    """
    try:
        table_rows = await _fetch(
            db, "SELECT table_name FROM dfc_ds_table WHERE ds_id = %s", (str(ds_id),)
        )
        column_rows = await _fetch(
            db,
            "SELECT table_name, col_name FROM dfc_ds_column WHERE ds_id = %s",
            (str(ds_id),),
        )
    except Exception as exc:  # noqa: BLE001 - 只吞「表不存在」，其余照常抛
        if _cache_missing(exc):
            return {}
        raise
    columns: dict[str, set[str]] = {}
    for row in column_rows:
        name = _cell(row, "table_name", 0).lower()
        if not name:
            continue
        columns.setdefault(name, set()).add(_cell(row, "col_name", 1).lower())
    authorized: dict[str, frozenset[str]] = {}
    for row in table_rows:
        name = _cell(row, "table_name", 0).lower()
        if not name or _is_platform_table(name):
            continue
        authorized[name] = frozenset(columns.get(name, ()))
    return authorized
