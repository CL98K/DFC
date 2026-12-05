"""字段级血缘（契约 §9.8：`GET /lineage`、`/lineage/impact`、`/lineage/impact-report`、
`/lineage/export`、`POST /lineage/unknown`）。

数据源是两个表 + 冻结快照：

- `dfc_lineage_field`：字段级映射，主键 `(release_id, step_id, out_field, source_identity)`，
  `release_id` 形如 `flow_id@release`——**血缘跟着 release 冻结**，发布过之后模型怎么改
  都不影响老 release 的血缘（架构设计 §6.3.7）。所以这里一律按 `release_id` 查，
  不按「当前草稿」查。
- `dfc_lineage_unknown`：断点清单。解析不了的字段（内联 Python、`expand` 展开、动态路径）
  宁可少一条线也不许多一条错线，必须如实进这张表。
- `dfc_flow_step` / `dfc_flow` / `dfc_flow_release`：给 chain 补步骤名与顺序、给
  `execution_id` 找最近一次执行。

**主模型的选取规则**（`GET /lineage` 不带 `model` 时）：

1. 取 `dfc_lineage_field` 里血缘行数最多的模型；
2. 并列取 `dfc_model.updated_at` 最新；
3. 再并列按 `dfc_model.id` 升序。

为什么按「血缘行数最多」而不是「最早创建」：血缘页的默认视图必须画得出东西。挑一个
从没被解析过的模型只会得到一张空图，而空图在页面上和「血缘断得干净」长得一模一样，
等于把「没解析」伪装成「没有血缘」。规则写在这里，handler 不许再猜一遍。

**release 的选取规则**（模型 → 一个 release）：先取该模型参与过的流程里**最新发布**的
release（`dfc_flow_release.created_at` 倒序）；没有发布记录就退到流程上记的 `release`；
再没有就退到血缘表里行数最多的那个 `release_id`。这样「模型刚解析完但还没发布」也能看。

**变更影响报告的口径**（`GET /lineage/impact-report`，架构设计「变更影响报告」一行）：
比较同一流程**两个发布版**的血缘，用 `(step_id, out_field)` 做键分出新增 / 删除 /
来源变更，再对「被删 / 被改」的旧字段名复用 `impact()` 追下游。所以报告回答的是
「这一版改了什么、会影响多少个下游字段」，不是「某个字段影响谁」——后者是
`impact()` 的事，别把两者混成一个接口。
"""

from __future__ import annotations

import csv
import io
from typing import Any, Callable, Iterable

from dfc.common.errors import ApiError, bad_param
from dfc.common.paging import MAX_PAGE_SIZE
from dfc.services.auth import audit as audit_service
from dfc.services.workspace import scope as workspace_scope

#: `fields[].steps` 里步骤之间的分隔（契约 §9.8 示例 `"s1 → s3 → s4 → s5"`）
STEP_ARROW = " → "

#: 人工补录的 `note` 固定前缀（契约 §9.8「人工补录必须留痕」）
MANUAL_PREFIX = "人工补录："

#: CSV 表头，顺序即列序（契约 §9.8 / §7.4）
EXPORT_HEADER = ("结果字段", "源表.字段", "经过 step", "解析方式")

#: 沿链路向上回溯的最大跳数：血缘数据脏了（成环）也不能把接口拖死
MAX_HOPS = 32

#: `impact()` 一次最多展开多少个节点（探针预算）：超宽的血缘图不能把接口拖成分钟级。
MAX_IMPACT_PROBES = 5000

#: `impact()` 的 `stopped_reason` 闭集：只有这三种，页面负责翻译成客户能读懂的提示。
#: `hops_limit` = 跳数到上限；`probe_budget` = 探针预算耗尽；`page_window` = 结果被分页裁掉。
IMPACT_STOP_REASONS = ("hops_limit", "probe_budget", "page_window")

#: 库里的机器值 → 页面上的人话
REASON_LABELS = {
    "inline_python": "内联 Python",
    "expand_dynamic": "expand 展开",
    "expand": "expand 展开",
    "dynamic_path": "动态路径",
    "unknown": "无法解析",
}

KIND_DIRECT = "direct"
KIND_LOOKUP = "lookup"
#: 解析断点：`chain[].maps[].kind` 与 `fields[].kind` 的第三个取值，表示「这一步的
#: 关系没法归到契约允许的两种解析方式」。契约 §9.8 的 `direct` / `lookup` 是**闭集**，
#: 除此之外的机器值（历史数据里的 `derived`、写坏的枚举）一律进 `unknown[]` 断点清单，
#: 不能悄悄降级成 `direct`——那会把「不知道」伪装成「直接映射」。
KIND_UNKNOWN = "unknown"

#: 契约 §9.8 的解析方式闭集。
KINDS = frozenset((KIND_DIRECT, KIND_LOOKUP))


def normalize_kind(value: Any) -> str:
    """`kind` 闭集校验：`direct` / `lookup` 原样返回，其它一律 `unknown`。

    契约 §9.8 只开放 `direct` | `lookup` 两个值，库里的注释是
    `direct|lookup|derived`。`derived`（由表达式算出）不是这两种关系里的任何一种，
    旧实现把它改写成 `direct` 等于替解析器编了一个「直接映射」的结论；闭集校验后它
    进 `unknown[]`，页面按断点展示，由人来判断和补录。
    """
    text = str(value or "").strip().lower()
    return text if text in KINDS else KIND_UNKNOWN


def reason_label(reason: Any, *, default: str = "无法解析") -> str:
    """断点原因：机器值翻成人话，已是人话（或人工补录的 note）就原样返回。"""
    text = str(reason or "").strip()
    if not text:
        return default
    if text.startswith(MANUAL_PREFIX):
        return text
    return REASON_LABELS.get(text, text)


def release_id_of(flow_id: str, release: str) -> str:
    """血缘表的 `release_id` 拼法（架构设计附录 A：`flow_id@release`）。"""
    return f"{flow_id}@{release}" if flow_id and release else ""


def _split_release(release_id: str) -> tuple[str, str]:
    flow_id, _, release = (release_id or "").partition("@")
    return flow_id, release


# ---------------------------------------------------------------------------
# 下拉数据
# ---------------------------------------------------------------------------
async def visible_spaces(db, user: dict[str, Any] | None) -> set[str] | None:
    """当前用户的可见业务空间集合；`None` 表示全局身份（super / auditor）。

    契约 §3.1 纪律 2：血缘的读权限还要与 active 空间成员取交集——`owner` / `flow_owner`
    只是责任字段，不授予旁路权限。所以三个读入口（`list_models` / `graph` / `impact`）
    都拿这个集合去过滤，看不见的模型按「不存在」处理。
    """
    return await workspace_scope.member_workspace_ids(db, user)


def _space_clause(spaces: set[str] | None, column: str = "workspace_id") -> tuple[str, tuple[Any, ...]]:
    """把可见空间集合拼成 SQL 片段；全局身份返回空片段（不过滤）。"""
    if spaces is None:
        return "", ()
    return f" AND {column} = ANY(%s)", (list(spaces),)


async def list_models(db, *, user: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """`GET /lineage/models`：血缘页的模型下拉（只列可见空间里的模型）。"""
    spaces = await visible_spaces(db, user)
    clause, params = _space_clause(spaces)
    rows = await db.fetch_all(
        "SELECT id, name, version FROM dfc_model WHERE TRUE"
        + clause
        + " ORDER BY name ASC, id ASC",
        params,
    )
    return [{"id": r["id"], "name": r["name"], "version": r["version"]} for r in rows]


async def list_tables(
    db, *, user: dict[str, Any] | None = None
) -> list[str]:
    """`GET /lineage/tables`：`["schema.table", …]` 字符串数组（只列可见空间里的表）。

    表清单来自 `dfc_ds_table`，而数据源本身是有空间归属的（`dfc_datasource.workspace_id`）。
    旧实现直接全表 `SELECT DISTINCT`，于是任何登录角色都能从血缘页的下拉里读到别的空间
    有哪些库表——这是跨空间泄露，契约 §9.8 + §8.8 要求按可见性过滤。这里按当前用户的
    空间成员身份过滤，并跳过已删除的数据源。
    """
    spaces = await visible_spaces(db, user)
    ds_clause, ds_params = _space_clause(spaces, "d.workspace_id")
    rows = await db.fetch_all(
        "SELECT DISTINCT t.schema_name, t.table_name FROM dfc_ds_table t"
        " JOIN dfc_datasource d ON d.id = t.ds_id"
        " WHERE d.deleted_at IS NULL"
        + ds_clause
        + " ORDER BY t.schema_name ASC NULLS FIRST, t.table_name ASC",
        ds_params,
    )
    out: list[str] = []
    for r in rows:
        schema = r.get("schema_name") or ""
        table = r.get("table_name") or ""
        if not table:
            continue
        # 平台自己的表（`dfc_*` 元数据表、分布式任务状态表）不属于业务血缘。数据源导入时
        # 会把整库的表都登记进 dfc_ds_table，所以这里按表名过滤掉，免得页面上冒出一堆
        # `public.dfc_alert` 之类的内部表。
        if table.startswith("dfc_") or table == "task_state":
            continue
        # 消息系统与 PG 自带的内部对象同样不属于业务血缘：Kafka 的 `__consumer_offsets`、
        # `__transaction_state` 这类双下划线主题，以及 `pg_catalog` / `information_schema` 里的系统表。
        if table.startswith("__") or schema in ("pg_catalog", "information_schema"):
            continue
        label = f"{schema}.{table}" if schema else table
        if label not in out:
            out.append(label)
    return out


# ---------------------------------------------------------------------------
# 模型 / release 定位
# ---------------------------------------------------------------------------
async def _model_row(
    db, ref: str, spaces: set[str] | None = None
) -> dict[str, Any]:
    """按 id 或名字找一个**可见**模型；找不到（或不在可见空间）404 `model.not_found`。"""
    clause, space_params = _space_clause(spaces)
    row = await db.fetch_one(
        "SELECT id, name, version FROM dfc_model WHERE (id = %s OR name = %s)"
        + clause
        + " ORDER BY (id = %s) DESC, updated_at DESC NULLS LAST LIMIT 1",
        (ref, ref, *space_params, ref),
    )
    if row is None:
        raise ApiError("model.not_found", f"模型 {ref} 不存在")
    return row


async def _main_model(
    db, spaces: set[str] | None = None
) -> dict[str, Any] | None:
    """主模型：血缘行数最多 → 最近更新 → id 升序（规则见模块 docstring）。"""
    clause, space_params = _space_clause(spaces, "m.workspace_id")
    return await db.fetch_one(
        "SELECT m.id, m.name, m.version"
        " FROM dfc_model m"
        " LEFT JOIN LATERAL ("
        "   SELECT count(*) AS cnt FROM dfc_lineage_field f"
        "   WHERE split_part(f.release_id, '@', 1) IN ("
        "     SELECT s.flow_id FROM dfc_flow_step s WHERE s.model_ref LIKE m.id || %s"
        "   )"
        " ) l ON TRUE"
        " WHERE TRUE"
        + clause
        + " ORDER BY l.cnt DESC NULLS LAST, m.updated_at DESC NULLS LAST, m.id ASC"
        " LIMIT 1",
        # `model_ref` 是 `id@version`，用参数传 `@%` 而不是写进 SQL：直接写 '%' 会被
        # psycopg 当成占位符（报 only '%s','%b','%t' are allowed）。
        ("@%", *space_params),
    )


async def _release_context(db, model_id: str) -> tuple[str, str, str]:
    """模型 → `(release_id, flow_id, release)`；找不到就回三个空串。"""
    pattern = f"{model_id}@%"
    row = await db.fetch_one(
        "SELECT r.flow_id, r.release FROM dfc_flow_release r"
        " WHERE EXISTS (SELECT 1 FROM dfc_flow_step s"
        "   WHERE s.flow_id = r.flow_id AND (s.model_ref = %s OR s.model_ref LIKE %s))"
        " ORDER BY r.created_at DESC NULLS LAST, r.release DESC LIMIT 1",
        (model_id, pattern),
    )
    if row is None:
        row = await db.fetch_one(
            "SELECT f.id AS flow_id, f.release FROM dfc_flow f"
            " WHERE EXISTS (SELECT 1 FROM dfc_flow_step s"
            "   WHERE s.flow_id = f.id AND (s.model_ref = %s OR s.model_ref LIKE %s))"
            " ORDER BY f.updated_at DESC NULLS LAST, f.id ASC LIMIT 1",
            (model_id, pattern),
        )
    if row is None:
        # 模型还没进任何流程（例如只解析过、草稿没画 step）：退到血缘表里最热的那份
        hot = await db.fetch_one(
            "SELECT release_id FROM dfc_lineage_field"
            " GROUP BY release_id ORDER BY count(*) DESC, release_id DESC LIMIT 1"
        )
        if hot is None:
            return "", "", ""
        flow_id, release = _split_release(hot["release_id"])
        return hot["release_id"], flow_id, release
    flow_id = row["flow_id"] or ""
    release = row["release"] or ""
    return release_id_of(flow_id, release), flow_id, release


async def _flow_steps(db, flow_id: str) -> list[dict[str, Any]]:
    """流程步骤，按画布横坐标排（从左到右就是数据流向），同 x 再按 step_id。"""
    if not flow_id:
        return []
    return await db.fetch_all(
        "SELECT step_id, name, kind, model_ref, x FROM dfc_flow_step"
        " WHERE flow_id = %s ORDER BY x ASC NULLS LAST, step_id ASC",
        (flow_id,),
    )


async def _latest_execution(db, flow_id: str, release: str) -> str:
    """该 release 最近一次执行 id；没有就空串（契约里 `execution_id` 允许空）。"""
    if not flow_id:
        return ""
    row = await db.fetch_one(
        "SELECT id FROM dfc_execution WHERE flow_id = %s AND (%s = '' OR release = %s)"
        " ORDER BY started_at DESC NULLS LAST, id DESC LIMIT 1",
        (flow_id, release, release),
    )
    return (row or {}).get("id") or ""


async def _lineage_rows(db, release_id: str) -> list[dict[str, Any]]:
    if not release_id:
        return []
    return await db.fetch_all(
        "SELECT step_id, out_field, source_kind, source_identity,"
        " src_ds_id, src_table, src_field, expr, kind"
        " FROM dfc_lineage_field WHERE release_id = %s"
        " ORDER BY step_id ASC, out_field ASC",
        (release_id,),
    )


async def _unknown_rows(db, release_id: str) -> list[dict[str, Any]]:
    if not release_id:
        return []
    return await db.fetch_all(
        "SELECT step_id, field_name, reason, note FROM dfc_lineage_unknown"
        " WHERE release_id = %s ORDER BY field_name ASC",
        (release_id,),
    )


# ---------------------------------------------------------------------------
# 组装
# ---------------------------------------------------------------------------
def src_label(row: dict[str, Any]) -> str:
    """一条血缘行的来源，写成 `表.字段`。

    `source_kind='field'` 用 src_table.src_field；`constant` 没有源表，用落库的
    表达式当来源（比空串诚实）；`unknown` 只剩 `source_identity` 可展示。
    """
    kind = row.get("source_kind")
    if kind == "field":
        table = row.get("src_table") or ""
        field = row.get("src_field") or ""
        if table and field:
            return f"{table}.{field}"
        return table or field or (row.get("source_identity") or "")
    if kind == "constant":
        expr = str(row.get("expr") or "").strip()
        return expr or (row.get("source_identity") or "") or "常量"
    return row.get("source_identity") or ""


def _by_out(rows: Iterable[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    index: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        index.setdefault(row.get("out_field") or "", []).append(row)
    return index


def _walk_many(
    index: dict[str, list[dict[str, Any]]], target: str
) -> tuple[list[str], list[str]]:
    """沿 `out_field → src` 向上回溯**所有**入边，返回（步骤列表，最上游来源列表）。

    步骤列表是**下游→上游**的发现顺序，调用方要自己反过来才是数据流向。
    一个结果字段常常由多条入边合并而成（多入边合并），只看第一条上游行会把其它
    源表整条丢掉——页面与导出里就会少写来源。所以这里按 frontier 逐层展开：同一个
    中间节点只访问一次，终点（非 `field` 的常量 / 未知项）全部收进来源列表。
    """
    steps: list[str] = []
    sources: list[str] = []
    seen_steps: set[str] = set()
    seen_sources: set[str] = set()
    seen_nodes = {target}
    frontier = [target]
    for _ in range(MAX_HOPS):
        nxt: list[str] = []
        for current in frontier:
            rows = index.get(current) or []
            if not rows:
                # 上游没有入边：`current` 本身就是最上游的来源（物理表列 / 常量 / 断点）。
                if current != target and current not in seen_sources:
                    seen_sources.add(current)
                    sources.append(current)
                continue
            for row in rows:
                step = row.get("step_id") or ""
                if step and step not in seen_steps:
                    seen_steps.add(step)
                    steps.append(step)
                upstream = src_label(row)
                if (
                    row.get("source_kind") != "field"
                    or not upstream
                    or upstream == current
                ):
                    label = upstream or current
                    if label and label not in seen_sources:
                        seen_sources.add(label)
                        sources.append(label)
                    continue
                if upstream not in seen_nodes:
                    seen_nodes.add(upstream)
                    nxt.append(upstream)
        if not nxt:
            break
        frontier = nxt
    return steps, sources


def _order_index(steps: list[dict[str, Any]]) -> dict[str, int]:
    return {s["step_id"]: i for i, s in enumerate(steps)}


def build_fields(
    rows: list[dict[str, Any]], steps: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """`fields[]`：每个结果字段一行，`steps` 是一条完整链路 `s1 → s3 → s4`。

    `steps` 是 `" → "` 拼起来的**字符串**（契约 §9.8 示例 `"s1 → s3 → s4 → s5"`），
    前端直接插值显示；多来源的字段在 `src` 里用 `" + "` 合并，不丢源。
    """
    index = _by_out(rows)
    order = _order_index(steps)
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for row in rows:
        name = row.get("out_field") or ""
        if not name or name in seen:
            continue
        seen.add(name)
        chain_steps, branch_sources = _walk_many(index, name)
        # `_walk_many` 给的是下游→上游，页面要的是数据流向（上游→下游）
        chain_steps = list(reversed(chain_steps))
        chain_steps.sort(key=lambda sid: (order.get(sid, 10**6), sid))
        sources = [s for s in branch_sources if s and s != name]
        if not sources:
            fallback = src_label(row)
            sources = [fallback] if fallback else []
        # 一个字段被多条入边合并时，只要有一条是查表关联，就按 lookup 展示（更保守）；
        # 没有 lookup 但有一条闭集外的值，就如实标 unknown，归到断点清单上（见 build_unknown）。
        kinds = [normalize_kind(r.get("kind")) for r in (index.get(name) or [row])]
        if KIND_LOOKUP in kinds:
            kind = KIND_LOOKUP
        elif KIND_UNKNOWN in kinds:
            kind = KIND_UNKNOWN
        else:
            kind = KIND_DIRECT
        out.append(
            {
                "out": name,
                "src": " + ".join(sources),
                "steps": STEP_ARROW.join(chain_steps),
                "kind": kind,
            }
        )
    out.sort(key=lambda item: item["out"])
    return out


def _unknown_entries(
    rows: list[dict[str, Any]],
    unknown_rows: Iterable[dict[str, Any]],
    resolved: set[str | None],
) -> list[dict[str, Any]]:
    """把两处断点来源合成一条清单：字段、所在 step、原因、补录备注。

    `dfc_lineage_unknown` 的 `reason` 是「为什么解析不了」，`note` 是人工确认时写的
    说明——两者不能互相覆盖（旧实现把备注写进 `reason`，补录后原因就丢了）。
    """
    entries: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for row in rows:
        if row.get("source_kind") != "unknown":
            continue
        field = row.get("out_field") or ""
        if not field or field in resolved:
            continue
        step_id = row.get("step_id") or ""
        if (field, step_id) in seen:
            continue
        seen.add((field, step_id))
        entries.append(
            {
                "field": field,
                "step": step_id,
                "reason": reason_label(row.get("expr") or row.get("source_identity")),
                "note": "",
            }
        )
    for row in unknown_rows:
        field = row.get("field_name") or ""
        if not field or field in resolved:
            continue
        step_id = row.get("step_id") or ""
        if (field, step_id) in seen:
            continue
        seen.add((field, step_id))
        entries.append(
            {
                "field": field,
                "step": step_id,
                "reason": reason_label(row.get("reason")),
                "note": row.get("note") or "",
            }
        )
    return entries


def build_chain(
    rows: list[dict[str, Any]],
    steps: list[dict[str, Any]],
    unknown_rows: Iterable[dict[str, Any]] = (),
) -> list[dict[str, Any]]:
    """`chain[]`：按步骤分组，每步给出它产出的所有字段映射。

    解析断点也进图：`dfc_lineage_field` 里 `source_kind='unknown'` 的行和
    `dfc_lineage_unknown` 的登记会变成 `kind="unknown"` 的映射（`src` 是断点原因，
    `dst` 是断在哪一列）。断点只在下面的清单里出现、图上却看不出断在哪一步时，
    链路图会误看成一整条通的——补录的人找不到该改哪一步。
    """
    meta = {s["step_id"]: s for s in steps}
    order = _order_index(steps)
    groups: dict[str, dict[str, Any]] = {}

    def _node(step_id: str) -> dict[str, Any]:
        info = meta.get(step_id) or {}
        return groups.setdefault(
            step_id,
            {
                "step": step_id,
                "name": info.get("name") or step_id,
                "kind": info.get("kind") or "",
                "maps": [],
            },
        )

    for row in rows:
        _node(row.get("step_id") or "")["maps"].append(
            {
                "src": src_label(row),
                "dst": row.get("out_field") or "",
                "expr": row.get("expr") or "",
                "kind": normalize_kind(row.get("kind")),
            }
        )
    resolved = {r.get("out_field") for r in rows if r.get("source_kind") == "field"}
    for entry in _unknown_entries(rows, unknown_rows, resolved):
        step_id = entry["step"]
        _node(step_id)["maps"].append(
            {
                "src": entry["reason"],
                "dst": entry["field"],
                "expr": entry["note"],
                "kind": KIND_UNKNOWN,
            }
        )
    out = sorted(groups.values(), key=lambda n: (order.get(n["step"], 10**6), n["step"]))
    for node in out:
        node["maps"].sort(key=lambda m: (m["dst"], m["src"]))
    return out


def build_unknown(
    rows: list[dict[str, Any]], unknown_rows: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """`unknown[]`：断点清单。

    三个来源合并：`dfc_lineage_field` 里 `source_kind='unknown'` 的行、
    `dfc_lineage_unknown` 的登记、以及 `kind` 落在闭集（`direct` / `lookup`）之外的
    行——最后一种是「关系存在但语义认不出来」，同样追不下去，必须进清单而不是被
    改写成 `direct`。**已经被补录成 `field` 且解析方式合法的字段要从清单里消失**，
    否则补录完页面还挂着红点，等于没补。
    """
    resolved = {r.get("out_field") for r in rows if r.get("source_kind") == "field"}
    items: dict[str, str] = {}
    for entry in _unknown_entries(rows, unknown_rows, resolved):
        items.setdefault(entry["field"], entry["reason"])
    for row in rows:
        field = row.get("out_field") or ""
        if not field or row.get("source_kind") != "field":
            continue
        if normalize_kind(row.get("kind")) != KIND_UNKNOWN:
            continue
        raw = str(row.get("kind") or "").strip() or "（空）"
        items.setdefault(field, f"无法识别的解析方式：{raw}")
    return [{"field": f, "reason": why} for f, why in items.items()]


# ---------------------------------------------------------------------------
# 血缘全图
# ---------------------------------------------------------------------------
def _empty_graph(model: str) -> dict[str, Any]:
    return {
        "model": model,
        "model_name": "",
        "release": "",
        "execution_id": "",
        "summary": {"fields": 0, "steps": 0, "sources": 0, "unknown": 0},
        "chain": [],
        "fields": [],
        "unknown": [],
    }


async def graph(
    db, *, model: str | None = None, user: dict[str, Any] | None = None
) -> dict[str, Any]:
    """`GET /lineage` 的 data；`POST /lineage/unknown` 成功后返回的也是它。

    `user` 只用来算可见业务空间：模型不在可见空间里时按「不存在」处理（契约 §3.1
    纪律 2 的 404 语义），所以 `model` 指到别人的模型会得到 `model.not_found`。
    """
    ref = (model or "").strip()
    spaces = await visible_spaces(db, user)
    model_row = (
        await _model_row(db, ref, spaces) if ref else await _main_model(db, spaces)
    )
    if model_row is None:
        return _empty_graph(ref)

    release_id, flow_id, release = await _release_context(db, model_row["id"])
    steps = await _flow_steps(db, flow_id)
    rows = await _lineage_rows(db, release_id)
    unknown_rows = await _unknown_rows(db, release_id)

    fields = build_fields(rows, steps)
    chain = build_chain(rows, steps, unknown_rows)
    unknown = build_unknown(rows, unknown_rows)
    execution_id = await _latest_execution(db, flow_id, release)

    tables = {
        row.get("src_table")
        for row in rows
        if row.get("source_kind") == "field" and row.get("src_table")
    }
    sources = len(tables) or len({item["src"] for item in fields if item["src"]})

    return {
        "model": model_row["id"],
        "model_name": model_row["name"] or "",
        "release": release,
        "execution_id": execution_id,
        "summary": {
            "fields": len(fields),
            "steps": len(chain),
            "sources": sources,
            "unknown": len(unknown),
        },
        "chain": chain,
        "fields": fields,
        "unknown": unknown,
    }


# ---------------------------------------------------------------------------
# 影响面
# ---------------------------------------------------------------------------
def _name_matches(label: str, name: str) -> bool:
    """`name` 命中 `label`：全等，或 `name` 是某张表的表级前缀。"""
    if not label or not name:
        return False
    return label == name or label.startswith(name + ".") or label.endswith("." + name)


async def impact(
    db,
    *,
    field: str,
    page: Any = None,
    size: Any = None,
    user: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """`GET /lineage/impact?field=`：向上追源头、向下追消费者。

    `field` 可以是字段（`dwd.order_detail.order_no` / 裸 `order_no`），也可以是表
    （`dwd.order_detail`）——契约的报错文案「请给出要分析的字段或表」就是这么来的。
    遍历范围是**所有 release**：影响面天然跨流程，只看当前 release 会漏。

    以前这里把整张 `dfc_lineage_field` 拉进内存再算，血缘表一大就慢成磁盘扫描；
    现在先用名字条件在 SQL 里挑出**可能相关**的 release，再只读这些 release 的行。
    影响到的字段按页返回（`page` / `size`，上限沿用平台的 `MAX_PAGE_SIZE`）。
    结果如果没展开完（跳数到上限 / 探针预算耗尽 / 被分页裁掉），`truncated=true` 并给出
    `stopped_reason`（闭集见 `IMPACT_STOP_REASONS`）——**不许静默截断**：页面上「没算完」
    和「确实只有这么多」长得一样，等于骗人。
    """
    name = (field or "").strip()
    if not name:
        raise ApiError("lineage.field_required", "请给出要分析的字段或表")
    page, size = workspace_scope.page_args(page, size)
    spaces = await visible_spaces(db, user)

    # 名字匹配三种形态（与 `_name_matches` 一致）：全等、字段作为表前缀、裸字段名。
    hints = (
        name,
        f"{name}.%",
        f"%.{name}",
    )
    src_pair = "(COALESCE(src_table, '') || COALESCE('.' || src_field, ''))"
    sql = (
        "SELECT DISTINCT release_id FROM dfc_lineage_field WHERE"
        " (out_field = %s OR out_field LIKE %s OR out_field LIKE %s"
        f" OR {src_pair} = %s OR {src_pair} LIKE %s OR {src_pair} LIKE %s)"
    )
    params: tuple[Any, ...] = (*hints, *hints)
    if spaces is not None:
        # 影响面跨 release，但仍在业务空间里：只看本空间的流程产出的血缘。
        sql += (
            " AND split_part(release_id, '@', 1) IN"
            " (SELECT id FROM dfc_flow WHERE workspace_id = ANY(%s))"
        )
        params = (*params, sorted(spaces))
    release_rows = await db.fetch_all(sql, params)
    release_ids = sorted({r["release_id"] for r in release_rows if r.get("release_id")})

    rows: list[dict[str, Any]] = []
    if release_ids:
        rows = await db.fetch_all(
            "SELECT release_id, step_id, out_field, source_kind, src_ds_id, src_table,"
            " src_field, kind, expr, source_identity FROM dfc_lineage_field"
            " WHERE release_id = ANY(%s)",
            (release_ids,),
        )

    up: dict[str, set[str]] = {}
    down: dict[str, set[str]] = {}
    touched: set[str] = set()
    for row in rows:
        out_field = row.get("out_field") or ""
        src = src_label(row)
        if not out_field:
            continue
        if row.get("source_kind") == "field" and src:
            up.setdefault(out_field, set()).add(src)
            down.setdefault(src, set()).add(out_field)
        if _name_matches(out_field, name) or _name_matches(src, name):
            if row.get("release_id"):
                touched.add(row["release_id"])

    def _producers(cur: str) -> set[str]:
        found: set[str] = set()
        for out_field, srcs in up.items():
            if _name_matches(out_field, cur):
                found |= srcs
        return found

    def _consumers(cur: str) -> set[str]:
        found: set[str] = set()
        for src, outs in down.items():
            if _name_matches(src, cur):
                found |= outs
        return found

    # 走链会因三种情况提前结束：跳数到上限、探针预算耗尽、结果被分页裁掉。以前一律静默停，
    # 页面上「没展开完」和「确实没有更多」长得一模一样，等于把人骗了。现在逐个记下来，
    # 由 DTO 的 `truncated` / `stopped_reason` 如实报出（闭集见 `IMPACT_STOP_REASONS`）。
    budget = [MAX_IMPACT_PROBES]

    def _walk(step: Callable[[str], set[str]], start: set[str]) -> tuple[list[str], bool, bool]:
        """从 `start` 逐层展开，返回 (命中的节点, 是否撞上跳数上限, 是否预算耗尽)。"""
        found: list[str] = []
        seen = {name}
        frontier = start
        budget_hit = False
        for _ in range(MAX_HOPS):
            nxt: set[str] = set()
            for item in sorted(frontier):
                if item in seen:
                    continue
                seen.add(item)
                found.append(item)
                if budget[0] <= 0:
                    # 预算用完：这一层的节点仍算「受影响」，但不继续往下展开。
                    budget_hit = True
                    continue
                budget[0] -= 1
                nxt |= step(item)
            if not nxt:
                break
            frontier = nxt
        else:
            # 跑满 MAX_HOPS 还没自然收敛 —— 这就是被跳数上限截断。
            return found, True, budget_hit
        return found, False, budget_hit

    upstream, up_hops, up_budget = _walk(_producers, _producers(name))
    downstream, down_hops, down_budget = _walk(_consumers, _consumers(name))
    hops_hit = up_hops or down_hops
    budget_hit = up_budget or down_budget

    flow_ids = sorted({_split_release(rid)[0] for rid in touched if rid})
    models: list[dict[str, Any]] = []
    executions: list[dict[str, Any]] = []
    if flow_ids:
        refs = await db.fetch_all(
            "SELECT DISTINCT model_ref FROM dfc_flow_step"
            " WHERE flow_id = ANY(%s) AND model_ref IS NOT NULL AND model_ref <> ''",
            (flow_ids,),
        )
        model_ids = sorted({(r["model_ref"] or "").split("@", 1)[0] for r in refs} - {""})
        if model_ids:
            model_clause, model_params = _space_clause(spaces)
            model_rows = await db.fetch_all(
                "SELECT id, name, version FROM dfc_model WHERE id = ANY(%s)"
                + model_clause
                + " ORDER BY name ASC, id ASC",
                (model_ids, *model_params),
            )
            models = [
                {"id": r["id"], "name": r["name"], "version": r["version"]}
                for r in model_rows
            ]
        exec_clause, exec_params = _space_clause(spaces, "e.workspace_id")
        exec_rows = await db.fetch_all(
            "SELECT e.id, COALESCE(f.name, e.flow_id) AS flow, e.status"
            " FROM dfc_execution e LEFT JOIN dfc_flow f ON f.id = e.flow_id"
            " WHERE e.flow_id = ANY(%s)"
            + exec_clause
            + " ORDER BY e.started_at DESC NULLS LAST, e.id DESC LIMIT 8",
            (flow_ids, *exec_params),
        )
        executions = [
            {"id": r["id"], "flow": r["flow"] or "", "status": r["status"] or ""}
            for r in exec_rows
        ]

    # 影响到的字段合成一条列表再分页：上游在前、下游在后，切完按原顺序放回两个数组。
    merged = [(item, True) for item in upstream] + [(item, False) for item in downstream]
    total = len(merged)
    start = (page - 1) * size
    window = merged[start : start + size]
    # 优先级：跳数上限 > 预算耗尽 > 分页裁剪 —— 前两个是「这次压根没算完」，最后一个是
    # 「算完了但当前页装不下」，页面给的提示完全不同，所以原因要分得清。
    if hops_hit:
        stopped_reason: str | None = "hops_limit"
    elif budget_hit:
        stopped_reason = "probe_budget"
    elif len(window) < total:
        stopped_reason = "page_window"
    else:
        stopped_reason = None
    return {
        "field": name,
        "upstream": [item for item, is_up in window if is_up],
        "downstream": [item for item, is_up in window if not is_up],
        "models": models,
        "executions": executions,
        "page": page,
        "size": size,
        "total": total,
        # 结果没展开完时为 true：页面必须提示，别让人以为「影响面就这么大」。
        "truncated": stopped_reason is not None,
        "stopped_reason": stopped_reason,
        # 跳数上限本身也告诉前端：提示语里的「前 N 层」用它，别在页面上再抄一个 32。
        "max_hops": MAX_HOPS,
    }


# ---------------------------------------------------------------------------
# 变更影响报告
# ---------------------------------------------------------------------------
#: 报告最多为多少个「被删 / 被改」的字段追下游：一次巨大 diff 不该变成批量全表扫描。
MAX_REPORT_PROBES = 20

#: 追下游时每次取的条数（`impact()` 的硬上限就是平台的 `MAX_PAGE_SIZE`）。
_REPORT_PROBE_SIZE = MAX_PAGE_SIZE


def _empty_report(
    model: str, model_name: str = "", flow: str = "", flow_name: str = ""
) -> dict[str, Any]:
    """没有模型 / 没有流程时的空报告：**形状与正常报告完全一致**，页面不用写分支。"""
    return {
        "model": model,
        "model_name": model_name,
        "flow": flow,
        "flow_name": flow_name,
        "from_release": "",
        "to_release": "",
        "baseline": True,
        "summary": {
            "added": 0,
            "removed": 0,
            "changed": 0,
            "downstream": 0,
            "probed": 0,
            "truncated": False,
        },
        "changes": {"added": [], "removed": [], "changed": []},
        "downstream": [],
        "releases": [],
    }


async def _release_list(db, flow_id: str) -> list[dict[str, Any]]:
    """该流程**发布过**的 release，按发布时间升序（最后一条就是最新一版）。"""
    if not flow_id:
        return []
    return await db.fetch_all(
        "SELECT release, status, created_at FROM dfc_flow_release"
        " WHERE flow_id = %s ORDER BY created_at ASC NULLS LAST, release ASC",
        (flow_id,),
    )


def _report_maps(
    rows: Iterable[dict[str, Any]],
) -> dict[tuple[str, str], dict[str, Any]]:
    """把一个 release 的血缘行收成 `(step_id, out_field) → {src, kinds}`。

    一个结果字段常有多条入边（多源合并），所以来源是**集合**：整集合变了才算「来源
    变了」，换掉一行的先后顺序不算。`kinds` 同理，用来识别 `direct` ↔ `lookup`。
    """
    maps: dict[tuple[str, str], dict[str, Any]] = {}
    for row in rows:
        out = row.get("out_field") or ""
        if not out:
            continue
        key = (row.get("step_id") or "", out)
        entry = maps.setdefault(key, {"src": set(), "kinds": set()})
        label = src_label(row)
        if label:
            entry["src"].add(label)
        entry["kinds"].add(str(row.get("kind") or ""))
    return maps


def _report_kind(entry: dict[str, Any] | None) -> str:
    """报告里的解析方式按闭集收敛：lookup 优先，其次 direct，认不出来的算 unknown。

    报告要回答「这一版改了什么」，所以 `derived → direct` 这类变化必须显示成
    `unknown → direct`，而不是两个都写成 `direct` 让变化凭空消失。
    """
    if not entry:
        return ""
    kinds = {normalize_kind(item) for item in entry.get("kinds") or ()}
    if KIND_LOOKUP in kinds:
        return KIND_LOOKUP
    if KIND_DIRECT in kinds:
        return KIND_DIRECT
    return KIND_UNKNOWN


def _src_text(entry: dict[str, Any] | None) -> str:
    """来源集合 → 展示文本（`"a + b"`，与 `fields[].src` 的合并写法一致）。"""
    if not entry:
        return ""
    return " + ".join(sorted(item for item in entry.get("src") or () if item))


def _change_item(
    step_id: str,
    out: str,
    step_names: dict[str, str],
    before: dict[str, Any] | None,
    after: dict[str, Any] | None,
) -> dict[str, Any]:
    return {
        "field": out,
        "step": step_id,
        "step_name": step_names.get(step_id) or "",
        "from_src": _src_text(before),
        "to_src": _src_text(after),
        "kind": _report_kind(after) or _report_kind(before),
    }


async def impact_report(
    db,
    *,
    model: str | None = None,
    from_release: str | None = None,
    to_release: str | None = None,
    user: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """`GET /lineage/impact-report`：两个 release 的血缘 diff + 下游影响。

    架构设计「变更影响报告」只给了一句语义：**比较两个 release 的字段级血缘，发布前
    告诉人「本次改动会影响 N 个下游字段」**。所以这里定的口径是：

    1. 版本只认 `dfc_flow_release`（血缘跟着 release 冻结，比的是发布版，不是草稿）。
       默认 `to_release` = 最新一版、`from_release` = 它的前一版；只有一版时基线为空，
       整份血缘都算新增——首次发布没有「改动」可言。
    2. diff 的键是 `(step_id, out_field)`：新增 = 只在目标版本出现；删除 = 只在基线
       出现；变更 = 两边都有但**来源集合**或解析方式不同。
    3. 下游影响复用 `impact()`：影响面天然跨流程，只看当前流程会漏；只有被删 / 被改
       的字段（**旧名字**）才可能伤到现有消费者。追下游的数量上限 `MAX_REPORT_PROBES`。

    `summary.truncated` 是**两层的并集**（契约 :1490）：报告级 20 字段预算耗尽，或任一
    字段级 `impact()` 因分页、探针预算、跳数上限截断。只有两层都没截断，当前可见的
    结果才算完整；只看报告级预算会把「字段级没查全」错报成完整，**不假装查全了**。

    与 `impact()` 的分工：那边回答「这个字段影响谁」，这边回答「这一版改了什么、
    会影响谁」——发布前的检查清单，不是单字段的探查工具。
    """
    ref = (model or "").strip()
    spaces = await visible_spaces(db, user)
    model_row = (
        await _model_row(db, ref, spaces) if ref else await _main_model(db, spaces)
    )
    if model_row is None:
        return _empty_report(ref)

    _current_id, flow_id, current_release = await _release_context(db, model_row["id"])
    releases = [dict(row) for row in await _release_list(db, flow_id)]
    names = [str(row.get("release") or "") for row in releases]
    if current_release and current_release not in names:
        # 流程上记的 release / 血缘里最热的那份可能还没进发布表，也算一版
        releases.append({"release": current_release, "status": "", "created_at": ""})
        names.append(current_release)
    if not names:
        return _empty_report(
            model_row["id"], model_row["name"] or "", flow_id
        )

    target = (to_release or "").strip()
    base = (from_release or "").strip()
    for given in (target, base):
        if given and given not in names:
            raise ApiError(
                "flow.release_not_found",
                f"这个流程没有 release {given}，请从发布过的版本里选一版",
            )

    if target:
        to_index = names.index(target)
    elif current_release in names:
        to_index = names.index(current_release)
    else:
        to_index = len(names) - 1
    # 只给起点时，终点取最新一版（「从这一版到现在改了什么」），空 diff 也是真话。
    from_index = names.index(base) if base else to_index - 1

    from_id = release_id_of(flow_id, names[from_index]) if from_index >= 0 else ""
    to_id = release_id_of(flow_id, names[to_index])

    flow_row = (
        await db.fetch_one("SELECT name FROM dfc_flow WHERE id = %s", (flow_id,))
        if flow_id
        else None
    )
    flow_name = (flow_row or {}).get("name") or ""

    steps = await _flow_steps(db, flow_id)
    step_names = {str(s["step_id"]): (s.get("name") or "") for s in steps}
    order = _order_index(steps)
    old = _report_maps(await _lineage_rows(db, from_id))
    new = _report_maps(await _lineage_rows(db, to_id))

    def _sorted(keys: Iterable[tuple[str, str]]) -> list[tuple[str, str]]:
        return sorted(keys, key=lambda key: (order.get(key[0], len(steps)), key[0], key[1]))

    added = [
        _change_item(key[0], key[1], step_names, None, new[key])
        for key in _sorted(key for key in new if key not in old)
    ]
    removed = [
        _change_item(key[0], key[1], step_names, old[key], None)
        for key in _sorted(key for key in old if key not in new)
    ]
    changed = [
        _change_item(key[0], key[1], step_names, old[key], new[key])
        for key in _sorted(
            key
            for key in old
            if key in new
            and (
                old[key]["src"] != new[key]["src"]
                or _report_kind(old[key]) != _report_kind(new[key])
            )
        )
    ]

    # 只有「旧名字还在被下游消费」才会因为这次改动断掉，所以新增字段不追下游。
    downstream: list[dict[str, Any]] = []
    seen_fields: set[str] = set()
    seen_names: set[str] = set()
    # 报告级 `truncated` 是两层的并集（契约 :1490）：报告自身 20 字段预算耗尽，**或**
    # 任一字段级 `impact()` 因分页、探针预算、跳数上限截断。只标报告自身的预算会让
    # 「字段级查不全」被误读成「这份报告完整」。
    truncated = False
    for entry in removed + changed:
        name = str(entry["field"] or "").strip()
        if not name or name in seen_fields:
            continue
        if len(seen_fields) >= MAX_REPORT_PROBES:
            truncated = True
            break
        seen_fields.add(name)
        data = await impact(db, field=name, size=_REPORT_PROBE_SIZE, user=user)
        if data.get("truncated"):
            truncated = True
        for label in data.get("downstream") or ():
            text = str(label or "").strip()
            if not text or text in seen_names:
                continue
            seen_names.add(text)
            downstream.append({"field": text, "via": name})

    return {
        "model": model_row["id"],
        "model_name": model_row["name"] or "",
        "flow": flow_id,
        "flow_name": flow_name,
        "from_release": names[from_index] if from_index >= 0 else "",
        "to_release": names[to_index],
        "baseline": not from_id,
        "summary": {
            "added": len(added),
            "removed": len(removed),
            "changed": len(changed),
            "downstream": len(downstream),
            "probed": len(seen_fields),
            "truncated": truncated,
        },
        "changes": {"added": added, "removed": removed, "changed": changed},
        "downstream": downstream,
        "releases": [
            {
                "release": str(row.get("release") or ""),
                "status": str(row.get("status") or ""),
                "created_at": str(row.get("created_at") or ""),
            }
            for row in releases
        ],
    }


# ---------------------------------------------------------------------------
# CSV 导出
# ---------------------------------------------------------------------------
async def export_csv(
    db, *, model: str | None = None, user: dict[str, Any] | None = None
) -> str:
    """`GET /lineage/export` 的正文（CSV 文本，不是 JSON 信封）。

    表头严格按契约 §7.4 / §9.8：`结果字段,源表.字段,经过 step,解析方式`；
    行序与 `GET /lineage` 的 `fields[]` 一致，页面看到什么就导出什么。
    导出与页面共用同一套可见空间过滤，否则只读的身份能靠导出的 CSV 看到别的空间。
    """
    data = await graph(db, model=model, user=user)
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\r\n")
    writer.writerow(EXPORT_HEADER)
    for item in data["fields"]:
        writer.writerow([item["out"], item["src"], item["steps"], item["kind"]])
    return buffer.getvalue()


# ---------------------------------------------------------------------------
# 断点人工补录
# ---------------------------------------------------------------------------
def _split_src(src: str) -> tuple[str, str]:
    """把 `src` 拆成（表，字段）。`库.表.字段` 取最后一段做字段名。"""
    text = src.strip()
    if "." not in text:
        raise bad_param("src", "来源要写成 表.字段 或 库.表.字段")
    table, _, field = text.rpartition(".")
    if not table or not field:
        raise bad_param("src", "来源要写成 表.字段 或 库.表.字段")
    return table, field


async def _resolve_ds(db, table: str) -> str:
    """按 `schema.table`（或裸表名）找回源数据源 id；找不到给空串。"""
    if not table:
        return ""
    row = await db.fetch_one(
        "SELECT ds_id FROM dfc_ds_table"
        " WHERE (COALESCE(schema_name || '.', '') || table_name) = %s OR table_name = %s"
        " ORDER BY ((COALESCE(schema_name || '.', '') || table_name) = %s) DESC LIMIT 1",
        (table, table, table),
    )
    return (row or {}).get("ds_id") or ""


def _step_list(steps: Any) -> list[str]:
    """把前端传的 `steps` 拆成 step_id 列表。

    页面历史上送过三种形状：数组 `["s1","s3"]`、字符串 `"s1 → s3"`、以及两者混在
    一起的 `"s3, s5"`。旧实现直接 `str(steps)` 再按箭头切，数组会变成 `"['s3']"`
    这种字面量——落库后 step_id 是脏的，血缘图里就多出一个不存在的节点。
    """
    if steps is None:
        return []
    raw: list[Any]
    if isinstance(steps, (list, tuple, set)):
        raw = list(steps)
    else:
        text = str(steps).replace("->", "→")
        raw = text.replace("，", ",").replace("→", ",").split(",")
    out: list[str] = []
    for item in raw:
        token = str(item or "").strip().strip("[]'\"")
        if token and token not in out:
            out.append(token)
    return out


def _last_step(steps: Any) -> str:
    """`steps` 可能是 `"s1 → s3"`、`"s3"` 或 `["s3"]`：取最后一段当落库的 step_id。"""
    parts = _step_list(steps)
    return parts[-1] if parts else ""


async def _find_unknown(
    db, release_id: str, field: str
) -> tuple[str, str] | None:
    """找断点登记，返回 `(release_id, step_id)`；不在断点清单里返回 None。

    只认**当前 release**：跨 release 兜底会让补录写到别的发布上——页面看着 v3 的
    断点，行却落到 v2 的 release 里，补完页面上断点还在。
    """
    if not release_id:
        return None
    row = await db.fetch_one(
        "SELECT step_id FROM dfc_lineage_unknown"
        " WHERE release_id = %s AND field_name = %s LIMIT 1",
        (release_id, field),
    )
    if row is not None:
        return release_id, row["step_id"] or ""
    row = await db.fetch_one(
        "SELECT step_id FROM dfc_lineage_field"
        " WHERE release_id = %s AND out_field = %s AND source_kind = 'unknown' LIMIT 1",
        (release_id, field),
    )
    if row is not None:
        return release_id, row["step_id"] or ""
    return None


def _pick_step(candidates: list[str], steps: list[dict[str, Any]], fallback: str) -> str:
    """从候选里挑第一个**真实存在**的 step；没有候选就用断点登记的那一步。"""
    known = {s["step_id"] for s in steps if s.get("step_id")}
    if not candidates:
        return fallback
    for item in candidates:
        if not known or item in known:
            return item
    raise ApiError(
        "common.bad_param",
        "补录要指向流程里真实存在的节点，请重新选择",
    )


async def fill_unknown(
    db, *, user: dict[str, Any] | None, body: dict[str, Any], ip: str | None = None
) -> dict[str, Any]:
    """`POST /lineage/unknown`：人工补录一个断点字段，返回补录后的血缘全图。

    落库动作（同一个事务）：

    1. 写/覆盖 `dfc_lineage_field` 一行为 `source_kind='field'`——补录的意义就是
       让这个字段能被追下去，不写这一行，页面上断点照旧；
    2. 把人工说明写进 `dfc_lineage_unknown.note`（迁移 `0041` 新增的列）。**不再覆盖
       `reason`**：`reason` 是「为什么解析不了」，被备注覆盖后补录完就查不出当初的
       原因了；
    3. `dfc_audit` 记一条「人工补录血缘」。

    `note` 固定以 `人工补录：` 开头（契约 §9.8 原文），调用方传了前缀也不重复加。
    """
    field = str((body or {}).get("field") or "").strip()
    src = str((body or {}).get("src") or "").strip()
    if not field or not src:
        raise ApiError("lineage.fields_required", "字段与来源都要填")

    note = str((body or {}).get("note") or "").strip() or "页面上人工确认的来源"
    if not note.startswith(MANUAL_PREFIX):
        note = MANUAL_PREFIX + note
    # 入参的解析方式是闭集：省略时默认「直接映射」（这是新补录的默认值，不是改写库里
    # 已有的语义）；给了闭集外的值就直接拒绝，宁可让人重选，也不替他决定是哪种关系。
    raw_kind = str((body or {}).get("kind") or "").strip().lower()
    if raw_kind and raw_kind not in KINDS:
        raise ApiError(
            "common.bad_param", "解析方式只能选直接映射或查表关联，请重新选择"
        )
    kind = raw_kind or KIND_DIRECT

    spaces = await visible_spaces(db, user)
    ref = str((body or {}).get("model") or "").strip()
    model_row = (
        await _model_row(db, ref, spaces) if ref else await _main_model(db, spaces)
    )
    if model_row is None:
        raise ApiError("lineage.unknown_not_found", f"未找到待补录的未知项：{field}")
    release_id, flow_id, _release = await _release_context(db, model_row["id"])

    target = await _find_unknown(db, release_id, field)
    if target is None:
        raise ApiError("lineage.unknown_not_found", f"未找到待补录的未知项：{field}")
    target_release, step_id = target
    # 页面可以指定落在哪一步，但必须真的在流程里，否则会写出一条查不到的幽灵节点。
    steps_meta = await _flow_steps(db, flow_id)
    step_id = _pick_step(_step_list((body or {}).get("steps")), steps_meta, step_id)

    src_table, src_field = _split_src(src)
    ds_id = await _resolve_ds(db, src_table)
    identity = f"field:{ds_id}:{src_table}:{src_field}"

    async with db.transaction() as conn:
        # 先把同字段「未解析」的行删掉，否则 fields[] 与 unknown[] 会同时挂着它
        await conn.execute(
            "DELETE FROM dfc_lineage_field WHERE release_id = %s AND out_field = %s"
            " AND source_kind = 'unknown'",
            (target_release, field),
        )
        await conn.execute(
            "INSERT INTO dfc_lineage_field(release_id, step_id, out_field, source_kind,"
            " source_identity, src_ds_id, src_table, src_field, expr, kind)"
            " VALUES (%s, %s, %s, 'field', %s, %s, %s, %s, %s, %s)"
            " ON CONFLICT (release_id, step_id, out_field, source_identity)"
            " DO UPDATE SET source_kind = 'field', src_ds_id = EXCLUDED.src_ds_id,"
            " src_table = EXCLUDED.src_table, src_field = EXCLUDED.src_field,"
            " expr = EXCLUDED.expr, kind = EXCLUDED.kind",
            (
                target_release,
                step_id,
                field,
                identity,
                ds_id,
                src_table,
                src_field,
                note,
                kind,
            ),
        )
        await conn.execute(
            "UPDATE dfc_lineage_unknown SET note = %s"
            " WHERE release_id = %s AND field_name = %s",
            (note, target_release, field),
        )
        await audit_service.record_for(
            db,
            user,
            "人工补录血缘",
            f"{field} ← {src}",
            result=audit_service.RESULT_OK,
            ip=ip,
            conn=conn,
        )

    return await graph(db, model=model_row["id"], user=user)
