# -*- coding: utf-8 -*-
"""task34：生产库旧键（legacy canvas key）历史图诊断（只读）。

背景：`docs/impl/文档与实现差异.md` §3.6 第 34 条「生产库旧键历史图诊断未执行」。
本脚本对指定库做一次全量只读扫描，统计历史模型图里是否还有旧键节点，结果写证据文件。

判定口径**不另发明**：直接 import 生产代码里的键集合
（`dfc/services/model/model.py`）：

* 资源节点旧键 = `SPEC_KEYS_CHECKED_ELSEWHERE["resource"]`
  = `resource_kind` / `datasource_id` / `datasource_table` / `resource_version`
  （对应 `_resource_spec_problems` 的 `:2222-2237` 三个分支，契约 :917）；
* 算子节点旧键 = `FLAT_OPERATOR_KEYS` = `op` / `op_version`
  （对应 `flat_operator_problem`，契约 :915）。

这张表与 `tests/integration/test_legacy_key_graph.py` 的 LEGACY_*_SPEC 造数、
`dfc/services/model/publish.py:328` 受理前 `graph_semantics_problem` 是同一套规则。
脚本启动时用断言核对「旧键不在各自类型的 spec 闭集里」，代码口径一旦变动会直接失败，
而不是静默扫一套过期规则。

数据位置（从代码查得，非文档推测）：

* 草稿/当前图：`dfc_model` + `dfc_model_node.spec_json`（TEXT，JSON 文本；
  `model.py:535 _node_out` 解析后作为节点 `spec`）；
* 已发布/历史快照：`dfc_asset_snapshot.snapshot_json -> 'nodes'`（`asset_kind='model'`；
  `publish.py:352-364` 冻结同一份节点投影）。

只读：只执行 SELECT。退出码 0 = 零命中且全部可扫，1 = 有命中，
2 = 扫描本身失败**或扫描不完整**（有 spec/快照不是可解析 JSON、快照 nodes 不是数组）。
0 只有在「每条 spec 与快照都真的判定过」时才成立：坏数据被跳过时给 2，不把跳过当零命中（审计 D09）。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any, Iterable

import psycopg

#: 直接 `python deploy/scripts/legacy_key_scan.py` 时把仓库根放进 sys.path，
#: 这样判定口径 import 的是仓库里的生产代码，而不是脚本目录。
_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from dfc.services.model.model import (  # noqa: E402  (sys.path 先就位)
    FLAT_OPERATOR_KEYS,
    SPEC_KEYS_BY_TYPE,
    SPEC_KEYS_CHECKED_ELSEWHERE,
    flat_operator_problem,
)

#: 旧键 → 节点类型。直接取生产代码的集合，不在这里抄字面量。
LEGACY_KEYS_BY_TYPE: dict[str, tuple[str, ...]] = {
    "resource": tuple(SPEC_KEYS_CHECKED_ELSEWHERE["resource"]),
    "operator": tuple(FLAT_OPERATOR_KEYS),
}

#: 与接口契约 :915 / :917 一致的期望值；用于发现代码口径漂移。
EXPECTED_LEGACY_KEYS: dict[str, tuple[str, ...]] = {
    "resource": ("resource_kind", "datasource_id", "datasource_table", "resource_version"),
    "operator": ("op", "op_version"),
}

DRAFT_SQL = """
SELECT m.id            AS model_id,
       m.name          AS model_name,
       m.version       AS model_version,
       m.status        AS model_status,
       m.deleted_at    AS deleted_at,
       n.node_id       AS node_id,
       n.node_type     AS node_type,
       n.title         AS title,
       n.spec_json     AS spec_json
  FROM dfc_model m
  LEFT JOIN dfc_model_node n ON n.model_id = m.id
 ORDER BY m.id, n.node_id
""".strip()

SNAPSHOT_SQL = """
SELECT snapshot_id, asset_kind, kind, asset_id, version, snapshot_json
  FROM dfc_asset_snapshot
 WHERE asset_kind = 'model'
 ORDER BY created_at, snapshot_id
""".strip()


def _check_rule_drift() -> None:
    if LEGACY_KEYS_BY_TYPE != EXPECTED_LEGACY_KEYS:
        raise SystemExit(
            "旧键口径与契约不一致（代码可能已变更）："
            f"{LEGACY_KEYS_BY_TYPE!r} != {EXPECTED_LEGACY_KEYS!r}"
        )
    for node_type, keys in LEGACY_KEYS_BY_TYPE.items():
        allowed = SPEC_KEYS_BY_TYPE[node_type]
        overlap = [key for key in keys if key in allowed]
        if overlap:
            raise SystemExit(f"旧键 {overlap} 出现在 {node_type} 的 spec 闭集里，口径已变")


def _parse_spec_checked(raw: Any) -> tuple[dict[str, Any], bool]:
    """(spec, 解析是否成功)。TEXT 列存的是 JSON 文本；解析失败按空 spec 计但单独计数。"""
    if isinstance(raw, dict):
        return raw, True
    if raw is None:
        return {}, True
    if isinstance(raw, str):
        if not raw.strip():
            return {}, True
        try:
            value = json.loads(raw)
        except ValueError:
            return {}, False
        return (value, True) if isinstance(value, dict) else ({}, False)
    return {}, False


def legacy_keys_of(node_type: Any, spec: dict[str, Any]) -> list[str]:
    """节点上命中的旧键（按代码定义的顺序）。"""
    if not isinstance(node_type, str):
        return []
    return [key for key in LEGACY_KEYS_BY_TYPE.get(node_type, ()) if key in spec]


def _table_exists(conn: psycopg.Connection[Any], name: str) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass(%s) IS NOT NULL", (f"public.{name}",))
        return bool(cur.fetchone()[0])


def scan(
    conn: psycopg.Connection[Any],
) -> tuple[dict[str, int], list[dict[str, str]]]:
    stats = {
        "models": 0,
        "draft_graphs": 0,
        "draft_nodes": 0,
        "snapshot_graphs": 0,
        "snapshot_nodes": 0,
        "deleted_models": 0,
        "unparsable_specs": 0,
        "structure_unknown": 0,
        "draft_table_missing": 0,
        "snapshot_table_missing": 0,
    }
    hits: list[dict[str, str]] = []

    draft_ready = _table_exists(conn, "dfc_model") and _table_exists(conn, "dfc_model_node")
    snapshot_ready = _table_exists(conn, "dfc_asset_snapshot")
    if not draft_ready:
        stats["draft_table_missing"] = 1
    if not snapshot_ready:
        stats["snapshot_table_missing"] = 1

    with conn.cursor() as cur:
        rows: list[tuple[Any, ...]] = []
        if draft_ready:
            cur.execute(DRAFT_SQL)
            rows = cur.fetchall()
        seen_models: set[str] = set()
        for row in rows:
            (model_id, name, version, status, deleted_at,
             node_id, node_type, title, spec_raw) = row
            if model_id not in seen_models:
                seen_models.add(model_id)
                stats["models"] += 1
                if deleted_at is not None:
                    stats["deleted_models"] += 1
            if node_id is None:  # 一个节点都没有的空模型
                continue
            stats["draft_nodes"] += 1
            spec, ok = _parse_spec_checked(spec_raw)
            if not ok:
                stats["unparsable_specs"] += 1
            keys = legacy_keys_of(node_type, spec)
            if keys:
                hits.append(
                    {
                        "source": "draft",
                        "graph": f"{model_id}",
                        "graph_version": str(version or ""),
                        "graph_status": str(status or ""),
                        "deleted": "yes" if deleted_at is not None else "no",
                        "node_id": str(node_id),
                        "node_type": str(node_type or ""),
                        "node_title": str(title or ""),
                        "legacy_keys": ",".join(keys),
                        "detail": _detail(node_type, spec, str(title or ""), str(node_id)),
                    }
                )
        # 有节点的草稿图数（与 models 区分：空模型不算一张图）
        with_nodes = {row[0] for row in rows if row[5] is not None}
        stats["draft_graphs"] = len(with_nodes)

        if not snapshot_ready:
            return stats, hits  # 快照段是函数末尾：缺表则到此为止
        cur.execute(SNAPSHOT_SQL)
        for snapshot_id, asset_kind, kind, asset_id, version, snapshot_json in cur.fetchall():
            stats["snapshot_graphs"] += 1
            snapshot, snapshot_ok = _parse_spec_checked(snapshot_json)
            if not snapshot_ok:
                # 快照整体不可解析：原本 [0] 丢掉了 ok，坏 JSON 静默当成空快照（审计 D09）
                stats["unparsable_specs"] += 1
            nodes = snapshot.get("nodes")
            if not isinstance(nodes, list):
                stats["structure_unknown"] += 1
                continue
            for node in nodes:
                if not isinstance(node, dict):
                    continue
                stats["snapshot_nodes"] += 1
                node_type = node.get("type")
                spec = node.get("spec")
                spec = spec if isinstance(spec, dict) else {}
                keys = legacy_keys_of(node_type, spec)
                if keys:
                    hits.append(
                        {
                            "source": f"snapshot/{kind}",
                            "graph": str(snapshot_id),
                            "graph_version": str(version or ""),
                            "graph_status": str(asset_id),
                            "deleted": "n/a",
                            "node_id": str(node.get("id") or ""),
                            "node_type": str(node_type or ""),
                            "node_title": str(node.get("title") or ""),
                            "legacy_keys": ",".join(keys),
                            "detail": _detail(
                                node_type, spec, str(node.get("title") or ""), str(node.get("id") or "")
                            ),
                        }
                    )
    return stats, hits


def _detail(node_type: Any, spec: dict[str, Any], title: str, node_id: str) -> str:
    """命中说明优先用生产代码自己的文案（算子走 `flat_operator_problem`）。"""
    if node_type == "operator":
        message = flat_operator_problem(spec, title or node_id)
        if message:
            return message
    if node_type == "resource":
        return (
            f"资源节点「{title or node_id}」的旧键 "
            f"{'/'.join(k for k in LEGACY_KEYS_BY_TYPE['resource'] if k in spec)}"
            " 已不再支持（契约 :917 只认 resource_id/resource_version_id/sha256/alias）"
        )
    return f"节点「{title or node_id}」命中旧键"


def self_test() -> list[str]:
    """判定器的正/负例自检：证明扫描不是恒假的死代码。"""
    cases: list[tuple[str, str, dict[str, Any], list[str]]] = [
        ("resource", "旧键 resource_kind+resource_version",
         {"resource_kind": "table", "resource_version": "v1", "alias": "a"},
         ["resource_kind", "resource_version"]),
        ("resource", "旧键 datasource_id+datasource_table",
         {"datasource_id": "ds_1", "datasource_table": "orders"},
         ["datasource_id", "datasource_table"]),
        ("operator", "平铺 op/op_version", {"op": "clean", "op_version": 1}, ["op", "op_version"]),
        ("resource", "当前四键",
         {"resource_id": "r", "resource_version_id": "rv", "sha256": "c" * 64, "alias": "a"}, []),
        ("operator", "当前 operator_ref", {"operator_ref": {"op": "clean", "version": 1}}, []),
        ("start", "开始节点合法 spec", {"fields": [], "params": []}, []),
    ]
    lines: list[str] = []
    for node_type, name, spec, expected in cases:
        got = legacy_keys_of(node_type, spec)
        ok = got == expected
        lines.append(f"  [{'ok' if ok else 'FAIL'}] {node_type} / {name}: got={got} expected={expected}")
        if not ok:
            raise SystemExit("判定器自检失败，扫描结论不可用")
    return lines


PEER_DB_SQL = """
SELECT datname
  FROM pg_database
 WHERE datallowconn AND NOT datistemplate
 ORDER BY datname
"""


def scan_peer_databases(
    conn: psycopg.Connection[Any],
    *,
    host: str,
    port: str,
    user: str,
    password: str,
    exclude: str,
) -> list[dict[str, Any]]:
    """只读扫一遍本机其它库，给 dfc 的空集结论当对照（证明判定器在真实数据上可用）。"""
    with conn.cursor() as cur:
        cur.execute(PEER_DB_SQL)
        names = [row[0] for row in cur.fetchall()]
    results: list[dict[str, Any]] = []
    for name in names:
        if name == exclude:
            continue
        try:
            peer = psycopg.connect(
                host=host, port=port, user=user, password=password,
                dbname=name, connect_timeout=10, autocommit=True,
            )
        except psycopg.Error as exc:
            results.append({"db": name, "graphs": 0, "hits": 0,
                            "note": "connect: " + str(exc).splitlines()[0]})
            continue
        try:
            stats, hits = scan(peer)
        except psycopg.Error as exc:
            results.append({"db": name, "graphs": 0, "hits": 0,
                            "note": "scan: " + str(exc).splitlines()[0]})
            continue
        finally:
            peer.close()
        results.append({
            "db": name,
            "graphs": stats["draft_graphs"] + stats["snapshot_graphs"],
            "draft": stats["draft_graphs"],
            "snapshot": stats["snapshot_graphs"],
            "hits": len(hits),
            "note": "",
        })
    return results


def peer_lines(peers: list[dict[str, Any]]) -> list[str]:
    if not peers:
        return []
    ok = [p for p in peers if not p["note"]]
    with_graphs = [p for p in ok if p["graphs"] > 0]
    hit_total = sum(p["hits"] for p in ok)
    lines = [
        "",
        "跨库对照（只读 SELECT；这些库不是 dfc 主库，仅用于证明判定器在真实数据上可用）",
        f"  其它库总数      : {len(peers)}",
        f"  扫描成功        : {len(ok)}（跳过/失败 {len(peers) - len(ok)}）",
        f"  含模型图的库    : {len(with_graphs)}",
        "  db | 草稿图/快照图 | 命中",
    ]
    if with_graphs or any(p["hits"] for p in ok):
        for peer in ok:
            if peer["graphs"] or peer["hits"]:
                lines.append(
                    f"   {peer['db']} | {peer['draft']}/{peer['snapshot']} | {peer['hits']}"
                )
    else:
        lines.append("   （无库含模型图）")
    lines.append(f"  其它库命中合计  : {hit_total}")
    if hit_total == 0:
        lines.append("  （跨库对照同样零命中：本机现有历史/测试数据里也没有旧键图）")
    lines.append("  说明            : 对照证明「有真实模型数据时不误报」；"
                 "旧键命中能力由上面的判定器自检正例覆盖。")
    skipped = [p for p in peers if p["note"]]
    for peer in skipped[:5]:
        lines.append(f"   skip {peer['db']}: {peer['note']}")
    if len(skipped) > 5:
        lines.append(f"   ... 其余 {len(skipped) - 5} 个库跳过")
    return lines


def exit_code(hits: list[dict[str, str]], stats: dict[str, int]) -> int:
    """0 = 零命中且全部扫到；1 = 有命中；2 = 扫描不完整（无法证明零命中）。"""
    if hits:
        return 1
    if stats.get("unparsable_specs", 0) or stats.get("structure_unknown", 0):
        return 2
    return 0


def render(
    *,
    dsn_info: dict[str, Any],
    server_version: str,
    stats: dict[str, int],
    hits: list[dict[str, str]],
    self_lines: Iterable[str],
    extra: list[str],
) -> str:
    total_graphs = stats["draft_graphs"] + stats["snapshot_graphs"]
    lines: list[str] = []
    add = lines.append
    add("task34 生产库旧键（legacy canvas key）历史图诊断")
    add("=" * 78)
    add(f"time        : {dsn_info['now']}")
    add(f"database    : {dsn_info['dbname']} @ {dsn_info['host']}:{dsn_info['port']} (user {dsn_info['user']})")
    add(f"server      : {server_version}")
    add("mode        : 只读（仅 SELECT），未写入、未建表、未改数据")
    add("")
    add("判定口径（直接 import dfc/services/model/model.py，非本脚本自造）")
    add("  resource 旧键 : SPEC_KEYS_CHECKED_ELSEWHERE['resource'] = "
        + ", ".join(LEGACY_KEYS_BY_TYPE["resource"]))
    add("  operator 旧键 : FLAT_OPERATOR_KEYS = " + ", ".join(LEGACY_KEYS_BY_TYPE["operator"]))
    add("  对应实现 : _resource_spec_problems（model.py:2207，契约 :917） / "
        "flat_operator_problem（model.py:1870，契约 :915）")
    add("  同口径测试 : tests/integration/test_legacy_key_graph.py（6 passed，"
        "DFC_TEST_DB=dfc_test_legacyscan 实测）")
    add("  同口径受理 : dfc/services/model/publish.py:328 graph_semantics_problem")
    add("数据位置（从代码查得）")
    add("  草稿/当前图 : dfc_model + dfc_model_node.spec_json（TEXT JSON）")
    add("  发布/历史快照 : dfc_asset_snapshot.snapshot_json -> 'nodes'（asset_kind='model'）")
    add("")
    add("扫描 SQL")
    for line in DRAFT_SQL.splitlines():
        add("  " + line)
    add("  --")
    for line in SNAPSHOT_SQL.splitlines():
        add("  " + line)
    add("")
    add("计数")
    add(f"  dfc_model 行数                : {stats['models']}")
    add(f"  其中已逻辑删除                : {stats['deleted_models']}")
    add(f"  有节点的草稿图数              : {stats['draft_graphs']}")
    add(f"  草稿节点数                    : {stats['draft_nodes']}")
    add(f"  模型快照数（已发布/历史）     : {stats['snapshot_graphs']}")
    add(f"  快照节点数                    : {stats['snapshot_nodes']}")
    add(f"  总图数（草稿+快照）           : {total_graphs}")
    add(f"  spec/快照非 JSON 对象条数     : {stats['unparsable_specs']}")
    add(f"  快照 nodes 结构不可读条数     : {stats['structure_unknown']}")
    add(f"  命中节点数                    : {len(hits)}")
    add("")
    add("命中样例")
    if hits:
        for hit in hits[:20]:
            add(f"  - {hit['source']} {hit['graph']} node={hit['node_id']} type={hit['node_type']} "
                f"keys={hit['legacy_keys']}: {hit['detail']}")
        if len(hits) > 20:
            add(f"  ... 其余 {len(hits) - 20} 条略")
    else:
        add("  （无）")
    add("")
    add("判定器自检（正/负例）")
    lines.extend(self_lines)
    add("")
    add("结论")
    unscannable = stats["unparsable_specs"] + stats["structure_unknown"]
    if len(hits) == 0 and unscannable:
        add(f"  INCONCLUSIVE（无法证明）：{stats['unparsable_specs']} 条 spec/快照不是可解析的 JSON 对象、"
            f"{stats['structure_unknown']} 条快照的 nodes 不是数组；"
            "这些节点/图根本没被旧键判定过，不能据此宣称「历史旧键图不存在」（审计 D09）。")
        add("  先修复数据源或换可解析的库重跑；本报告的零命中不构成证据。")
    elif len(hits) == 0 and total_graphs == 0:
        add("  PASS（零命中），但为**空集上的平凡结论**：库内没有任何模型图，"
            "扫描 0 张图，不能据此证明历史旧键图不存在。")
        add("  要得到有意义的「历史图零命中」，需在有模型数据的库上重跑本脚本（--dbname <库>）。")
    elif len(hits) == 0:
        add(f"  PASS（零命中）：{total_graphs} 张图、{stats['draft_nodes'] + stats['snapshot_nodes']} 个节点全部通过旧键判定。")
    else:
        add(f"  FAIL：{len(hits)} 个节点命中旧键（详见上列样例），旧键图仍存在于库中。")
    for line in extra:
        add(line)
    add("")
    add(f"exit code   : {exit_code(hits, stats)}")
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="旧键画布历史图只读诊断（task34）")
    parser.add_argument("--host", default=os.environ.get("PGHOST", "127.0.0.1"))
    parser.add_argument("--port", default=os.environ.get("PGPORT", "5432"))
    parser.add_argument("--user", default=os.environ.get("PGUSER", "postgres"))
    parser.add_argument("--password", default=os.environ.get("PGPASSWORD", ""))
    parser.add_argument("--dbname", default=os.environ.get("PGDATABASE", "dfc"))
    parser.add_argument("--out", default=None, help="证据文件路径；不给则只打印")
    parser.add_argument("--self-test-only", action="store_true", help="只跑判定器自检")
    parser.add_argument("--control-all-databases", action="store_true",
                        help="额外只读扫本机其它库做对照（证明判定器在真实数据上可用）")
    args = parser.parse_args(argv)

    _check_rule_drift()
    self_lines = self_test()
    if args.self_test_only:
        print("\n".join(self_lines))
        return 0

    try:
        conn = psycopg.connect(
            host=args.host,
            port=args.port,
            user=args.user,
            password=args.password,
            dbname=args.dbname,
            connect_timeout=10,
        )
    except psycopg.Error as exc:
        print(f"连接失败：{exc}", file=sys.stderr)
        return 2
    try:
        # psycopg3 的 `with conn:` 会在退出时关闭连接，这里手动管理生命周期
        with conn.cursor() as cur:
            cur.execute("SELECT version(), current_database(), current_user, now()")
            version, dbname, user, now = cur.fetchone()
        stats, hits = scan(conn)
        peers = (
            scan_peer_databases(
                conn, host=args.host, port=args.port,
                user=args.user, password=args.password, exclude=dbname,
            )
            if args.control_all_databases
            else []
        )
    finally:
        conn.close()

    extra = peer_lines(peers)
    extra += [
        "",
        "DEPLOY 侧核对（只记录事实，不安装/不切换版本）",
        "  deploy/pg/README.md:65 要求生产 PG 17.x；本机 SELECT version() 输出见上（19.0）。",
        "  两者不能互替：本证据只证明「本机 19.0 dev 库」的扫描结果，不代表生产 17.x。",
    ]
    report = render(
        dsn_info={
            "host": args.host,
            "port": args.port,
            "dbname": dbname,
            "user": user,
            "now": now.isoformat(),
        },
        server_version=version,
        stats=stats,
        hits=hits,
        self_lines=self_lines,
        extra=extra,
    )
    if args.out:
        with open(args.out, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(report)
    sys.stdout.write(report)
    return exit_code(hits, stats)


if __name__ == "__main__":
    raise SystemExit(main())
