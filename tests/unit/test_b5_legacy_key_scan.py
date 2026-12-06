"""B5 审计 D09：`deploy/scripts/legacy_key_scan.py` 坏 JSON / 结构不可读时不能仍判 PASS。

审计原文（§15 D09）：`:172-174,200-203,429,512` 坏 JSON 跳过仍 PASS，
不能证明相关配置无遗留 key。

这里用假连接（不连库）驱动 `scan()` / `render()` / `exit_code()` / `main()`。
"""

from __future__ import annotations

import importlib.util
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "deploy" / "scripts" / "legacy_key_scan.py"

MODULE_NAME = "dfc_b5_legacy_key_scan"
spec = importlib.util.spec_from_file_location(MODULE_NAME, SCRIPT)
assert spec and spec.loader
scan_mod = importlib.util.module_from_spec(spec)
sys.modules[MODULE_NAME] = scan_mod
spec.loader.exec_module(scan_mod)

NOW = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)


class _Cur:
    def __init__(self, conn: "_FakeConn") -> None:
        self.conn = conn
        self.sql = ""
        self.params = None

    def __enter__(self) -> "_Cur":
        return self

    def __exit__(self, *exc: object) -> bool:
        return False

    def execute(self, sql: str, params=None) -> None:
        self.sql = sql
        self.params = params

    def fetchone(self):
        if self.sql.startswith("SELECT version()"):
            return self.conn.version_row
        name = str(self.params[0]).split(".", 1)[-1]
        return (name in self.conn.tables,)

    def fetchall(self):
        if self.sql == scan_mod.DRAFT_SQL:
            return list(self.conn.draft_rows)
        if self.sql == scan_mod.SNAPSHOT_SQL:
            return list(self.conn.snap_rows)
        raise AssertionError(f"unexpected SQL: {self.sql[:60]}")


class _FakeConn:
    def __init__(self, *, tables=("dfc_model", "dfc_model_node", "dfc_asset_snapshot"),
                 draft_rows=(), snap_rows=()) -> None:
        self.tables = set(tables)
        self.draft_rows = tuple(draft_rows)
        self.snap_rows = tuple(snap_rows)
        self.version_row = ("PostgreSQL 19.0", "dfc_review", "postgres", NOW)
        self.closed = False

    def cursor(self) -> _Cur:
        return _Cur(self)

    def close(self) -> None:
        self.closed = True


def _draft_row(spec_raw: str, *, node_id="n1", node_type="resource", deleted_at=None):
    return ("m1", "graph-1", 1, "draft", deleted_at, node_id, node_type, "node-1", spec_raw)


def _render(stats, hits) -> str:
    return scan_mod.render(
        dsn_info={"host": "127.0.0.1", "port": "5432", "dbname": "dfc", "user": "postgres",
                  "now": NOW.isoformat()},
        server_version="PostgreSQL 19.0",
        stats=stats,
        hits=hits,
        self_lines=[],
        extra=[],
    )


def test_unparsable_draft_spec_makes_zero_hit_unprovable():
    conn = _FakeConn(draft_rows=[_draft_row("{not json")])

    stats, hits = scan_mod.scan(conn)

    assert hits == []
    assert stats["unparsable_specs"] == 1
    assert scan_mod.exit_code(hits, stats) == 2, "坏 spec 被跳过却仍给退出码 0"
    report = _render(stats, hits)
    assert "INCONCLUSIVE" in report
    assert "PASS（零命中）：" not in report
    assert "exit code   : 2" in report


def test_unparsable_snapshot_json_is_counted():
    """快照整体坏 JSON 原本连计数都没有（`_parse_spec_checked(...)[0]` 丢掉 ok）。"""
    conn = _FakeConn(snap_rows=[("s1", "model", "model", "a1", 1, "{not json")])

    stats, hits = scan_mod.scan(conn)

    assert hits == []
    assert stats["snapshot_graphs"] == 1
    assert stats["unparsable_specs"] == 1
    assert scan_mod.exit_code(hits, stats) == 2


def test_snapshot_without_nodes_array_is_not_silently_skipped():
    conn = _FakeConn(snap_rows=[("s1", "model", "model", "a1", 1, '{"nodes": {"n1": {}}}')])

    stats, hits = scan_mod.scan(conn)

    assert stats["structure_unknown"] == 1
    assert scan_mod.exit_code(hits, stats) == 2
    assert "nodes 结构不可读" in _render(stats, hits) or "结构不可读条数" in _render(stats, hits)


def test_clean_scan_still_passes_with_exit_zero():
    conn = _FakeConn(draft_rows=[_draft_row('{"resource_id": "r", "alias": "a"}')])

    stats, hits = scan_mod.scan(conn)

    assert hits == []
    assert stats["draft_nodes"] == 1
    assert stats["unparsable_specs"] == 0
    assert scan_mod.exit_code(hits, stats) == 0
    assert "PASS（零命中）：" in _render(stats, hits)


def test_legacy_hit_still_fails():
    conn = _FakeConn(draft_rows=[_draft_row('{"resource_kind": "table"}')])

    stats, hits = scan_mod.scan(conn)

    assert len(hits) == 1
    assert scan_mod.exit_code(hits, stats) == 1
    assert "FAIL：" in _render(stats, hits)


def test_main_returns_two_on_unparsable_data(monkeypatch, capsys):
    """端到端：main 必须用同一套退出码，而不是只看 hits。"""
    conn = _FakeConn(draft_rows=[_draft_row("{not json")])
    monkeypatch.setattr(scan_mod.psycopg, "connect", lambda **kwargs: conn)

    code = scan_mod.main(["--dbname", "dfc_review"])

    assert code == 2, "坏数据被跳过，main 仍返回 0/1"
    assert conn.closed is True
    out = capsys.readouterr().out
    assert "INCONCLUSIVE" in out
