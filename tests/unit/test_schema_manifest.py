"""目标 schema manifest 的纯函数口径（设计 §20 W-SCHEMA-MANIFEST / DEV-TEST-REBUILD）。

这些用例不连库：manifest 的对象集合、SQL 拆分器、环境闸门与等锁超时都是纯函数，
启动门禁的正确性首先取决于它们，所以单独钉住。
"""

from __future__ import annotations

from pathlib import Path

import pytest

from dfc import config as dfc_config
from dfc.store import schema as db_schema


def test_manifest_objects_subtracts_objects_dropped_by_delta() -> None:
    """delta.sql 先建后删的历史对象不算「应有对象」，否则全新库 deep 校验必然误报。"""
    expected = db_schema.manifest_objects()

    assert ("table", "dfc_perm") not in expected
    assert ("table", "dfc_asset_folder") not in expected
    # delta.sql 收敛后新增的目标对象必须在集合里。
    assert ("table", "dfc_role_module") in expected
    assert ("table", "dfc_asset_classification") in expected
    assert len(expected) > 90


def test_retired_objects_stay_manifest_owned() -> None:
    """被删的历史对象仍由 manifest 描述：可安全逐对象删除，但不算未知对象。"""
    owned = db_schema.manifest_owned_objects()
    expected = db_schema.manifest_objects()
    retired = db_schema.manifest_retired_objects()

    assert retired == {("table", "dfc_perm"), ("table", "dfc_asset_folder")}
    assert retired <= owned
    assert expected == owned - retired


def test_manifest_checksum_is_stable_sha256() -> None:
    first = db_schema.manifest_checksum()

    assert len(first) == 64
    assert first == db_schema.manifest_checksum()
    assert set(first) <= set("0123456789abcdef")


def test_split_statements_keeps_quoted_and_dollar_parts_intact() -> None:
    text = (
        "-- 注释里的分号; 不应切分\n"
        "SELECT 'a;b', \"列;名\";\n"
        "CREATE FUNCTION f() RETURNS int AS $$ BEGIN RETURN 1; END $$ LANGUAGE plpgsql;\n"
        "/* 块注释 ; */ SELECT 2"
    )

    statements = db_schema._split_statements(text)

    assert len(statements) == 3
    assert statements[0].startswith("-- 注释")
    assert "'a;b'" in statements[0]
    assert "\"列;名\"" in statements[0]
    assert "$$ BEGIN RETURN 1; END $$" in statements[1]
    assert statements[2].endswith("SELECT 2")


def test_manifest_files_are_split_into_replayable_statements() -> None:
    """补建按条重放：事务控制语句必须被识别并跳过，且每条都不为空。"""
    for name in db_schema.SCHEMA_FILES:
        statements = db_schema._split_statements(db_schema._read(name))
        assert statements
        assert all(item.strip() for item in statements)
    assert db_schema._is_transaction_control("BEGIN")
    assert db_schema._is_transaction_control("  commit ;")
    assert not db_schema._is_transaction_control("SELECT 1")


def test_lock_timeout_reads_env_with_fail_closed_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(db_schema.LOCK_TIMEOUT_ENV, raising=False)
    assert db_schema.lock_timeout() == db_schema.DEFAULT_LOCK_TIMEOUT_S

    monkeypatch.setenv(db_schema.LOCK_TIMEOUT_ENV, "2.5")
    assert db_schema.lock_timeout() == 2.5

    for bad in ("abc", "-1", "nan"):
        monkeypatch.setenv(db_schema.LOCK_TIMEOUT_ENV, bad)
        with pytest.raises(db_schema.SchemaError):
            db_schema.lock_timeout()


def test_rebuild_env_gate_needs_explicit_dev_or_test(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("DFC_ENV", raising=False)
    assert db_schema.schema_env() == "production"
    assert db_schema.rebuild_env_allowed() is False

    for env in ("dev", "test"):
        monkeypatch.setenv("DFC_ENV", env)
        assert db_schema.rebuild_env_allowed() is True

    # 大小写/别名/拼错都不归一：非法值按配置错误失败，绝不落到 production 或 dev/test。
    for bad in ("Development", "testing", "prod", " dev"):
        monkeypatch.setenv("DFC_ENV", bad)
        with pytest.raises(dfc_config.ConfigError):
            db_schema.rebuild_env_allowed()


def test_rebuild_flag_alone_is_not_authorization(monkeypatch: pytest.MonkeyPatch) -> None:
    """DFC_SCHEMA_REBUILD 只表示「授权」，生产/未声明环境仍由 DFC_ENV 闸门拦下。"""
    monkeypatch.setenv(db_schema.REBUILD_FLAG, "1")
    monkeypatch.setenv("DFC_ENV", "production")
    assert db_schema.rebuild_allowed() is True
    assert db_schema.rebuild_env_allowed() is False

    monkeypatch.delenv("DFC_ENV", raising=False)
    assert db_schema.rebuild_env_allowed() is False


def test_production_dbname_bypass_is_removed() -> None:
    """生产库名旁路已删除：schema 模块不再读取 DFC_ALLOW_PROD_REBUILD（§20 不按库名放行）。"""
    source = Path(db_schema.__file__).read_text(encoding="utf-8")

    assert "DFC_ALLOW_PROD_REBUILD" not in source


# ---- S-28 列级深度校验：纯函数对（期望结构, 实际结构）的差异判定 ----


def _structure_from(ddl: list[str]) -> db_schema._Structure:
    """用生产同款拆分器 + 解释器把合成 DDL 解释成期望结构（不连库）。"""
    return db_schema.structure_from_statements(db_schema._split_statements("\n".join(ddl)))


def _columns_from(columns: dict[tuple[str, str], tuple[str, bool]]) -> db_schema._Structure:
    actual = db_schema._Structure()
    actual.columns.update(columns)
    return actual


def test_deep_structure_reports_missing_column() -> None:
    """少列必须报「缺少列」：对象齐了但列被删也要拒绝就绪（§20 表/列/类型）。"""
    expected = _structure_from(
        [
            "CREATE TABLE public.demo_node (",
            "    id text NOT NULL,",
            "    title character varying(128) NOT NULL,",
            "    owner_id text",
            ");",
        ]
    )
    actual = _columns_from(
        {
            ("demo_node", "id"): ("text", True),
            ("demo_node", "owner_id"): ("text", False),
        }
    )

    differences = db_schema.structure_differences(expected, actual)

    assert differences == ["缺少列：demo_node.title"]


def test_deep_structure_reports_type_mismatch() -> None:
    """列类型/长度不符必须报出来（`character varying(128)` 与 `text` 不等价）。"""
    expected = _structure_from(
        ["CREATE TABLE public.demo_node (", "    title character varying(128) NOT NULL", ");"]
    )
    actual = _columns_from({("demo_node", "title"): ("text", True)})

    differences = db_schema.structure_differences(expected, actual)

    assert differences == [
        "列类型不符：demo_node.title 期望 character varying(128) 实际 text"
    ]


def test_deep_structure_reports_missing_unique_constraint() -> None:
    """具名唯一约束缺失必须拒绝；同时验证实际的 CHECK 表达式不会被误判成 UNIQUE。"""
    expected = _structure_from(
        [
            "CREATE TABLE public.demo_node (",
            "    id text NOT NULL,",
            "    name text NOT NULL,",
            "    CONSTRAINT uq_demo_node_name UNIQUE (name)",
            ");",
            "ALTER TABLE ONLY public.demo_node ADD CONSTRAINT ck_demo_node_name "
            "CHECK ((name <> ''::text)) NOT VALID;",
        ]
    )
    actual = _columns_from(
        {("demo_node", "id"): ("text", True), ("demo_node", "name"): ("text", True)}
    )
    actual.constraints[("demo_node", "ck_demo_node_name")] = db_schema._ExpectedConstraint(
        kind="c", columns=(), reference=None, names=frozenset()
    )

    differences = db_schema.structure_differences(expected, actual)

    assert differences == ["缺少约束：demo_node.uq_demo_node_name（u）"]


def test_deep_structure_reports_missing_index() -> None:
    """索引缺失必须报；约束自带的索引（pg_constraint.conindid）由目录侧排除，不算差异。"""
    expected = _structure_from(
        [
            "CREATE TABLE public.demo_node (",
            "    id text NOT NULL,",
            "    code text NOT NULL",
            ");",
            "CREATE UNIQUE INDEX uq_demo_node_code ON public.demo_node USING btree (code);",
        ]
    )
    actual = _columns_from(
        {("demo_node", "id"): ("text", True), ("demo_node", "code"): ("text", True)}
    )

    differences = db_schema.structure_differences(expected, actual)

    assert differences == ["缺少索引：demo_node.uq_demo_node_code"]


def test_structure_keeps_replayable_clauses_for_repair() -> None:
    """内联约束/列必须留下可原样重放的片段：`CREATE TABLE IF NOT EXISTS` 对已存在的表是空操作，
    补建阶段只能靠这些片段把被 CASCADE 连带删除的外键补回来。"""
    expected = _structure_from(
        [
            "CREATE TABLE public.demo_node (",
            "    id text NOT NULL,",
            "    title character varying(128),",
            "    CONSTRAINT demo_node_pkey PRIMARY KEY (id),",
            "    CONSTRAINT demo_node_parent_fk FOREIGN KEY (id) REFERENCES public.demo_node(id)",
            ");",
            "CREATE UNIQUE INDEX uq_demo_node_title ON public.demo_node USING btree (title);",
            "ALTER TABLE public.demo_node ADD COLUMN note text;",
            "ALTER TABLE public.demo_node ADD CONSTRAINT ck_demo_note CHECK (note IS NOT NULL) NOT VALID;",
        ]
    )

    assert expected.clauses[("demo_node", "title")] == "ADD COLUMN title character varying(128)"
    assert expected.clauses[("demo_node", "note")] == "ADD COLUMN note text"
    assert (
        expected.clauses[("demo_node", "demo_node_pkey")]
        == "ADD CONSTRAINT demo_node_pkey PRIMARY KEY (id)"
    )
    assert expected.clauses[("demo_node", "demo_node_parent_fk")].startswith(
        "ADD CONSTRAINT demo_node_parent_fk FOREIGN KEY (id) REFERENCES public.demo_node(id)"
    )
    assert (
        expected.clauses[("demo_node", "ck_demo_note")]
        == "ADD CONSTRAINT ck_demo_note CHECK (note IS NOT NULL) NOT VALID"
    )
    assert expected.clauses[("demo_node", "uq_demo_node_title")].startswith(
        "CREATE UNIQUE INDEX uq_demo_node_title ON public.demo_node"
    )


def test_structure_clauses_follow_drop_and_rename() -> None:
    """先建后删/改名后，可重放片段要同步消失或改名，避免补建出 manifest 已不存在的对象。"""
    expected = _structure_from(
        [
            "CREATE TABLE public.demo_tmp (",
            "    id text NOT NULL,",
            "    legacy text,",
            "    CONSTRAINT demo_tmp_pkey PRIMARY KEY (id),",
            "    CONSTRAINT ck_demo_tmp_legacy CHECK (legacy IS NOT NULL)",
            ");",
            "ALTER TABLE public.demo_tmp RENAME COLUMN legacy TO renamed;",
            "DROP TABLE public.demo_tmp;",
            "CREATE TABLE public.demo_keep (id text NOT NULL);",
            "ALTER TABLE public.demo_keep ADD COLUMN keep_me text;",
            "ALTER TABLE public.demo_keep DROP COLUMN id;",
        ]
    )

    assert not [key for key in expected.clauses if key[0] == "demo_tmp"]
    assert ("demo_keep", "id") not in expected.clauses
    assert expected.clauses[("demo_keep", "keep_me")] == "ADD COLUMN keep_me text"
