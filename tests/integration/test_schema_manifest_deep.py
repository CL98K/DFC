"""D3 真库用例：语义投影稳定、注释不入摘要、授权/DDL 漂移被深检拦截。

使用 `tests/conftest.py` 的 `migrated_dsn`（会话级建库 + apply_schema），
因此这里测试的是真实 `base.sql` + `delta.sql` 结构，而不是伪造行集合。
所有写操作都在事务内完成并 rollback，测试库恢复原状。
"""

from __future__ import annotations

import psycopg
import pytest

from dfc.store import manifest_projection as mp
from dfc.store import schema as db_schema


def test_projection_is_stable_and_digest_is_jcs(migrated_dsn: str) -> None:
    with psycopg.connect(migrated_dsn) as conn:
        first = mp.project_manifest(conn)
        second = mp.project_manifest(conn)
        assert first == second
        assert mp.digest_of(first) == mp.manifest_digest(conn)
        assert mp.manifest_differences(first, first) == []
        assert first["format"] == "dfc-schema-manifest-v1"
        assert first["schema"] == "public"
        # 真实结构必须包含表/索引/函数三类对象，否则投影已失真。
        kinds = {obj["kind"] for obj in first["objects"]}
        assert {"table", "sequence", "function"} <= kinds


def test_comment_does_not_change_digest(migrated_dsn: str) -> None:
    with psycopg.connect(migrated_dsn) as conn:
        base = mp.manifest_digest(conn)
        with conn.cursor() as cur:
            cur.execute("COMMENT ON TABLE public.dfc_alert IS 't131 注释探针'")
            cur.execute("COMMENT ON COLUMN public.dfc_alert.ts IS '列注释探针'")
        assert mp.manifest_digest(conn) == base
        with conn.cursor() as cur:
            cur.execute("COMMENT ON TABLE public.dfc_alert IS NULL")
            cur.execute("COMMENT ON COLUMN public.dfc_alert.ts IS NULL")
        assert mp.manifest_digest(conn) == base
        conn.rollback()


def test_acl_change_changes_digest_and_is_reported(migrated_dsn: str) -> None:
    with psycopg.connect(migrated_dsn) as conn:
        base = mp.project_manifest(conn)
        with conn.cursor() as cur:
            cur.execute("GRANT SELECT, DELETE ON public.dfc_alert TO dfc_monitor")
        after = mp.project_manifest(conn)
        assert mp.digest_of(after) != mp.digest_of(base)
        differences = mp.manifest_differences(base, after)
        assert differences
        assert any("definition.acl" in item for item in differences)
        conn.rollback()
        assert mp.manifest_digest(conn) == mp.digest_of(base)


def test_deep_check_accepts_trusted_projection_and_blocks_drift(
    migrated_dsn: str,
) -> None:
    with psycopg.connect(migrated_dsn) as conn:
        trusted = mp.project_manifest(conn)
        registered = db_schema.manifest_checksum()
        assert (
            db_schema.check_manifest(registered, conn=conn, manifest=trusted)
            == registered
        )
        with conn.cursor() as cur:
            cur.execute("ALTER TABLE public.dfc_alert ADD COLUMN t131_probe text")
        with pytest.raises(db_schema.SchemaError, match="语义投影"):
            db_schema.check_manifest(registered, conn=conn, manifest=trusted)
        conn.rollback()


def test_deep_check_blocks_without_trusted_manifest(migrated_dsn: str) -> None:
    with psycopg.connect(migrated_dsn) as conn:
        registered = db_schema.manifest_checksum()
        with pytest.raises(db_schema.SchemaError, match="缺少可信 manifest"):
            db_schema.check_manifest(registered, conn=conn)
        # 摘要字符串同样可作为可信值：取当前投影摘要应通过。
        assert (
            db_schema.check_manifest(
                registered, conn=conn, manifest=mp.manifest_digest(conn)
            )
            == registered
        )
