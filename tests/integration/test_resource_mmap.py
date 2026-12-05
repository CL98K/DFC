"""只读 mmap 资源物化（D-160）集成测试：真实 PostgreSQL + 真实落盘 + 真实子进程。

单元测试（`tests/unit/test_resource_materialize.py`）验的是产物格式、索引、摘要与
注册表语义；本文件验的是**接线**：从 `dfc_resource_version` 读出的真实 payload 能否
经 `resource_store.materialize_version()` 变成可被别的进程映射的只读文件，以及在
版本被 pin、指纹不符、版本不存在这些边界上是否 fail closed。

覆盖（对应任务验收项）：
1. 真实落盘 + 只读可证（权限位无写位、追加写被拒）+ 随机访问第 N 行与全量扫描一致；
2. pin 期间生成新版本产物**不替换**旧产物，旧句柄在新产物就绪后仍可读；
3. 坏 payload（指纹不符）fail closed：`common.internal_error` + 脱敏文案，不落半成品；
   版本不存在：`resource.version_not_found`（404 语义），同样不留文件；
4. 独立 `python -c` 进程能打开同一产物并读到同样的行数与首行。

契约依据：
- `数织云DFC架构设计.md:270`（§3.2.4）父进程校验 SHA-256 后**原子**生成只读 mmap，
  子进程只映射并通过读接口访问；校验失败不得改用最新版本；
- `:226-231`（§3.2.1）按版本生成只读 mmap 快照 + 查找索引，step 只读映射所需列与页；
- `:573`/`:926` 仍有消费者或 pin 时不得回收资料 → 产物文件名带版本与摘要，
  新版本只新增文件，绝不覆盖旧版本。
"""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys

import pytest

import support

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.runtime.resources import codec
from dfc.runtime.resources import materialize as mat
from dfc.runtime.resources import store as resource_store
from dfc.store.pg import Database

ROWS = [
    {"id": 1, "name": "甲", "score": 90.5},
    {"id": 2, "name": "乙", "score": 91.25},
    {"id": 3, "name": None, "score": 0},
    {"id": 4, "name": "丁", "score": -1.5},
]


# --------------------------------------------------------------------------- #
# 运行器与种子（同 test_resource_update_advance.py 的落库方式）
# --------------------------------------------------------------------------- #
def _run(api_db, scenario) -> None:
    async def _main() -> None:
        db = Database(api_db, name="dfc-test-mmap", min_size=1, max_size=2)
        await db.open()
        try:
            await scenario(db)
        finally:
            await db.close()

    support.run(_main)


async def _seed_resource(db: Database, resource_id: str) -> list[str]:
    """落一个资源 + 两个真实版本（payload 由 codec.pack 生成，摘要与登记一致）。"""
    # `dfc_resource.created_by` 外键指向 `dfc_user(id)`，不是账号名
    created_by = await db.fetch_value(
        "SELECT id FROM dfc_user WHERE account = %s", (support.ADMIN_ACCOUNT,)
    )
    assert created_by is not None
    await db.execute(
        "INSERT INTO dfc_resource (id, name, source_kind, source_revision, created_by, created_at,"
        " current_version_id, workspace_id, category_id) VALUES (%s, %s, %s, 1, %s, %s, %s, %s, 'cat_test')",
        (
            resource_id,
            f"资源-{resource_id}",
            "upload",
            created_by,
            timeutil.fmt(),
            None,
            "ws_test",
        ),
    )
    version_ids: list[str] = []
    for index, rows in enumerate((ROWS, ROWS[:2]), start=1):
        version_id = f"{resource_id}-v{index}"
        snapshot = codec.pack(rows)
        await db.execute(
            "INSERT INTO dfc_resource_version (id, resource_id, version_no, payload, sha256,"
            " size_bytes, row_count, columns, created_by, created_at)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                version_id,
                resource_id,
                index,
                snapshot.payload,
                snapshot.sha256,
                snapshot.size_bytes,
                snapshot.row_count,
                json.dumps(list(snapshot.columns), ensure_ascii=False),
                created_by,
                timeutil.fmt(),
            ),
        )
        version_ids.append(version_id)
    await db.execute(
        "UPDATE dfc_resource SET current_version_id = %s WHERE id = %s",
        (version_ids[-1], resource_id),
    )
    return version_ids


def _assert_readonly(path: str) -> None:
    mode = stat.S_IMODE(os.stat(path).st_mode)
    assert mode & 0o222 == 0, f"产物不该有写位，实际 {oct(mode)}"
    with pytest.raises(PermissionError):
        open(path, "ab").close()


# --------------------------------------------------------------------------- #
# 1. 真实落盘 + 只读 + 随机访问一致
# --------------------------------------------------------------------------- #
def test_materialize_version_from_database_is_readonly_and_random_accessible(api_db, tmp_path):
    resource_id = "r-mmap-1"

    async def scenario(db: Database) -> None:
        versions = await _seed_resource(db, resource_id)
        handle = await resource_store.materialize_version(
            db, resource_id, version_id=versions[0], directory=str(tmp_path), keep=True
        )
        try:
            assert os.path.exists(handle.mmap_path)
            assert os.path.dirname(handle.mmap_path) == str(tmp_path)
            assert handle.row_count == len(ROWS)
            assert handle.digest == codec.digest(codec.pack(ROWS).payload)
            assert list(handle.columns) == ["id", "name", "score"]
            _assert_readonly(handle.mmap_path)

            # 随机访问 vs 全量扫描必须一致（索引是权威，不能只靠顺序读）
            sequential = list(handle.iter_rows())
            assert sequential == ROWS
            for index in range(len(ROWS)):
                assert handle.read_row(index) == ROWS[index]
            assert handle.read_row(-1) == ROWS[-1]
            with pytest.raises(IndexError):
                handle.read_row(len(ROWS))
        finally:
            mat.release_artifact(handle.mmap_path)
            handle.close()

        # close 后未保留的产物即时回收，目录里不留临时文件（§3.2.3：确认无引用后清理）
        assert not os.path.exists(handle.mmap_path)
        assert [p.name for p in tmp_path.iterdir() if p.name != "import-scratch"] == []

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 2. pin 期间不替换：新版本只新增产物，旧产物与旧句柄都还在
# --------------------------------------------------------------------------- #
def test_pinned_version_artifact_is_not_replaced_by_new_version(api_db, tmp_path):
    resource_id = "r-mmap-2"

    async def scenario(db: Database) -> None:
        versions = await _seed_resource(db, resource_id)
        await db.execute(
            "INSERT INTO dfc_resource_version_pin"
            " (resource_id, version_id, pin_kind, holder_id) VALUES (%s, %s, %s, %s)",
            (resource_id, versions[0], "execution", "exec-1"),
        )
        assert (await resource_store.pins_of(db, resource_id, version_id=versions[0]))[
            "execution"
        ] == 1

        first = await resource_store.materialize_version(
            db, resource_id, version_id=versions[0], directory=str(tmp_path), keep=True
        )
        try:
            first_path = first.mmap_path
            before = os.stat(first_path)
            assert first.row_count == len(ROWS)

            async def _materialize_new() -> str:
                second = await resource_store.materialize_version(
                    db, resource_id, version_id=versions[1], directory=str(tmp_path), keep=True
                )
                try:
                    return second.mmap_path
                finally:
                    second.close()

            second_path = await _materialize_new()
            assert second_path != first_path
            # 旧产物字节未被改写（inode/mtime 不变），旧句柄在 close 前仍可读
            after = os.stat(first_path)
            assert (after.st_ino, after.st_mtime_ns) == (before.st_ino, before.st_mtime_ns)
            assert first.read_row(0) == ROWS[0]
            assert not first.closed

            # 新版本产物内容正确且旧索引未被污染
            reopened = mat.open_artifact(second_path)
            try:
                assert reopened.row_count == 2
                assert list(reopened.iter_rows()) == ROWS[:2]
            finally:
                mat.release_artifact(second_path)
                reopened.close()
        finally:
            mat.release_artifact(first.mmap_path)
            first.close()

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 3. fail closed：坏 payload / 版本不存在
# --------------------------------------------------------------------------- #
def test_bad_payload_and_missing_version_fail_closed(api_db, tmp_path):
    resource_id = "r-mmap-3"
    corrupted_id = "r-mmap-3-bad"

    async def scenario(db: Database) -> None:
        versions = await _seed_resource(db, resource_id)
        admin_id = await db.fetch_value(
            "SELECT id FROM dfc_user WHERE account = %s", (support.ADMIN_ACCOUNT,)
        )
        snapshot = codec.pack(ROWS)
        await db.execute(
            "INSERT INTO dfc_resource (id, name, source_kind, source_revision, created_by, created_at,"
            " current_version_id, workspace_id, category_id) VALUES (%s, %s, %s, 1, %s, %s, %s, %s, 'cat_test')",
            (corrupted_id, "坏资源", "upload", admin_id, timeutil.fmt(), None, "ws_test"),
        )
        # 登记摘要与真实 payload 不符：模拟损坏的版本材料
        await db.execute(
            "INSERT INTO dfc_resource_version (id, resource_id, version_no, payload, sha256,"
            " size_bytes, row_count, columns, created_by, created_at)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                f"{corrupted_id}-v1",
                corrupted_id,
                1,
                snapshot.payload,
                "0" * 64,
                snapshot.size_bytes,
                snapshot.row_count,
                json.dumps(list(snapshot.columns), ensure_ascii=False),
                admin_id,
                timeutil.fmt(),
            ),
        )

        with pytest.raises(ApiError) as bad:
            await resource_store.materialize_version(
                db, corrupted_id, version_id=f"{corrupted_id}-v1", directory=str(tmp_path)
            )
        assert bad.value.err == "common.internal_error"
        # 文案脱敏：不出现摘要值、字节数、绝对路径或异常类名
        assert "校验未通过" in (bad.value.message or "")
        for forbidden in (str(tmp_path), "0" * 64, "ResourceError", "Traceback"):
            assert forbidden not in (bad.value.message or "")

        with pytest.raises(ApiError) as missing:
            await resource_store.materialize_version(
                db, resource_id, version_id="不存在的版本", directory=str(tmp_path)
            )
        assert missing.value.err == "resource.version_not_found"

        # 失败路径不得留下半成品（§3.2.3：未完成 staging 不发布为可用版本）
        assert [p.name for p in tmp_path.iterdir() if p.name != "import-scratch"] == []
        assert versions  # 种子正常，否则上面的断言没有意义

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 4. 独立进程只读映射同一产物
# --------------------------------------------------------------------------- #
def test_independent_process_reads_same_artifact(api_db, tmp_path):
    resource_id = "r-mmap-4"
    repo_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    script = (
        "import sys\n"
        "from dfc.runtime.resources import open_artifact\n"
        "handle = open_artifact(sys.argv[1], keep=True)\n"
        "try:\n"
        "    print(handle.row_count)\n"
        "    print(sum(1 for _ in handle.iter_rows()))\n"
        "    print(handle.read_row(0)['id'])\n"
        "    print(handle.columns[0])\n"
        "finally:\n"
        "    handle.close()\n"
    )

    async def scenario(db: Database) -> None:
        versions = await _seed_resource(db, resource_id)
        handle = await resource_store.materialize_version(
            db, resource_id, version_id=versions[0], directory=str(tmp_path), keep=True
        )
        try:
            env = dict(os.environ)
            env["PYTHONPATH"] = os.pathsep.join(
                [repo_root] + [part for part in (env.get("PYTHONPATH") or "").split(os.pathsep) if part]
            )
            completed = subprocess.run(
                [sys.executable, "-c", script, handle.mmap_path],
                cwd=repo_root,
                env=env,
                capture_output=True,
                text=True,
                timeout=120,
            )
            assert completed.returncode == 0, completed.stderr
            lines = completed.stdout.strip().splitlines()
            assert lines == [str(len(ROWS)), str(len(ROWS)), str(ROWS[0]["id"]), "id"]
            # 子进程只读映射，产物在父进程里依旧可读且未被删除
            assert handle.read_row(0) == ROWS[0]
            assert os.path.exists(handle.mmap_path)
        finally:
            mat.release_artifact(handle.mmap_path)
            handle.close()

    _run(api_db, scenario)
