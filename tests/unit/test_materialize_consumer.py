"""执行期只读资源输入的消费者链路（D-160）。

链路三段，各自在这里都有断言：

1. **谁物化**：父进程 `dfc.runtime.resources.execution_inputs.ensure_lease_inputs`
   按 `dfc_execution_resource_scope.active_resource_set_id` 指向那一版 `members`
   （冻结版本，不是 `dfc_resource.current_version_id`）逐条 `materialize_version`，
   再原子写一份清单。
2. **谁映射**：子进程 `dfc.runtime.step.resource_input.open_step_inputs` 读同一份清单，
   逐条 `open_artifact(..., verify=True)` 拿 `mmap.ACCESS_READ` 只读句柄。
3. **谁校验**：`open_artifact` 复核索引摘要与行区摘要（改一字节即失败），
   `resource_input._verify` 再复核清单声明的摘要/版本/行数/列。

热更新边界也用真实数据证：指针切到新资源集只影响**新 attempt**（新清单），
旧 attempt 的清单与已打开句柄仍读旧版本。

用真实 PostgreSQL（`api_db`）：`dfc_resource_version.payload` 是 BYTEA，
`dfc_execution_resource_set.members` 是 JSONB，靠假对象测不出这段链路。
"""

from __future__ import annotations

import hashlib
import json
import os
import stat

import pytest

import support

from dfc.common import jsonx, timeutil
from dfc.common.errors import ApiError
from dfc.runtime.resources import codec, execution_inputs
from dfc.runtime.step.plan import StepPlan
from dfc.runtime.step.resource_input import open_step_inputs
from dfc.store.pg import Database

ROWS_V1 = [
    {"order_id": "A-1", "amount": 1.5},
    {"order_id": "A-2", "amount": 2.5},
    {"order_id": "A-3", "amount": 3.5},
]
ROWS_V2 = [
    {"order_id": "B-1", "amount": 9.0},
    {"order_id": "B-2", "amount": 8.0},
]
COLUMNS = ("order_id", "amount")

#: 冻结成员的 `schema_sha256` 口径（`dfc/services/exec/resource_update.py::_binding_member`）：
#: `canonical_digest({"columns": 版本行 columns})`。父进程现在会复核它，写死假值会被拒。
SCHEMA_DIGEST = jsonx.canonical_digest({"columns": list(COLUMNS)})


# --------------------------------------------------------------------------- #
# 造数与驱动
# --------------------------------------------------------------------------- #
def _digest(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _payload(rows: list[dict]) -> bytes:
    return codec.encode(rows)


async def _scenario(dsn: str, body):
    db = Database(dsn, name="dfc-test-materialize-consumer", min_size=1, max_size=2)
    await db.open()
    try:
        return await body(db)
    finally:
        await db.close()


def _run(dsn: str, body) -> None:
    support.run(lambda: _scenario(dsn, body))


async def _admin_id(db: Database) -> str:
    value = await db.fetch_value("SELECT id FROM dfc_user WHERE account = %s", (support.ADMIN_ACCOUNT,))
    assert value, "引导超管必须存在（api_db 已 bootstrap）"
    return str(value)


async def _seed_execution(db: Database, execution_id: str) -> None:
    await db.execute(
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind, trace_id,"
        " started_at, blocks_total, blocks_done, rows_total, steps_done, steps_total,"
        " created_by, flow_owner, recovery_state, workspace_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            "flow_mat",
            "r1",
            f"run_{execution_id}",
            "running",
            "manual",
            "t" * 32,
            timeutil.utcnow(),
            4,
            1,
            10,
            0,
            2,
            "alice",
            "alice",
            "ready",
            "ws_test",
        ),
    )


async def _seed_version(
    db: Database,
    resource_id: str,
    version_id: str,
    rows: list[dict],
    *,
    version_no: int = 1,
) -> tuple[str, int, int]:
    """资源 + 一个不可变版本；返回 `(sha256, size_bytes, row_count)`。"""
    payload = _payload(rows)
    sha = _digest(payload)
    owner = await _admin_id(db)
    if version_no == 1:
        await db.execute(
            "INSERT INTO dfc_resource (id, name, source_kind, source_revision, created_by, created_at,"
            " current_version_id, workspace_id, category_id)"
            " VALUES (%s, %s, %s, 1, %s, %s, %s, %s, %s)",
            (
                resource_id,
                f"资源-{resource_id}",
                "upload",
                owner,
                timeutil.utcnow(),
                None,
                "ws_test",
                "cat_test",
            ),
        )
    await db.execute(
        "INSERT INTO dfc_resource_version (id, resource_id, version_no, payload, sha256,"
        " size_bytes, row_count, columns, created_by, created_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            version_id,
            resource_id,
            version_no,
            payload,
            sha,
            len(payload),
            len(rows),
            json.dumps(list(COLUMNS)),
            owner,
            timeutil.utcnow(),
        ),
    )
    await db.execute(
        "UPDATE dfc_resource SET current_version_id = %s WHERE id = %s", (version_id, resource_id)
    )
    return sha, len(payload), len(rows)


def _member(binding_id: str, resource_id: str, version_id: str, sha256: str) -> dict:
    return {
        "binding_id": binding_id,
        "resource_id": resource_id,
        "version_id": version_id,
        "payload_sha256": sha256,
        "schema_sha256": SCHEMA_DIGEST,
        "index_spec_sha256": "i" * 64,
    }


async def _seed_set(
    db: Database,
    execution_id: str,
    step_id: str,
    set_id: str,
    members: list[dict],
    *,
    scope: bool = True,
    active_set_id: str | None = None,
) -> None:
    # 生产侧 `manifest_sha256` 是 members 的规范摘要（`resource_update.py:2458` 附近
    # 用 `jsonx.canonical_digest(members)`）；子进程的 A18 fencing 会校验它是 64 位
    # 小写十六进制，所以这里也必须用同一种摘要，不能再用 `m-<set_id>` 的占位串。
    manifest_sha256 = jsonx.canonical_digest(members)
    await db.execute(
        "INSERT INTO dfc_execution_resource_set (id, execution_id, step_id, members,"
        " manifest_sha256, created_at) VALUES (%s, %s, %s, %s::jsonb, %s, %s)",
        (set_id, execution_id, step_id, json.dumps(members), manifest_sha256, timeutil.utcnow()),
    )
    if scope:
        await db.execute(
            "INSERT INTO dfc_execution_resource_scope (execution_id, step_id,"
            " initial_resource_set_id, active_resource_set_id, revision)"
            " VALUES (%s, %s, %s, %s, %s)",
            (execution_id, step_id, set_id, active_set_id or set_id, 1),
        )


def _plan(execution_id: str, step_id: str, *, attempt: int = 1, epoch: int = 1) -> StepPlan:
    return StepPlan(execution_id=execution_id, step_id=step_id, attempt=attempt, epoch=epoch)


# --------------------------------------------------------------------------- #
# 1) 父进程物化 + 子进程只读映射
# --------------------------------------------------------------------------- #
def test_ensure_lease_inputs_materializes_frozen_version(api_db, tmp_path) -> None:
    directory = str(tmp_path / "mmap")
    os.makedirs(directory, exist_ok=True)

    async def body(db: Database) -> None:
        await _seed_execution(db, "exec-mat-1")
        sha, _, _ = await _seed_version(db, "res-mat-1", "ver-mat-1", ROWS_V1)
        await _seed_set(db, "exec-mat-1", "step-a", "set-mat-1", [_member("in_orders", "res-mat-1", "ver-mat-1", sha)])

        result = await execution_inputs.ensure_lease_inputs(
            db, execution_id="exec-mat-1", step_id="step-a", attempt=1, epoch=1,
            directory=directory, sweep=False,
        )
        assert result["status"] == "prepared"
        assert result["inputs"] == 1
        assert result["resource_set_id"] == "set-mat-1"
        assert os.path.exists(result["path"])

        inputs = open_step_inputs(_plan("exec-mat-1", "step-a"), directory=directory)
        try:
            assert inputs.found is True
            assert inputs.binding_ids == ("in_orders",)
            assert inputs.resource_set_id == "set-mat-1"
            assert inputs.manifest_sha256 == jsonx.canonical_digest(
                [_member("in_orders", "res-mat-1", "ver-mat-1", sha)]
            )
            assert inputs.row_count == len(ROWS_V1)
            assert inputs.handle_for("in_orders").columns == COLUMNS
            assert inputs.handle_for("in_orders").digest == sha
            assert inputs.handle_for("in_orders").mmap_path == os.path.abspath(
                execution_inputs.StepInputManifest.load(result["path"]).entries[0].path
            )
            # 随机访问与全量扫描一致
            assert inputs.handle_for("in_orders").read_row(1) == ROWS_V1[1]
            assert list(inputs.iter_rows("in_orders")) == ROWS_V1
        finally:
            inputs.close()

    _run(api_db, body)


def test_second_call_reuses_manifest_and_artifact(api_db, tmp_path) -> None:
    directory = str(tmp_path / "mmap")
    os.makedirs(directory, exist_ok=True)

    async def body(db: Database) -> None:
        await _seed_execution(db, "exec-mat-2")
        sha, _, _ = await _seed_version(db, "res-mat-2", "ver-mat-2", ROWS_V1)
        await _seed_set(db, "exec-mat-2", "step-a", "set-mat-2", [_member("in_a", "res-mat-2", "ver-mat-2", sha)])

        first = await execution_inputs.ensure_lease_inputs(
            db, execution_id="exec-mat-2", step_id="step-a", attempt=1, epoch=1,
            directory=directory, sweep=False,
        )
        manifest = execution_inputs.StepInputManifest.load(first["path"])
        artifact = manifest.entries[0].path
        before = (os.stat(first["path"]).st_mtime_ns, os.stat(artifact).st_mtime_ns)

        second = await execution_inputs.ensure_lease_inputs(
            db, execution_id="exec-mat-2", step_id="step-a", attempt=1, epoch=1,
            directory=directory, sweep=False,
        )
        after = (os.stat(second["path"]).st_mtime_ns, os.stat(artifact).st_mtime_ns)
        assert second["status"] == "reused"
        assert second["path"] == first["path"]
        assert before == after, "已就绪的清单与产物不得被重写"

    _run(api_db, body)


# --------------------------------------------------------------------------- #
# 2) fail closed：摘要不符 / 产物被改 / 毒清单
# --------------------------------------------------------------------------- #
def test_frozen_digest_mismatch_fails_closed(api_db, tmp_path) -> None:
    directory = str(tmp_path / "mmap")
    os.makedirs(directory, exist_ok=True)

    async def body(db: Database) -> None:
        await _seed_execution(db, "exec-mat-3")
        await _seed_version(db, "res-mat-3", "ver-mat-3", ROWS_V1)
        wrong = "0" * 64
        await _seed_set(db, "exec-mat-3", "step-a", "set-mat-3", [_member("in_a", "res-mat-3", "ver-mat-3", wrong)])

        with pytest.raises(ApiError) as excinfo:
            await execution_inputs.ensure_lease_inputs(
                db, execution_id="exec-mat-3", step_id="step-a", attempt=1, epoch=1,
                directory=directory, sweep=False,
            )
        assert excinfo.value.err == "common.internal_error"
        assert "不一致" in excinfo.value.message

        # 失败痕迹必须落成毒清单：子进程看到就失败，不会当成「没有资源输入」继续跑
        path = execution_inputs.manifest_path(
            execution_id="exec-mat-3", step_id="step-a", attempt=1, epoch=1, directory=directory
        )
        poison = execution_inputs.StepInputManifest.load(path)
        assert poison.ok is False
        assert poison.entries == ()
        with pytest.raises(ApiError) as child:
            open_step_inputs(_plan("exec-mat-3", "step-a"), directory=directory)
        assert child.value.err == "common.internal_error"
        assert "没有准备好" in child.value.message

    _run(api_db, body)


def test_frozen_schema_mismatch_fails_closed(api_db, tmp_path) -> None:
    """冻结成员的结构摘要与版本行 `columns` 不一致时也要拒绝（不是只有 payload 摘要才校验）。

    `schema_sha256` 是 `resource_update._binding_member` 冻结下来的结构指纹；版本行的
    `columns` 一旦被改写（换了列/换了类型描述），结构摘要就对不上，此时不能拿旧产物顶替。
    """
    directory = str(tmp_path / "mmap")
    os.makedirs(directory, exist_ok=True)

    async def body(db: Database) -> None:
        await _seed_execution(db, "exec-mat-schema")
        sha, _, _ = await _seed_version(db, "res-mat-schema", "ver-mat-schema", ROWS_V1)
        member = _member("in_a", "res-mat-schema", "ver-mat-schema", sha)
        member["schema_sha256"] = "1" * 64
        await _seed_set(db, "exec-mat-schema", "step-a", "set-mat-schema", [member])

        with pytest.raises(ApiError) as excinfo:
            await execution_inputs.ensure_lease_inputs(
                db, execution_id="exec-mat-schema", step_id="step-a", attempt=1, epoch=1,
                directory=directory, sweep=False,
            )
        assert excinfo.value.err == "common.internal_error"
        assert "结构摘要" in excinfo.value.message

        path = execution_inputs.manifest_path(
            execution_id="exec-mat-schema", step_id="step-a", attempt=1, epoch=1,
            directory=directory,
        )
        assert execution_inputs.StepInputManifest.load(path).ok is False

        # 同口径的正确摘要照常通过：证明上面失败的原因确实是摘要不符，而不是这段检查永远失败
        fixed = dict(member)
        fixed["schema_sha256"] = SCHEMA_DIGEST
        await _seed_set(db, "exec-mat-schema", "step-a", "set-mat-schema-ok", [fixed], scope=False)
        # 指针切到「结构摘要正确」的那一版资源集，才轮到 attempt=2 去物化
        await db.execute(
            "UPDATE dfc_execution_resource_scope SET active_resource_set_id = %s,"
            " revision = revision + 1 WHERE execution_id = %s AND step_id = %s",
            ("set-mat-schema-ok", "exec-mat-schema", "step-a"),
        )
        result = await execution_inputs.ensure_lease_inputs(
            db, execution_id="exec-mat-schema", step_id="step-a", attempt=2, epoch=1,
            directory=directory, sweep=False,
        )
        assert result["status"] == "prepared"

    _run(api_db, body)



def test_tampered_artifact_is_rejected(api_db, tmp_path) -> None:
    directory = str(tmp_path / "mmap")
    os.makedirs(directory, exist_ok=True)

    async def body(db: Database) -> None:
        await _seed_execution(db, "exec-mat-4")
        sha, _, _ = await _seed_version(db, "res-mat-4", "ver-mat-4", ROWS_V1)
        await _seed_set(db, "exec-mat-4", "step-a", "set-mat-4", [_member("in_a", "res-mat-4", "ver-mat-4", sha)])
        result = await execution_inputs.ensure_lease_inputs(
            db, execution_id="exec-mat-4", step_id="step-a", attempt=1, epoch=1,
            directory=directory, sweep=False,
        )
        artifact = execution_inputs.StepInputManifest.load(result["path"]).entries[0].path

        # 产物目录合同（DFCMATL2）：`rows/offsets/meta/manifest` 分文件、目录只读。
        # 翻转行区最后一个字节（直接写 0 可能恰好与原字节相同，验不出篡改）。
        rows_path = os.path.join(artifact, "rows.bin")
        os.chmod(rows_path, 0o666)
        with open(rows_path, "r+b") as handle:
            handle.seek(-1, os.SEEK_END)
            original = handle.read(1)
            handle.seek(-1, os.SEEK_END)
            handle.write(bytes([original[0] ^ 0xFF]))
        os.chmod(rows_path, 0o444)

        with pytest.raises(ApiError) as excinfo:
            open_step_inputs(_plan("exec-mat-4", "step-a"), directory=directory)
        assert excinfo.value.err == "common.internal_error"
        assert "校验未通过" in excinfo.value.message

    _run(api_db, body)


# --------------------------------------------------------------------------- #
# 3) 只读语义
# --------------------------------------------------------------------------- #
def test_artifact_is_readonly(api_db, tmp_path) -> None:
    directory = str(tmp_path / "mmap")
    os.makedirs(directory, exist_ok=True)

    async def body(db: Database) -> None:
        await _seed_execution(db, "exec-mat-5")
        sha, _, _ = await _seed_version(db, "res-mat-5", "ver-mat-5", ROWS_V1)
        await _seed_set(db, "exec-mat-5", "step-a", "set-mat-5", [_member("in_a", "res-mat-5", "ver-mat-5", sha)])
        await execution_inputs.ensure_lease_inputs(
            db, execution_id="exec-mat-5", step_id="step-a", attempt=1, epoch=1,
            directory=directory, sweep=False,
        )

        inputs = open_step_inputs(_plan("exec-mat-5", "step-a"), directory=directory)
        try:
            handle = inputs.handle_for("in_a")
            mode = os.stat(handle.mmap_path).st_mode
            assert mode & stat.S_IWRITE == 0, "产物必须落成只读文件"
            # 映射本身也是只读的：往 mmap 里写必须报错
            with pytest.raises(TypeError):
                handle._mm[0:1] = b"\x00"  # noqa: SLF001 - 只读语义只能直接摸映射
            # 文件系统层面也拒绝写
            with pytest.raises((PermissionError, OSError)):
                with open(handle.mmap_path, "r+b"):
                    pass
            assert handle.read_row(0) == ROWS_V1[0]
        finally:
            inputs.close()

    _run(api_db, body)


# --------------------------------------------------------------------------- #
# 4) 热更新边界：指针切换只影响新 attempt
# --------------------------------------------------------------------------- #
def test_version_switch_affects_only_new_attempt(api_db, tmp_path) -> None:
    directory = str(tmp_path / "mmap")
    os.makedirs(directory, exist_ok=True)

    async def body(db: Database) -> None:
        await _seed_execution(db, "exec-mat-6")
        sha_v1, _, _ = await _seed_version(db, "res-mat-6", "ver-mat-6a", ROWS_V1, version_no=1)
        sha_v2, _, _ = await _seed_version(db, "res-mat-6", "ver-mat-6b", ROWS_V2, version_no=2)
        await _seed_set(
            db, "exec-mat-6", "step-a", "set-mat-6a", [_member("in_a", "res-mat-6", "ver-mat-6a", sha_v1)]
        )
        await execution_inputs.ensure_lease_inputs(
            db, execution_id="exec-mat-6", step_id="step-a", attempt=1, epoch=1,
            directory=directory, sweep=False,
        )
        first = open_step_inputs(_plan("exec-mat-6", "step-a", attempt=1), directory=directory)
        try:
            # 指针切到新资源集（真实链路里由 adopt_input 改 active_resource_set_id）
            await _seed_set(
                db,
                "exec-mat-6",
                "step-a",
                "set-mat-6b",
                [_member("in_a", "res-mat-6", "ver-mat-6b", sha_v2)],
                scope=False,
            )
            await db.execute(
                "UPDATE dfc_execution_resource_scope SET active_resource_set_id = %s,"
                " revision = revision + 1 WHERE execution_id = %s AND step_id = %s",
                ("set-mat-6b", "exec-mat-6", "step-a"),
            )
            await execution_inputs.ensure_lease_inputs(
                db, execution_id="exec-mat-6", step_id="step-a", attempt=2, epoch=1,
                directory=directory, sweep=False,
            )
            second = open_step_inputs(_plan("exec-mat-6", "step-a", attempt=2), directory=directory)
            try:
                assert second.resource_set_id == "set-mat-6b"
                assert second.handle_for("in_a").version_id == "ver-mat-6b"
                assert list(second.iter_rows("in_a")) == ROWS_V2
                # 旧 attempt 的句柄仍读旧版本（映射的是旧文件，不随指针变）
                assert first.resource_set_id == "set-mat-6a"
                assert first.handle_for("in_a").version_id == "ver-mat-6a"
                assert list(first.iter_rows("in_a")) == ROWS_V1
                # 两份清单并存，各自指向各的版本
                old = execution_inputs.StepInputManifest.load(first.path)
                new = execution_inputs.StepInputManifest.load(second.path)
                assert old.entries[0].version_id == "ver-mat-6a"
                assert new.entries[0].version_id == "ver-mat-6b"
                assert old.entries[0].path != new.entries[0].path
                assert os.path.exists(old.entries[0].path)
            finally:
                second.close()
        finally:
            first.close()

    _run(api_db, body)


# --------------------------------------------------------------------------- #
# 5) 没有冻结资源 / 没有清单
# --------------------------------------------------------------------------- #
def test_scope_without_member_writes_explicit_empty_manifest(api_db, tmp_path) -> None:
    """没有资源集时也要写一份**显式空清单**（D-160 残留洞 2，task-85）。

    只有这样子进程才能区分「父进程判定过：本步骤没有资源输入」与「清单丢了」——
    前者可以跑，后者必须失败。
    """
    directory = str(tmp_path / "mmap")
    os.makedirs(directory, exist_ok=True)

    async def body(db: Database) -> None:
        await _seed_execution(db, "exec-mat-7")
        result = await execution_inputs.ensure_lease_inputs(
            db, execution_id="exec-mat-7", step_id="step-a", attempt=1, epoch=1,
            directory=directory, sweep=False,
        )
        assert result["status"] == "no_scope"
        assert result["inputs"] == 0
        assert result["ok"] is True
        # 清单真的落盘了，而且只有它一个文件（没物化任何产物）
        assert result["path"] == execution_inputs.manifest_path(
            execution_id="exec-mat-7", step_id="step-a", attempt=1, epoch=1,
            directory=directory,
        )
        assert os.listdir(directory) == [os.path.basename(result["path"])]
        manifest = execution_inputs.StepInputManifest.load(result["path"])
        assert manifest.ok is True
        assert manifest.entries == ()
        assert manifest.resource_set_id == ""

        # 清单在 ⇒ 子进程承认「本步骤确实没有输入」，且不靠文件名猜测
        plan = _plan("exec-mat-7", "step-a", attempt=1, epoch=1)
        plan.expect_inputs = True
        inputs = open_step_inputs(plan, directory=directory)
        try:
            assert inputs.found is True
            assert inputs.row_count == 0
            assert inputs.binding_ids == ()
        finally:
            inputs.close()

    _run(api_db, body)


def test_missing_manifest_is_empty_inputs(api_db, tmp_path) -> None:
    """旧计划（`expect_inputs` 为假）缺清单时维持「空输入」，兼容既有编排产物。"""

    async def body(db: Database) -> None:
        plan = _plan("exec-none", "step-x")
        assert plan.expect_inputs is False
        inputs = open_step_inputs(plan, directory=str(tmp_path))
        try:
            assert inputs.found is False
            assert len(inputs) == 0
            assert list(inputs.entries) == []
        finally:
            inputs.close()

    _run(api_db, body)


def test_missing_manifest_fails_when_expected(api_db, tmp_path) -> None:
    """父进程已声明本步骤需要资源输入，清单却不见了 ⇒ 失败，绝不当空输入跑（D-160 残留洞 2）。"""

    async def body(db: Database) -> None:
        plan = _plan("exec-none", "step-x")
        plan.expect_inputs = True
        with pytest.raises(ApiError) as excinfo:
            open_step_inputs(plan, directory=str(tmp_path))
        assert excinfo.value.err == "common.internal_error"
        assert "清单缺失" in excinfo.value.message

    _run(api_db, body)


def test_write_plan_stamps_expect_inputs(api_db, tmp_path) -> None:
    """`dispatch.write_plan` 落盘时按「清单是否已落盘」给计划盖章（编排侧不做判断）。"""
    from dfc.runtime.step.plan import TransformPlan
    from dfc.runtime.worker import dispatch

    def _staged(step_id: str) -> StepPlan:
        # 计划至少要有一段可做的事，`plan_from_dict` 才会接受（`load_plan` 走的就是它）
        return StepPlan(
            execution_id="exec-mat-8",
            step_id=step_id,
            attempt=1,
            epoch=1,
            transform=TransformPlan(
                execution_id="exec-mat-8", step_id=step_id, attempt=1, epoch=1
            ),
        )

    directory = str(tmp_path / "mmap")
    os.makedirs(directory, exist_ok=True)
    # 生产里两侧都从 `DFC_RESOURCE_MMAP_DIR` 取清单目录，所以盖章看的就是这份清单
    os.environ[execution_inputs.materialize_module.ENV_DIR] = directory
    try:

        async def body(db: Database) -> None:
            await _seed_execution(db, "exec-mat-8")
            plan = _staged("step-a")
            assert plan.expect_inputs is False
            # 先落清单，再写计划 ⇒ 盖章为真
            await execution_inputs.ensure_lease_inputs(
                db, execution_id="exec-mat-8", step_id="step-a", attempt=1, epoch=1,
                sweep=False,
            )
            path = str(tmp_path / "plan-8.json")
            dispatch.write_plan(path, plan)
            assert plan.expect_inputs is True
            # 落盘的 JSON 里带着它，读回来仍然是真
            assert dispatch.load_plan(path).expect_inputs is True

            # 反例：没有任何清单的步骤不能被盖章（否则子进程会守着不存在的清单失败）
            other = _staged("step-none")
            other_path = str(tmp_path / "plan-8b.json")
            dispatch.write_plan(other_path, other)
            assert other.expect_inputs is False
            assert dispatch.load_plan(other_path).expect_inputs is False

        _run(api_db, body)
    finally:
        os.environ.pop(execution_inputs.materialize_module.ENV_DIR, None)


def test_plan_from_dict_accepts_legacy_json() -> None:
    """旧计划 JSON（没有 `expect_inputs` 键）必须照旧能反序列化（向后兼容）。"""
    from dfc.runtime.step.plan import TransformPlan
    from dfc.runtime.worker import dispatch

    plan = StepPlan(
        execution_id="exec-legacy",
        step_id="step-1",
        name="旧计划",
        epoch=2,
        attempt=3,
        trace_id="t" * 32,
        worker="node-1",
        transform=TransformPlan(execution_id="exec-legacy", step_id="step-1", epoch=2, attempt=3),
    )
    # 真序列化器产出的 JSON 去掉新键 = 旧版本计划
    legacy = dispatch.plan_to_json(plan)
    legacy.pop("expect_inputs")
    restored = dispatch.plan_from_dict(legacy)
    assert restored.execution_id == "exec-legacy"
    assert restored.attempt == 3
    assert restored.expect_inputs is False
    # 新计划 JSON 多一个键，读回来必须一致
    again = dispatch.plan_from_dict(dict(legacy, expect_inputs=True))
    assert again.expect_inputs is True


def test_manifest_requires_execution_and_step(api_db) -> None:
    async def body(db: Database) -> None:
        with pytest.raises(ApiError) as excinfo:
            await execution_inputs.ensure_lease_inputs(db, execution_id="", step_id="step-a")
        assert excinfo.value.err == "common.bad_param"

    _run(api_db, body)


def test_run_survives_without_materialized_inputs(api_db, tmp_path) -> None:
    """`StepRunner.run` 在没有清单时必须照常跑（空输入），不得因缺清单失败。"""
    from dfc.runtime.step.runner import StepRunner

    async def body(db: Database) -> None:
        plan = StepPlan(execution_id="exec-none", step_id="step-y", attempt=1, epoch=0)
        runner = StepRunner(_RemoteShim(), plan)
        # 只为验证打开/关闭路径：run() 没有任何 source/transform/sink 时是空跑
        result = await runner.run()
        assert result.status == "succeeded"
        assert runner.inputs is None

    _run(api_db, body)


class _RemoteShim:
    """最小的 store 门面：让 `StepRunner.run` 的空跑路径不必连库。"""

    is_remote_store = True

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict]] = []

    async def store_call(self, op: str, args: dict) -> dict:
        self.calls.append((op, args))
        if op == "load_limits":
            return {"block_rows": 1000, "block_bytes": 1048576, "block_latency_ms": 50}
        return {}
