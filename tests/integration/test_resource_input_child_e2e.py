"""带资源输入的完整执行 + 跨进程只读（D-160 三条未验证闭合）。

这份测的是**真链路**，不是单元口径：

1. 冻结成员由生产入口 `dfc/services/exec/resource_update.py::register_lease_input`
   物化成执行期资源输入清单（与 `tests/integration/test_resource_materialize_exec.py`
   同一个入口，但那边停在「清单落盘 + 父进程打开」，没有真跑过一步）；
   这里接着用真 `WorkerSupervisor.run_step` 起 `multiprocessing` 子进程把这一步跑完，
   断言 `dfc_exec_step` 终态 `succeeded`；再用**另一个独立操作系统进程**打开同一份清单，
   断言它读到的行数与冻结版本一致（子进程侧的行数不是父进程推断出来的）。
2. 清单被删掉（改名/删除在磁盘上是同一类事故）⇒ 子进程按计划里的 `expect_inputs`
   判失败，`fail_reason` 写明「执行期资源输入清单缺失」，绝不静默当「没有输入」继续跑。
3. 产物被改一个字节 ⇒ 子进程 `open_artifact(verify=True)` 的索引/行区摘要复核失败，
   步骤失败且原因写明校验未通过。
4. Windows 跨进程：父进程用只读映射（`mmap.ACCESS_READ`）打开产物时，另一个进程直接
   `open(path, "r+b")` 写同一份文件到底行不行——`mmap` 的 `ACCESS_READ` 是**本进程**的
   视图语义，不是文件锁；这里照实断言实测结论。

全文件不 `skip`、不 mock 子进程：第 1/2/3 条的子进程是 worker 自己的 `spawn` 子进程，
第 1 条的行数探针与第 4 条的写入者是另外 `subprocess.run([sys.executable, "-c", ...])`
起的独立进程。
"""

from __future__ import annotations

from rt_ports import PORTS

import hashlib
import json
import os
import subprocess
import sys
import uuid
from typing import Any

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict

import support
from _row_schema_fixtures import INPUT_SCHEMA, SCHEMA_DOCUMENT

from dfc.common import jsonx, timeutil
from dfc.runtime.connectors.base import MAX_CHUNK_BYTES
from dfc.runtime.resources import codec, execution_inputs, materialize
from dfc.runtime.resources import store as resource_store
from dfc.runtime.step import SinkPlan, SourcePlan, StepPlan, TransformPlan
from dfc.runtime.worker import STEP_SUCCEEDED, WorkerSupervisor
from dfc.services.exec import resource_update
from dfc.store.pg import Database

#: 冻结版本的内容：3 行 A 系列。资源当前版本故意换成 B 系列，
#: 用来证明子进程读到的是**冻结版本**而不是「资源现在的内容」。
FROZEN_ROWS = [
    {"order_id": "F-1", "amount": 11.0},
    {"order_id": "F-2", "amount": 22.0},
    {"order_id": "F-3", "amount": 33.0},
]
LATER_ROWS = [{"order_id": "L-1", "amount": 99.0}]
COLUMNS = ("order_id", "amount")
#: 冻结成员 `schema_sha256` 的真口径（`resource_update._binding_member` 同款）。
SCHEMA_DIGEST = jsonx.canonical_digest({"columns": list(COLUMNS)})

SRC_TABLE = "rt_child_e2e_src"
DST_TABLE = "rt_child_e2e_dst"
ROW_COUNT = 5
BLOCK_ROWS = 1000


# --------------------------------------------------------------------------- #
# 通用脚手架
# --------------------------------------------------------------------------- #
def _payload(rows: list[dict]) -> bytes:
    return codec.encode(rows)


def _sha(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _ds(dsn: str) -> dict[str, Any]:
    info = conninfo_to_dict(dsn)
    return {
        "type": "postgresql",
        "ds_type": "postgresql",
        "config": {
            "host": info.get("host", "127.0.0.1"),
            "port": int(info.get("port", 5432)),
            "db_name": info.get("dbname", "dfc_test_child_e2e"),
            "user": info.get("user", "postgres"),
            "ssl": False,
        },
    }


def _secret() -> str:
    return support.pg_password() or ""


async def _scenario(dsn: str, body):
    db = Database(dsn, name="dfc-test-child-e2e", min_size=1, max_size=4)
    await db.open()
    try:
        return await body(db)
    finally:
        await db.close()


def _run(dsn: str, body) -> Any:
    return support.run(lambda: _scenario(dsn, body))


def _repo_root() -> str:
    return os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def _spawn_python(script: str, *args: str) -> subprocess.CompletedProcess:
    """起一个独立的操作系统进程（真子进程，不是 mock，也不是线程）。"""
    repo_root = _repo_root()
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [repo_root] + [part for part in (env.get("PYTHONPATH") or "").split(os.pathsep) if part]
    )
    # 解码口径必须显式给 UTF-8：本仓库测试统一 `PYTHONIOENCODING=utf-8`，而 Windows
    # 控制台默认 GBK——`text=True` 会拿 locale 解码，子进程一有非 GBK 字节，读取线程就抛
    # `UnicodeDecodeError`，`run()` 返回的 `stdout/stderr` 变成 None，断言只剩
    # `AssertionError: None`，真实原因全被吞掉（errors="replace" 保证诊断仍可读）。
    return subprocess.run(
        [sys.executable, "-c", script, *args],
        cwd=repo_root,
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=180,
    )


def _row_file(artifact: str) -> str:
    """产物是版本目录（`rows.bin` / `offsets.bin` / meta / manifest）；篡改行区就找 `rows.bin`。"""
    rows = os.path.join(artifact, materialize.ROWS_FILE)
    return rows if os.path.isdir(artifact) else artifact


def _flip_byte(path: str) -> tuple[int, int, int]:
    """改产物行区里的一个字节（先读原值得知改前改后不同，保证「真的变了」）。"""
    path = _row_file(path)
    size = os.path.getsize(path)
    assert size > 0
    offset = size - 1
    os.chmod(path, 0o666)  # 产物落盘是 0444；模拟「被人改过」要先解除这一层
    with open(path, "r+b") as handle:
        handle.seek(offset)
        before = handle.read(1)
        assert len(before) == 1
        after = bytes([before[0] ^ 0xFF])
        handle.seek(offset)
        handle.write(after)
        handle.flush()
    return offset, before[0], after[0]


# --------------------------------------------------------------------------- #
# 种子：执行行 + step 行 + 冻结资源（真实 PostgreSQL）
# --------------------------------------------------------------------------- #
async def _register_node(db: Database, node_id: str) -> None:
    """worker 取租约前要核节点已登记（`WorkerSupervisor.require_node_admission`）。"""

    await db.execute(
        "INSERT INTO dfc_node (id, name, ip, status, registered_at, quota_source,"
        " install_dir, os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, '127.0.0.1', 'online', now(), 'cpu_default', '/opt/dfc/nats',"
        " 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB',"
        " 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')"
        " ON CONFLICT (id) DO NOTHING",
        (node_id, f"节点-{node_id}"),
    )


async def _seed_execution(db: Database, execution_id: str, step_id: str) -> None:
    owner = await db.fetch_value(
        "SELECT id FROM dfc_user WHERE account = %s", (support.ADMIN_ACCOUNT,)
    )
    assert owner, "引导超管必须存在（api_db 已 bootstrap）"
    await db.execute(
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind, trace_id,"
        " started_at, blocks_total, blocks_done, rows_total, steps_done, steps_total,"
        " created_by, flow_owner, recovery_state, workspace_id)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            execution_id,
            "flow_child_e2e",
            "r1",
            f"run_{execution_id}",
            "running",
            "manual",
            uuid.uuid4().hex,
            timeutil.utcnow(),
            1,
            0,
            0,
            0,
            1,
            "alice",
            "alice",
            "ready",
            "ws_test",
        ),
    )
    await db.execute(
        "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, epoch, attempt)"
        " VALUES (%s, %s, %s, 'running', 0, 1)",
        (execution_id, step_id, "直通"),
    )


def _member(version_id: str, payload: bytes) -> dict[str, Any]:
    return {
        "binding_id": "in_orders",
        "resource_id": "res_child_e2e",
        "version_id": version_id,
        "payload_sha256": _sha(payload),
        "schema_sha256": SCHEMA_DIGEST,
        "index_spec_sha256": "i" * 64,
    }


async def _seed_frozen_resource(db: Database, execution_id: str, step_id: str) -> None:
    """冻结 v1（F 系列），把资源当前版本改成 v2（L 系列）。"""
    owner = await db.fetch_value(
        "SELECT id FROM dfc_user WHERE account = %s", (support.ADMIN_ACCOUNT,)
    )
    frozen = _payload(FROZEN_ROWS)
    later = _payload(LATER_ROWS)
    await db.execute(
        "INSERT INTO dfc_resource (id, name, source_kind, source_revision, created_by, created_at,"
        " current_version_id, workspace_id, category_id) VALUES (%s, %s, %s, 1, %s, %s, %s, %s, 'cat_test')",
        ("res_child_e2e", "资源-child-e2e", "upload", owner, timeutil.utcnow(), None, "ws_test"),
    )
    for version_id, version_no, payload, rows in (
        ("ver_child_frozen", 1, frozen, FROZEN_ROWS),
        ("ver_child_later", 2, later, LATER_ROWS),
    ):
        await db.execute(
            "INSERT INTO dfc_resource_version (id, resource_id, version_no, payload, sha256,"
            " size_bytes, row_count, columns, created_by, created_at)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                version_id,
                "res_child_e2e",
                version_no,
                payload,
                _sha(payload),
                len(payload),
                len(rows),
                json.dumps(list(COLUMNS)),
                owner,
                timeutil.utcnow(),
            ),
        )
    await db.execute(
        "UPDATE dfc_resource SET current_version_id = %s WHERE id = %s",
        ("ver_child_later", "res_child_e2e"),
    )
    # 冻结集的 `manifest_sha256` 是**由成员算出来的** 64 位摘要（生产口径见
    # `resource_update` 里 `INSERT INTO dfc_execution_resource_set` 的
    # `jsonx.canonical_digest(step["frozen_members"])`）。子进程打开清单时
    # `resource_input._check_evidence` 会按 A18 fencing 复核它是摘要，写个假串
    # （如 `"m-set_child_e2e"`）会被判「清单缺少冻结集的清单摘要」而整步失败。
    members = [_member("ver_child_frozen", frozen)]
    await db.execute(
        "INSERT INTO dfc_execution_resource_set (id, execution_id, step_id, members,"
        " manifest_sha256, created_at) VALUES (%s, %s, %s, %s::jsonb, %s, %s)",
        (
            "set_child_e2e",
            execution_id,
            step_id,
            json.dumps(members),
            jsonx.canonical_digest(members),
            timeutil.utcnow(),
        ),
    )
    await db.execute(
        "INSERT INTO dfc_execution_resource_scope (execution_id, step_id,"
        " initial_resource_set_id, active_resource_set_id, revision) VALUES (%s, %s, %s, %s, %s)",
        (execution_id, step_id, "set_child_e2e", "set_child_e2e", 1),
    )


def _create_tables(dsn: str) -> None:
    """步骤真的跑起来要读的源表与要写的目标表（5 行，够证明搬运成功）。"""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f'DROP TABLE IF EXISTS "{SRC_TABLE}"')
        conn.execute(f'DROP TABLE IF EXISTS "{DST_TABLE}"')
        conn.execute(
            f'CREATE TABLE "{SRC_TABLE}" ('
            " id integer PRIMARY KEY,"
            " name text NOT NULL,"
            " amount numeric(12,2) NOT NULL)"
        )
        conn.execute(
            f'INSERT INTO "{SRC_TABLE}" (id, name, amount) '
            "SELECT g, 'row-' || g, (g % 1000)::numeric(12,2) "
            f"FROM generate_series(1, {ROW_COUNT}) AS g"
        )
        conn.execute(
            f'CREATE TABLE "{DST_TABLE}" ('
            " id integer PRIMARY KEY,"
            " name text NOT NULL,"
            " amount numeric(12,2) NOT NULL)"
        )


def _count(dsn: str, table: str) -> int:
    with psycopg.connect(dsn, autocommit=True) as conn:
        return int(conn.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0])


def _build_plan(execution_id: str, step_id: str, dsn: str) -> StepPlan:
    """真执行用的计划；`expect_inputs` 显式置真（`run_step` 路径不写计划文件、不盖章）。"""
    source = SourcePlan(
        execution_id=execution_id,
        step_id=step_id,
        plan_id=f"plan-{step_id}",
        source_identity={"ds_type": "postgresql", "ds": _ds(dsn), "secret": _secret()},
        read_spec={
            "schema": "public",
            "table": SRC_TABLE,
            "columns": ["id", "name", "amount"],
            # §6.3.3：读路径的列序与类型只能来自计划里冻结的行 schema，connector 拿不到
            # 就明确报「冻结行 schema 缺失或为空」。源表与 `_row_schema_fixtures` 的
            # `rt_step_*` 同构（id integer / name text / amount numeric(12,2)），共用声明。
            "row_schema": SCHEMA_DOCUMENT,
            "order_by": ["id"],
            "block_rows": BLOCK_ROWS,
            "block_bytes": MAX_CHUNK_BYTES,
            "block_latency_ms": 1000,
            "partition_id": "__single__",
        },
        source_version={"driver": "postgresql"},
        plan_hash="deadbeef",
    )
    sink = SinkPlan(
        execution_id=execution_id,
        step_id=step_id,
        target_identity={"ds_type": "postgresql", "ds": _ds(dsn), "secret": _secret()},
        write_spec={
            "schema": "public",
            "table": DST_TABLE,
            "mode": "upsert",
            "match_keys": ["id"],
            "mapping": {"id": "id", "name": "name", "amount": "amount"},
            # 接口契约「写回」A01：upsert 必须给 update_columns（不含匹配键）
            "update_columns": ["name", "amount"],
        },
        idempotency={"step": step_id},
    )
    return StepPlan(
        execution_id=execution_id,
        step_id=step_id,
        name="直通",
        epoch=0,
        attempt=1,
        trace_id=uuid.uuid4().hex,
        worker="rt-child-e2e",
        source=source,
        transform=TransformPlan(
            execution_id=execution_id,
            step_id=step_id,
            operators=[],
            # 附录 C.1：算子链必须先有入边类型声明；直通链的输出块行 schema 由它派生
            # （空声明会让 `_output_row_schema` 造出零字段 RowSchema 而封块失败）
            input_schema=INPUT_SCHEMA,
        ),
        sink=sink,
        expect_inputs=True,
    )


async def _step_row(db: Database, execution_id: str, step_id: str) -> dict[str, Any]:
    row = await db.fetch_one(
        "SELECT status, fail_reason, rows, blocks_in, blocks_out, owner_instance_id,"
        " finished_at FROM dfc_exec_step WHERE execution_id = %s AND step_id = %s",
        (execution_id, step_id),
    )
    assert row is not None
    return row


# --------------------------------------------------------------------------- #
# 1. 带资源输入的完整执行：真 worker 子进程跑完 + 独立进程读同一份清单
# --------------------------------------------------------------------------- #
def test_full_execution_with_frozen_inputs_succeeds(api_db, tmp_path) -> None:
    _create_tables(api_db)
    directory = str(tmp_path / "mmap")
    os.makedirs(directory, exist_ok=True)
    os.environ[execution_inputs.materialize_module.ENV_DIR] = directory
    execution_id = f"exec-{uuid.uuid4().hex[:12]}"
    step_id = "step-1"
    plan = _build_plan(execution_id, step_id, api_db)
    evidence: dict[str, Any] = {}
    try:

        async def body(db: Database) -> None:
            await _seed_execution(db, execution_id, step_id)
            await _register_node(db, "rt-child-e2e")
            await _seed_frozen_resource(db, execution_id, step_id)

            # 生产入口：把冻结成员物化成清单（派工路径与两条执行入口都经过它）
            assert await resource_update.register_lease_input(
                db, execution_id=execution_id, step_id=step_id, node_id="rt-child-e2e"
            ) == {"status": "no_update"}

            path = execution_inputs.manifest_path(
                execution_id=execution_id, step_id=step_id, attempt=1, epoch=0
            )
            manifest = execution_inputs.StepInputManifest.load(path)
            assert manifest.ok is True
            assert [entry.version_id for entry in manifest.entries] == ["ver_child_frozen"]
            assert [entry.row_count for entry in manifest.entries] == [len(FROZEN_ROWS)]
            evidence["manifest_path"] = path
            evidence["artifact_path"] = manifest.entries[0].path

            # 独立操作系统进程打开同一份清单：行数必须与冻结版本一致（3 行 F 系列）
            probe = (
                "import sys\n"
                "from dfc.runtime.step.plan import StepPlan\n"
                "from dfc.runtime.step.resource_input import open_step_inputs\n"
                "plan = StepPlan(execution_id=sys.argv[1], step_id=sys.argv[2], attempt=1,"
                " epoch=0, expect_inputs=True)\n"
                # keep=True：keep=False 的句柄 close() 时会把产物从所有进程眼皮底下删掉
                # （`dfc/runtime/resources/materialize.py:593`），探针读完还要留给 worker 子进程
                "with open_step_inputs(plan, keep=True) as inputs:\n"
                "    print(len(inputs))\n"
                "    print(inputs.row_count)\n"
                "    print(sum(1 for _ in inputs.iter_rows('in_orders')))\n"
                "    print(inputs.handle_for('in_orders').version_id)\n"
            )
            completed = _spawn_python(probe, execution_id, step_id)
            assert completed.returncode == 0, completed.stderr
            lines = completed.stdout.strip().splitlines()
            assert lines == [
                "1",
                str(len(FROZEN_ROWS)),
                str(len(FROZEN_ROWS)),
                "ver_child_frozen",
            ], lines

            # 真子进程跑完整一步（`WorkerSupervisor._spawn` 起 spawn 上下文子进程）
            supervisor = WorkerSupervisor(db, api_db, node_id="rt-child-e2e", ports=PORTS)
            outcome = await supervisor.run_step(plan, finalize=True)
            await supervisor.release_lease()
            evidence["outcome"] = (outcome.status, outcome.fail_kind, outcome.fail_reason)
            evidence["child_pid"] = outcome.child_pid
            assert outcome.status == STEP_SUCCEEDED, f"{outcome.fail_kind}: {outcome.fail_reason}"
            assert outcome.child_pid and outcome.child_pid > 0, "必须是真子进程跑完的"
            evidence["rows"] = outcome.rows
            assert outcome.rows == ROW_COUNT

            step = await _step_row(db, execution_id, step_id)
            assert step["status"] == "succeeded"
            assert step["fail_reason"] is None
            assert step["rows"] == ROW_COUNT
            assert step["finished_at"] is not None
            assert step["owner_instance_id"], "终态行仍记着跑它的那个实例（用于追溯）"

        _run(api_db, body)

        # 步骤本身搬运的仍然是源表 5 行（资源输入不改变搬运语义）
        assert _count(api_db, DST_TABLE) == ROW_COUNT
    finally:
        os.environ.pop(execution_inputs.materialize_module.ENV_DIR, None)


# --------------------------------------------------------------------------- #
# 2. 清单缺失：子进程必须失败，不许 silently succeeded
# --------------------------------------------------------------------------- #
def test_missing_manifest_fails_the_step(api_db, tmp_path) -> None:
    directory = str(tmp_path / "mmap")
    os.makedirs(directory, exist_ok=True)
    os.environ[execution_inputs.materialize_module.ENV_DIR] = directory
    execution_id = f"exec-{uuid.uuid4().hex[:12]}"
    step_id = "step-1"
    plan = _build_plan(execution_id, step_id, api_db)
    try:

        async def body(db: Database) -> None:
            await _seed_execution(db, execution_id, step_id)
            await _register_node(db, "rt-child-e2e")
            await _seed_frozen_resource(db, execution_id, step_id)
            await resource_update.register_lease_input(
                db, execution_id=execution_id, step_id=step_id, node_id="rt-child-e2e"
            )
            path = execution_inputs.manifest_path(
                execution_id=execution_id, step_id=step_id, attempt=1, epoch=0
            )
            assert os.path.exists(path)
            # 事件：清单在父进程物化之后、子进程打开之前被删掉
            os.chmod(path, 0o666)
            os.remove(path)
            assert not os.path.exists(path)

            supervisor = WorkerSupervisor(db, api_db, node_id="rt-child-e2e", ports=PORTS)
            outcome = await supervisor.run_step(plan, finalize=True)
            await supervisor.release_lease()
            assert outcome.status != STEP_SUCCEEDED, "清单缺失绝不允许判成功"
            assert "执行期资源输入清单缺失" in (outcome.fail_reason or ""), outcome.fail_reason

            step = await _step_row(db, execution_id, step_id)
            assert step["status"] == "failed"
            assert "执行期资源输入清单缺失" in (step["fail_reason"] or ""), step["fail_reason"]
            assert step["finished_at"] is not None
            assert step["owner_instance_id"], "终态行仍记着跑它的那个实例（用于追溯）"

            # 一步都没搬：源表未读、目标表未写
            assert await db.fetch_value(
                "SELECT count(*) FROM dfc_exec_chunk WHERE execution_id = %s", (execution_id,)
            ) == 0

        _run(api_db, body)
    finally:
        os.environ.pop(execution_inputs.materialize_module.ENV_DIR, None)


# --------------------------------------------------------------------------- #
# 3. 产物被改一个字节：摘要复核失败，步骤失败且原因写明
# --------------------------------------------------------------------------- #
def test_tampered_artifact_fails_the_step(api_db, tmp_path) -> None:
    directory = str(tmp_path / "mmap")
    os.makedirs(directory, exist_ok=True)
    os.environ[execution_inputs.materialize_module.ENV_DIR] = directory
    execution_id = f"exec-{uuid.uuid4().hex[:12]}"
    step_id = "step-1"
    plan = _build_plan(execution_id, step_id, api_db)
    try:

        async def body(db: Database) -> None:
            await _seed_execution(db, execution_id, step_id)
            await _register_node(db, "rt-child-e2e")
            await _seed_frozen_resource(db, execution_id, step_id)
            await resource_update.register_lease_input(
                db, execution_id=execution_id, step_id=step_id, node_id="rt-child-e2e"
            )
            path = execution_inputs.manifest_path(
                execution_id=execution_id, step_id=step_id, attempt=1, epoch=0
            )
            manifest = execution_inputs.StepInputManifest.load(path)
            artifact = manifest.entries[0].path
            assert os.path.exists(artifact)

            # 改前：父进程同一路径打开是通过的（否则下面的失败不能归给篡改）
            with materialize.open_artifact(artifact, verify=True) as handle:
                assert handle.row_count == len(FROZEN_ROWS)
                assert handle.version_id == "ver_child_frozen"

            offset, before, after = _flip_byte(artifact)
            assert before != after, "必须真的改了一个字节"

            supervisor = WorkerSupervisor(db, api_db, node_id="rt-child-e2e", ports=PORTS)
            outcome = await supervisor.run_step(plan, finalize=True)
            await supervisor.release_lease()
            assert outcome.status != STEP_SUCCEEDED, "产物被改过绝不允许判成功"
            reason = outcome.fail_reason or ""
            assert "校验未通过" in reason, reason
            assert str(offset) not in reason, "失败原因不得泄露偏移/路径（脱敏口径）"
            assert artifact not in reason, reason

            step = await _step_row(db, execution_id, step_id)
            assert step["status"] == "failed"
            assert "校验未通过" in (step["fail_reason"] or ""), step["fail_reason"]

        _run(api_db, body)
    finally:
        os.environ.pop(execution_inputs.materialize_module.ENV_DIR, None)


# --------------------------------------------------------------------------- #
# 4. 跨进程只读：父进程只读映射时，另一个进程能不能写同一份产物
# --------------------------------------------------------------------------- #
def test_read_only_mmap_is_not_a_cross_process_lock(api_db, tmp_path) -> None:
    """实测结论（见与 Lead 的回报）：`mmap.ACCESS_READ` 只约束本进程的映射视图。

    父进程用 `open_artifact(verify=True)`（内部 `mmap` + `ACCESS_READ`）持有产物时，
    另起一个独立进程用普通文件句柄 `open(path, "r+b")` 改一个字节——本用例断言的是
    **这件事在 Windows 上的真实结果**，以及由此得到的产品结论：篡改一定会在下一次
    `verify=True` 打开时被发现（而不是被映射的只读性挡住）。
    """

    async def body(db: Database) -> dict[str, Any]:
        owner = await db.fetch_value(
            "SELECT id FROM dfc_user WHERE account = %s", (support.ADMIN_ACCOUNT,)
        )
        payload = _payload(FROZEN_ROWS)
        await db.execute(
            "INSERT INTO dfc_resource (id, name, source_kind, source_revision, created_by, created_at,"
            " current_version_id, workspace_id, category_id) VALUES (%s, %s, %s, 1, %s, %s, %s, %s, 'cat_test')",
            ("res_child_mmap", "资源-child-mmap", "upload", owner, timeutil.utcnow(), None, "ws_test"),
        )
        await db.execute(
            "INSERT INTO dfc_resource_version (id, resource_id, version_no, payload, sha256,"
            " size_bytes, row_count, columns, created_by, created_at)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                "ver_child_mmap",
                "res_child_mmap",
                1,
                payload,
                _sha(payload),
                len(payload),
                len(FROZEN_ROWS),
                json.dumps(list(COLUMNS)),
                owner,
                timeutil.utcnow(),
            ),
        )
        handle = await resource_store.materialize_version(
            db, "res_child_mmap", version_id="ver_child_mmap",
            directory=str(tmp_path / "artifacts"), keep=True,
        )
        return {"artifact": handle.mmap_path, "handle": handle}

    holder = _run(api_db, body)
    parent_handle = holder["handle"]
    artifact = holder["artifact"]
    try:  # noqa: SIM105 - 收尾必须同时关映射与释放产物引用
        # 父进程这一侧：只读打开、能读、内容对
        with materialize.open_artifact(artifact, verify=True) as verified:
            assert verified.row_count == len(FROZEN_ROWS)
            assert [row["order_id"] for row in verified.iter_rows()] == [
                row["order_id"] for row in FROZEN_ROWS
            ]

        writer = (
            "import os, sys\n"
            "path, offset = sys.argv[1], int(sys.argv[2])\n"
            "try:\n"
            "    with open(path, 'r+b') as fh:\n"
            "        fh.seek(offset)\n"
            "        cur = fh.read(1)\n"
            "        fh.seek(offset)\n"
            "        fh.write(bytes([cur[0] ^ 0xFF]))\n"
            "        fh.flush()\n"
            "    print('direct-wrote')\n"
            "except OSError as exc:\n"
            "    print('denied ' + type(exc).__name__)\n"
            "    try:\n"
            "        os.chmod(path, 0o666)\n"
            "        with open(path, 'r+b') as fh:\n"
            "            fh.seek(offset)\n"
            "            cur = fh.read(1)\n"
            "            fh.seek(offset)\n"
            "            fh.write(bytes([cur[0] ^ 0xFF]))\n"
            "            fh.flush()\n"
            "        print('chmod-then-wrote')\n"
            "    except OSError as again:\n"
            "        print('locked ' + type(again).__name__)\n"
        )
        offset = os.path.getsize(_row_file(artifact)) - 1
        completed = _spawn_python(writer, _row_file(artifact), str(offset))
        assert completed.returncode == 0, completed.stderr
        outcome = completed.stdout.strip().splitlines()[-1]
        # 如实记录实测（三种结果里只有 locked 才说明「跨进程被挡住」）
        assert outcome in ("direct-wrote", "chmod-then-wrote", "locked PermissionError"), outcome

        # 父进程这一侧的映射本身仍然有效（文件没被替换、句柄没被删）
        assert parent_handle.row_count == len(FROZEN_ROWS)

        if outcome == "locked PermissionError":
            # 这种口径下跨进程确实写不进去：产物保持原样，校验继续通过
            with materialize.open_artifact(artifact, verify=True) as verified:
                assert verified.row_count == len(FROZEN_ROWS)
        else:
            # Windows 现实：只读映射不挡别的进程写。篡改由下一次 verify 发现，
            # 而且父进程正持有的映射**不能**再被信任（会读到坏字节）。
            with pytest.raises(Exception) as bad:
                materialize.open_artifact(artifact, verify=True)
            assert "校验未通过" in str(bad.value)
    finally:
        parent_handle.close()
        materialize.release_artifact(artifact)
