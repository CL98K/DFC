"""执行期只读资源输入的生产入口（D-160）：走 `resource_update.register_lease_input`。

与 `tests/unit/test_materialize_consumer.py` 的分工：

- 单元那份直接测父进程物化函数 `execution_inputs.ensure_lease_inputs` 与子进程读取；
- 这份测**真实调用链**——派工路径唯一的生产入口
  `dfc/services/exec/resource_update.py::register_lease_input`
  （`dfc/runtime/worker/dispatch.py::_register_resource_inputs` 与两条执行入口都经过它），
  确认它在「这个步骤根本没有资源更新请求」时也照样把冻结成员物化成清单，
  并确认它的返回语义没有被物化改动。

为什么必须有这一份：`ensure_lease_inputs` 早就在库里，但生产上没人调它 —— 也就是说
「库里已有函数」不等于「链路已接通」。这里断言的就是接通。

用真实 PostgreSQL（`api_db`），因为冻结成员在 `dfc_execution_resource_set.members`、
内容在 `dfc_resource_version.payload`，假对象测不出「按冻结版本取、而不是按当前版本取」。
"""

from __future__ import annotations

from rt_ports import PORTS

import hashlib
import json
import os

import pytest

import support

from dfc.common import jsonx, timeutil
from dfc.runtime.resources import codec, execution_inputs
from dfc.runtime.step.plan import StepPlan
from dfc.runtime.step.resource_input import open_step_inputs
from dfc.runtime.worker import dispatch
from dfc.services.exec import resource_update
from dfc.services.node import heartbeat
from dfc.store.pg import Database

#: 冻结版本（写在 `members` 里）与「资源当前版本」故意不同：
#: 前者是 3 行 A 系列，后者的内容换成 B 系列。按冻结版本取才对。
FROZEN_ROWS = [
    {"order_id": "F-1", "amount": 11.0},
    {"order_id": "F-2", "amount": 22.0},
    {"order_id": "F-3", "amount": 33.0},
]
LATER_ROWS = [{"order_id": "L-1", "amount": 99.0}]
COLUMNS = ("order_id", "amount")

#: 冻结成员 `schema_sha256` 的真口径（`resource_update._binding_member`）；父进程会复核。
SCHEMA_DIGEST = jsonx.canonical_digest({"columns": list(COLUMNS)})

#: 授租一次后的真实坐标。`dfc/runtime/worker/dispatch.py:493` 在每次授租时
#: `attempt = attempt + 1, epoch = epoch + 1`；`_seed_step` 直插的行是 (0, 0)，
#: 所以首租必是 (1, 1)。清单文件名带 `--a{attempt}--e{epoch}`，读清单只能用授租
#: 返回值里的真坐标，不能写死 `a1/e0`（那是**不经授租**的坐标，见 `_plan`）。
FIRST_LEASE = (1, 1)


def _payload(rows: list[dict]) -> bytes:
    return codec.encode(rows)


def _sha(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


async def _scenario(dsn: str, body):
    db = Database(dsn, name="dfc-test-materialize-exec", min_size=1, max_size=2)
    await db.open()
    try:
        return await body(db)
    finally:
        await db.close()


def _run(dsn: str, body) -> None:
    support.run(lambda: _scenario(dsn, body))


async def _seed(db: Database, execution_id: str) -> None:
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
            "flow_exec_mat",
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
    # 先落冻结版本（v1），再把资源当前版本改成 v2：物化必须按 members 里的 v1 取。
    frozen = _payload(FROZEN_ROWS)
    later = _payload(LATER_ROWS)
    await db.execute(
        "INSERT INTO dfc_resource (id, name, source_kind, source_revision, created_by, created_at,"
        " current_version_id, workspace_id, category_id) VALUES (%s, %s, %s, 1, %s, %s, %s, %s, 'cat_test')",
        ("res_exec_mat", "资源-exec-mat", "upload", owner, timeutil.utcnow(), None, "ws_test"),
    )
    for version_id, version_no, payload in (
        ("ver_frozen", 1, frozen),
        ("ver_later", 2, later),
    ):
        await db.execute(
            "INSERT INTO dfc_resource_version (id, resource_id, version_no, payload, sha256,"
            " size_bytes, row_count, columns, created_by, created_at)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                version_id,
                "res_exec_mat",
                version_no,
                payload,
                _sha(payload),
                len(payload),
                len(FROZEN_ROWS) if version_id == "ver_frozen" else len(LATER_ROWS),
                json.dumps(list(COLUMNS)),
                owner,
                timeutil.utcnow(),
            ),
        )
    await db.execute(
        "UPDATE dfc_resource SET current_version_id = %s WHERE id = %s", ("ver_later", "res_exec_mat")
    )
    member = {
        "binding_id": "in_orders",
        "resource_id": "res_exec_mat",
        "version_id": "ver_frozen",
        "payload_sha256": _sha(frozen),
        "schema_sha256": SCHEMA_DIGEST,
        "index_spec_sha256": "i" * 64,
    }
    await db.execute(
        "INSERT INTO dfc_execution_resource_set (id, execution_id, step_id, members,"
        " manifest_sha256, created_at) VALUES (%s, %s, %s, %s::jsonb, %s, %s)",
        (
            "set_exec_mat",
            execution_id,
            "step-1",
            json.dumps([member]),
            # 现行语义：冻结集摘要是**成员规范 JSON 的摘要**——生产建初始集时就是
            # `jsonx.canonical_digest(members)`（`dfc/services/exec/resource_update.py`），
            # 物化把行里的值原样写进清单，`dfc/runtime/step/resource_input.py` 再按
            # 64 hex 校验。占位串写在这里会让子进程以「清单缺少冻结集的清单摘要」失败封闭。
            jsonx.canonical_digest([member]),
            timeutil.utcnow(),
        ),
    )
    await db.execute(
        "INSERT INTO dfc_execution_resource_scope (execution_id, step_id,"
        " initial_resource_set_id, active_resource_set_id, revision) VALUES (%s, %s, %s, %s, %s)",
        (execution_id, "step-1", "set_exec_mat", "set_exec_mat", 1),
    )


def _plan(execution_id: str) -> StepPlan:
    # 下面三个用例**不经授租**、直接调 `register_lease_input`：attempt/epoch 走函数
    # 默认值 (0, 0)，`execution_inputs.normalize_attempt/normalize_epoch` 归一成
    # a1/e0，所以清单坐标是 (1, 0)，与授租后的 `FIRST_LEASE=(1, 1)` 不同。
    return StepPlan(execution_id=execution_id, step_id="step-1", attempt=1, epoch=0)


# --------------------------------------------------------------------------- #
# 生产入口：没有资源更新请求也要物化
# --------------------------------------------------------------------------- #
def test_register_lease_input_materializes_without_update(api_db, tmp_path) -> None:
    directory = str(tmp_path / "mmap")
    os.makedirs(directory, exist_ok=True)
    os.environ[execution_inputs.materialize_module.ENV_DIR] = directory
    try:

        async def body(db: Database) -> None:
            await _seed(db, "exec-exec-mat-1")

            result = await resource_update.register_lease_input(
                db, execution_id="exec-exec-mat-1", step_id="step-1", node_id="node-mat-1"
            )
            # 返回语义必须原样：没有打开的更新请求就是 no_update，不多不少
            assert result == {"status": "no_update"}, result

            # 但物化照做：清单落盘，且读的是**冻结版本**（3 行 F 系列），不是资源当前版本
            path = execution_inputs.manifest_path(
                execution_id="exec-exec-mat-1", step_id="step-1", attempt=1, epoch=0
            )
            assert os.path.exists(path), "生产入口必须把冻结成员物化成执行期资源输入清单"
            manifest = execution_inputs.StepInputManifest.load(path)
            assert manifest.ok is True
            assert manifest.resource_set_id == "set_exec_mat"
            # 清单声明的摘要必须就是冻结集行里的摘要（且是 64 hex）——这一项是子进程
            # 绑定证据的锚点，写占位串就会在 `_check_evidence` 处失败封闭。
            set_manifest = await db.fetch_value(
                "SELECT manifest_sha256 FROM dfc_execution_resource_set WHERE id = %s",
                ("set_exec_mat",),
            )
            assert len(set_manifest) == 64, set_manifest
            assert manifest.manifest_sha256 == set_manifest, manifest.manifest_sha256
            assert [entry.version_id for entry in manifest.entries] == ["ver_frozen"]

            inputs = open_step_inputs(_plan("exec-exec-mat-1"))
            try:
                assert inputs.found is True
                assert inputs.handle_for("in_orders").version_id == "ver_frozen"
                assert list(inputs.iter_rows("in_orders")) == FROZEN_ROWS
            finally:
                inputs.close()

        _run(api_db, body)
    finally:
        os.environ.pop(execution_inputs.materialize_module.ENV_DIR, None)


def test_register_lease_input_replay_reuses_manifest(api_db, tmp_path) -> None:
    directory = str(tmp_path / "mmap")
    os.makedirs(directory, exist_ok=True)
    os.environ[execution_inputs.materialize_module.ENV_DIR] = directory
    try:

        async def body(db: Database) -> None:
            await _seed(db, "exec-exec-mat-2")
            first = await resource_update.register_lease_input(
                db, execution_id="exec-exec-mat-2", step_id="step-1", node_id="node-mat-2"
            )
            path = execution_inputs.manifest_path(
                execution_id="exec-exec-mat-2", step_id="step-1", attempt=1, epoch=0
            )
            before = os.stat(path).st_mtime_ns

            # 派工重试：同 attempt 重放，清单与产物都不得重写（同一尝试内版本固定）
            second = await resource_update.register_lease_input(
                db, execution_id="exec-exec-mat-2", step_id="step-1", node_id="node-mat-2"
            )
            assert first == second == {"status": "no_update"}
            assert os.stat(path).st_mtime_ns == before

        _run(api_db, body)
    finally:
        os.environ.pop(execution_inputs.materialize_module.ENV_DIR, None)


def test_register_lease_input_fails_closed_on_digest_drift(api_db, tmp_path) -> None:
    """冻结成员声明的摘要与库里的内容不一致时，生产入口必须拒绝（不允许拿错数据跑）。"""
    directory = str(tmp_path / "mmap")
    os.makedirs(directory, exist_ok=True)
    os.environ[execution_inputs.materialize_module.ENV_DIR] = directory
    try:

        async def body(db: Database) -> None:
            await _seed(db, "exec-exec-mat-3")
            await db.execute(
                "UPDATE dfc_execution_resource_set SET members = %s::jsonb WHERE id = %s",
                (
                    json.dumps(
                        [
                            {
                                "binding_id": "in_orders",
                                "resource_id": "res_exec_mat",
                                "version_id": "ver_frozen",
                                "payload_sha256": "f" * 64,
                                "schema_sha256": SCHEMA_DIGEST,
                                "index_spec_sha256": "i" * 64,
                            }
                        ]
                    ),
                    "set_exec_mat",
                ),
            )
            with pytest.raises(Exception) as excinfo:
                await resource_update.register_lease_input(
                    db, execution_id="exec-exec-mat-3", step_id="step-1", node_id="node-mat-3"
                )
            assert "不一致" in str(excinfo.value)

            # 子进程侧看到的是毒清单：一定失败，不会把它当成「没有资源输入」继续跑
            inputs = None
            with pytest.raises(Exception) as child:
                inputs = open_step_inputs(_plan("exec-exec-mat-3"))
            assert "没有准备好" in str(child.value)
            assert inputs is None

        _run(api_db, body)
    finally:
        os.environ.pop(execution_inputs.materialize_module.ENV_DIR, None)


# --------------------------------------------------------------------------- #
# D-160 残留洞 1：物化失败必须让这一步**不派发**（同批兄弟步骤不受影响）
# --------------------------------------------------------------------------- #
async def _seed_step(db: Database, execution_id: str, step_id: str) -> None:
    await db.execute(
        "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, epoch, attempt)"
        " VALUES (%s, %s, %s, 'pending', 0, 0)",
        (execution_id, step_id, f"节点 {step_id}"),
    )


async def _seed_lease_node(db: Database, node_id: str, *, slot: int = 8) -> None:
    """造一个可授租的在线节点（架构 `:3696`「无快照不可授租」）。"""
    await db.execute(
        # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不解密。
        "INSERT INTO dfc_node (id, name, ip, status, quota, running, quota_revision,"
        " registered_at, heartbeat_at, heartbeat_policy, install_dir,"
        " os_username_cipher, os_password_cipher)"
        " VALUES (%s, %s, %s, 'online', %s, 0, 1, %s, %s, %s::jsonb, '/opt/dfc/nats', %s, %s)",
        (
            node_id,
            node_id,
            f"10.44.{abs(hash(node_id)) % 250}.{abs(hash(node_id + 'x')) % 250 + 1}",
            slot,
            timeutil.utcnow(),
            timeutil.utcnow(),
            json.dumps(
                heartbeat.build_policy(
                    revision=1,
                    node_period_seconds=60,
                    task_period_seconds=30,
                    missing_times=3,
                )
            ),
            "v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB",
            "v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD",
        ),
    )


def test_lease_pending_steps_fails_step_when_inputs_not_ready(api_db, tmp_path) -> None:
    """资源输入没准备好时，这一步判终态失败、归还槽位、绝不交给子进程。

    同批的兄弟步骤（本用例里 step-2 没有任何资源集）照常派发——一条失败不能把别人
    带成 120s 脏租约（`dfc/cli/scheduler.py` 的回退路径没有 try/except，抛出去会崩整个
    tick）。
    """
    directory = str(tmp_path / "mmap")
    os.makedirs(directory, exist_ok=True)
    os.environ[execution_inputs.materialize_module.ENV_DIR] = directory
    try:

        async def body(db: Database) -> None:
            await _seed(db, "exec-exec-mat-5")
            # 冻结成员声明的摘要与库里的内容不一致 ⇒ 父进程物化必然失败
            await db.execute(
                "UPDATE dfc_execution_resource_set SET members = %s::jsonb WHERE id = %s",
                (
                    json.dumps(
                        [
                            {
                                "binding_id": "in_orders",
                                "resource_id": "res_exec_mat",
                                "version_id": "ver_frozen",
                                "payload_sha256": "f" * 64,
                                "schema_sha256": SCHEMA_DIGEST,
                                "index_spec_sha256": "i" * 64,
                            }
                        ]
                    ),
                    "set_exec_mat",
                ),
            )
            await _seed_step(db, "exec-exec-mat-5", "step-1")
            await _seed_step(db, "exec-exec-mat-5", "step-2")
            await _seed_lease_node(db, "node-mat-5")

            pointers = await dispatch.lease_pending_steps(
                db, node_id="node-mat-5", limit=5, ports=PORTS
            )
            # step-1 被剔除，step-2 照常派发
            assert [(p.execution_id, p.step_id) for p in pointers] == [
                ("exec-exec-mat-5", "step-2")
            ]
            # 坐标只能来自授租返回值：这条调用里 attempt/epoch 刚各加 1，写死才是 bug
            sibling = pointers[0]
            attempt, epoch = sibling.attempt, sibling.epoch
            assert (attempt, epoch) == FIRST_LEASE, (attempt, epoch)

            failed = await db.fetch_one(
                "SELECT status, fail_reason, finished_at, owner_instance_id, lease_expire"
                "  FROM dfc_exec_step WHERE execution_id = %s AND step_id = %s",
                ("exec-exec-mat-5", "step-1"),
            )
            assert failed["status"] == "failed"
            # 原因必须可诊断：前缀 + 已注册错误码（不新造码）
            assert "资源输入准备失败" in failed["fail_reason"]
            assert "common.internal_error" in failed["fail_reason"]
            assert failed["finished_at"] is not None
            # 终态行不再持有租约：子进程拿不到它
            assert failed["owner_instance_id"] is None
            assert failed["lease_expire"] is None

            # 原因必须指向**物化失败**（内容与冻结摘要不一致），不是「清单丢了」这种
            # 别的路径：诊断要对得上真实失败点。
            assert "资源版本内容与执行期冻结摘要不一致" in failed["fail_reason"]
            # step-1 只留下毒清单（ok=False），子进程即便拿到也必须失败，绝不当成「无输入」
            poisoned = execution_inputs.StepInputManifest.load(
                execution_inputs.manifest_path(
                    execution_id="exec-exec-mat-5",
                    step_id="step-1",
                    attempt=attempt,
                    epoch=epoch,
                )
            )
            assert poisoned.ok is False
            with pytest.raises(Exception) as blocked:
                open_step_inputs(
                    StepPlan(
                        execution_id="exec-exec-mat-5",
                        step_id="step-1",
                        attempt=attempt,
                        epoch=epoch,
                        expect_inputs=True,
                    )
                )
            assert "没有准备好" in str(blocked.value)

            # 槽位：失败那条已归还，兄弟那条仍占 1 个
            node = await db.fetch_one(
                "SELECT running FROM dfc_node WHERE id = %s", ("node-mat-5",)
            )
            assert node["running"] == 1

            # step-2 没有资源集：父进程写了**显式空清单**，子进程能区分「判定过：无输入」
            manifest = execution_inputs.StepInputManifest.load(
                execution_inputs.manifest_path(
                    execution_id="exec-exec-mat-5",
                    step_id="step-2",
                    attempt=attempt,
                    epoch=epoch,
                )
            )
            assert manifest.ok is True
            assert manifest.entries == ()
            plan = StepPlan(
                execution_id="exec-exec-mat-5",
                step_id="step-2",
                attempt=attempt,
                epoch=epoch,
                expect_inputs=True,
            )
            with open_step_inputs(plan) as inputs:
                assert inputs.found is True
                assert len(inputs) == 0

        _run(api_db, body)
    finally:
        os.environ.pop(execution_inputs.materialize_module.ENV_DIR, None)
