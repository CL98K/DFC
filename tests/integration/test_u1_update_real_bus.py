"""U1 真 NATS + 真 PG：更新物化后的新版本在执行侧可见，已在跑的旧版本不受影响。

本用例是 `docs/impl/文档与实现差异.md` §4.1 U1 的证据用例（task-154）。它把两件事放进
**同一条真实链路**：

1. 控制面：`POST /executions/{id}/resource-updates` 受理 → `scheduler._tick`
   （`dfc/cli/scheduler.py:394-398`，唯一生产推进入口）→ 准备收据 → `ready`；
2. 数据面：真 NATS/JetStream（`DFC_NATS_URL`）把物化出来的材料按块发布、再消费回来，
   字节与行值逐条对得上。

判据（对应卡上 A 项）：

- 第一次更新（只有 v1）让 s1 首采用并物化出 v1；
- 第二次更新把 b1 指向 v2：`ready` 前不激活目标集，`ready` 后
  `dfc_execution_resource_scope.active_resource_set_id` 切到目标集；
- **新版本在执行侧可见**：还没跑过的 s2 物化出 v2，并经同一个 broker 传输；
- **旧版本在跑**：s1 这次尝试已物化的清单没被改写（仍是 v1 行、仍是 T1 集），
  只有下一次尝试才会看到 v2；
- 推进边界：收据齐备前更新停在 `preparing`，`ready` 由 tick 提交，`applied/finished`
  分别归 worker 首采用与执行收尾，本用例不替它们推进。

没有 `DFC_NATS_URL` 时整模块 skip：这是真 broker 证据，缺 broker 时不伪造。
"""

from __future__ import annotations

import hashlib
import json
import os
import socket
from urllib.parse import urlsplit

import pytest

import support
import test_l4_prepared_pipeline as l4
import test_resource_update_tick_e2e as tick
from dfc.runtime.resources import codec
from dfc.runtime.resources import execution_inputs
from dfc.runtime.resources import materialize as materialize_module
from dfc.runtime.step import resource_input
from dfc.runtime.step import runner as runner_mod
from dfc.runtime.step.plan import StepPlan
from dfc.runtime.transport.protocol import subject_for
from dfc.services.exec import resource_update as ru
from dfc.store.pg import Database

RESOURCE_ID = "res_u1_bus"
VERSION_V1 = "ver_u1_v1"
VERSION_V2 = "ver_u1_v2"
FLOW_ID = "flow_u1_bus"
STEP_OLD = l4.STEP_ID  # "s1"：第一次更新就物化并跑起来的那步
STEP_NEW = "s2"  # 第二次更新 ready 之后才第一次物化的步骤
NODE_ID = l4.NODE_ID
ROWS_V1 = l4.ROWS_A
ROWS_V2 = [{"id": 1, "amt": 10}, {"id": 2, "amt": 20}, {"id": 3, "amt": 30}]
SNAPSHOT_V1 = l4.SNAPSHOT_A
SNAPSHOT_V2 = codec.pack(ROWS_V2)


# --------------------------------------------------------------------------- #
# 真 broker 门槛
# --------------------------------------------------------------------------- #
def _broker_url() -> str | None:
    url = os.environ.get("DFC_NATS_URL", "")
    if not url:
        return None
    parts = urlsplit(url.split(",")[0])
    try:
        with socket.create_connection(
            (parts.hostname or "127.0.0.1", parts.port or 4222), timeout=2.0
        ):
            pass
    except OSError:
        return None
    return url


BROKER_URL = _broker_url()

needs_broker = pytest.mark.skipif(
    BROKER_URL is None,
    reason="未设置可达的 DFC_NATS_URL（U1 数据面证据只在有真 broker 时跑）",
)


# --------------------------------------------------------------------------- #
# 造数
# --------------------------------------------------------------------------- #
async def _add_version(db: Database, version_id: str, snapshot: codec.Snapshot, *, no: int) -> None:
    """给资源追加一个版本，并把 `current_version_id` 指到它（与刷新路径同形）。"""

    created_by = await db.fetch_value("SELECT created_by FROM dfc_resource WHERE id = %s", (RESOURCE_ID,))
    assert created_by is not None, "资源不存在，先 _seed_resource"
    await db.execute(
        "INSERT INTO dfc_resource_version (id, resource_id, version_no, payload, sha256,"
        " size_bytes, row_count, columns, created_by, created_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            version_id,
            RESOURCE_ID,
            no,
            snapshot.payload,
            snapshot.sha256,
            snapshot.size_bytes,
            snapshot.row_count,
            json.dumps(list(snapshot.columns), ensure_ascii=False),
            str(created_by),
            l4.timeutil.fmt(),
        ),
    )
    await db.execute(
        "UPDATE dfc_resource SET current_version_id = %s WHERE id = %s", (version_id, RESOURCE_ID)
    )


async def _accept_update(
    api: support.Api,
    token: str,
    execution_id: str,
    version_id: str,
    sha: str,
    steps: list[str],
    *,
    db: Database | None = None,
) -> str:
    """经真实 HTTP 受理一次「把 b1 指向 version_id」的更新（服务端建目标集与冻结候选）。

    请求要带**每步**所依据的作用域版本（`expected_scope_revision`）与整体版本
    （`expected_revision`），与库里当前值不符会被拒
    （`resource_update.version_conflict`，"资源作用域已改变（步骤 s1 当前 N）"）。
    这里直接从库里读当前值，让用例专注在 U1 的可见性上。
    """

    revisions = {
        step_id: int((await tick._scope(db, execution_id, step_id))["revision"]) for step_id in steps
    }
    body = l4._body(
        max(revisions.values()),
        [
            l4._step_body(
                step_id,
                [l4._target("b1", RESOURCE_ID, version_id, sha)],
                scope_revision=revisions[step_id],
            )
            for step_id in steps
        ],
    )
    accepted = await api.post(
        f"/executions/{execution_id}/resource-updates",
        token=token,
        body=body,
        headers={"Idempotency-Key": l4._key()},
    )
    assert accepted.status == 202, accepted.raw
    return str(accepted.data["update_id"])


async def _drive_to_ready(db: Database, execution_id: str, update_id: str, steps: list[str]) -> None:
    """tick 一拍到 preparing，交齐收据后再 tick 一拍到 ready（与生产 tick 同形）。"""

    started = await tick._tick(db)
    preparing = await tick._update_row(db, execution_id, update_id)
    assert preparing["state"] == "preparing", (started, preparing)
    for step_id in steps:
        await ru.record_prepared_receipt(
            db,
            execution_id,
            update_id,
            step_id,
            **await tick._prepared_receipt(db, execution_id, update_id, step_id),
        )
    ticked = await tick._tick(db)
    ready = await tick._update_row(db, execution_id, update_id)
    assert ready["state"] == "ready", (ticked, ready)
    assert ready["ready_at"] is not None, ready


# --------------------------------------------------------------------------- #
# 执行侧：物化 + 打开输入（生产入口与子进程读入口都是真代码）
# --------------------------------------------------------------------------- #
async def _register(db: Database, execution_id: str, step_id: str) -> dict:
    return dict(
        await ru.register_lease_input(db, execution_id=execution_id, step_id=step_id, node_id=NODE_ID)
    )


def _read_manifest(execution_id: str, step_id: str, directory: str):
    path = execution_inputs.manifest_path(
        execution_id=execution_id, step_id=step_id, attempt=1, epoch=0, directory=directory
    )
    assert os.path.exists(path), f"{step_id} 没有物化出执行期输入清单：{path}"
    manifest = execution_inputs.StepInputManifest.load(path)
    assert manifest.ok is True, f"{step_id} 的清单不自证：{path}"
    plan = StepPlan(execution_id=execution_id, step_id=step_id, attempt=1, epoch=0)
    inputs = resource_input.open_step_inputs(plan, directory=directory)
    assert inputs.found is True, f"{step_id} 的清单没被 open_step_inputs 认出来：{path}"
    return manifest, inputs


def _versions(manifest) -> list[str]:
    return [str(entry.version_id) for entry in manifest.entries]


def _rows(inputs, binding: str) -> list[dict]:
    return [dict(row) for row in inputs.iter_rows(binding)]


# --------------------------------------------------------------------------- #
# 数据面：真 broker 发布 → 消费（每个执行流用完即 cleanup，别占流配额）
# --------------------------------------------------------------------------- #
async def _roundtrip_over_broker(execution_id: str, step_id: str, rows: list[dict]) -> list[dict]:
    from dfc.runtime.transport.nats_backend import NatsBus

    subject = subject_for(execution_id, step_id, runner_mod.OUTPUT_EDGE)
    payload = codec.encode(rows)
    headers = {
        runner_mod.HDR_KIND: "DATA",
        runner_mod.HDR_CHUNK_ID: f"{execution_id}-{step_id}-0",
        runner_mod.HDR_STEP_ID: step_id,
        runner_mod.HDR_PARTITION: "p1",
        runner_mod.HDR_ORDINAL: "0",
        runner_mod.HDR_ENCODING: str(codec.FORMAT_VERSION),
        runner_mod.HDR_SHA256: hashlib.sha256(payload).hexdigest(),
        runner_mod.HDR_BYTES: str(len(payload)),
        runner_mod.HDR_ROWS: str(len(rows)),
    }
    bus = NatsBus()
    try:
        await bus.provision(execution_id, [subject])
        await bus.publish(subject, payload, headers=headers)
        got: list[bytes] = []
        async for _seq, chunk, _headers in bus.consume(subject, f"dfc_{step_id}_out", None):
            got.append(chunk)
        assert got == [payload], f"经 broker 取回的材料与发布的不一致（{len(got)} 条）"
        return codec.decode(got[0])
    finally:
        await bus.cleanup(execution_id)
        await bus.close()


# --------------------------------------------------------------------------- #
# 场景
# --------------------------------------------------------------------------- #
async def _scenario(api: support.Api, db: Database, directory: str) -> None:
    token = await api.ready_token()
    admin_id = await db.fetch_value("SELECT id FROM dfc_user WHERE account = 'admin'")
    assert admin_id is not None

    # 1. 资源只有 v1；流程两步；起执行，s1 先跑。
    await l4._seed_resource(
        db, RESOURCE_ID, created_by=str(admin_id), versions=[(VERSION_V1, SNAPSHOT_V1)]
    )
    await l4._seed_runnable_flow(db, FLOW_ID, steps=[STEP_OLD, STEP_NEW])
    execution_id = await l4._start_execution(api, db, token, flow_id=FLOW_ID)

    # 2. 第一次更新只指向 s1、版本仍是 v1：让冻结集 T1 有来源，走完整 HTTP+tick 链。
    setup_update = await _accept_update(
        api, token, execution_id, VERSION_V1, SNAPSHOT_V1.sha256, [STEP_OLD], db=db
    )
    await _drive_to_ready(db, execution_id, setup_update, [STEP_OLD])
    ready_setup = await tick._update_row(db, execution_id, setup_update)
    assert ready_setup["state"] == "ready", ready_setup

    # 3. s1 的派工入口：首采用（ready→applied）+ 物化 v1。
    adopted = await _register(db, execution_id, STEP_OLD)
    assert adopted.get("status") in ("adopted", "ready", "no_update"), adopted
    manifest_v1, inputs_v1 = _read_manifest(execution_id, STEP_OLD, directory)
    assert _versions(manifest_v1) == [VERSION_V1], _versions(manifest_v1)
    assert _rows(inputs_v1, "b1") == ROWS_V1
    set_v1 = manifest_v1.resource_set_id
    assert set_v1, manifest_v1
    scope_old = await tick._scope(db, execution_id, STEP_OLD)
    # 清单按 active 集物化；首采用的 initial 集是受理时快照的「原状态」，与 active 不同。
    assert scope_old["active_resource_set_id"] == set_v1, scope_old
    initial_v1 = scope_old["initial_resource_set_id"]
    assert initial_v1, scope_old
    assert (await tick._update_row(db, execution_id, setup_update))["state"] != "ready", "首采用没把更新推进出 ready"

    # 4. 数据面：v1 材料经真 broker 走一遍（发布腿 + 消费腿都真）。
    assert await _roundtrip_over_broker(execution_id, STEP_OLD, ROWS_V1) == ROWS_V1

    # 5. 资源出 v2（当前版本切到 v2），受理一次把 b1 指向 v2 的更新（s1 与 s2 都在范围内）。
    await _add_version(db, VERSION_V2, SNAPSHOT_V2, no=2)
    # s2 已经进入运行态（受理更新要求步骤不是 pending），但它的输入还没物化。
    await l4._mark_step_running(db, execution_id, STEP_NEW)
    upgrade = await _accept_update(
        api, token, execution_id, VERSION_V2, SNAPSHOT_V2.sha256, [STEP_OLD, STEP_NEW], db=db
    )
    assert (await tick._update_row(db, execution_id, upgrade))["state"] == "accepted"

    # 6. 一拍 tick → preparing；此刻绝不能激活目标集（D-160 热更新边界）。
    started = await tick._tick(db)
    assert started["resource_updates"] >= 1, started
    preparing = await tick._update_row(db, execution_id, upgrade)
    assert preparing["state"] == "preparing", preparing
    step_rows = await tick._step_rows(db, execution_id, upgrade)
    targets = {step_id: step_rows[step_id]["target_resource_set_id"] for step_id in (STEP_OLD, STEP_NEW)}
    assert all(targets.values()), targets
    # 目标集是**按步**建的：s1 与 s2 各拿一份，且都不是 s1 原来的 T1。
    assert targets[STEP_OLD] != targets[STEP_NEW], targets
    assert targets[STEP_OLD] != set_v1, targets
    for step_id in (STEP_OLD, STEP_NEW):
        assert (await tick._scope(db, execution_id, step_id))["active_resource_set_id"] != targets[step_id]

    # 7. 两步收据齐备 → 再一拍 tick 才提交 ready 并激活目标集。
    for step_id in (STEP_OLD, STEP_NEW):
        await ru.record_prepared_receipt(
            db,
            execution_id,
            upgrade,
            step_id,
            **await tick._prepared_receipt(db, execution_id, upgrade, step_id),
        )
    promoted = await tick._tick(db)
    assert promoted["resource_updates"] >= 1, promoted
    ready = await tick._update_row(db, execution_id, upgrade)
    assert ready["state"] == "ready", ready
    assert ready["ready_at"] is not None, ready
    for step_id in (STEP_OLD, STEP_NEW):
        scope = await tick._scope(db, execution_id, step_id)
        assert scope["active_resource_set_id"] == targets[step_id], (step_id, scope)

    # 8. 新版本在执行侧可见：还没跑过的 s2 第一次派工物化出 v2，并经同一个 broker 传输。
    await _register(db, execution_id, STEP_NEW)
    manifest_v2, inputs_v2 = _read_manifest(execution_id, STEP_NEW, directory)
    assert _versions(manifest_v2) == [VERSION_V2], _versions(manifest_v2)
    assert manifest_v2.resource_set_id == targets[STEP_NEW], manifest_v2.resource_set_id
    assert _rows(inputs_v2, "b1") == ROWS_V2
    assert await _roundtrip_over_broker(execution_id, STEP_NEW, ROWS_V2) == ROWS_V2

    # 9. 旧版本在跑：s1 这次尝试的清单没被改写，仍是 v1 / T1，只有下次尝试才会换。
    manifest_old, inputs_old = _read_manifest(execution_id, STEP_OLD, directory)
    assert _versions(manifest_old) == [VERSION_V1], _versions(manifest_old)
    assert manifest_old.resource_set_id == set_v1, manifest_old.resource_set_id
    assert _rows(inputs_old, "b1") == ROWS_V1
    scope_old_after = await tick._scope(db, execution_id, STEP_OLD)
    assert scope_old_after["initial_resource_set_id"] == initial_v1
    assert scope_old_after["active_resource_set_id"] == targets[STEP_OLD]
    assert await _roundtrip_over_broker(execution_id, STEP_OLD, ROWS_V1) == ROWS_V1

    # 10. 收尾边界：更新停在 ready（applied 归首采用、finished 归执行收尾）。
    still = await tick._update_row(db, execution_id, upgrade)
    assert still["state"] == "ready", still


@needs_broker
def test_update_becomes_visible_on_execution_side_over_real_bus(api_db, monkeypatch, tmp_path) -> None:
    directory = str(tmp_path / "mmap")
    os.makedirs(directory, exist_ok=True)
    monkeypatch.setenv(materialize_module.ENV_DIR, directory)

    async def scenario(api, db: Database) -> None:
        await _scenario(api, db, directory)

    l4._run(api_db, monkeypatch, scenario)
