"""worker 节点准入闸门 + 隔离探针 roles 形状的单元测试。

背景（真机 38 复验，`deploy/evidence/task38-node-isolation-admission.txt`）：

1. `deploy/scripts/node_isolation_probe.py::assess` 只按 `{"node": {...}}` 字典读
   `roles`，而契约/真机的 `roles` 是**数组**，于是 `node_role_active` 恒 false；
2. `WorkerSupervisor.acquire_lease` 只按 scope 字符串抢租约，
   `--node-id node_does_not_exist` 也会 `worker_ready`。

这里用替身 DB 精确锁定四条准入分支（存在 / 不存在 / 已删除 / DB 不可达），
以及探针两种 `roles` 形状。不接触真机与真库。
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
from pathlib import Path
from typing import Any

import pytest

from dfc.runtime.worker.supervisor import (
    NodeNotAdmitted,
    WorkerSupervisor,
)
from rt_ports import PORTS

ROOT = Path(__file__).resolve().parents[2]


def _load_probe():
    name = "dfc_probe_worker_admission"
    spec = importlib.util.spec_from_file_location(
        name, ROOT / "deploy" / "scripts" / "node_isolation_probe.py"
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


probe = _load_probe()


# ----------------------------------------------------------------------
# 替身 DB：只实现 supervisor 用到的那几条 SQL
# ----------------------------------------------------------------------
ADMITTED_ROW = {"status": "ok", "deleted_at": None, "legacy_retired_at": None}


class FakeDb:
    """记录每条 SQL 的最小替身；`node_row` 决定准入查询的答案。"""

    def __init__(
        self,
        *,
        node_row: dict[str, Any] | None = ADMITTED_ROW,
        node_error: BaseException | None = None,
        lease_epoch: int = 7,
        lease_held: bool = False,
    ) -> None:
        self.calls: list[tuple[str, tuple[Any, ...]]] = []
        self.node_row = node_row
        self.node_error = node_error
        self.lease_epoch = lease_epoch
        self.lease_held = lease_held

    def sqls(self) -> list[str]:
        return [sql for sql, _ in self.calls]

    def hit(self, marker: str) -> bool:
        return any(marker in sql for sql in self.sqls())

    async def fetch_one(self, sql: str, params: tuple[Any, ...] = ()) -> Any:
        normalized = " ".join(sql.split())
        self.calls.append((normalized, tuple(params)))
        if "FROM dfc_node" in normalized:
            if self.node_error is not None:
                raise self.node_error
            return self.node_row
        if normalized.startswith("INSERT INTO dfc_role_lease"):
            return None if self.lease_held else {"epoch": self.lease_epoch}
        if "FROM dfc_role_lease" in normalized:
            return {"owner_instance_id": "other:1", "epoch": 42, "lease_until": None}
        raise AssertionError(f"未预期的查询：{normalized}")

    async def execute(self, sql: str, params: tuple[Any, ...] = ()) -> int:  # pragma: no cover
        raise AssertionError(f"准入/取租路径不该走 execute：{' '.join(sql.split())}")


def _supervisor(db: FakeDb, *, node_id: str = "node_admission_1") -> WorkerSupervisor:
    return WorkerSupervisor(db, "postgresql://unused/dfc", node_id=node_id, ports=PORTS)


# ----------------------------------------------------------------------
# ① 准入：节点存在 → 通过
# ----------------------------------------------------------------------
def test_registered_node_passes_and_takes_lease() -> None:
    """`dfc_node` 有存活行 → 正常取租约，且准入查询发生在写租约之前。"""
    db = FakeDb(lease_epoch=3)
    epoch = asyncio.run(_supervisor(db).acquire_lease())

    assert epoch == 3
    assert len(db.calls) >= 2, db.calls
    assert "FROM dfc_node WHERE id = %s" in db.calls[0][0], "准入必须先于抢租"
    assert db.calls[0][1] == ("node_admission_1",)
    assert db.hit("INSERT INTO dfc_role_lease")


# ----------------------------------------------------------------------
# ② 准入：节点不存在 → 拒绝
# ----------------------------------------------------------------------
def test_unregistered_node_is_rejected_before_leasing(caplog: pytest.LogCaptureFixture) -> None:
    """`dfc_node` 无此行（如 `--node-id node_does_not_exist`）→ 拒绝，且不写租约行。"""
    db = FakeDb(node_row=None)
    supervisor = _supervisor(db, node_id="node_does_not_exist")

    with caplog.at_level("ERROR"):
        with pytest.raises(NodeNotAdmitted) as excinfo:
            asyncio.run(supervisor.acquire_lease())

    assert excinfo.value.code == "worker.node_not_registered"
    assert excinfo.value.reason == "missing"
    assert "node_does_not_exist" in str(excinfo.value)
    assert not db.hit("INSERT INTO dfc_role_lease"), "拒绝时不得抢租约"
    assert supervisor.lease_epoch == 0, "拒绝时不得建立 epoch"
    assert any(
        getattr(record, "event", "") == "worker.node_not_registered"
        for record in caplog.records
    ), [record.getMessage() for record in caplog.records]


# ----------------------------------------------------------------------
# ③ 准入：已删除 / 已退役 → 拒绝
# ----------------------------------------------------------------------
@pytest.mark.parametrize(
    "node_row,reason",
    [
        ({"status": "lost", "deleted_at": "2026-12-06T01:00:00Z", "legacy_retired_at": None}, "deleted"),
        ({"status": "ok", "deleted_at": None, "legacy_retired_at": "2026-12-06T02:00:00Z"}, "retired"),
    ],
)
def test_deleted_or_retired_node_is_rejected(node_row: dict[str, Any], reason: str) -> None:
    """逻辑删除/逻辑退役的行与「不存在」同样不可准入（`load_alive_node` 同一口径）。"""
    db = FakeDb(node_row=node_row)

    with pytest.raises(NodeNotAdmitted) as excinfo:
        asyncio.run(_supervisor(db).acquire_lease())

    assert excinfo.value.reason == reason
    assert not db.hit("INSERT INTO dfc_role_lease")


# ----------------------------------------------------------------------
# ④ 准入：DB 不可达 → 拒绝，且与「节点不存在」可区分
# ----------------------------------------------------------------------
def test_db_unreachable_is_rejected_not_swallowed(caplog: pytest.LogCaptureFixture) -> None:
    """读不到 `dfc_node` 时异常必须冒泡（`launch` 据此落 `EXIT_DB`），不得放行。"""
    db = FakeDb(node_error=RuntimeError("connection refused"))

    with caplog.at_level("ERROR"):
        with pytest.raises(RuntimeError) as excinfo:
            asyncio.run(_supervisor(db).acquire_lease())

    assert not isinstance(excinfo.value, NodeNotAdmitted), "DB 故障必须与节点未登记区分"
    assert "connection refused" in str(excinfo.value), "原始异常必须原样抛出"
    assert not db.hit("INSERT INTO dfc_role_lease"), "DB 不可达时不得抢租约"
    assert any(
        getattr(record, "event", "") == "worker.node_admission_unverified"
        for record in caplog.records
    ), [record.getMessage() for record in caplog.records]


def test_explicit_scope_is_not_node_bound() -> None:
    """显式传入的非节点 scope 不绑定 `dfc_node`：既有（测试/临时）语义不变。"""
    db = FakeDb(node_row=None, lease_epoch=1)

    epoch = asyncio.run(_supervisor(db).acquire_lease("lease-scope"))

    assert epoch == 1
    assert not db.hit("FROM dfc_node"), "非节点 scope 不该做节点准入"


# ----------------------------------------------------------------------
# ⑤ 探针：`roles` 两种形状都要读出 node 状态
# ----------------------------------------------------------------------
def _readiness(roles: Any, *, ready: bool = True, isolation: dict[str, Any] | None = None) -> dict[str, Any]:
    dependencies: dict[str, Any] = {}
    if isolation is not None:
        dependencies["worker_isolation"] = isolation
    return {"ready": ready, "roles": roles, "dependencies": dependencies}


# 首版合同唯一合法投影：只有 state=unknown，不带自由 detail。
ISOLATION_UNKNOWN = {"state": "unknown"}


def _check(assessment: Any, name: str):
    for check in assessment.checks:
        if check.name == name:
            return check
    raise AssertionError(f"没有 {name} 这一项：{[c.name for c in assessment.checks]}")


@pytest.mark.parametrize(
    "roles",
    [
        # 字典形状（旧支持）：role 名在 key 上
        {"node": {"status": "active"}},
        # 字典形状：条目内部自带 role
        {"node": {"role": "node", "state": "active"}},
        # 数组形状（契约/真机）：条目自带 role
        [
            {"role": "api", "instance_id": "api@h:1", "state": "active"},
            {"role": "node", "instance_id": "node_1", "state": "active"},
        ],
        # 数组形状：用 name 代替 role
        [{"name": "node", "state": "ACTIVE"}],
    ],
)
def test_probe_reads_node_role_from_both_shapes(roles: Any) -> None:
    """数组/字典两种 `roles` 都能判出 `node_role_active`（缺陷 1 的回归）。"""
    assessment = probe.assess(_readiness(roles, isolation=ISOLATION_UNKNOWN))

    assert _check(assessment, "node_role_active").ok, _check(assessment, "node_role_active").detail
    assert assessment.ok, assessment.message


@pytest.mark.parametrize(
    "roles",
    [
        # 数组里没有 node 条目（真机 38 复跑时 node 尚未起 agent 的形态）
        [{"role": "api", "state": "active"}, {"role": "sched", "state": "active"}],
        # 有 node 条目但状态不是 active
        [{"role": "node", "state": "expired"}],
        # 字典形状下 node 状态不对
        {"node": {"state": "unknown"}},
        # roles 缺失/类型不对
        None,
        [],
    ],
)
def test_probe_rejects_missing_or_inactive_node_role(roles: Any) -> None:
    """找不到 active 的 node 条目时仍判 FAIL（不放宽判据）。"""
    assessment = probe.assess(_readiness(roles, isolation=ISOLATION_UNKNOWN))

    assert not assessment.ok
    assert not _check(assessment, "node_role_active").ok


def test_probe_from_file_accepts_both_shapes(tmp_path: Path) -> None:
    """`--from-file` 直接吃两种形状的 readiness JSON：都判 PASS、退出码 0。"""
    payloads = {
        "dict.json": _readiness({"node": {"status": "active"}}, isolation=ISOLATION_UNKNOWN),
        "list.json": _readiness(
            [
                {"role": "api", "state": "active"},
                {"role": "node", "state": "active", "instance_id": "node_1"},
            ],
            isolation=ISOLATION_UNKNOWN,
        ),
    }
    for filename, payload in payloads.items():
        path = tmp_path / filename
        path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")

        out = __import__("io").StringIO()
        code = probe.main(["--from-file", str(path), "--json"], out=out)
        report = json.loads(out.getvalue())

        assert code == probe.EXIT_OK, (filename, report)
        assert report["ok"] is True, (filename, report)


def test_probe_from_file_list_shape_without_node_fails(tmp_path: Path) -> None:
    """数组形状缺 node 条目 → 退出码 1（与真机 38 复跑同形）。"""
    path = tmp_path / "list-no-node.json"
    path.write_text(
        json.dumps(_readiness([{"role": "api", "state": "active"}], isolation=ISOLATION_UNKNOWN)),
        encoding="utf-8",
    )

    out = __import__("io").StringIO()
    code = probe.main(["--from-file", str(path), "--json"], out=out)

    assert code == probe.EXIT_FAIL
    report = json.loads(out.getvalue())
    failed = {check["name"] for check in report["checks"] if not check["ok"]}
    assert failed == {"node_role_active"}, report
