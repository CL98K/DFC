"""计划文件的凭据口径（§3.4.1 凭据不落库 / §2.2 子进程不连元数据库）。

复核 P0 的实证：`data/plans/node_*/done/*.json` 里 `source.source_identity.secret`
是明文口令（`111111`），任何能读该目录的进程都能拿到。这里锁死两条：

1. `dispatch.plan_to_json` / `write_plan` 不写 `secret`，只写 `ds_id` 作回解线索；
2. `placement.attach_credentials` 由 worker 父进程从元库现解口令注入内存计划，
   子进程只从 IPC（pickle）拿到补好的计划，明文永远不落盘。

真库端到端（`_identity` 走 `dfc_datasource.cred_cipher` + keyring 解密）由
`tests/integration/test_runtime_worker.py` 覆盖；这里用假 `_identity` 只验接线。
"""

from __future__ import annotations

import asyncio
import functools
import json
from typing import Any

from rt_ports import PORTS

from dfc.runtime.step.plan import SinkPlan, SourcePlan, StepPlan
from dfc.runtime.worker import dispatch, placement

attach_credentials = functools.partial(placement.attach_credentials, ports=PORTS)

SECRET = "111111"


def _plan(*, with_ds_id: bool = True) -> StepPlan:
    """源 + 汇各带一个明文口令的完整计划（模拟改坏之前的落盘形状）。"""
    source_identity: dict[str, Any] = {
        "ds_type": "mysql",
        "ds": {"id": "ds_aaa", "name": "源库", "type": "mysql", "config": {"host": "127.0.0.1"}},
        "secret": SECRET,
    }
    target_identity: dict[str, Any] = {
        "ds_type": "postgresql",
        "ds": {"id": "ds_bbb", "name": "汇库", "type": "postgresql", "config": {}},
        "secret": SECRET,
    }
    if with_ds_id:
        source_identity["ds_id"] = "ds_aaa"
        target_identity["ds_id"] = "ds_bbb"
    else:
        # 旧计划文件没有 `ds_id`，只有 `ds.id`
        source_identity.pop("ds_id", None)
        target_identity.pop("ds_id", None)
    return StepPlan(
        execution_id="exe_1",
        step_id="k1",
        source=SourcePlan(
            execution_id="exe_1",
            step_id="k1",
            plan_id="sp_1",
            source_identity=source_identity,
            read_spec={"schema": "", "table": "dfc.smoke"},
            source_version={"ds_id": "ds_aaa", "table": "dfc.smoke"},
        ),
        sink=SinkPlan(
            execution_id="exe_1",
            step_id="k1",
            target_identity=target_identity,
            write_spec={"table": "kafka_wide", "match_keys": ["order_no"]},
        ),
    )


# --------------------------------------------------------------------------- #
# 落盘：去口令、留 ds_id
# --------------------------------------------------------------------------- #
def test_plan_to_json_has_no_secret() -> None:
    raw = dispatch.plan_to_json(_plan())

    assert "secret" not in raw["source"]["source_identity"]
    assert "secret" not in raw["sink"]["target_identity"]
    assert raw["source"]["source_identity"]["ds_id"] == "ds_aaa"
    assert raw["sink"]["target_identity"]["ds_id"] == "ds_bbb"
    # 数据源文档本身（不含口令）要留着：worker 拿它连库
    assert raw["source"]["source_identity"]["ds"]["config"]["host"] == "127.0.0.1"


def test_write_plan_leaves_no_plaintext(tmp_path: Any) -> None:
    path = dispatch.write_plan(tmp_path / "exe_1__k1__0.json", _plan())
    text = path.read_text(encoding="utf-8")

    assert SECRET not in text
    assert json.loads(text)["source"]["source_identity"]["ds_id"] == "ds_aaa"


def test_round_trip_starts_without_secret() -> None:
    """读回来的计划口令为空——必须靠 `attach_credentials` 现解，否则子进程连不上库。"""
    plan = dispatch.plan_from_dict(dispatch.plan_to_json(_plan()))

    assert plan.source is not None and plan.source.secret == ""
    assert plan.sink is not None and plan.sink.secret == ""


def test_plan_ds_id_falls_back_to_ds_document() -> None:
    """旧计划文件只有 `ds.id`：回解线索不能断，否则存量计划跑不动。"""
    legacy = {"ds_type": "mysql", "ds": {"id": "ds_aaa"}, "secret": SECRET}

    assert placement._plan_ds_id(legacy) == "ds_aaa"
    assert placement._plan_ds_id({"ds_type": "mysql"}) == ""
    # 新写出的计划文件一定自带 `ds_id`（不依赖 `ds` 文档形状）
    raw = dispatch.plan_to_json(_plan(with_ds_id=False))
    assert raw["source"]["source_identity"]["ds_id"] == "ds_aaa"


# --------------------------------------------------------------------------- #
# 注入：父进程现解口令
# --------------------------------------------------------------------------- #
def test_attach_credentials_injects_both_sides(monkeypatch: Any) -> None:
    seen: list[str] = []

    async def fake_identity(db: Any, ds_id: str, *, keyring: Any, ports: Any = None) -> dict[str, Any]:
        seen.append(ds_id)
        return {
            "ds_type": "mysql" if ds_id == "ds_aaa" else "postgresql",
            "ds": {"id": ds_id, "config": {"host": "10.0.0.1"}},
            "secret": f"pw-{ds_id}",
        }

    monkeypatch.setattr(placement, "_identity", fake_identity)
    plan = dispatch.plan_from_dict(dispatch.plan_to_json(_plan()))

    out = asyncio.run(attach_credentials(object(), plan, keyring=None))

    assert out is plan
    assert seen == ["ds_aaa", "ds_bbb"]
    assert plan.source is not None and plan.source.secret == "pw-ds_aaa"
    assert plan.sink is not None and plan.sink.secret == "pw-ds_bbb"
    # 配置以现读为准（计划可能已经躺了几十秒）
    assert plan.source.ds["config"]["host"] == "10.0.0.1"


def test_attach_credentials_skips_identity_without_ds_id(monkeypatch: Any) -> None:
    called: list[str] = []

    async def fake_identity(db: Any, ds_id: str, *, keyring: Any, ports: Any = None) -> dict[str, Any]:
        called.append(ds_id)
        return {"ds_type": "", "ds": {}, "secret": "x"}

    monkeypatch.setattr(placement, "_identity", fake_identity)
    plan = StepPlan(
        execution_id="exe_2",
        step_id="t1",
        source=SourcePlan(
            execution_id="exe_2", step_id="t1", plan_id="sp_2", source_identity={"ds_type": "mysql"}
        ),
    )

    asyncio.run(attach_credentials(object(), plan, keyring=None))

    assert called == []
    assert plan.source is not None and plan.source.secret == ""
