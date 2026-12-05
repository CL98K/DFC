"""integration 目录的用例级隔离。

`dfc/services/system/bus_snapshot.py` 的实时样本仓是**进程内存单例**：用例之间
共享同一进程，因此一个用例 `remember()` 进去的样本、或 `configure()` 改过的
采样节拍，会漏到后面的用例里。典型症状是 `tests/integration/test_exec_api.py::
test_execution_bus_and_layout`：它断言的是「本进程还没有任何样本」，单跑得到
`broker_observation=missing`/`not_queried`；但同进程里先跑过
`tests/integration/test_bus_api.py`（`_apply()` 造数后不清理）或
`tests/integration/test_bus_ingest.py`（用例开头 `reset()`、结尾不清理），
`exe_bus` 的两条腿就被留了下来，于是变成 `present`（样本还新鲜）或
`unavailable`（样本已超过 3 × `bus_sample_interval_sec` 变成 stale）。

`reset()` 与 `configure()` 是两个独立维度：`reset()` 只清 rings/snapshots/builds，
不回退节拍；`configure(interval_seconds=None)` 只回退节拍，不清样本。两者都要做，
且失败路径也必须复原（否则一条红用例会把污染带给后面所有用例）。
"""

from __future__ import annotations

import pytest

from dfc.services.system import bus_snapshot


@pytest.fixture(autouse=True)
def _bus_snapshot_isolation() -> None:
    """每个用例前后都把进程内实时样本仓与采样节拍复原成契约默认。"""
    bus_snapshot.configure(interval_seconds=None)
    bus_snapshot.reset()
    try:
        yield
    finally:
        bus_snapshot.configure(interval_seconds=None)
        bus_snapshot.reset()