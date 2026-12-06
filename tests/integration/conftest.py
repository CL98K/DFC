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

import os
import shutil
import uuid
from pathlib import Path

import pytest

from dfc.runtime.resources import materialize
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


@pytest.fixture(scope="session")
def _session_mmap_directory() -> str:
    """整个集成会话共用一个**私有的**产物目录（`DFC_RESOURCE_MMAP_DIR`）。

    产品默认目录是 `<系统临时目录>/dfc-resource-mmap`，所有集成用例共用：旧布局的
    单文件产物（`DFCMATL1`）、别处留下的同名半成品都会跨用例残留，`materialize`
    的 fail-closed 就会把「首采用」之类的用例拖成 `resource.materialize_corrupt`。
    产物目录属于运行期状态而非被测契约，因此整个会话固定到一个可回收的私有目录。

    目录放在仓库内的 `TEMP/`（Windows 上 `tempfile.mkdtemp` 在本机 ACL 下不可写），
    会话结束递归删除；只读位（0444/0555）先放开再删，否则 Windows 删不掉。
    """
    root = Path(__file__).resolve().parents[2] / "TEMP" / (
        f"pytest-mmap-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    )
    root.mkdir(parents=True, exist_ok=True)
    previous = os.environ.get(materialize.ENV_DIR)
    os.environ[materialize.ENV_DIR] = str(root)
    try:
        yield str(root)
    finally:
        if previous is None:
            os.environ.pop(materialize.ENV_DIR, None)
        else:
            os.environ[materialize.ENV_DIR] = previous
        _force_remove(root)


@pytest.fixture(autouse=True)
def _mmap_directory_stays_private(_session_mmap_directory: str) -> None:
    """每个用例开始前把产物目录重新钉回会话私有目录。

    有测试用 `os.environ.pop(ENV_DIR)` 自己收尾（`test_resource_input_child_e2e`、
    `test_resource_materialize_exec`），进程级环境变量一旦被 pop，后面所有用例就会
    悄悄退回产品默认目录，会话级隔离等于没做。逐用例重钉一次，成本可忽略。
    """
    os.environ[materialize.ENV_DIR] = _session_mmap_directory


def _force_remove(root: Path) -> None:
    for base, dirs, files in os.walk(root, topdown=False):
        for name in files:
            try:
                os.chmod(os.path.join(base, name), 0o666)
            except OSError:
                pass
        for name in dirs:
            try:
                os.chmod(os.path.join(base, name), 0o777)
            except OSError:
                pass
    shutil.rmtree(root, ignore_errors=True)
