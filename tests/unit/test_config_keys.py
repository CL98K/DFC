"""`dfc.config` 的部署期配置键出口（D-194）离线单测。

判据：

- `docs/design/部署与运维.md` §3.1（:101-104）把 `DFC_NATS_URL`、
  `DFC_NODE_INSTALL_ROOTS_LINUX` / `DFC_NODE_INSTALL_ROOTS_WINDOWS`、
  `DFC_NODE_PROTECTED_PATHS` 与 `DFC_RESOURCE_IMPORT_*` 列为部署键；
  安装允许根「默认均 `[]`」，暂存目录「必填、无默认」。
- `docs/design/数织云DFC架构设计.md:1920`：`DFC_NATS_URL` 是逗号分隔的种子地址，
  **文档没有规定默认值**，所以这里断言「未配置 = 空元组」而不是某个本机默认值。
- `DFC_DB_POOL_MAX` 的池预算口径是 `min(16, 2×CPU)`（部署与运维 §3.1），显式设置时
  以显式值为准。

被测行为：

- 键名与读取出口只在 `dfc.config` 定义一处，其它模块不再直接摸 `os.environ`；
- 读取是**每次调用实时读**，不是 import 期冻结 —— 否则 `monkeypatch.setenv` 注入不生效
  （`tests/integration/test_node_install_policy.py` 与 `tests/conftest.py` 都靠注入）；
- 坏 JSON 仍在领域模块 fail closed（`InstallPolicyError`），配置层只负责取原始文本，
  因为失败文案面向管理员，且必须在受理期而不是启动期生效。

验证边界：不连数据库、不启动 HTTP 服务、不碰 ssh；没有验证真机路径语义，也没有验证
`DFC_NATS_URL` 的消费方 —— 按 D-194 口径它目前只是「配置就位、消费方待接」。
"""

from __future__ import annotations

import importlib
import os
from typing import Any

import pytest

from dfc import config
from dfc.services.node import install_policy
from dfc.services.resource import tabular


@pytest.fixture()
def load_config(monkeypatch: pytest.MonkeyPatch):
    """reload `dfc.config` 以重算 import 期常量；退出时还原环境与模块状态。

    只用于验证 `DFC_DB_POOL_MAX` 这类**在 import 期求值**的常量。reload 会改到同进程
    其它用例看到的模块状态，所以 teardown 里按键还原环境再 reload 一次。
    """
    originals: dict[str, str | None] = {}

    def _set(key: str, value: str | None) -> None:
        if key not in originals:
            originals[key] = os.environ.get(key)
        if value is None:
            monkeypatch.delenv(key, raising=False)
        else:
            monkeypatch.setenv(key, value)

    def _load(**env: str | None) -> Any:
        for key, value in env.items():
            _set(key, value)
        return importlib.reload(config)

    yield _load

    for key, value in originals.items():
        if value is None:
            monkeypatch.delenv(key, raising=False)
        else:
            monkeypatch.setenv(key, value)
    importlib.reload(config)


# --------------------------------------------------------------------------- #
# DFC_DB_POOL_MAX：min(16, 2×CPU)，显式设置优先
# --------------------------------------------------------------------------- #
def test_db_pool_max_default_tracks_cpu_count(load_config):
    mod = load_config(DFC_DB_POOL_MAX=None)
    assert mod.DB_POOL_MAX == min(16, 2 * (os.cpu_count() or 1))


def test_db_pool_max_explicit_value_wins(load_config):
    mod = load_config(DFC_DB_POOL_MAX="3")
    assert mod.DB_POOL_MAX == 3


# --------------------------------------------------------------------------- #
# DFC_NATS_URL：逗号分隔的种子；文档无默认值 ⇒ 未配置即空
# --------------------------------------------------------------------------- #
def test_nats_seeds_unset_is_empty(load_config):
    mod = load_config(DFC_NATS_URL=None)
    assert mod.nats_seeds() == ()


def test_nats_seeds_split_and_strip(load_config):
    mod = load_config(DFC_NATS_URL=" nats://a:4222 , , nats://b:4222 ")
    assert mod.nats_seeds() == ("nats://a:4222", "nats://b:4222")


def test_getters_read_env_on_every_call(load_config, monkeypatch: pytest.MonkeyPatch):
    mod = load_config(DFC_NATS_URL=None)
    assert mod.nats_seeds() == ()
    monkeypatch.setenv("DFC_NATS_URL", "nats://c:4222")
    assert mod.nats_seeds() == ("nats://c:4222",)


# --------------------------------------------------------------------------- #
# 安装允许根 / 受保护目录：按 OS 分流，原样返回文本
# --------------------------------------------------------------------------- #
def test_node_install_roots_split_by_os(load_config):
    mod = load_config(
        DFC_NODE_INSTALL_ROOTS_LINUX='["/opt/dfc"]',
        DFC_NODE_INSTALL_ROOTS_WINDOWS='["C:\\\\DFC"]',
    )
    assert mod.node_install_roots(False) == '["/opt/dfc"]'
    assert mod.node_install_roots(True) == '["C:\\\\DFC"]'


def test_node_install_roots_unset_is_none(load_config):
    mod = load_config(DFC_NODE_INSTALL_ROOTS_LINUX=None, DFC_NODE_INSTALL_ROOTS_WINDOWS=None)
    assert mod.node_install_roots(False) is None
    assert mod.node_install_roots(True) is None


def test_node_protected_paths_passthrough(load_config):
    mod = load_config(DFC_NODE_PROTECTED_PATHS='{"n1": ["/etc"]}')
    assert mod.node_protected_paths() == '{"n1": ["/etc"]}'


# --------------------------------------------------------------------------- #
# DFC_RESOURCE_IMPORT_*：键名拼装 + 原始文本
# --------------------------------------------------------------------------- #
def test_resource_import_key_and_env(load_config, monkeypatch: pytest.MonkeyPatch):
    mod = load_config(DFC_RESOURCE_IMPORT_MAX_CELLS="7")
    assert mod.resource_import_key("MAX_CELLS") == "DFC_RESOURCE_IMPORT_MAX_CELLS"
    assert mod.resource_import_env("MAX_CELLS") == "7"
    # 暂存目录没有默认值：未配置就是 None（由 tabular 侧拒）。
    # 会话级 conftest 会为导入用例注入这个键，所以这里先清掉再断言。
    monkeypatch.delenv("DFC_RESOURCE_IMPORT_SCRATCH_DIR", raising=False)
    assert mod.resource_import_env("SCRATCH_DIR") is None


# --------------------------------------------------------------------------- #
# 消费方真的走了 config：tabular 的预算前缀/取值、install_policy 的 fail closed
# --------------------------------------------------------------------------- #
def test_tabular_env_prefix_unchanged():
    # `tests/conftest.py` 用 `tabular._ENV_PREFIX + "SCRATCH_DIR"` 注入，名字不能改
    assert tabular._ENV_PREFIX == "DFC_RESOURCE_IMPORT_"


def test_tabular_budget_reads_through_config(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv(tabular._ENV_PREFIX + "MAX_CELLS", "7")
    monkeypatch.setenv(tabular._ENV_PREFIX + "SCRATCH_DIR", "/tmp/scratch")
    budget = tabular.budget()
    assert budget.max_cells == 7
    assert budget.scratch_dir == "/tmp/scratch"


def test_tabular_budget_defaults_when_unset(monkeypatch: pytest.MonkeyPatch):
    for suffix in (
        "CONCURRENCY",
        "MAX_UNCOMPRESSED_BYTES",
        "MAX_COMPRESSION_RATIO",
        "MAX_COLUMNS",
        "MAX_CELLS",
        "MAX_SECONDS",
        "MAX_PARSE_BYTES",
        "SCRATCH_DIR",
    ):
        monkeypatch.delenv(tabular._ENV_PREFIX + suffix, raising=False)
    budget = tabular.budget()
    assert budget.max_cells == tabular.DEFAULT_MAX_CELLS
    assert budget.max_seconds == tabular.DEFAULT_MAX_SECONDS
    assert budget.scratch_dir == ""


def test_unset_roots_still_refuses_install(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delenv(install_policy.ROOTS_LINUX_ENV, raising=False)
    # 未配置允许根 = 空元组（不允许 install），但不是异常
    assert install_policy.allowed_roots(False) == ()


@pytest.mark.parametrize("value", ["{", '{"a": 1}', "not json"])
def test_install_policy_still_fails_closed_on_bad_json(monkeypatch: pytest.MonkeyPatch, value: str):
    monkeypatch.setenv(install_policy.ROOTS_LINUX_ENV, value)
    with pytest.raises(install_policy.InstallPolicyError):
        install_policy.allowed_roots(False)


def test_protected_paths_missing_node_fails_closed(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv(install_policy.PROTECTED_PATHS_ENV, "{}")
    with pytest.raises(install_policy.InstallPolicyError):
        install_policy.protected_paths("node-1")
