"""D-211：临时目录（暂存目录 / 刷新临时目录）的探测失败与权限降级。

单测只打 `dfc/services/resource/tabular.py` 这一层：

* **探测失败 ≠ 空间不足**。以前 `except OSError: free = 0` 把「读不到磁盘信息」翻译成
  413 `dictionary.import_too_large` + `limit="scratch_dir"`，用户看到的是「磁盘不够」，
  真实原因是权限/宿主异常——静默误导。现在探测失败抛已注册的 `common.not_ready`（503），
  `data` 只给失败类别（`{"probe": "failed"}`），不回显异常原文或宿主路径。
* **权限降级在创建时完成**。宿主接管 ACL 时，`mode=0o700` 建出来的目录当前进程写不进去，
  而且事后 `os.chmod` 也改不动（Windows 上 chmod 只动只读位），所以
  `make_writable_temp_dir()` 按 `0o700 → 0o750 → 0o770 → 0o755` **逐个创建**，
  降级成功时记一条告警，全失败抛已注册码。

接口层的话术与状态码（413 / 503 的差异）在
`tests/integration/test_resource_import_budget.py`。
"""

from __future__ import annotations

import logging
import os
import pathlib

import pytest

from dfc.common.errors import ApiError, http_status_of
from dfc.services.resource import tabular

LOGGER_NAME = tabular.log.name
DEGRADE_WORD = "临时目录权限降级"


@pytest.fixture(autouse=True)
def _scratch(tmp_path, monkeypatch):
    """每个用例都从「一个可写的暂存目录 + 干净的告警簿」出发。"""
    monkeypatch.setattr(tabular, "_warned", set())
    monkeypatch.setattr(tabular, "_gate_in_flight", 0)
    monkeypatch.setenv(tabular._ENV_PREFIX + "SCRATCH_DIR", str(tmp_path))
    return tmp_path


def _degrade_warnings(caplog) -> list[str]:
    return [rec.getMessage() for rec in caplog.records if DEGRADE_WORD in rec.getMessage()]


def test_probe_passes_when_scratch_dir_is_writable(_scratch):
    """正常情况：暂存目录可写、空间充足，探测通过且不产生降级告警。"""
    plan = tabular.budget()

    tabular._scratch_probe(1024, plan)  # 不抛即通过

    assert plan.scratch_dir == str(_scratch)


def test_make_writable_temp_dir_degrades_once_and_warns(_scratch, monkeypatch, caplog):
    """`0o700` 建出来的目录写不进去时，降级到 `0o750` 重试一次，并只记一条告警。"""
    real_mkdir = os.mkdir
    attempted: list[int] = []

    def fake_mkdir(path, mode=0o777, *args, **kwargs):
        attempted.append(mode)
        if mode == 0o700:
            raise PermissionError(13, "Permission denied", str(path))
        return real_mkdir(path, mode, *args, **kwargs)

    monkeypatch.setattr(os, "mkdir", fake_mkdir)

    with caplog.at_level(logging.WARNING, logger=LOGGER_NAME):
        made = tabular.make_writable_temp_dir("dfc-test-", purpose="自检用的临时目录")

    try:
        assert attempted == [0o700, 0o750]
        assert tabular._dir_is_writable(pathlib.Path(made))
        warnings = _degrade_warnings(caplog)
        assert len(warnings) == 1
        assert "自检用的临时目录" in warnings[0]
        assert "0o750" in warnings[0]
    finally:
        tabular.shutil.rmtree(made, ignore_errors=True)


def test_make_writable_temp_dir_reports_registered_code_when_every_mode_fails(
    _scratch, monkeypatch
):
    """所有权限都建不出来时抛已注册的 503，且不回显宿主路径/异常原文。"""
    real_mkdir = os.mkdir

    def fake_mkdir(path, mode=0o777, *args, **kwargs):
        raise PermissionError(13, "Permission denied", str(path))

    monkeypatch.setattr(os, "mkdir", fake_mkdir)
    try:
        with pytest.raises(ApiError) as excinfo:
            tabular.make_writable_temp_dir("dfc-test-", purpose="自检用的临时目录")
    finally:
        monkeypatch.setattr(os, "mkdir", real_mkdir)

    error = excinfo.value
    assert error.err == "common.not_ready"
    assert http_status_of("common.not_ready") == 503
    assert error.data == {"probe": "failed"}
    assert str(_scratch) not in error.message
    assert "Permission" not in error.message
    assert "dictionary.import_too_large" not in error.message


def test_probe_failure_is_not_reported_as_space_shortage(_scratch, monkeypatch):
    """`shutil.disk_usage` 读不到磁盘状态 = 探测失败，不能报成「空间不足」。"""
    def boom(_path):
        raise OSError(13, "拒绝访问")

    monkeypatch.setattr(tabular.shutil, "disk_usage", boom)

    with pytest.raises(ApiError) as excinfo:
        tabular._scratch_probe(1024, tabular.budget())

    error = excinfo.value
    assert error.err != "dictionary.import_too_large"
    assert error.err == "common.not_ready"
    assert http_status_of(error.err) == 503
    assert error.data == {"probe": "failed"}
    assert "limit" not in error.data
    assert str(_scratch) not in error.message


def test_probe_keeps_scratch_dir_limit_when_space_really_runs_out(_scratch, monkeypatch):
    """探测成功但空间确实不够时，仍然按契约报 413 且 `limit="scratch_dir"`（防回退）。"""
    class _Usage:
        free = 1

    monkeypatch.setattr(tabular.shutil, "disk_usage", lambda _path: _Usage())

    with pytest.raises(tabular.TabularError) as excinfo:
        tabular._scratch_probe(64 * 1024 * 1024, tabular.budget())

    assert excinfo.value.kind == "too_large"
    assert excinfo.value.limit == "scratch_dir"
    assert "剩余空间不足" in excinfo.value.message


def test_probe_does_not_touch_mode_of_configured_dir(_scratch, monkeypatch):
    """管理员配的暂存目录写不进去时只如实报错，不改它的权限。"""
    chmod_calls: list[tuple[str, int]] = []
    real_chmod = os.chmod

    def fake_chmod(path, mode, *args, **kwargs):
        chmod_calls.append((str(path), mode))
        return real_chmod(path, mode, *args, **kwargs)

    monkeypatch.setattr(os, "chmod", fake_chmod)
    monkeypatch.setattr(tabular, "_dir_is_writable", lambda _path: False)

    with pytest.raises(ApiError) as excinfo:
        tabular._scratch_probe(1024, tabular.budget())

    assert excinfo.value.err == "common.not_ready"
    assert excinfo.value.data == {"probe": "failed"}
    assert chmod_calls == []


def test_public_helpers_keep_their_signatures(_scratch):
    """`budget()` 与 `_scratch_probe(size_bytes, plan)` 的调用形状不能被这次改动破坏。"""
    plan = tabular.budget()

    assert plan.scratch_dir == str(_scratch)
    assert callable(tabular.make_writable_temp_dir)
    tabular._scratch_probe(1, plan)
