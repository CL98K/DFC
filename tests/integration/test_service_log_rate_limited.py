"""契约 §9.17.2 / §9.17.3：运行日志上传的三处 429 `common.rate_limited`。

设计口径（`service_log._register_checks` / `ingest_slot`）：

* 256 个来源登记槽位是**固定上限**；不允许按 LRU/坏时间猜测死亡后删目录腾位，
  只有确实没有可安全回收的槽位才 429 并告警；
* 全局 spool 预算已满同样 429，不挤掉仍在保留窗口内的来源；
* 在途上传名额每节点 ≤2、全局 ≤8，满即 429，不排队。

三条都断言：状态码 429、`err == "common.rate_limited"`、`data` 为 null（标准错误信封）。
"""

from __future__ import annotations

import pytest

import support
from dfc.services.system import service_log
from test_service_log_ingest import (  # noqa: F401  （复用同套节点身份/请求夹具）
    _batch,
    _entry,
    _post,
    _run,
    _seed_node_identity,
)


@pytest.fixture(autouse=True)
def _spool_root(tmp_path, monkeypatch):
    root = tmp_path / "spool"
    root.mkdir()
    monkeypatch.setenv("DFC_SERVICE_LOG_DIR", str(root))
    service_log.reset_cursor_key()
    yield root


def _write_meta(directory, payload: str) -> None:
    directory.mkdir()
    (directory / "meta.json").write_text(payload, encoding="utf-8")


def _assert_rate_limited(resp) -> None:
    assert resp.status == 429, resp.raw
    assert resp.err == "common.rate_limited", resp.raw
    assert resp.data is None, resp.raw


def test_source_registration_full_returns_429(api_db: str, _spool_root) -> None:
    for index in range(service_log.MAX_SOURCES):
        _write_meta(_spool_root / f"fake-source-{index:03d}", '{"bytes": 1}')
    _seed_node_identity(api_db)

    async def scenario(api: support.Api) -> None:
        _assert_rate_limited(await _post(api, _batch(entries=[_entry(1)])))

    _run(api_db, scenario)


def test_global_spool_budget_full_returns_429(api_db: str, _spool_root) -> None:
    """槽位未满、但既有来源已占满全局预算。"""
    _write_meta(
        _spool_root / "existing-source",
        '{"bytes": %d}' % (service_log.GLOBAL_QUOTA_BYTES + 1),
    )
    _seed_node_identity(api_db)

    async def scenario(api: support.Api) -> None:
        _assert_rate_limited(await _post(api, _batch(entries=[_entry(1)])))

    _run(api_db, scenario)


def test_upload_concurrency_full_returns_429(api_db: str, monkeypatch) -> None:
    """在途名额已满：直接 429，不排队等待。"""
    monkeypatch.setattr(service_log, "_INGEST_TOTAL", service_log._INGEST_MAX_TOTAL)
    _seed_node_identity(api_db)

    async def scenario(api: support.Api) -> None:
        _assert_rate_limited(await _post(api, _batch(entries=[_entry(1)])))

    _run(api_db, scenario)
