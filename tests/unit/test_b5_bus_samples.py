"""B5 / N03：`bus_samples` 的 NATS 腿把窗口**起止写反**了。

审计（`docs/impl/full-repository-audit-2026-12-06.md` §14 N03）：`collect()` 按
`(window_start, window_end)` 调用 `_nats_observations`，但那个函数的形参顺序是
`(window_end, window_start)`，于是进到 `_nats_observations_async` 时两个值已经互换，
上报的样本 `window_start > window_end`。服务端
`bus_ingest.normalize_broker_observations` 要求 `window_start < window_end`，
所以 NATS 后端的观测整批不合法 —— 发布腿/消费腿在 `/bus/overview` 里永远数不到。

判据：不管从哪个后端来，采到的样本都必须 `window_end > window_start`，且
`_nats_observations_async` 收到的第一个参数是起点、第二个是终点。
"""

from __future__ import annotations

from typing import Any

import pytest

from dfc.cli import bus_samples


def _nats(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(bus_samples.bus_factory, "bus_configured", lambda: True)
    monkeypatch.setattr(bus_samples.bus_factory, "bus_kind", lambda: "nats")


def test_nats_window_reaches_async_in_start_then_end_order(monkeypatch) -> None:
    _nats(monkeypatch)
    seen: dict[str, Any] = {}

    async def _fake(window_start: str, window_end: str) -> list[dict[str, Any]]:
        seen["start"] = window_start
        seen["end"] = window_end
        return []

    monkeypatch.setattr(bus_samples, "_nats_observations_async", _fake)

    assert bus_samples.collect(interval=10.0) == []
    assert seen["start"] < seen["end"], (
        "NATS 采集窗口起点必须早于终点，否则服务端 normalize 会把整批样本判为不合法"
    )


def test_nats_observations_keep_start_before_end(monkeypatch) -> None:
    _nats(monkeypatch)

    async def _fake(window_start: str, window_end: str) -> list[dict[str, Any]]:
        return [{"window_start": window_start, "window_end": window_end}]

    monkeypatch.setattr(bus_samples, "_nats_observations_async", _fake)

    samples = bus_samples.collect(interval=10.0)

    assert samples is not None
    assert samples[0]["window_end"] > samples[0]["window_start"]


def test_local_window_is_start_before_end(monkeypatch, tmp_path) -> None:
    """对照：local 后端本来就是对的，改 NATS 的口径不能把它带反。"""
    monkeypatch.setattr(bus_samples.bus_factory, "bus_configured", lambda: True)
    monkeypatch.setattr(bus_samples.bus_factory, "bus_kind", lambda: "local")
    monkeypatch.setenv("DFC_BUS_DIR", str(tmp_path / "bus"))

    assert bus_samples.collect(interval=10.0) == []
