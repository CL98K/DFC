"""SYS12 回归：`bus_snapshot.leg_dto` 的速率 fallback、epoch 未知与 blocked 过期。

审计行（`docs/impl/full-repository-audit-2026-12-06.md:377`）指出
`dfc/services/system/bus_snapshot.py:360,376` 有两处合同缺口：

* `:360` 速率算不出来时回落到客户端上报的 `payload_bytes_per_sec`——那是客户端自己的
  估计值，契约（`docs/design/接口契约.md:2010`）要求「未观测、不可证明的指标为 null」，
  `tests/integration/test_bus_api.py:8` 的模块 docstring 也写明它只做透传、不参与计算；
* `:376` 判 stale 时豁免了 `blocked`——样本停了却仍报 blocked 并连带旧数值，与
  「stale = 3 × 采样节拍无新样本」的同一句要求冲突。

另外 `:339` 在 `counter_epoch` 为 `None` 时会把不同代的样本并进同一窗口相减
（契约 `:2010`「reset 换 epoch」），本文件一并覆盖。

这三条都是纯函数行为，不需要数据库。
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

from dfc.services.system import bus_snapshot


def _sample(
    at: datetime,
    *,
    epoch: int | None = 1,
    payload_bytes_total: int = 0,
    payload_bytes_per_sec: float | None = None,
    quality: str = "fresh",
    seq: int = 1,
) -> dict[str, Any]:
    """构造一条 ring 样本；`sample_time` 用服务器侧时间（客户端 `observed_at` 不参与判定）。"""
    return {
        "counter_epoch": epoch,
        "report_seq": seq,
        "sample_time": at,
        "observed_at": at,
        "window_start": at - timedelta(seconds=10),
        "window_end": at,
        "payload_bytes_total": payload_bytes_total,
        "rows_total": 0,
        "chunks_total": 0,
        "payload_bytes_per_sec": payload_bytes_per_sec,
        "wire_bytes_total": 0,
        "num_pending": 0,
        "num_ack_pending": 0,
        "oldest_unacked_age_s": 0.0,
        "quality": quality,
        "quality_reason": None,
        "placement_revision": 1,
    }


def test_single_sample_does_not_fall_back_to_client_rate() -> None:
    """只有一个样本时窗口速率不可证 → `bytes_per_sec` 必须是 null，不拿上报值顶替。"""
    now = datetime.now(timezone.utc)
    dto = bus_snapshot.leg_dto(
        "producer", [_sample(now, payload_bytes_per_sec=9.0)], at=now
    )
    assert dto["bytes_per_sec"] is None
    # 上报值本身仍原样透传（契约 :2010 只禁参与计算，不禁展示）
    assert dto["payload_bytes_per_sec"] == 9.0


def test_unknown_epoch_is_not_aggregated() -> None:
    """epoch 未知（null）时不能把多条样本当成同代相减：窗口与速率都必须为 null。"""
    start = datetime(2026, 12, 6, 2, 0, tzinfo=timezone.utc)
    ring = [
        _sample(start, epoch=None, payload_bytes_total=0),
        _sample(start + timedelta(seconds=10), epoch=None, payload_bytes_total=5_000, seq=2),
    ]
    dto = bus_snapshot.leg_dto("producer", ring, at=start + timedelta(seconds=10))
    assert dto["covered_seconds"] is None
    assert dto["window_payload_bytes"] is None
    assert dto["bytes_per_sec"] is None
    assert dto["sample_count"] == 1


def test_blocked_sample_goes_stale_when_not_updated() -> None:
    """blocked 样本停了也要变 stale：否则卡住的上报会永远显示旧数值。"""
    now = datetime.now(timezone.utc)
    dto = bus_snapshot.leg_dto(
        "producer",
        [
            _sample(
                now - timedelta(seconds=3600),
                payload_bytes_total=1_000,
                payload_bytes_per_sec=5.0,
                quality="blocked",
            )
        ],
        at=now,
    )
    assert dto["quality"] == "stale"
    assert dto["quality_reason"] == "sample_not_updated"
    # 陈旧时当前数值一律 null（`_MASKED_ON_STALE`）
    assert dto["payload_bytes_total"] is None
    assert dto["payload_bytes_per_sec"] is None
