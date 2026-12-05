"""节点自检（`GET /readiness` 的 `bus_backend`）的总线时效阈值必须与总线视图同源。

设计口径：
- `docs/design/可观测性.md:118-126`：五态 `fresh|idle|blocked|unknown|stale`，
  `stale` 判据 = 「曾有样本且超过 **3 × `bus_sample_interval_sec`**（默认 30s）未更新」。
- `docs/design/部署与运维.md:82-90`、`:141-150`：采样节拍是「默认值」不是写死常量，
  `bus_sample_interval_sec` 默认 10、范围 1..60；`stale = 3 × interval`。
- `docs/design/接口契约.md` §9.14：总线快照与 stale 判据同一口径。

因此 `dfc/services/node/identity.py::_check_bus` 不得再用本文件的
`BUS_STALE_SECONDS = 30` 硬编码做判定，必须读
`dfc/services/system/bus_snapshot.py::stale_seconds()`（= 3 × 当前生效节拍）。
本文件把这个「两处各判一套」的回归挡住：

1. 节拍设成 5 秒（stale 阈值 15 秒）时，20 秒前的样本必须判 `stale`；
2. 同一设置下 10 秒前的样本必须判 `ok`（证明不是恒 stale）；
3. 默认节拍 10 秒（stale 30 秒）时，20 秒前的样本必须判 `ok`。

反证：把 `_check_bus` 改回 `age <= 30`（或换回 `BUS_STALE_SECONDS` 常量）→ 用例 1 必红。
"""

from __future__ import annotations

from datetime import timedelta

import pytest

from dfc.common import timeutil
from dfc.services.node import identity as identity_service
from dfc.services.system import bus_snapshot

import support

EXECUTION_ID = "exe_stale"
LEG = bus_snapshot.PRODUCER_LEG


@pytest.fixture(autouse=True)
def _reset_snapshot() -> None:
    """每个用例前后把进程内短窗与生效节拍都复位（快照是进程级全局状态）。"""
    bus_snapshot.configure(interval_seconds=None)
    bus_snapshot.reset()
    yield
    bus_snapshot.configure(interval_seconds=None)
    bus_snapshot.reset()


def _remember_sample(age_seconds: float) -> None:
    """放一条 `age_seconds` 秒前的样本进进程内短窗。"""
    moment = timeutil.utcnow() - timedelta(seconds=age_seconds)
    accepted = bus_snapshot.remember(
        [
            {
                "execution_id": EXECUTION_ID,
                "leg": LEG,
                "sample_time": moment,
                "observed_at": moment,
                "counter_epoch": 1,
                "report_seq": 1,
                "quality": "fresh",
                "payload_bytes_total": 1024,
            }
        ]
    )
    assert accepted == 1


async def _check() -> dict:
    """`_check_bus` 的 `handle` 形参只为同签名，这里传 None 即可。"""
    return await identity_service._check_bus(None)


def test_interval_five_marks_twenty_seconds_old_sample_stale() -> None:
    """① 节拍 5 秒 ⇒ 阈值 15 秒；20 秒前的样本必须 stale。"""
    result = bus_snapshot.configure(interval_seconds=5)
    assert result["applied"] == 5
    assert bus_snapshot.stale_seconds() == 15

    _remember_sample(age_seconds=20)

    check = support.run(_check)
    assert check["ok"] is False, check
    assert check["state"] == "stale", check
    # detail 里印的数字必须与判定同源（否则日志和判定对不上）
    assert "15" in check["detail"], check
    assert "30" not in check["detail"], check


def test_interval_five_keeps_ten_seconds_old_sample_ok() -> None:
    """② 同一设置下 10 秒前的样本仍新鲜（15 秒阈值内）⇒ ok。"""
    bus_snapshot.configure(interval_seconds=5)
    _remember_sample(age_seconds=10)

    check = support.run(_check)
    assert check["ok"] is True, check
    assert check["state"] == "ok", check
    assert "15" in check["detail"], check


def test_default_interval_keeps_twenty_seconds_old_sample_ok() -> None:
    """③ 默认 10/30 下 20 秒前的样本仍是 ok（证明不是恒 stale）。"""
    bus_snapshot.configure(interval_seconds=None)
    assert bus_snapshot.stale_seconds() == 30
    _remember_sample(age_seconds=20)

    check = support.run(_check)
    assert check["ok"] is True, check
    assert check["state"] == "ok", check
    assert "30" in check["detail"], check


def test_no_sample_stays_unknown_not_stale() -> None:
    """没有样本时如实 unknown（不假称 stale，也不 deny 就绪）——设计明写 unknown 不补 0。"""

    check = support.run(_check)
    assert check["state"] == "unknown", check
    assert check["ok"] is True, check