"""单轮扫描上限与 8s 预算的量化关系（task-73 真机证据的固化）。

`deploy/evidence/task73-scan.txt` 在真实网段上实测到两条边界：

- 172.21.208.0/20 = 4094 个候选 → 预检 400 `common.bad_param`（0.00s，不建连）；
- 172.21.208.0/22 = 1022 个候选 → 200，scanned=1022，耗时 5.78s；
- 同一 /22 把单探针超时调成 5s（模拟丢包网段）→ 200，8.02s，
  `scanned=65`、`truncated=true`、`deadline_exceeded=true`。

也就是说 8s 预算只有在「满上限 × 单探针超时」装不进预算时才会真正截断。默认常量下
一轮满上限的**最坏**耗时是 `ceil(1024/64) × 0.35s ≈ 5.6s`，所以谁也不该在没意识到
后果的情况下把这个余量吃掉：一旦 `PROBE_TIMEOUT` 变大或 `CONCURRENCY` 变小，满上限
请求就会开始返回 `truncated=true`，而客户端只看到 1024 个地址里的前几十个。本用例
就是这条余量的闹钟——它不联网，只校验常量关系。
"""

from __future__ import annotations

import math

from dfc.services.node import discover as discover_service


def test_full_cap_round_fits_total_budget() -> None:
    """满上限一轮的最坏耗时（每波都吃满单探针超时）必须落在总预算内。"""
    waves = math.ceil(discover_service.MAX_HOSTS / discover_service.CONCURRENCY)
    worst = waves * discover_service.PROBE_TIMEOUT
    assert worst <= discover_service.TOTAL_BUDGET, (
        f"满上限一轮最坏 {worst:.2f}s 超过预算 {discover_service.TOTAL_BUDGET:.2f}s："
        f"MAX_HOSTS={discover_service.MAX_HOSTS} CONCURRENCY={discover_service.CONCURRENCY} "
        f"PROBE_TIMEOUT={discover_service.PROBE_TIMEOUT}"
    )


def test_budget_headroom_is_positive_but_not_enormous() -> None:
    """余量要存在，但也不能大到让预算形同虚设（超过 2 倍就不是「兜底」了）。"""
    waves = math.ceil(discover_service.MAX_HOSTS / discover_service.CONCURRENCY)
    worst = waves * discover_service.PROBE_TIMEOUT
    assert worst * 2 >= discover_service.TOTAL_BUDGET, (
        f"最坏 {worst:.2f}s 与预算 {discover_service.TOTAL_BUDGET:.2f}s 差距过大，"
        "预算已不再是有效兜底，请复核常量或更新本条证据"
    )
