"""墓碑清理循环的日志摘要（`dfc/app.py`）。

只测纯函数 `_blocked_reason_summary`：它把 `purge_completed_tombstones` 返回的
`blocked_reasons` 折成一行文本，供后台循环在「有保留但没删」时留痕。之所以要这条
用例，是因为此前后台只记 `deleted`，于是「备份链未到期」「独立日志不可用」这类阻塞
在 operator 侧完全不可见——日志内容本身是运维可见行为，值得钉住。
"""

from __future__ import annotations

from dfc.app import _blocked_reason_summary


def test_summary_keeps_reason_and_count() -> None:
    reasons = [
        {"reason": "backup_generation_expired", "code": "space.purge_backup_generation_expired", "count": 3},
        {"reason": "journal_unavailable", "code": "space.purge_backup_catalog_unavailable", "count": 1},
    ]

    assert _blocked_reason_summary(reasons) == "backup_generation_expired×3、journal_unavailable×1"


def test_summary_falls_back_to_code_and_omits_count_when_absent() -> None:
    assert _blocked_reason_summary([{"code": "space.purge_backup_generation_missing"}]) == (
        "space.purge_backup_generation_missing"
    )


def test_summary_caps_at_five_entries() -> None:
    reasons = [{"reason": f"r{i}", "count": 1} for i in range(8)]

    text = _blocked_reason_summary(reasons)

    assert text.count("、") == 4
    assert "r4×1" in text
    assert "r5" not in text


def test_summary_handles_empty_and_malformed() -> None:
    assert _blocked_reason_summary(None) == "无"
    assert _blocked_reason_summary([]) == "无"
    assert _blocked_reason_summary(["not-a-dict"]) == "无"
