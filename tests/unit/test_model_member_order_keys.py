"""成员组排序键（`model._member_order_key`）的边界用例。

契约 `:897`：成员优先，组内 `updated_at` 倒序、同时间按 id 字节序升序、无时间排组尾；
非成员共享组只按 id 字节序升序。列表就在全量可见集合上排序后才计数/分页，因此
「同一时间戳」「缺时间」「跨组去重」三组边界必须在键层面固定下来，否则分页边界会抖动。

`dfc_model.updated_at` 是 NOT NULL，缺时间只能出现在键函数层面（历史导出、跨库
结构差异、以及未来 nullable 化），所以这一组用单测覆盖，集成层覆盖同时间戳与去重。
"""

from __future__ import annotations

import datetime as dt

from dfc.services.model import model as model_service


def _row(model_id: str, updated: dt.datetime | None, *, present: bool = True) -> dict:
    row: dict = {"id": model_id}
    if present:
        row["updated_at"] = updated
    return row


def _sorted_ids(rows: list[dict]) -> list[str]:
    return [row["id"] for row in sorted(rows, key=model_service._member_order_key)]


def test_recent_first_then_id_then_missing_last() -> None:
    stamp = dt.datetime(2026, 12, 1, 9, 0, tzinfo=dt.timezone.utc)
    rows = [
        _row("mdl_missing_b", None),
        _row("mdl_old", stamp - dt.timedelta(days=2)),
        _row("mdl_absent_key", None, present=False),
        _row("mdl_new", stamp),
        _row("mdl_missing_a", None),
    ]
    assert _sorted_ids(rows) == [
        "mdl_new",
        "mdl_old",
        # 缺时间（含键缺失）统一排组尾，内部仍按 id 字节序。
        "mdl_absent_key",
        "mdl_missing_a",
        "mdl_missing_b",
    ]


def test_same_timestamp_falls_back_to_id_bytes() -> None:
    stamp = dt.datetime(2026, 12, 1, 9, 0, tzinfo=dt.timezone.utc)
    rows = [_row("mdl_c", stamp), _row("mdl_a", stamp), _row("mdl_b", stamp)]
    assert _sorted_ids(rows) == ["mdl_a", "mdl_b", "mdl_c"]
    # 输入顺序不得影响结果：排序键是全序（同时间由 id 打破并列）。
    assert _sorted_ids(list(reversed(rows))) == ["mdl_a", "mdl_b", "mdl_c"]


def test_missing_time_never_jumps_ahead_of_timed_rows() -> None:
    stamp = dt.datetime(2026, 12, 1, 9, 0, tzinfo=dt.timezone.utc)
    rows = [_row("mdl_undated", None), _row("mdl_timed", stamp)]
    assert _sorted_ids(rows)[0] == "mdl_timed"
