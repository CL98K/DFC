"""B3/R08：读取侧必须先量后配——单批行数在**建整批 list 之前**就要有上限。

审计 R08 指出 `restricted.py` 的 `load_appends` 直接把整批行 `pop_mark()` 成一个
新 list 之后才在 `_absorb` 里计量：批多大只由生产者的 `BATCH_ROWS` 约定，读取侧没有
上限，恶意载荷可以让这一步先分配、再被判超限。这里锁住「先判批大小、后建 list」。
"""

from __future__ import annotations

import pickle

import pytest

from dfc.runtime.resources import restricted


def _snapshot(rows: int) -> bytes:
    """手工拼一份「一个 APPENDS 交 N 行」的快照（生产者形态：根列表 + 一批行）。

    每个行对象自带独立 opcode 序列，彼此不引用 memo，避免与「跨批 memo 引用」那条
    规则混在一起——这条用例只问「单批行数有没有上限」。
    """
    # 行字节用 protocol 4 编：它没有 protocol 5 的 FRAME 头，可以逐字节嵌进外层流。
    row = pickle.dumps({"id": 1}, protocol=4)[2:-1]  # 去掉 PROTO 与 STOP
    return (
        pickle.PROTO + bytes([5]) + pickle.EMPTY_LIST + pickle.MARK
        + row * rows + pickle.APPENDS + pickle.STOP
    )


def test_oversized_single_batch_is_rejected_with_batch_reason() -> None:
    assert restricted.MAX_BATCH_ROWS < 5000
    with pytest.raises(restricted.ResourceWorksetError) as caught:
        restricted.loads_rows(_snapshot(5000))
    assert "批次" in str(caught.value)


def test_producer_sized_batch_still_reads() -> None:
    rows = restricted.loads_rows(_snapshot(1000))
    assert len(rows) == 1000 and rows[-1] == {"id": 1}
