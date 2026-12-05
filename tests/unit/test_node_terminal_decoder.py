"""终端输出解码：增量解码器 + 会话结束 flush（契约 §9.13.2）。

覆盖三件事：

1. 跨 chunk 的 3 字节汉字要拼回来，不能出现 U+FFFD；
2. 真非法序列（不是被切开、而是本身就坏）才允许替换成 U+FFFD；
3. 会话结束时缓冲里的残字节要 flush 出来 —— 截断可见，不静默丢字。
"""

from __future__ import annotations

import codecs

from dfc.services.node.terminal import remaining_text


def _decoder():
    """与 `TerminalSession.__init__` 完全一致的解码器（会话级、replace）。"""

    return codecs.getincrementaldecoder("utf-8")("replace")


def test_split_three_byte_character_is_reassembled() -> None:
    decoder = _decoder()
    raw = "汉".encode("utf-8")
    assert len(raw) == 3

    # 只含半个字符的那一块不产出文本（`_on_output` 此时 return，不发空帧）。
    assert decoder.decode(raw[:1]) == ""
    assert decoder.decode(raw[1:2]) == ""
    assert decoder.decode(raw[2:]) == "汉"


def test_invalid_sequence_is_replaced_not_dropped_silently() -> None:
    decoder = _decoder()
    # 0xE6 起头但后面接的不是延续字节：这是真坏字节，不是被切开。
    assert decoder.decode(b"\xe6\x28\xa1") == "\ufffd(\ufffd"


def test_remaining_text_flushes_a_split_tail_as_replacement() -> None:
    decoder = _decoder()
    assert decoder.decode("汉".encode("utf-8")[:2]) == ""

    # 会话在这里结束：残字节必须变成可见的替换字符，而不是凭空消失。
    assert remaining_text(decoder) == "\ufffd"


def test_remaining_text_is_empty_when_the_boundary_was_clean() -> None:
    decoder = _decoder()
    assert decoder.decode("汉字".encode("utf-8")) == "汉字"
    assert remaining_text(decoder) == ""


def test_remaining_text_is_idempotent() -> None:
    decoder = _decoder()
    assert decoder.decode("汉".encode("utf-8")[:1]) == ""
    assert remaining_text(decoder) == "\ufffd"
    # 二次 flush（close 幂等路径）不再吐东西，也不抛。
    assert remaining_text(decoder) == ""
