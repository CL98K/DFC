"""C04 回归：分页参数 `int` 解析必须有长度保护（审计 §11 C02）。

审计 C04：`dfc/common/paging.py:44-45` 用正则确认是十进制数字后直接 `int(text, 10)`。
Python 3.11+ 对超长数字串抛 `ValueError: Exceeds the limit (4300 digits) for integer
string conversion`，由此变成 500 而不是 400 `common.bad_param`。
"""

from __future__ import annotations

import pytest

from dfc.common import paging
from dfc.common.errors import ApiError, http_status_of

#: CPython 的十进制转换上限是 4300 位：再多一位就会抛 `ValueError`。
HUGE = "9" * 4301


@pytest.mark.parametrize(
    ("page", "size"),
    [
        (HUGE, "10"),
        ("1", HUGE),
        ("+" + HUGE, "10"),
    ],
)
def test_huge_digit_parameter_is_bad_param(page: str, size: str) -> None:
    with pytest.raises(ApiError) as caught:
        paging.parse_paging_values(page, size)
    assert caught.value.err == "common.bad_param"
    assert http_status_of(caught.value.err) == 400


def test_digits_under_the_limit_still_clamp() -> None:
    assert paging.parse_paging_values("1", "9" * 20) == (1, paging.MAX_PAGE_SIZE)
    assert paging.parse_paging_values("7", None) == (7, paging.DEFAULT_PAGE_SIZE)


def test_malformed_input_still_bad_param() -> None:
    for raw in ("1.5", "1e3", "0x10", "1_0", "2px"):
        with pytest.raises(ApiError) as caught:
            paging.parse_paging_values(raw, "10")
        assert caught.value.err == "common.bad_param"
