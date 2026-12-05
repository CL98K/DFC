"""A1：分页参数（契约 §4 三条硬规则）。

DEMO 版对 `?page=abc` 直接 500；生产版必须 400 `common.bad_param`，
`size` 超限必须夹取，越页返回空 items。
"""

from __future__ import annotations

import pytest

from dfc.common.errors import ApiError
from dfc.common.paging import (
    DEFAULT_PAGE_SIZE,
    LOG_PAGE_SIZE,
    MAX_PAGE_SIZE,
    paged,
    parse_paging,
)


class FakeHandler:
    """只实现 `parse_paging` 需要的 `get_query_argument`。"""

    def __init__(self, **query: str) -> None:
        self._query = query

    def get_query_argument(self, name: str, default: str | None = None) -> str | None:
        return self._query.get(name, default)


def test_defaults() -> None:
    assert parse_paging(FakeHandler()) == (1, DEFAULT_PAGE_SIZE)
    assert parse_paging(FakeHandler(), default_size=LOG_PAGE_SIZE) == (1, LOG_PAGE_SIZE)


def test_explicit_values() -> None:
    assert parse_paging(FakeHandler(page="3", size="50")) == (3, 50)


def test_empty_string_means_default() -> None:
    assert parse_paging(FakeHandler(page="", size=" ")) == (1, DEFAULT_PAGE_SIZE)


@pytest.mark.parametrize("raw", ["abc", "1.5", "0x10", "1e3"])
def test_non_integer_page_is_bad_param(raw: str) -> None:
    with pytest.raises(ApiError) as excinfo:
        parse_paging(FakeHandler(page=raw))
    assert excinfo.value.err == "common.bad_param"
    assert excinfo.value.http_status == 400


def test_page_below_one_is_bad_param() -> None:
    with pytest.raises(ApiError) as excinfo:
        parse_paging(FakeHandler(page="0"))
    assert excinfo.value.err == "common.bad_param"


def test_size_below_one_is_bad_param() -> None:
    with pytest.raises(ApiError) as excinfo:
        parse_paging(FakeHandler(size="0"))
    assert excinfo.value.err == "common.bad_param"


def test_size_is_clamped_to_max() -> None:
    """契约要求夹取而不是报错。"""
    assert parse_paging(FakeHandler(size=str(MAX_PAGE_SIZE + 1))) == (1, MAX_PAGE_SIZE)
    assert parse_paging(FakeHandler(size="100000")) == (1, MAX_PAGE_SIZE)


def test_paged_always_has_four_fields() -> None:
    data = paged([], 0, 1, 10)
    assert set(data) == {"items", "total", "page", "size"}
    assert data == {"items": [], "total": 0, "page": 1, "size": 10}


def test_paged_passes_through_extra_fields() -> None:
    data = paged([{"id": "x"}], 1, 1, 10, summary={"total": 1, "running": 0})
    assert data["summary"] == {"total": 1, "running": 0}
    assert data["items"] == [{"id": "x"}]
