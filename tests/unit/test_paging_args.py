"""P16：`scope.page_args` / `parse_paging_values` 的严格分页语义（契约 §4.1）。

这里锁死三件事：

1. **默认值**：列表/资源/目录/历史默认 10，日志页（`alerts`）默认 20；
2. **非法即 400**：`page`/`size` 非整数或低于下限一律 `common.bad_param`，
   不再被 `max(1, ...)` / `if size < 1` 静默纠正成合法值；
3. **上限夹取**：`size` 超 200 夹取到 200，且 `max_size` 也不会突破契约硬上限。
"""

from __future__ import annotations

import pytest

from dfc.common.errors import ApiError
from dfc.common.paging import (
    DEFAULT_PAGE_SIZE,
    LOG_PAGE_SIZE,
    MAX_PAGE_SIZE,
    parse_paging_values,
)
from dfc.services.workspace.scope import page_args


def _assert_bad_param_hides_field(
    exc_info: pytest.ExceptionInfo[ApiError], field: str
) -> None:
    """`common.bad_param` + 400，且**字段名不出现在客户 message 里**（D-147 / §5）。

    `page`/`size`/`cursor` 这类是字段名，`docs/impl/handler-conventions.md` §5 明确
    禁止出现在面向客户的文案里（不泄露协议/字段细节，且客户看到 `page` 也无法处理）。
    字段名仍可从结构化响应拿到：开发态在 `data.param`、常态在服务端日志
    （`dfc.common.errors.bad_param` 的 `log.warning`）。**不要**把这条断言改回
    「必须出现」。
    """

    assert exc_info.value.err == "common.bad_param"
    assert exc_info.value.http_status == 400
    assert field not in (exc_info.value.message or "")
    # 客户仍要看到「为什么 + 怎么办」，不能退化成一句空话
    assert "请按提示填写" in (exc_info.value.message or "")


# --------------------------------------------------------------------------- #
# 1. 默认值与合法输入
# --------------------------------------------------------------------------- #
def test_defaults_match_contract() -> None:
    assert DEFAULT_PAGE_SIZE == 10
    assert LOG_PAGE_SIZE == 20
    assert MAX_PAGE_SIZE == 200
    assert page_args(None, None) == (1, DEFAULT_PAGE_SIZE)
    # 日志页默认 20（契约 §4.1「日志类 20」），由调用点显式传入
    assert page_args(None, None, default_size=LOG_PAGE_SIZE) == (1, 20)


@pytest.mark.parametrize(
    "raw_page, raw_size, expected",
    [
        (None, None, (1, 10)),
        ("", "", (1, 10)),  # `?page=&size=` 等价于没给
        ("3", "25", (3, 25)),
        (7, 33, (7, 33)),
        ("+4", "+5", (4, 5)),  # 显式正号是合法整数文本
        (1, 200, (1, 200)),  # 上边界不夹取
    ],
)
def test_legal_values_pass_through(raw_page, raw_size, expected) -> None:
    assert parse_paging_values(raw_page, raw_size) == expected


def test_blank_string_means_not_provided() -> None:
    """空白串按「没传」处理（页面会把空输入框塞进 URL），有既有单测锁着这条。"""
    assert page_args(" ", "  ") == (1, DEFAULT_PAGE_SIZE)


def test_size_above_max_is_clamped() -> None:
    assert page_args("1", "500") == (1, MAX_PAGE_SIZE)
    assert page_args("1", 10_000) == (1, MAX_PAGE_SIZE)
    # `max_size` 不能突破契约硬上限
    assert parse_paging_values("2", "500", max_size=1000) == (2, MAX_PAGE_SIZE)
    # 更小的 max_size 仍然生效（bus 的 series_limit 之类）
    assert parse_paging_values("2", "500", max_size=50) == (2, 50)


# --------------------------------------------------------------------------- #
# 2. 非法数字：必须 400 `common.bad_param`，不得静默纠正
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("raw", [0, "0", -1, "-3"])
def test_page_below_one_is_rejected(raw) -> None:
    with pytest.raises(ApiError) as exc_info:
        page_args(raw, None)
    _assert_bad_param_hides_field(exc_info, "page")


@pytest.mark.parametrize("raw", ["abc", "1.5", "0x10", "1e3", "1_0", "2px", "١٢"])
def test_page_not_an_integer_is_rejected(raw) -> None:
    with pytest.raises(ApiError) as exc_info:
        page_args(raw, None)
    _assert_bad_param_hides_field(exc_info, "page")


@pytest.mark.parametrize("raw", ["abc", "1.5", "0x10", "1e3", "10%"])
def test_size_not_an_integer_is_rejected(raw) -> None:
    with pytest.raises(ApiError) as exc_info:
        page_args(None, raw)
    _assert_bad_param_hides_field(exc_info, "size")


@pytest.mark.parametrize("raw", [0, "0", -5, "-1"])
def test_size_below_one_is_rejected(raw) -> None:
    with pytest.raises(ApiError) as exc_info:
        page_args(None, raw)
    _assert_bad_param_hides_field(exc_info, "size")


@pytest.mark.parametrize("raw", [True, False])
def test_bool_is_rejected(raw) -> None:
    """`bool` 是 `int` 的子类，`int(True) == 1` 会让 `?page=true` 悄悄变成第 1 页。"""
    with pytest.raises(ApiError) as exc_info:
        page_args(raw, None)
    _assert_bad_param_hides_field(exc_info, "page")


@pytest.mark.parametrize("raw", [1.5, 2.0, [1], {"page": 1}])
def test_non_int_types_are_rejected(raw) -> None:
    with pytest.raises(ApiError) as exc_info:
        page_args(raw, None)
    _assert_bad_param_hides_field(exc_info, "page")


def test_size_zero_does_not_fall_back_to_default() -> None:
    """旧实现把 `size=0` 当成「用默认值」——这正是本次要消灭的静默纠正。"""
    with pytest.raises(ApiError):
        page_args(None, 0)
    with pytest.raises(ApiError):
        page_args(None, "0", default_size=LOG_PAGE_SIZE)
