"""分页参数解析（契约 §4）。

三条硬规则：非法数字必须 400 `common.bad_param`（不得 500）；`size` 必须夹取
上限 200；`page` 超出末页返回空 `items` 而不是 404。

两套入口共用同一份严格语义：

* `parse_paging(handler, ...)`：直接从 Tornado handler 取 query 参数；
* `parse_paging_values(page, size, ...)`：拿到裸参数值时用（`scope.page_args`
  就是它的薄封装，服务层与 handler 层不会各写一套纠正逻辑）。
"""

from __future__ import annotations

import re
from typing import Any

from .errors import bad_param

DEFAULT_PAGE_SIZE = 10
LOG_PAGE_SIZE = 20
MAX_PAGE_SIZE = 200

#: 只接受十进制整数文本；`int()` 会放过 `1_0` 这类下划线写法，这里显式收紧。
_INT_TEXT = re.compile(r"[+-]?[0-9]+")


def _coerce_int(raw: Any, name: str, default: int) -> int:
    """把单个分页参数收成整数：缺失/空串取默认值，其余非法一律 400。"""
    if raw is None:
        return default
    # bool 是 int 的子类，`int(True)` 会悄悄变成 1，必须单独拒绝。
    if isinstance(raw, bool):
        raise bad_param(name, "必须是整数")
    if isinstance(raw, int):
        return raw
    if isinstance(raw, str):
        # 空白串按「没传」处理：页面会把空输入框直接塞进 URL（`?page=`、`?size=%20`），
        # 有既有单测锁着这条（tests/unit/test_paging.py:40）。除此之外一律不猜：
        # `1.5`、`1e3`、`0x10`、`1_0`、`2px` 都是非法数字。
        text = raw.strip()
        if not text:
            return default
        if _INT_TEXT.fullmatch(text):
            try:
                return int(text, 10)
            except ValueError:
                # Python 3.11+ 对超长十进制串（>4300 位）抛 ValueError：这是客户端
                # 输入问题（400 `common.bad_param`），不能漏成 500。
                raise bad_param(name, "必须是整数") from None
        raise bad_param(name, "必须是整数")
    # float / Decimal / list 等：不猜、不截断、不转换。
    raise bad_param(name, "必须是整数")


def parse_paging_values(
    page: Any,
    size: Any,
    *,
    default_size: int = DEFAULT_PAGE_SIZE,
    max_size: int = MAX_PAGE_SIZE,
) -> tuple[int, int]:
    """严格解析裸分页参数，返回 `(page, size)`。

    * `page` 默认 1，必须 ≥ 1，否则 400 `common.bad_param`；
    * `size` 默认 `default_size`，必须 ≥ 1，否则 400 `common.bad_param`；
    * `size` 超上限夹取（`max_size` 本身也不得超过契约硬上限 200）。
    """
    page_no = _coerce_int(page, "page", 1)
    if page_no < 1:
        raise bad_param("page", "必须大于等于 1")
    page_size = _coerce_int(size, "size", default_size)
    if page_size < 1:
        raise bad_param("size", "必须在 1 到 200 之间")
    limit = MAX_PAGE_SIZE if max_size is None else min(int(max_size), MAX_PAGE_SIZE)
    return page_no, min(page_size, limit)


def parse_paging(handler, *, default_size: int = DEFAULT_PAGE_SIZE) -> tuple[int, int]:
    """返回 `(page, size)`；`size` 已夹取到 1..200。"""
    return parse_paging_values(
        handler.get_query_argument("page", None),
        handler.get_query_argument("size", None),
        default_size=default_size,
    )


def paged(items: list, total: int, page: int, size: int, **extra) -> dict:
    """构造分页响应体；四个基础字段恒存在。"""
    data = {"items": items, "total": total, "page": page, "size": size}
    data.update(extra)
    return data
