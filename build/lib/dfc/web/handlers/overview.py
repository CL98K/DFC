"""概览：`GET /overview`（契约 §8.1 / §9.1）。

这里只负责鉴权与输出。**装配逻辑一行都不在这里**：它和 WebSocket `overview` topic
共用 `dfc/services/system/overview.py::payload`（架构设计 §8.14.3 要求 WS payload 与
本接口的 `data` 同构）。两边各写一份查询，早晚会漂成「刷新是 7、推送是 8」。

原来的实现是 `self.write_json(demo_data.overview())`——`models:3`、`flows:2` 写死在假
数据里，库里一条模型都没有也照样显示 3（§10 缺陷清单第 8 条）。

权限落在 `runtime / execution.read` 的 read：概览是运行看板（在跑几条、今天搬了多少
行、最近 4 次执行），三种内置角色都有这个动作的读权限，首页对谁都打得开。

**`?date=YYYY-MM-DD`（可选，向后兼容的增量）**：首页小时柱状图要能翻历史，缺省为今天。
只接受严格的 `YYYY-MM-DD`（`strptime` 校验），非法一律 400 `common.bad_param`
（契约 §3.2 的参数错误口径），不做「猜一下用户想选哪天」这类容错。
"""

from __future__ import annotations

from datetime import datetime

from dfc.common.errors import bad_param
from dfc.services.system import overview as overview_service

from .base import ApiHandler

#: `?date=` 的唯一合法形状。`strptime` 本身就容忍 `2026-1-5`，所以额外比对回写后的字符串。
_DATE_FORMAT = "%Y-%m-%d"


def _date_arg(handler: ApiHandler) -> str | None:
    """取可选的 `?date=YYYY-MM-DD`；缺失/空串 → None（= 今天），非法 → 400。"""
    raw = handler.get_query_argument("date", None)
    if raw is None:
        return None
    value = raw.strip()
    if not value:
        return None
    try:
        parsed = datetime.strptime(value, _DATE_FORMAT)
    except ValueError:
        raise bad_param("date", "必须是 YYYY-MM-DD 格式的日期") from None
    if parsed.strftime(_DATE_FORMAT) != value:
        # `2026-1-5` / `2026-01-05T00:00:00` 这类 strptime 能过、但不是契约写法的输入
        raise bad_param("date", "必须是 YYYY-MM-DD 格式的日期")
    return value


class OverviewHandler(ApiHandler):
    """首页概览。只读多表，没有写操作，也不需要幂等键。"""

    required_perms = {"GET": ("runtime_monitor", "read")}

    async def get(self) -> None:
        date = _date_arg(self)
        self.write_json(
            await overview_service.payload(self.db, self.current_user, date=date)
        )


#: 路由表（Lead 在 dfc/web/routes.py 里合并）
ROUTES = [
    (r"/api/v1/overview", OverviewHandler),
]