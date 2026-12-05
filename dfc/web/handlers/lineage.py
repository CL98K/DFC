"""血缘查询接口：`GET /lineage`、`GET /lineage/impact`、`GET /lineage/impact-report`
（契约 §8.8 / §9.8）。

这两个接口原来返回 `dfc.demo_ext` 的假图（模型、步骤、字段全是写死的），现在改成
真查 `dfc_lineage_field` / `dfc_lineage_unknown` + 冻结的 release 快照；取数规则
（主模型怎么挑、release 怎么定、`kind` 怎么收敛）全部集中在
`dfc/services/lineage/lineage.py` 的 docstring 里，这里只管鉴权、取参、写响应。

权限都落在 §9.9.1 的 `lineage.read_export`（血缘查看与导出；三种内置角色都是 full）。
"""

from __future__ import annotations

from dfc.common.errors import ApiError
from dfc.services.lineage import lineage as lineage_service

from .base import ApiHandler

#: §9.9.1 稳定动作 ID：`lineage.read_export`（血缘查看与导出）。
LINEAGE_PERM = ("lineage", "read")
class LineageHandler(ApiHandler):
    """字段级血缘全图。

    `model` 可选；不传时按服务层的「主模型」规则挑一个（血缘行数最多 → 最近更新
    → id 升序），保证默认视图画得出东西。
    """

    required_perms = {"GET": LINEAGE_PERM}

    async def get(self) -> None:
        model = (self.get_query_argument("model", "") or "").strip() or None
        data = await lineage_service.graph(
            self.db, model=model, user=self.current_user
        )
        self.write_json(data)


class LineageImpactHandler(ApiHandler):
    """变更影响面：向上追源头、向下追消费者。

    `field` 缺了直接 400 `lineage.field_required`（契约 §3.2 文案「请给出要分析的
    字段或表」）——空查询没有意义，返回一张全空的图只会让人以为「这个字段没血缘」。
    「影响到的字段」可能很多，可按 `page` / `size` 翻页。
    """

    required_perms = {"GET": LINEAGE_PERM}

    async def get(self) -> None:
        field = (self.get_query_argument("field", "") or "").strip()
        if not field:
            raise ApiError("lineage.field_required", "请给出要分析的字段或表")
        page = self.get_query_argument("page", "")
        size = self.get_query_argument("size", "")
        self.write_json(
            await lineage_service.impact(
                self.db, field=field, page=page, size=size, user=self.current_user
            )
        )


class LineageImpactReportHandler(ApiHandler):
    """变更影响报告：两个 release 之间的血缘 diff + 下游影响面。

    版本只认发布过的 release（血缘跟着 release 冻结），不传就比「最新一版 vs 它的
    前一版」。只传一版时另一端自动补：只给 `from_release` 就比到最新一版，只给
    `to_release` 就比它前一版。报告里的下游影响同样按可见空间过滤。
    """

    required_perms = {"GET": LINEAGE_PERM}

    async def get(self) -> None:
        model = (self.get_query_argument("model", "") or "").strip() or None
        from_release = (self.get_query_argument("from_release", "") or "").strip() or None
        to_release = (self.get_query_argument("to_release", "") or "").strip() or None
        self.write_json(
            await lineage_service.impact_report(
                self.db,
                model=model,
                from_release=from_release,
                to_release=to_release,
                user=self.current_user,
            )
        )


#: 路由表（Lead 在 dfc/web/routes.py 里合并）
ROUTES = [
    (r"/api/v1/lineage", LineageHandler),
    (r"/api/v1/lineage/impact", LineageImpactHandler),
    (r"/api/v1/lineage/impact-report", LineageImpactReportHandler),
]
