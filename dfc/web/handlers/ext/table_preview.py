"""表预览接口（接口契约 §8.2 / §9.2：`GET /datasources/{id}/tables/{table}/preview`）。

只读权限 `datasource.probe`（§9.9.1：预览要取真实行，属只读探测）；数据走短超时独立连接，不复用 worker 池；
响应字段严格按契约，业务值经 `dfc.common.codec` 序列化。

这道 read 权限**只覆盖元信息**（能看到这个数据源的连接与结构），不是读行值的许可：
行值归属业务数据，服务层 `probe.preview` 会按契约 `:772` 再判一次平台身份与驱动读取
能力，内置审计账号即使有全局只读也会被拒。
"""

from __future__ import annotations

from dfc.services.meta import probe as probe_service
from dfc.web.handlers.base import ApiHandler

#: 契约 §9.9.1 `datasource.probe`：预览要去数据源取真实行，属只读探测。
PERM_PROBE = ("datasource", "probe")
class TablePreviewHandler(ApiHandler):
    """分页预览一张表的若干行（按稳定顺序）。

    门禁分两层：这里的元信息 read 权限 + `probe.preview` 里的身份/能力判定
    （契约 `:772`「不得用元信息权限换取业务数据行」）。
    """

    required_perms = {"GET": PERM_PROBE}

    async def get(self, ds_id: str, table: str) -> None:
        limit = self.get_argument("limit", None)
        order_by = self.get_argument("order_by", None)
        payload = await probe_service.preview(
            self.db,
            keyring=self.ctx.keyring,
            user=self.current_user,
            ds_id=ds_id,
            table=table,
            limit=limit,
            order_by=order_by,
            ip=self.client_ip,
        )
        self.write_json(payload)


ROUTES = [
    (r"/api/v1/datasources/([^/]+)/tables/([^/]+)/preview", TablePreviewHandler),
]