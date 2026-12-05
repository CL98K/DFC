"""数据源对象目录（画布用）：对象清单与单表列清单。

`GET /api/v1/datasources/{id}/tables` 与 `GET /api/v1/datasources/{id}/tables/{table}/columns`
都只读**已探测缓存**（`dfc_ds_table` / `dfc_ds_column`），不发起外部连接、不因缓存缺失
自动探测（契约 `:788`：只读 PG，返回最后探测时间/状态）。

权限（§9.9.1）：两个端点只读平台侧的元数据缓存、不连目标库，声明 `datasource.read`；
要取真实行/真实结构的预览走 `datasource.probe`（`table_preview.py`）。
数据源不可见一律 404 `datasource.not_found`（403 会泄露 id 存在）。

**契约缺口**：`接口契约.md:455` 的路由表里只有 `GET /datasources/{id}/tables/{table}/preview`，
没有这两个只读目录端点。按 Lead 要求先按既有风格实现，缺口登记在
`docs/impl/文档与实现差异.md` §1（D-170）。

**不许假装成功**：类型列不出对象（驱动未安装、只写不读）时清单端点回
`supported=false` + 可读的 `reason`，而不是一个空数组；没探测过则 `probed=false`；
单表端点查不到表就 404 `datasource.table_not_found`，不返回空列。
"""

from __future__ import annotations

from dfc.services.meta import datasource as datasource_service
from dfc.web.handlers.base import ApiHandler

#: 契约 §9.9.1 `datasource.read`：对象目录只读已探测的结构缓存。
PERM_READ = ("datasource", "read")
__all__ = [
    "DatasourceTablesHandler",
    "DatasourceTableColumnsHandler",
    "ROUTES",
]


class DatasourceTablesHandler(ApiHandler):
    """`GET /api/v1/datasources/{id}/tables`：这个数据源有哪些对象。"""

    required_perms = {"GET": PERM_READ}

    async def get(self, ds_id: str) -> None:
        payload = await datasource_service.object_catalog(
            self.db, ds_id, user=self.current_user
        )
        self.write_json(payload)


class DatasourceTableColumnsHandler(ApiHandler):
    """`GET /api/v1/datasources/{id}/tables/{table}/columns`：单表的列清单。"""

    required_perms = {"GET": PERM_READ}

    async def get(self, ds_id: str, table: str) -> None:
        payload = await datasource_service.table_columns(
            self.db, ds_id, table, user=self.current_user
        )
        self.write_json(payload)


ROUTES = [
    (r"/api/v1/datasources/([^/]+)/tables", DatasourceTablesHandler),
    (
        r"/api/v1/datasources/([^/]+)/tables/([^/]+)/columns",
        DatasourceTableColumnsHandler,
    ),
]
