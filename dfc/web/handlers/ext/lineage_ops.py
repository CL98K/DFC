"""血缘的辅助接口：下拉数据、CSV 导出、断点人工补录（契约 §8.8 / §9.8）。

读接口声明 §9.9.1 的 `lineage.read_export`（读取意图），人工补录声明
`lineage.correct` 的 `maintenance` 意图——后者是平台安全动作，服务端锁定为仅
super 可执行（同 D-185 口径），只读角色连 intent 都不满足。

**CSV 导出是 §3.1 响应信封的明确例外**：契约要求 `Content-Type: text/csv; charset=utf-8`
的纯文本正文，不是 `{code,message,data}`。所以这里不走 `write_json`，而是
`set_header` + `write` 直接出字节；出错时仍然走统一的 JSON 失败信封（错误一律是 JSON，
前端只看 `status`/`err`）。导出失败一律在取数阶段抛出，不会出现「响应头已经写成 CSV
再往里塞 JSON」的半截响应。
"""

from __future__ import annotations

from urllib.parse import quote

from dfc.services import idempotency
from dfc.services.lineage import lineage as lineage_service

from ..base import ApiHandler

#: 契约 §9.9.1：读与导出共用 `lineage.read_export`；人工纠正血缘是锁定动作。
LINEAGE_READ = ("lineage", "read")
LINEAGE_CORRECT = ("lineage", "correct")
class LineageModelsHandler(ApiHandler):
    """`GET /lineage/models` → `[{id,name,version}]`，血缘页的模型下拉。"""

    required_perms = {"GET": LINEAGE_READ}

    async def get(self) -> None:
        self.write_json(
            await lineage_service.list_models(self.db, user=self.current_user)
        )


class LineageTablesHandler(ApiHandler):
    """`GET /lineage/tables` → `["schema.table", …]`，血缘页的源表下拉。"""

    required_perms = {"GET": LINEAGE_READ}

    async def get(self) -> None:
        # 表清单必须按当前用户的空间可见性过滤（契约 §9.8 + §8.8），否则任何登录角色
        # 都能从下拉里看到别的空间有哪些库表。
        self.write_json(
            await lineage_service.list_tables(self.db, user=self.current_user)
        )


class LineageExportHandler(ApiHandler):
    """`GET /lineage/export?model=` → CSV（表头 `结果字段,源表.字段,经过 step,解析方式`）。

    表头是契约硬规定的四列，顺序不能改：前端与运维脚本都按列位取值。
    UTF-8 带 BOM 不是笔误——Excel 双击打开无 BOM 的 UTF-8 中文会乱码，而这份文件
    最常见的用法就是被运维下载下来用 Excel 看。
    """

    required_perms = {"GET": LINEAGE_READ}

    async def get(self) -> None:
        model = (self.get_query_argument("model", "") or "").strip() or None
        text = await lineage_service.export_csv(
            self.db, model=model, user=self.current_user
        )
        self.set_header("Content-Type", "text/csv; charset=utf-8")
        self.set_header(
            "Content-Disposition",
            'attachment; filename="lineage.csv";'
            " filename*=UTF-8''" + quote("血缘.csv"),
        )
        self.write("\ufeff" + text)
        self.finish()


class LineageFillHandler(ApiHandler):
    """`POST /lineage/unknown`：把断点字段补录成一条确定的血缘，返回补录后的血缘全图。

    `note` 固定以「人工补录：」开头并留审计（契约 §9.8「必须留痕」）；补录目标不在
    断点清单里就 404 `lineage.unknown_not_found`——不允许凭空给任意字段编血缘。
    """

    required_perms = {"POST": LINEAGE_CORRECT}

    async def post(self) -> None:
        # 人工补录会写 `dfc_lineage_field` / `dfc_lineage_unknown.note` 并留审计：
        # 按契约 §8 前言 / §5.3 必须带 `Idempotency-Key`，同键重试只重放首次结果。
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            # 服务层按 Database 写的：把同一条事务连接包成 Database 形状，
            # 让补录行、审计与幂等回执一起提交或一起回滚。
            data = await lineage_service.fill_unknown(
                idempotency.ConnDatabase(conn),
                user=self.current_user,
                body=payload,
                ip=self.client_ip,
            )
            return 200, data

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path="/lineage/unknown",
            key=key,
            request_body=payload,
            action=action,
        )
        self.write_json(result.data, status=result.status, message=result.message)


#: 路由表（Lead 在 dfc/web/routes.py 里合并）
ROUTES = [
    (r"/api/v1/lineage/models", LineageModelsHandler),
    (r"/api/v1/lineage/tables", LineageTablesHandler),
    (r"/api/v1/lineage/export", LineageExportHandler),
    (r"/api/v1/lineage/unknown", LineageFillHandler),
]
