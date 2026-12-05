"""融合模型接口（契约 §8.3 路由表、§9.3 逐接口）。

- `GET /models`：数组，每项是契约 §9.3 的模型头（`id/name/version/status/owner/
  updated_at/desc`）加生产指针（`current_version/promoted_at/publication_operation_id`，
  未发布时为 `null`）与业务分类归属用的 4 键
  （`workspace_id/category_id/category_name/revision`）；列表不渲染画布，所以不带
  `nodes/edges`；支持可选 `workspace_id` / `category_id` 过滤；
- `POST /models`：新建模型草稿，201（契约 §9.11 路由表已列该行）；`workspace_id` /
  `category_id` 必填：没有默认空间兜底，业务分类必须属于同一空间；
- `GET /models/{id}`：模型头 + `nodes` + `edges` + 整数 `draft_revision`（乐观锁基线）；
- `PUT /models/{id}`：必传 `expected_draft_revision`，CAS 保存后 `status→draft`，
  已发布的版本行一行不动；可改 `workspace_id` / `category_id`（移动模型，要求目标空间的
  成员身份与分类归属一致）。

数据级归属（契约 §9.9）：模型是**业务空间资产**，`normal` 能看见 **owner 本人** 的模型
**或** 自己所属 active 空间的模型；看不见的模型 GET/PUT 一律 **404**（不是 403——不能借
状态码确认别人的模型存在）；`auditor` 全读；`super` 全部。动作权限另算：写路径要求
`model.draft.write` 的 maintenance，preview 要求同一动作（契约 §8.3 `:459` 的 full=M-W）。
"""

from __future__ import annotations

from typing import Any

from dfc.services import idempotency
from dfc.services.model import model as model_service
from dfc.web.handlers.base import ApiHandler

#: §9.9.1 稳定动作 ID：读模型 `model.read`，草稿写入 `model.draft.write`（发布是
#: `model.publish`，本模块没有发布入口——发布走 §9.11 publication operation）。
MODEL_READ = ("model", "read")
MODEL_WRITE = ("model", "update")
#: 逻辑删除（契约 :932-940）：`model.delete` 是**空间动作**，handler 这层只声明入口，
#: 真正的判定在 `model_service.delete_model` 里用 `perm.assert_space` 做（那里才有
#: 可靠的 `workspace_id`：模型可能被移动过，必须以其当前所属空间为准）。
MODEL_DELETE = ("model", "delete")
def _query_text(value: object) -> str | None:
    """查询参数归一：缺失/空白/空串 → None，其余原样（`"root"` 不会被吞）。"""
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None

__all__ = ["ModelListHandler", "ModelHandler", "ROUTES"]


class ModelListHandler(ApiHandler):
    """`GET|POST /models`——清单（7 列）+ 新建模型。

    契约 §9.11 的路由表列出了 `POST /models`（M-W、I：`{workspace_id,category_id,name,
    desc?,nodes,edges}`，201 返回模型头 + 完整 draft + `draft_revision=1` + revision/etag）。
    D-201 之后本入口与 `PUT /models/{id}` 走同一套画布校验，**在同一个事务里**写
    `dfc_model` + `dfc_model_node` + `dfc_model_edge`：任何一处不合法（节点类型不在闭集、
    边指向不存在的节点、图语义不成立）都在落库前拦下，事务回滚后三张表零残留。
    所有这些判定都在服务层（`dfc/services/model/model.py`），本层只做协议与幂等。
    与 `/roles` 同理，Tornado 首个匹配即胜出、不按方法回退，所以 GET 与 POST
    必须落在同一个类上。
    """

    required_perms = {"GET": MODEL_READ, "POST": MODEL_WRITE}

    async def get(self) -> None:
        # 业务分类过滤（可选）：空串归一成 None。
        items = await model_service.list_models(
            self.db,
            self.current_user,
            workspace_id=_query_text(self.get_query_argument("workspace_id", None)),
            category_id=_query_text(self.get_query_argument("category_id", None)),
        )
        self.write_json(items)

    async def post(self) -> None:
        # 契约 §9.11 把 `POST /models` 标成 I（幂等）：同键同摘要返回原回执、不重复建模型。
        # 键是必带的：§8 前言 `docs/design/接口契约.md:450` 与 `:1573` 的总则是「产生实体的
        # POST 一律按 §5.3 防重」，目录表 :648 漏标 I 属设计侧待补（D-218），不构成豁免。
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        request_body = idempotency.strip_body_key(body)

        async def action(conn: Any) -> tuple[int, dict[str, Any]]:
            created = await model_service.create_model(
                conn, self.current_user, request_body, ip=self.client_ip
            )
            return 201, created

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path="/api/v1/models",
            key=key,
            request_body=request_body,
            action=action,
        )
        self.write_json(result.data, status=result.status, message=result.message)


class ModelHandler(ApiHandler):
    """`GET|PUT|DELETE /models/{id}`——详情、草稿保存与逻辑删除（Tornado 不做方法级回退，同一类）。"""

    required_perms = {"GET": MODEL_READ, "PUT": MODEL_WRITE, "DELETE": MODEL_DELETE}

    async def get(self, model_id: str) -> None:
        payload = await model_service.get_model(self.db, self.current_user, model_id)
        self.write_json(payload)

    async def put(self, model_id: str) -> None:
        body = self.body_json()
        payload = await model_service.save_draft(
            self.db, self.current_user, model_id, body, ip=self.client_ip
        )
        self.write_json(payload)

    async def delete(self, model_id: str) -> None:
        # 契约 :932-940：必带 `Idempotency-Key`，同键在 §5.3 窗口内先匹配重放**原回执**
        # （200 + data=null）。删除类端点**不接** `replay_guard`：首放响应本来就是「已删除」，
        # 重放时对象必须已经不存在，接上守卫会把合法重放变成 404
        # （见 `dfc/web/handlers/replay_guards.py` 的模块说明第 2 条）。
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        request_body = idempotency.strip_body_key(body)

        async def action(conn: Any) -> tuple[int, None]:
            await model_service.delete_model(
                conn, self.current_user, model_id, request_body, ip=self.client_ip
            )
            return 200, None

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="DELETE",
            canonical_path=f"/api/v1/models/{model_id}",
            key=key,
            request_body=request_body,
            action=action,
            target_id=model_id,
        )
        self.write_json(result.data, status=result.status, message=result.message)


ROUTES = [
    (r"/api/v1/models", ModelListHandler),
    (r"/api/v1/models/([^/]+)", ModelHandler),
]
