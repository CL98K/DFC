"""流程编排域：读列表 / 读详情 / 存草稿 / 校验 / release / run（契约 §8.4、§9.4）。

分工：本模块只做 HTTP 适配（鉴权、幂等键提取、信封），业务全部落在
`dfc/services/flow/flow.py` 与 `dfc/services/release/release.py`。

对照契约：
- `GET /flows`、`GET /flows/{id}` 需要 `flow.read` 的 read；
- `PUT /flows/{id}` 需要 `flow.draft.write` 的 maintenance，且必须带 `expected_draft_revision`
  （§6.1 乐观锁）；
- `POST /flows/{id}/validate` 是**纯校验**（不落库，校验不通过也返回 200，由 `ok=false` 表达），
  但契约 §8.4 `:475` 把该端点声明为 `flow.draft.write=full`——读权限不够，因为校验会执行
  用户提交的 DAG 语义；
- `POST /flows/{id}/release` 与 `POST /flows/{id}/run` 必须带 `Idempotency-Key`（§5.2）。
  release **只受理候选**（契约 §9.4 `:990`/`:992`）：同一事务里锁草稿版本、校验、冻结
  快照、写 release 行、建 §9.11 publication operation，返回 6 键候选 DTO + message；
  **不切流程头 release、不写 promoted_at、不启用 schedule**。正式发布只由对应 promote
  CAS 成功落定（§9.11 `:1518`）。
  run 只受理，且只解析「最近已 promote 且仍有效的 current release」，候选未过门禁一律
  409 `publication.gate_not_ready`（`:999`）；真实执行由 P3 运行时 worker 负责，本接口
  只写 `dfc_execution` 并返回执行对象。
"""

from __future__ import annotations

from dfc.services import idempotency
from dfc.services.flow import flow as flow_service
from dfc.services.release import release as release_service
from dfc.web.handlers import replay_guards
from dfc.web.handlers.base import ApiHandler

#: §9.9.1 稳定动作 ID：读流程 `flow.read`、草稿写入（含校验）`flow.draft.write`、
#: 发布候选 `flow.publish`、触发执行 `execution.control`。
FLOW_READ = ("flow", "read")
FLOW_WRITE = ("flow", "update")
FLOW_TEST = ("flow", "test")
FLOW_PUBLISH = ("flow", "publish")
EXEC_CONTROL = ("runtime_monitor", "control")
def _query_text(value: object) -> str | None:
    """查询参数归一：缺失/空白/空串 → None，其余原样（`"root"` 不会被吞）。"""
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None

__all__ = [
    "FlowListHandler",
    "FlowHandler",
    "FlowValidateHandler",
    "FlowReleaseHandler",
    "FlowRunHandler",
    "ROUTES",
]


class FlowListHandler(ApiHandler):
    """`GET|POST /flows`——当前账号可见的流程列表（契约 §9.4 `:917` 键集）+ 新建流程。

    契约 §8.4 的路由表没有 `POST /flows`（设计文档遗漏：没有任何接口能产生
    `dfc_flow` 行），生产版必须能建流程，故在此补最小创建入口并记录为偏差。
    Tornado 首个匹配即胜出、不按方法回退，所以 GET 与 POST 只能落在同一个类上。
    请求体 `{id!, name?, owner?, steps?, edges?}` —— 流程 id 由调用方提供（可读的
    `fl_xxx`），便于脚本与前端保持稳定引用。
    """

    required_perms = {"GET": FLOW_READ, "POST": FLOW_WRITE}

    async def get(self) -> None:
        # 业务分类过滤（可选）：空串归一成 None。
        self.write_json(
            await flow_service.list_flows(
                self.db,
                self.current_user,
                workspace_id=_query_text(self.get_query_argument("workspace_id", None)),
                category_id=_query_text(self.get_query_argument("category_id", None)),
            )
        )

    async def post(self) -> None:
        # 契约 §8 前言：产生实体的 POST 一律按 §5.3 用 Idempotency-Key 防重。
        # `id` 是请求体的一部分，所以同键换一个 id 会走同键异体 → 409 idempotency.conflict。
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            # 服务层按 Database 写的：把同一条事务连接包成 Database 形状，
            # 让流程实体、审计与幂等回执一起提交或一起回滚。
            data = await flow_service.create_flow(
                idempotency.ConnDatabase(conn), self.current_user, payload
            )
            return 201, data

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path="/flows",
            key=key,
            request_body=payload,
            action=action,
        )
        self.write_json(result.data, status=result.status, message=result.message)


class FlowHandler(ApiHandler):
    """`GET|PUT /flows/{id}`——流程详情（含 `draft_revision`）与草稿保存。"""

    required_perms = {"GET": FLOW_READ, "PUT": FLOW_WRITE}

    async def get(self, flow_id: str) -> None:
        self.write_json(await flow_service.get_flow(self.db, flow_id, self.current_user))

    async def put(self, flow_id: str) -> None:
        body = self.body_json()
        payload = await flow_service.save_flow(self.db, flow_id, self.current_user, body)
        self.write_json(payload)


class FlowValidateHandler(ApiHandler):
    """`POST /flows/{id}/validate`——7 项校验，只读不落库（`ok=false` 也是 200）。"""

    # 契约 :1586：validate 的动作是 `flow.test`，不是 `update`——只有 update 的
    # 账号也不该能跑校验；只有 test 的账号也不该被外层门禁挡掉。
    required_perms = {"POST": FLOW_TEST}

    async def post(self, flow_id: str) -> None:
        self.body_json()  # 只接受 JSON 请求体；校验本身不需要入参
        self.write_json(await flow_service.validate_flow(self.db, flow_id, self.current_user))


class FlowReleaseHandler(ApiHandler):
    """`POST /flows/{id}/release`——受理候选快照（必须带 `Idempotency-Key`）。

    200 只表示「候选已持久冻结」，返回契约 §9.4 `:990` 的 6 键 DTO；**不切线上指针**，
    正式发布由 `POST /publication-operations/{id}/promote` 完成。
    """

    required_perms = {"POST": FLOW_PUBLISH}

    async def post(self, flow_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await release_service.request_release(
                conn, self.current_user, flow_id, payload, ip=self.client_ip
            )

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/flows/{flow_id}/release",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.flow_visible(self.db, self.current_user, flow_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)


class FlowRunHandler(ApiHandler):
    """`POST /flows/{id}/run`——手动触发受理，201 返回执行对象本体。"""

    required_perms = {"POST": EXEC_CONTROL}

    async def post(self, flow_id: str) -> None:
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            return await release_service.request_run(conn, self.current_user, flow_id, ip=self.client_ip)

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/flows/{flow_id}/run",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.flow_visible(self.db, self.current_user, flow_id),
        )
        self.write_json(result.data, status=result.status, message=result.message)


ROUTES = [
    (r"/api/v1/flows", FlowListHandler),
    (r"/api/v1/flows/([^/]+)", FlowHandler),
    (r"/api/v1/flows/([^/]+)/validate", FlowValidateHandler),
    (r"/api/v1/flows/([^/]+)/release", FlowReleaseHandler),
    (r"/api/v1/flows/([^/]+)/run", FlowRunHandler),
]