"""执行面（契约 §8.5 / §9.5）：执行列表、执行详情、停止执行。

本模块只做 HTTP 适配，业务语义在 `dfc/services/exec/`。

两个硬约束：

1. `GET /executions/{id}` 必须无副作用——读取不得创建/修改任何行，也不得生成
   bus placement（DEMO 版曾因读取顺手生成 placement，属 §10 列出的缺陷）。
2. `summary` 按「本人可见全量」统计，不受当前 status / flow 过滤影响。
"""

from __future__ import annotations

from dfc.common.paging import parse_paging
from dfc.services import idempotency
from dfc.services.auth import audit
from dfc.services.exec import execution
from dfc.web.handlers import replay_guards
from dfc.web.handlers.base import ApiHandler

# 与 dfc/web/routes.py 中的 API_PREFIX 一致；此处本地定义，避免
# ext 子模块 -> routes 模块的循环导入（routes 会先 import handlers.ext）。
API_PREFIX = r"/api/v1"

#: §9.5 :543-545 判定列：执行列表/详情/停止都作用在**冻结空间**上，
#: 模块统一 `runtime_monitor`（读 read、停止 control），业务日志才用 `execution_log`。
EXEC_READ = ("runtime_monitor", "read")
EXEC_CONTROL = ("runtime_monitor", "control")


class ExecutionListHandler(ApiHandler):
    """`GET /api/v1/executions`：分页列表 + 可见全量 summary。"""

    required_perms = {"GET": EXEC_READ}

    async def get(self) -> None:
        page, size = parse_paging(self)
        status = self.get_query_argument("status", None)
        flow = self.get_query_argument("flow", None)
        payload = await execution.list_executions(
            self.db,
            self.current_user,
            page=page,
            size=size,
            status=status,
            flow=flow,
        )
        self.write_json(payload)


class ExecutionHandler(ApiHandler):
    """`GET /api/v1/executions/{id}`：执行详情（严格只读）。"""

    required_perms = {"GET": EXEC_READ}

    async def get(self, execution_id: str) -> None:
        payload = await execution.get_execution(self.db, self.current_user, execution_id)
        self.write_json(payload)


class ExecutionStopHandler(ApiHandler):
    """`POST /api/v1/executions/{id}/stop`：受理停止意图。

    真正的排空与状态收敛由 P3 运行时执行；这里只持久化停止意图并返回受理结果，
    不会把执行直接写成 stopped。
    """

    required_perms = {"POST": EXEC_CONTROL}

    async def post(self, execution_id: str) -> None:
        # 契约 §8 前言：停止是 intent，按 §5.3 用 Idempotency-Key 防重。
        # 审计写在 action 里：重放不会第二次写「停止执行」。
        body = self.body_json()
        key = idempotency.extract_key(self, body)
        payload = idempotency.strip_body_key(body)

        async def action(conn):
            # 服务层按 Database 写的：把同一条事务连接包成 Database 形状，
            # 让停止意图、审计与幂等回执一起提交或一起回滚。
            data = await execution.stop_execution(
                idempotency.ConnDatabase(conn), self.current_user, execution_id
            )
            await audit.record_for(
                idempotency.ConnDatabase(conn),
                self.current_user,
                "停止执行",
                execution_id,
                ip=self.client_ip,
                conn=conn,
            )
            return 200, data

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/executions/{execution_id}/stop",
            key=key,
            request_body=payload,
            action=action,
            replay_guard=replay_guards.execution_visible(
                self.db, self.current_user, execution_id
            ),
        )
        # 契约 §2.1：成功信封的 `message` 恒为 "ok"；「已受理停止」这类提示由服务层放在
        # data 里（`dfc/services/exec/execution.py` 的 `STOP_ACCEPTED_MESSAGE`），
        # 不再提升到信封（提升曾让信封 message 变成业务文案）。
        self.write_json(result.data, status=result.status)


ROUTES = [
    (API_PREFIX + r"/executions", ExecutionListHandler),
    (API_PREFIX + r"/executions/([^/]+)", ExecutionHandler),
    (API_PREFIX + r"/executions/([^/]+)/stop", ExecutionStopHandler),
]
