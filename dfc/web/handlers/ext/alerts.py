"""告警：`GET /alerts`、`GET /alerts/{id}`、`POST /alerts/{id}/ack`（契约 §9.15）。

`level` / `status` 的中文兼容映射、`note` 的长度校验、ack 的 CAS 与幂等规则都在
`dfc/services/system/alerts.py`；这里只做鉴权、取参、拼回执。

权限按契约 §9.15（`接口契约.md:1906`、`:1910`、`:1912`）：告警读分半授权——
平台级告警须「告警中心」`alert` 模块（平台模块，仅 SUPER；AUDITOR **无**此模块），
业务级告警须「运行与恢复」`runtime_monitor.read` 且是该告警所属空间的 active 成员。
`required_perms` 只能声明单个动作、表达不了这种分半授权，所以两个 GET 用
`auth_only_methods` 显式声明「只要求登录」，判权交给服务层
`alerts_service.assert_alert_read`，并且它是 handler 里的第一个动作（D-203，范式同
`ext/bus.py`）。确认走 `runtime_monitor.control`（§9.9.1 把既有业务 ack 归在它名下）；
确认是 `maintenance` 意图，只有 read 的账号会被挡在这里（服务层 `_assert_ackable` 会再挡一次）。

**对外只有一套形状**（契约 §9.15，:1362「不再返回无范围的裸数组」）：

* `GET /alerts` → `{items,total,page,size,counts,scope_revision}`，先按平台/工作空间
  授权过滤再统计 `counts`——`counts` 是「你能看到多少」，不是「平台一共有多少」，
  否则数字本身就是一次越权泄露。
* `GET /alerts/{id}` → 统一 DTO（`shape_detail`）。
* `POST .../ack` → `{alert,acknowledged_by,acknowledged_at,revision}`，必须带
  `Idempotency-Key`（§5.3）与 `expected_revision`（§9.15 的 CAS）。

`status` / `severity` 用英文机器枚举（`open|acknowledged`、`critical|warning|info`）；
中文 `level=严重|警告|提示` 仍作为 `severity` 的别名接受，中文只在响应的
`level` / `status_label` 兼容字段里出现。
"""

from __future__ import annotations

import dfc.services.idempotency as idempotency
from dfc.common.errors import bad_param
from dfc.common.paging import LOG_PAGE_SIZE
from dfc.services.system import alerts as alerts_service
from dfc.services.workspace import scope
from dfc.web.handlers import replay_guards

from ..base import ApiHandler

#: 契约 §9.15 + §9.9.1（`接口契约.md:1906`、`:1910`、`:1912`）：告警读分两类授权——
#: 平台级告警须「告警中心」`alert` 模块（平台模块，仅 SUPER；AUDITOR 无此模块），
#: 业务级告警须「运行与恢复」`runtime_monitor.read` 且是该告警所属空间的 active 成员。
#: `required_perms` 只表达单个动作，所以两个 GET 不在这里声明读权限，改由服务层
#: `alerts_service.assert_alert_read` 判（D-203，范式同 `ext/bus.py`）。
#: ack 是业务动作，落在 `runtime_monitor.control`（§9.9.1 明确它含既有业务 ack）。
ALERT_ACK = ("runtime_monitor", "control")
def _arg(handler: ApiHandler, name: str) -> str | None:
    """取 query 参数并归一：空串当没传（页面常把空输入框直接塞进 URL）。"""
    raw = handler.get_query_argument(name, "")
    text = (raw or "").strip()
    return text or None


class AlertListHandler(ApiHandler):
    """告警列表（契约 §9.15）：恒为分页对象，无参数时也是。

    `?status=open|acknowledged`、`?severity=critical|warning|info` 只是过滤条件，
    不再切换形状——切分支曾经让不带参数的请求绕过归属过滤，返回全平台的裸数组。
    `?condition_state=active|resolved` 是条件态筛选（与 `status` 正交：ACK 不等于收口）。
    `?from` / `?to`（`YYYY-MM-DD HH:MM:SS`，含端点）是时间范围筛选，与审计日志页同名
    同格式；它同时收窄 items / total / counts，保证页面上的卡片、趋势与列表说同一段时间。
    """

    #: 读权限是「平台 `audit.read_export` 或 业务 `execution.read` ∩ 成员」，
    #: `required_perms` 表达不了这种分半授权：这里只声明「要求登录」，判权在服务层，
    #: 且是本方法的第一个动作（否则等于没判）。
    required_perms = {}
    auth_only_methods = frozenset({"GET"})

    async def get(self) -> None:
        alerts_service.assert_alert_read(self.current_user)
        # 日志页默认 20（契约 §4.1），非法数字由 `page_args` 统一回 400。
        page, size = scope.page_args(
            _arg(self, "page"), _arg(self, "size"), default_size=LOG_PAGE_SIZE
        )
        data = await alerts_service.list_page(
            self.db,
            user=self.current_user,
            scope_filter=_arg(self, "scope"),
            workspace_id=_arg(self, "workspace_id"),
            execution_id=_arg(self, "execution_id"),
            node_id=_arg(self, "node_id"),
            status=_arg(self, "status"),
            severity=_arg(self, "severity") or _arg(self, "level"),
            condition_state=_arg(self, "condition_state"),
            date_from=_arg(self, "from"),
            date_to=_arg(self, "to"),
            page=page,
            size=size,
        )
        self.write_json(data)


class AlertStatsHandler(ApiHandler):
    """`GET /alerts/stats`（契约 §9.15）：可见集合内的趋势桶 + 汇总。

    `?scope=` / `?workspace_id=` / `?execution_id=` / `?node_id=` 的含义与 `/alerts`
    逐字相同（同一份服务层 `_visible_where`）；`?from` / `?to` 与列表同格式同语义，
    缺省是最近 24 小时；`?granularity=auto|hour|day` 缺省 `auto`（跨度 ≤48h 出小时桶，
    否则天桶），桶数超上限会降级为天桶并回 `coarsened: true`。

    读权限与列表**完全一致**：`required_perms` 表达不了分半授权，这里只声明「要求
    登录」，判权交给服务层 `assert_alert_read`，且是本方法的第一个动作（D-203）——
    统计里的数字本身就是信息，先数再过滤等于越权泄露。

    **路由顺序有要求**：Tornado 取 ROUTES 里第一个匹配的模式，本类必须排在
    `/api/v1/alerts/([^/]+)` 之前，否则 `stats` 会被详情路由当成 `alert_id` 吃掉
    （回 `alert.not_found` 404）。
    """

    required_perms = {}
    auth_only_methods = frozenset({"GET"})

    async def get(self) -> None:
        alerts_service.assert_alert_read(self.current_user)
        self.write_json(
            await alerts_service.stats(
                self.db,
                user=self.current_user,
                scope_filter=_arg(self, "scope"),
                workspace_id=_arg(self, "workspace_id"),
                execution_id=_arg(self, "execution_id"),
                node_id=_arg(self, "node_id"),
                date_from=_arg(self, "from"),
                date_to=_arg(self, "to"),
                granularity=_arg(self, "granularity"),
            )
        )


class AlertDetailHandler(ApiHandler):
    """`GET /alerts/{id}`（契约 §9.15）：结构化归属 + 可见范围。

    **不可见与不存在都回 404 `alert.not_found`**：对普通用户，「这条告警存在但
    不属于你」本身就是信息；两条错误分开会让人枚举出别人的告警 id。
    """

    required_perms = {}
    auth_only_methods = frozenset({"GET"})

    async def get(self, alert_id: str) -> None:
        alerts_service.assert_alert_read(self.current_user)
        self.write_json(
            await alerts_service.detail(
                self.db, user=self.current_user, alert_id=alert_id
            )
        )


class AlertAckHandler(ApiHandler):
    """确认告警（契约 §9.15 + §5.3）。

    * 必须带 `Idempotency-Key`（规范 UUIDv4）：缺失/格式不符 → 400
      `common.bad_param`（幂等层给的码，§5.3 原文）；同键重放回放首次响应、
      同键不同体 → 409 `idempotency.conflict`。
    * 必须带 `expected_revision`：它是客户端「我刚看过的那一版」的声明，服务层
      据此做 revision CAS；陈旧 → 409 `alert.version_conflict`（`data` 带
      `{expected,current}`）。缺失 → 400 `common.bad_param`。
    * 平台告警只 super 能确认，业务告警要空间成员写权限，审计员只读（服务层判定）；
      不可见按 404 `alert.not_found` 处理，与「不存在」同形。
    * 合法 `note`（≤500 字）落审计；超长 → 400 `common.bad_param`。
    """

    required_perms = {"POST": ALERT_ACK}

    async def post(self, alert_id: str) -> None:
        body = self.body_json()
        expected = alerts_service.parse_expected_revision(body)
        if expected is None:
            # 契约把 `expected_revision` 写成请求体的必有字段，但没给专用错误码，
            # 按通用参数错误回 400（文档留白，见交付报告的「文档留白」一节）。
            raise bad_param(
                "expected_revision",
                "确认告警必须带 expected_revision（上一次响应的 revision）",
            )

        # 缺 `Idempotency-Key` 由幂等层回 400 `common.bad_param`（§5.3）
        idem_key = idempotency.extract_key(self, body)
        request_body = idempotency.strip_body_key(body)

        # 幂等路径：`action(conn)` 里做完所有副作用，同键重放不会再动库
        async def action(conn):
            payload = await alerts_service.ack_in_transaction(
                conn,
                self.db,
                user=self.current_user,
                alert_id=alert_id,
                expected_revision=expected,
                note=body.get("note"),
                ip=self.client_ip,
            )
            return 200, payload

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path=f"/alerts/{alert_id}/ack",
            key=idem_key,
            request_body=request_body,
            action=action,
            replay_guard=replay_guards.alert_visible(self.db, self.current_user, alert_id),
        )
        self.write_json(result.data, status=result.status)


#: 路由表（Lead 在 dfc/web/routes.py 里合并）
ROUTES = [
    (r"/api/v1/alerts", AlertListHandler),
    (r"/api/v1/alerts/([^/]+)/ack", AlertAckHandler),
    # 静态段必须排在 `([^/]+)` 之前，否则 `stats` 会被详情路由吃掉
    (r"/api/v1/alerts/stats", AlertStatsHandler),
    (r"/api/v1/alerts/([^/]+)", AlertDetailHandler),
]
