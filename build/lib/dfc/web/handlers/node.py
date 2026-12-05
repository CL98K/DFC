"""节点管理（契约 §8.6 / §9.6）：节点清单、注册、详情、下线。

节点是共享资源：**所有登录角色都能看**（不按 owner 过滤）。写操作按契约 §8.6
（`docs/design/接口契约.md:492-500`）分两级：

- `POST /nodes`、`DELETE /nodes/{id}`、`PUT /nodes/{id}/credentials` 是「节点控制」，
  需要锁定动作 `node.operate`（§9.9.1：仅内置 super，不可授予普通/自定义角色），
  maintenance 意图；
- `PUT /nodes/{id}/quota` 见 `dfc/web/handlers/ext/node_ops.py`（`node.operate`
  再叠 `settings.read`）；读一律 `node.read`。

`required_perms` 一条只装得下一个 `(组, 动作, intent)` 三元组（`base.py:53`），所以
「必须仍是内置 super」这层语义由 `require_operate()` 调 `perm.assert_can` 再断一次，
与 `dfc/web/handlers/ext/node_identity.py` 的既有分工一致。

配额口径（`quota` / `quota_source` / `quota_revision` / `effective_quota` /
`active_reserved_slots` / `available_slots`）全部由
`dfc/services/node/node.py` 投影，依据设计 §7.1.1（`:1335-1355`）与契约 §9.6
（`:1150-1157`）。这里不做容量评估：监控值缺失或过期就返回 null，绝不用 0 假装
「没有压力」（设计 :1350-1351 明确不引入容量评估状态或评估结论）。

平台口径：注册时可选带 `os`（`windows` / `linux`）与 `arch`（`amd64` / `arm64`），
列表与详情原样回读；存量节点两列为 NULL，接口返回 `null`（表示未知，不编造默认值）。

历史口径（契约 :1230）：下线只打墓碑、不删行，所以列表默认排除已删除项；
带 `include_deleted=true` 时把墓碑行一起返回，并可直接读其详情（详情末尾多出
`deleted_at` / `deleted_by` / `delete_operation_id`，活动节点均为 `null`）。
这个历史视图**只对 super / auditor 开放**（契约 :1280）：`node.read` 是 `read_cap`，
能授予 normal 与自定义角色，所以「有 node.read」不等于「能读已删除节点的历史」，
带参数时由 `_assert_history_read()` 再判一次角色；不带参数时对所有 `node.read`
持有者行为不变。

凭据口径（契约 :1218）：节点的 OS 维护账号口令是**只写**事实。0056 迁移新增
`os_username_cipher` / `os_password_cipher` / `credentials_updated_at` /
`credentials_revision` 四列，登记时随 `POST /nodes` 成对写入，之后只能整对替换：
`PUT /nodes/{id}/credentials`（super + `N-W` + `Idempotency-Key`）。没有读取、部分
更新或清空入口——`GET` 该地址一律 404。明文只在内存里短暂存在（服务层用
AES-256-GCM 加密，AAD 绑定节点 id 与字段用途），任何响应、审计、幂等回执都不含
明文、密文或哈希。
"""

from __future__ import annotations

from typing import Any

from dfc.common import paging
from dfc.common.errors import ApiError
from dfc.services import idempotency
from dfc.services.auth import audit, perm
from dfc.services.node import bootstrap, node, operations
from dfc.web.handlers.base import ApiHandler

# 与 dfc/web/routes.py 中的 API_PREFIX 一致；此处本地定义，避免循环导入。
API_PREFIX = r"/api/v1"

#: §9.9.1 稳定动作 ID：`node.read` 读节点；`node.operate` 是**锁定动作**（登记 / 下线 /
#: 替换维护凭据 / 调额），服务端只认内置超级管理员，不能授予普通或自定义角色。
NODE_READ = ("node", "")
NODE_OPERATE = ("node", "operate")
#: 契约 :1280：`include_deleted=true` 的历史读取（墓碑列表 / 墓碑详情）只对
#: super / auditor 开放；`node.read` 本身是 `read_cap`（`0061` 迁移 :157），可以
#: 授予 normal 或自定义角色，所以「有 node.read」并不等于「能读已删除节点的历史」。
NODE_HISTORY_ROLES = ("super", "auditor")


def require_operate(user: dict[str, Any] | None) -> None:
    """节点控制的第二条断言：锁定动作 `node.operate` 只能由内置 super 拿到。

    契约 §9.9.1 把 `node.operate` 定义成锁定动作；权限门（`required_perms`）已经按
    这条动作拦过一层，这里再显式断一次，避免将来有人把 `required_perms` 改窄时
    悄悄丢掉「必须是内置超级用户本身」这层语义。判定统一走 `perm.assert_can`，
    不在这里自己比 `role`——锁定动作的名单只有一个地方（§9.9.1 目录）。
    错误码用 `auth.forbidden`（`dfc/common/errors.py` 没有 node.forbidden）。
    """
    perm.assert_can(user, "node", "node.operate", "maintenance")


def _require_registration_fields(register: dict[str, Any]) -> None:
    """按契约 :1221 的固定顺序拒绝缺失的登记必填项（一次只报第一个缺的）。

    只查「有没有给」——空白与类型错误留给服务层（`create_node` → `_install_dir_value`
    / `_require_credentials`），保证同一口径只有一处实现。`ip` 由调用方以注册来源地址
    兜底，因此不在这里判空。
    """
    name = register.get("name")
    if not isinstance(name, str) or not name.strip():
        raise ApiError("node.name_required")
    install_dir = register.get("install_dir")
    if not isinstance(install_dir, str) or not install_dir.strip():
        raise ApiError("node.install_dir_required")
    username = register.get("username")
    if not isinstance(username, str) or not username.strip():
        raise ApiError("node.username_required")
    password = register.get("password")
    if not isinstance(password, str) or not password.strip():
        raise ApiError("node.password_required")


def require_paired_credentials(body: dict[str, Any]) -> tuple[str, str]:
    """凭据只在成对替换时接受：`username` 先于 `password` 判定（契约 :1218）。

    `null`、空串与纯空白都算「没给」——契约没有「清空」与「部分更新」两种动作，
    把它们解释成清空会让一次误提交把目标机的维护通道抹掉。

    返回原样的两项（不 strip：口令里的首尾空白是口令的一部分），供加密与摘要使用。
    """
    username = body.get("username")
    if not isinstance(username, str) or not username.strip():
        raise ApiError(
            "node.username_required",
            "替换维护账号口令时账号不能为空；账号和口令必须一起给出，"
            "控制面不支持只改其中一项",
        )
    password = body.get("password")
    if not isinstance(password, str) or not password.strip():
        raise ApiError(
            "node.password_required",
            "替换维护账号口令时口令不能为空；账号和口令必须一起给出，"
            "控制面不支持只改其中一项",
        )
    return username, password


def _require_delete_fields(body: dict[str, Any]) -> tuple[int, str]:
    """下线请求的字段级预校验，返回 `(expected_control_revision, service_action)`。

    只判「有没有给、类型对不对」：字段缺失或类型错属参数错误（契约 §10 的一致性要求，
    与其它端点一样回 `common.bad_param`）。字段给了但值不合语义——控制版本号与当前不符、
    处理方式不在已知取值里——留给服务层报更精确的错误（`node.control_conflict` /
    `node.operation_invalid`），这里不提前吞掉。

    文案按 `docs/impl/handler-conventions.md` §5：只说为什么、该怎么做，不点字段名、
    不出现机器错误码。
    """
    revision = body.get("expected_control_revision")
    if isinstance(revision, bool) or not isinstance(revision, int):
        raise ApiError(
            "common.bad_param",
            "这次下线没有带上节点当前的控制版本号，控制面无法确认你看到的还是最新状态。"
            "请刷新节点详情，确认状态没有变化后重新提交",
        )
    action = body.get("service_action")
    if not isinstance(action, str) or not action.strip():
        raise ApiError(
            "common.bad_param",
            "这次下线没有说明是只停服务、卸载，还是放弃从未安装的节点，"
            "控制面无法决定执行哪一步。请先选择「停止」「卸载」或「放弃节点」，再重新提交",
        )
    return revision, action.strip().lower()


def include_deleted_flag(handler: Any) -> bool:
    """解析 `include_deleted` 查询参数（契约 :1230）。

    入参必须是 `ApiHandler` 实例（`self`），不是 `self.request`：`get_query_argument`
    是 `tornado.web.RequestHandler` 的方法，`HTTPServerRequest` 上并没有它。
    与全仓约定一致（`ext/alerts.py`、`ext/resources.py` 等都直接 `handler.get_query_argument`）。

    只认真值写法（`true` / `1` / `yes`，不区分大小写），其余一律当「不包含」——
    历史查询是显式动作，缺省和拼错都不能顺手把墓碑行带进默认列表。
    """
    raw = handler.get_query_argument("include_deleted", None)
    if raw is None:
        return False
    return str(raw).strip().lower() in ("true", "1", "yes")


def _assert_history_read(user: dict[str, Any] | None) -> None:
    """`include_deleted=true` 的历史读取只对 super / auditor 开放（契约 :1280）。

    契约原文：「具备 `node.read` 的 **super/auditor** 可用 `include_deleted=true`
    查询授权历史及直接读取旧详情/operations/events」。而 `node.read` 在 `0061` 迁移
    里是 `read_cap`，出厂给 auditor `read`、也能被授予 normal 与自定义角色——所以
    「拿到 `node.read`」并不等于「能读已删除节点的历史」，角色这一维必须单独判。

    `required_perms` 一条只装得下一个 `(组, 动作, intent)` 三元组（`base.py:53`），
    装不下「动作 + 角色集合」两维；这与 `dfc/web/handlers/ext/node_ops.py:44`
    `_assert_ops_read`、`dfc/web/handlers/ext/node_identity.py`
    `_assert_identity_read` 是同一分工：权限门管动作，这里管角色。

    **只在请求真的带了 `include_deleted=true` 时调用**：不带该参数的普通列表与详情
    对所有 `node.read` 持有者保持原行为（契约 :1230 只给历史读取加了角色限制）。
    错误码用 `auth.forbidden`（`dfc/common/errors.py` 的 node.* 里没有越权读类错误码）。
    """
    role = (user or {}).get("role")
    if role not in NODE_HISTORY_ROLES:
        raise ApiError(
            "auth.forbidden",
            "已删除节点的历史记录只对超级管理员与审计员开放；"
            "请查看当前在册的节点列表与详情",
        )


class NodeListHandler(ApiHandler):
    """`GET /api/v1/nodes`（信封）与 `POST /api/v1/nodes`（注册）。

    同一路径的两个方法必须放在同一个类里：Tornado 规则路由首个匹配即命中、
    不按请求方法回退，拆成两个类会让后一条规则永远匹配不到。
    """

    required_perms = {"GET": NODE_READ, "POST": NODE_OPERATE}

    async def get(self) -> None:
        # 契约 :1230：默认排除已删除项；`include_deleted=true` 才把墓碑行一起返回。
        # 契约 :1280：这个历史视图只对 super / auditor 开放，因此仅在真的带了
        # `include_deleted=true` 时判角色——普通列表对所有 `node.read` 持有者不变。
        include_deleted = include_deleted_flag(self)
        if include_deleted:
            _assert_history_read(self.current_user)
        # 契约 :1278：`GET /nodes` 是信封 `{items,total,page,size,online_count,snapshot_id,
        # revision}`。分页口径直接复用 dfc/common/paging.py（page 默认 1、size 默认 10、
        # size>200 夹取 200），不在这里另写一套解析。
        page, size = paging.parse_paging(self)
        status = self.get_query_argument("status", None)
        snapshot_id = self.get_query_argument("snapshot_id", None)
        # 权限版本进快照：撤权后旧 snapshot_id 立刻失效（契约 :1279「撤权不返回缓存」）。
        revision = await perm.current_revision(self.db)
        self.write_json(
            await node.list_nodes_page(
                self.db,
                page=page,
                size=size,
                status=status,
                include_deleted=include_deleted,
                subject=(self.current_user or {}).get("id"),
                revision=revision,
                snapshot_id=snapshot_id,
            )
        )

    async def post(self) -> None:
        # 注册节点属于「节点控制」：N-W + super（契约 §8.6 :495）
        require_operate(self.current_user)
        body = self.body_json()
        # 契约 :1217：登记请求体 = {name!, ip!, install_dir!, ssh_port?, username!,
        # password!, os?, arch?}。未显式给 ip 时记注册来源地址（节点自称地址不可信，
        # 来源地址至少可追溯）。
        #
        # 缺失顺序按契约 :1221 固定：name → install_dir → username → password →
        # ssh_port；os/arch 归一化、安装目录语法与允许根、同 IP 409 由服务层
        # `node.create_node()` 负责（那边抛的就是同一批契约错误码，不在两处各写一遍）。
        register = {
            "name": body.get("name"),
            "ip": body.get("ip") or self.client_ip,
            "install_dir": body.get("install_dir"),
            "ssh_port": body.get("ssh_port"),
            "username": body.get("username"),
            "password": body.get("password"),
            "os": body.get("os"),
            "arch": body.get("arch"),
        }
        _require_registration_fields(register)
        # 配额不在注册时设置（契约 :1215）：初始 quota=1 / cpu_default / 修订 0 由服务层落库。
        # 加密密钥只经调用链显式下传（同 `dfc/web/handlers/meta.py` 的 `keyring=`
        # 写法）：服务层不读环境变量、也不取全局单例，测试里 keyring 只挂在
        # `AppContext` 上，所以必须由这里传进去。
        #
        # 幂等（契约 §8.6 :534「是（Idempotency-Key）」、§5.3；D-199 设计侧定稿
        # `docs/impl/文档与实现差异.md:37`：节点 POST 与 DELETE 都要求 `Idempotency-Key`）：
        # 必须带键——缺键或键格式不对由 `extract_key` 报 400 `common.bad_param`；
        # 同键同摘要重放回**原回执**（重试不会再撞一次 `409 node.exists`），
        # 同键异摘要 409 `idempotency.conflict`。
        key = idempotency.extract_key(self, body)

        async def action(conn: Any) -> tuple[int, dict[str, Any]]:
            created = await node.create_node(conn, keyring=self.ctx.keyring, **register)
            # 审计与节点行写在同一事务里；重放时 action 不再执行，审计也不会多一行。
            await audit.record_for(
                self.db,
                self.current_user,
                "注册节点",
                str(created.get("id") or body.get("name")),
                ip=self.client_ip,
                conn=conn,
            )
            return 201, created

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path="/api/v1/nodes",
            # 只落摘要；口令只参与 hash，不入幂等表，回执 DTO 本身不含任何凭据材料。
            key=key,
            request_body=idempotency.strip_body_key(body),
            action=action,
        )
        self.write_json(result.data, status=result.status, message=result.message)


class NodeHandler(ApiHandler):
    """`GET /api/v1/nodes/{id}`（详情）与 `DELETE /api/v1/nodes/{id}`（下线）。"""

    required_perms = {"GET": NODE_READ, "DELETE": NODE_OPERATE}

    async def get(self, node_id: str) -> None:
        # 契约 :1280：`include_deleted=true` 是历史读取（可读墓碑详情），只对
        # super / auditor 开放；不带该参数的普通详情对所有 `node.read` 持有者不变。
        include_deleted = include_deleted_flag(self)
        if include_deleted:
            _assert_history_read(self.current_user)
        self.write_json(
            await node.get_node(self.db, node_id, include_deleted=include_deleted)
        )

    async def delete(self, node_id: str) -> None:
        """下线节点：登记一条 `kind="uninstall"` 的维护记录并回 `202`（契约 §9.13.1 末段）。

        请求体必须带 `{expected_control_revision, service_action}`，`service_action` 取
        `stop` / `uninstall` / `abandon`：前两者登记一条 `kind="uninstall"` 的维护记录并回
        `202`（契约 §9.13.1 末段）；`abandon` 是 task-47 新增的受控出口，只对「从未安装
        成功、从未上报」的节点受理，同步结掉未结意图并写墓碑、回 `200`，**不落维护操作行、
        不代表卸载成功**（见 `dfc/services/node/abandon.py` 与
        `docs/impl/文档与实现差异.md` 对应小节）。
        必须带 `Idempotency-Key`（D-199 设计侧定稿：删除是持久化异步意图，不按普通
        DELETE 自然幂等豁免；契约 §8.6 :538 标「幂等 = 是」），
        回 `operation_id` / `state` / `events_url` /
        `blocked_reasons`。真正停服务、卸载、确认退出由控制面 `dfc-node` 领取该记录后
        经固定执行器完成——**这个接口不连目标、不执行任何 OS 动作，也不删节点行**：
        删除动作导致的墓碑（`deleted_at` / `status='lost'`）由该后台在收尾时写。

        D-122：空请求体不再走「直接逻辑删除」的兼容分支。少传参数的旧客户端会收到
        参数错误，而不是拿到一个「已删除」的回执 —— 后者会让调用方以为节点已经下线，
        而实际只是登记失败或还没开始跑。

        同样要 `N-W + super`（契约 §8.6 :497）。
        """
        require_operate(self.current_user)
        body = self.body_json()
        # 幂等（契约 §8.6 :538「幂等 = 是」；D-199 设计侧定稿
        # `docs/impl/文档与实现差异.md:37`：节点 POST 与 DELETE 都要求 `Idempotency-Key`，
        # 删除是持久化异步意图，不按普通 DELETE 自然幂等豁免）。缺键/键格式不对由
        # `extract_key` 报 400 `common.bad_param`；同键同摘要重放原回执、同键异摘要 409。
        key = idempotency.extract_key(self, body)
        request_body = idempotency.strip_body_key(body)
        # 先做字段级预校验：缺字段/类型错是参数错误（`common.bad_param`），与「字段齐全但
        # 值不合语义」（控制版本不符 409、处理方式未知 400 `node.operation_invalid`）分开。
        expected_control_revision, service_action = _require_delete_fields(request_body)

        async def action(conn: Any) -> tuple[int, dict[str, Any]]:
            receipt = await operations.create_service_action(
                conn,
                node_id,
                service_action=service_action,
                expected_control_revision=expected_control_revision,
                actor=self.current_user,
            )
            # 放弃（service_action=abandon，task-47）是同步收尾，不落 operation 行，
            # 回执里没有 operation_id/events_url，按 200 回放弃结果（契约 §9.13.1 的
            # 202 是「登记了一条异步下线意图」，放弃不是）。
            status = 200 if receipt.get("state") == "abandoned" else 202
            return status, {"node_id": node_id, **receipt}

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="DELETE",
            canonical_path=f"/api/v1/nodes/{node_id}",
            key=key,
            request_body=request_body,
            action=action,
        )
        status, data, message = result.status, result.data, result.message
        if data.get("state") == "abandoned":
            # 放弃结果就是回执本身：没有维护操作可查（也**不许**伪造一条卸载成功的记录）。
            self.write_json(
                {
                    "node_id": node_id,
                    "state": "abandoned",
                    "service_action": "abandon",
                    "cancelled_operations": data.get("cancelled_operations") or [],
                    "deleted_at": data.get("deleted_at"),
                    "control_revision": data.get("control_revision"),
                },
                status=status,
                message=message,
            )
            return
        operation_id = data.get("operation_id")
        control_revision = data.get("control_revision")
        if control_revision is None:
            # 极老的幂等回执里没有控制修订：回读当前节点，绝不编造一个（契约 §9.13.1）。
            control_revision = (await node.load_alive_node(self.db, node_id)).get("control_revision")
        detail = await operations.get_operation(self.db, self.current_user, node_id, operation_id)
        payload = {
            "node_id": node_id,
            "operation_id": operation_id,
            "state": detail.get("state"),
            # 事件地址就是 §9.13.1 那一条固定路由；单条查询的详情里没有这个字段，按契约拼。
            "events_url": f"/api/v1/nodes/{node_id}/operations/{operation_id}/events",
            "blocked_reasons": detail.get("blocked_reasons") or [],
            "service_action": detail.get("service_action") or str(service_action).strip().lower(),
            "control_revision": control_revision,
        }
        # `message` 来自 `Result.message`，此处恒为 "ok"：`action` 成功时返回
        # `(status, data)` 元组（`Result.message` 取默认值），失败一律抛 `ApiError` 走
        # `write_error`。因此信封满足契约 §2.1「成功 message 恒为 ok」，与 data 里没有
        # 业务提示文案一致；若将来要在受理回执里加提示，请放 payload 的业务字段。
        self.write_json(payload, status=status, message=message)


class NodeBootstrapHandler(ApiHandler):
    """`GET /api/v1/nodes/{id}/bootstrap`：按节点 `os`/`arch` 给出该用的源码包元数据。

    只读：不装任何东西、不改节点、不下载。返回源码包名、内容清单、SHA-256、字节数与
    用户自管运行环境口径；**不返回可执行命令、脚本参数或任意路径**（契约 :1250-1266）。
    包来自 `deploy/node-source/<os>-<arch>/` 的真实文件，缺失时 `available=false`
    且摘要与字节数为 `null`。节点未登记平台 409 `node.platform_unset`，
    上游无该平台源码包 400 `node.platform_unsupported`。
    """

    required_perms = {"GET": NODE_READ}

    async def get(self, node_id: str) -> None:
        detail = await node.get_node(self.db, node_id)
        self.write_json(bootstrap.plan(detail))


class NodeCredentialsHandler(ApiHandler):
    """`PUT /api/v1/nodes/{id}/credentials`：整对替换节点的远程维护账号口令。

    契约 :1218：super + `N-W` + `I`（必须带 `Idempotency-Key`）。只有这一种写入口——
    **没有读取、没有部分更新、没有清空**。

    `GET` 是实现的，但**刻意回 404 `common.route_not_found`**（D-198 设计侧定稿、
    `docs/impl/文档与实现差异.md:36`「敏感凭据 GET 刻意不披露…不列为支持路由」）：
    「这个节点配没配过凭据」不能成为一个可探测的事实，所以它必须与「路由不存在」同形
    ——既不是 405（暗示这里有能力）也不是 403（暗示有数据但你没权限）。POST / DELETE
    等其它方法没有实现，仍由框架回 405 `common.method_not_allowed`。

    审计与业务写入都在同一个事务里由服务层 `node.replace_credentials()` 完成
    （只记操作者 / 节点 / 结果 / 密钥版本，不含账号、口令、密文或哈希）；
    这里再加一条会在「同键重放」时多出一行，破坏幂等语义。

    成功的回执固定为 `{node_id, credentials_updated_at, revision}`，全程非秘密；
    同键同摘要重放直接返回同一回执、不产生第二次副作用，同键异摘要 409。
    """

    required_perms = {"PUT": NODE_OPERATE}

    #: `GET` 只要求「已登录」：任何登录用户都拿到同一个 404，不因动作权限差异泄露
    #: 这条地址背后有没有凭据（403 会变成探测手段）。动作权限只对 `PUT` 声明。
    auth_only_methods = frozenset({"GET"})

    async def get(self, node_id: str) -> None:
        """凭据读路径**刻意不披露**：一律 404，理由见类注释与 D-198。"""
        raise ApiError("common.route_not_found")

    async def put(self, node_id: str) -> None:
        require_operate(self.current_user)
        body = self.body_json()
        # 账号先于口令判定（契约 :1218 的成对必填），保证只给一半时报的是缺的那半。
        username, password = require_paired_credentials(body)
        key = idempotency.extract_key(self, body)

        async def action(conn: Any) -> tuple[int, dict[str, Any]]:
            receipt = await node.replace_credentials(
                conn,
                node_id=node_id,
                username=username,
                password=password,
                actor=self.current_user,
                keyring=self.ctx.keyring,
            )
            return 200, receipt

        # 只把摘要落库（`request_hash`），请求体与明文都不入幂等表；
        # 回执本身非秘密，重放时按原样回放。
        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="PUT",
            canonical_path=f"/api/v1/nodes/{node_id}/credentials",
            key=key,
            request_body={"username": username, "password": password},
            action=action,
        )
        self.write_json(result.data, status=result.status, message=result.message)


ROUTES = [
    (API_PREFIX + r"/nodes", NodeListHandler),
    (API_PREFIX + r"/nodes/([^/]+)/bootstrap", NodeBootstrapHandler),
    # 必须排在 `/nodes/([^/]+)` 之前：Tornado 首个匹配即命中。
    (API_PREFIX + r"/nodes/([^/]+)/credentials", NodeCredentialsHandler),
    (API_PREFIX + r"/nodes/([^/]+)", NodeHandler),
]
