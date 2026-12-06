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

import asyncio
from typing import Any

from dfc.common import paging
from dfc.common.errors import ApiError, bad_param
from dfc.services import idempotency
from dfc.services.auth import audit, perm
from dfc.services.node import bootstrap, discover, node, operations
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


def _require_delete_fields(body: dict[str, Any]) -> int:
    """下线请求的字段级预校验，返回 `expected_control_revision`。

    只判「有没有给、类型对不对」：字段缺失或类型错属参数错误（契约 §10 的一致性要求，
    与其它端点一样回 `common.bad_param`）。字段给了但值不合语义——控制版本号与当前不符
    留给服务层报更精确的错误（`node.control_conflict` / `node.operation_conflict`），
    这里不提前吞掉。

    处理方式（`service_action`）已从请求里移除（产品裁决 2026-12-04）：DELETE 由服务端
    按节点事实自动分流，是「直接清理记录」还是「登记卸载意图」。旧客户端仍带该字段时
    按参数错误拒绝，避免调用方以为「只停服务」仍然生效。

    文案按 `docs/impl/handler-conventions.md` §5：只说为什么、该怎么做，不点字段名、
    不出现机器错误码。
    """
    if "service_action" in body:
        raise ApiError(
            "common.bad_param",
            "这次下线带了处理方式，但接口已经不再需要选择：服务端会按节点的实际安装情况"
            "自动决定是清理记录还是卸载。请刷新节点详情后只带控制版本号重新提交",
        )
    revision = body.get("expected_control_revision")
    if isinstance(revision, bool) or not isinstance(revision, int):
        raise ApiError(
            "common.bad_param",
            "这次下线没有带上节点当前的控制版本号，控制面无法确认你看到的还是最新状态。"
            "请刷新节点详情，确认状态没有变化后重新提交",
        )
    return revision


def include_deleted_flag(handler: Any) -> bool:
    """解析 `include_deleted` 查询参数（契约 §8.6 :591、§9.6 :1280）。

    缺省、空串、`false`、`0` 都是「不含墓碑」；`true` / `1` 才是历史读取。其余取值
    直接 400 `common.bad_param` —— 拼错的参数按「没传」处理会静默少给数据，比报错
    更难查。
    """
    raw = handler.get_query_argument("include_deleted", None)
    if raw is None:
        return False
    value = str(raw).strip().lower()
    if value in ("", "false", "0"):
        return False
    if value in ("true", "1"):
        return True
    raise ApiError(
        "common.bad_param",
        "include_deleted 只能是 true 或 false",
    )


def _assert_history_read(user: dict[str, Any]) -> None:
    """历史读取（含墓碑的列表/详情）只对 super / auditor 开放（契约 §8.6 :591）。

    这是**附加**角色门，不替代 `node.read` 模块门：普通读取者不带
    `include_deleted=true` 时一切照旧，带了才 403 `auth.forbidden`。
    """
    role = str(user.get("role") or "")
    if role not in NODE_HISTORY_ROLES:
        raise ApiError(
            "auth.forbidden",
            "只有超级管理员或审计员能读取历史（含已删除节点）",
        )


class NodeListHandler(ApiHandler):
    """`GET /api/v1/nodes`（列表）与 `POST /api/v1/nodes`（注册）。

    GET 回分页信封（契约 §2.2、§9.6 :1174-1200）：

    * `{items,total,page,size,online_count,snapshot_id,revision}`；`total` 是分页前
      的总数，`online_count` 只数**未删除且 online** 的节点，不是当前页的计数；
    * 默认 `size` 取 `paging.DEFAULT_PAGE_SIZE`（10），显式 `size` 夹 1..200；
    * `snapshot_id`：同一快照只返回建立时的那一页——换页/换 size/换过滤/换主体/
      权限版本变了都 400 `common.bad_param`（文案「同一快照只返回建立时的那一页」），
      未知、别人的、过期的快照 404 `node.snapshot_not_found`；
    * `include_deleted=true` 是历史读取，只对 super / auditor 开放（见上）。

    POST 注册节点（契约 §9.6 :1202-1220）：`name/ip/install_dir/username/password`
    必填、`ssh_port/os/arch` 可选；必须带 `Idempotency-Key`（D-199），同键同摘要重放
    原回执、同键异摘要 409 `idempotency.conflict`；首次成功回 201。
    """

    required_perms = {"GET": NODE_READ, "POST": NODE_OPERATE}

    async def get(self) -> None:
        page, size = paging.parse_paging(self)
        status = self.get_query_argument("status", None)
        include_deleted = include_deleted_flag(self)
        if include_deleted:
            _assert_history_read(self.current_user)
        snapshot_id = self.get_query_argument("snapshot_id", None)
        # 快照绑定「会话主体 + 权限版本」：换了登录主体或权限被改写，旧快照就不可用，
        # 以免拿别人（或降权前）的那一页数据接着翻（契约 :1279）。
        data = await node.list_nodes_page(
            self.db,
            page=page,
            size=size,
            status=status,
            include_deleted=include_deleted,
            subject=str(self.current_user.get("id") or ""),
            revision=perm.gate().revision,
            snapshot_id=snapshot_id,
        )
        self.write_json(data)

    async def post(self) -> None:
        require_operate(self.current_user)
        body = self.body_json()
        # 幂等（契约 §8.6 :538；D-199）：缺键/键格式不对由 `extract_key` 报 400。
        key = idempotency.extract_key(self, body)
        request_body = idempotency.strip_body_key(body)
        # 字段级预校验放在幂等之外：缺字段是参数错误，不应该占一条幂等行。
        _require_registration_fields(request_body)

        async def action(conn: Any) -> tuple[int, dict[str, Any]]:
            created = await node.create_node(
                conn,
                name=request_body.get("name"),
                # 契约 :1215：ip 必填；没填时用连接来源兜底只发生在「登记瞬间」，
                # 不连接目标、也不校验可达性。
                ip=request_body.get("ip") or self.client_ip,
                os=request_body.get("os"),
                arch=request_body.get("arch"),
                install_dir=request_body.get("install_dir"),
                ssh_port=request_body.get("ssh_port"),
                username=request_body.get("username"),
                password=request_body.get("password"),
                keyring=self.ctx.keyring,
            )
            await audit.record_for(
                conn,
                self.current_user,
                "登记节点",
                f"{created.get('id')} · {created.get('name')}",
                ip=self.client_ip,
            )
            return 201, created

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="POST",
            canonical_path="/api/v1/nodes",
            key=key,
            request_body=request_body,
            action=action,
        )
        self.write_json(result.data, status=result.status, message=result.message)


class NodeHandler(ApiHandler):
    """`GET /api/v1/nodes/{id}`（详情）与 `DELETE /api/v1/nodes/{id}`（下线）。"""

    required_perms = {"GET": NODE_READ, "PUT": NODE_OPERATE, "DELETE": NODE_OPERATE}

    async def get(self, node_id: str) -> None:
        # 契约 :1280：`include_deleted=true` 是历史读取（可读墓碑详情），只对
        # super / auditor 开放；不带该参数的普通详情对所有 `node.read` 持有者不变。
        include_deleted = include_deleted_flag(self)
        if include_deleted:
            _assert_history_read(self.current_user)
        self.write_json(
            await node.get_node(self.db, node_id, include_deleted=include_deleted)
        )

    async def put(self, node_id: str) -> None:
        """编辑节点基本信息（UI 需求 2026-12-06；契约尚未登记，见差异台账）。

        只改登记事实（名称 / 地址 / 平台 / 架构 / 安装目录 / SSH 端口），
        与 `POST /nodes` 同一套校验；凭据仍只能走 `PUT /nodes/{id}/credentials`
        成对替换，本入口不接受 `username` / `password`。需要 `node.operate`
        且仍是内置 super（与登记/下线/替换凭据同档），幂等键可选。
        """
        require_operate(self.current_user)
        body = self.body_json() or {}
        if not isinstance(body, dict):
            raise bad_param("body", "请求体必须是 JSON 对象")
        key = idempotency.extract_key(self, body)
        request_body = {
            "name": body.get("name"),
            "ip": body.get("ip"),
            "os": body.get("os"),
            "arch": body.get("arch"),
            "install_dir": body.get("install_dir"),
            "ssh_port": body.get("ssh_port"),
        }

        async def action(conn: Any) -> tuple[int, dict[str, Any]]:
            receipt = await node.update_node(
                conn,
                node_id=node_id,
                name=body.get("name"),
                ip=body.get("ip"),
                os=body.get("os"),
                arch=body.get("arch"),
                install_dir=body.get("install_dir"),
                ssh_port=body.get("ssh_port"),
                actor=self.current_user,
            )
            return 200, receipt

        result = await idempotency.run(
            self.db,
            user=self.current_user,
            method="PUT",
            canonical_path=f"/api/v1/nodes/{node_id}",
            key=key,
            request_body=request_body,
            action=action,
        )
        self.write_json(result.data, status=result.status, message=result.message)

    async def delete(self, node_id: str) -> None:
        """下线节点：登记一条 `kind="uninstall"` 的维护记录并回 `202`（契约 §9.13.1 末段）。

        请求体只带 `{expected_control_revision}`（产品裁决 2026-12-04：前端不再选择处理
        方式，服务端按节点事实自动分流）：

        * 从未安装成功、从未上报、且没有进行中操作 → 直接清理记录（不连目标、无远端
          动作），同步结掉未结意图并写墓碑，回 `200 state="deleted"`；
        * 其余 → 登记一条 `kind="uninstall"` 的维护记录，回 `202`（契约 §9.13.1 末段）。

        直接清理**不代表卸载成功**，只是把「注册了但从未装上」的节点从在册集合里摘掉
        （见 `dfc/services/node/abandon.py` 与 `docs/impl/文档与实现差异.md` 对应小节）。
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
        expected_control_revision = _require_delete_fields(request_body)

        async def action(conn: Any) -> tuple[int, dict[str, Any]]:
            receipt = await operations.create_delete_intent(
                conn,
                node_id,
                expected_control_revision=expected_control_revision,
                actor=self.current_user,
            )
            # 直接清理（从未安装成功）是同步收尾，不落新 operation 行，回执里没有
            # operation_id/events_url，按 200 回清理结果（契约 §9.13.1 的 202 是
            # 「登记了一条异步下线意图」，清理不是）。
            status = 200 if receipt.get("state") == "deleted" else 202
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
        if data.get("state") == "deleted":
            # 清理结果就是回执本身：没有维护操作可查（也**不许**伪造一条卸载成功的记录）。
            self.write_json(
                {
                    "node_id": node_id,
                    "state": "deleted",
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


class _DiscoverAudit:
    """发现端点的审计下沉：意图在建连前写，结果在扫描后写（契约 :1323）。

    只写操作者、规范网段、候选/完成/可达/超时计数与安全结果；不写口令、banner
    或任何连接内容。写失败由服务层转成 503，**不建连**。
    """

    ACTION = "扫描本网段节点"

    def __init__(self, handler: "NodeDiscoverHandler") -> None:
        self._handler = handler

    async def intent(self, *, cidr: str, address_count: int) -> None:
        """追加脱敏扫描意图。"""
        await audit.record_for(
            self._handler.db,
            self._handler.current_user,
            self.ACTION,
            cidr,
            ip=self._handler.client_ip,
            masked_summary=(
                f"手动扫描意图：{cidr}，候选 {address_count} 个，"
                f"仅 TCP/{discover.SSH_PORT} 建连"
            ),
        )

    async def result(self, *, cidr: str, summary: dict[str, Any]) -> None:
        """追加结果/超时摘要。"""
        await audit.record_for(
            self._handler.db,
            self._handler.current_user,
            self.ACTION,
            cidr,
            ip=self._handler.client_ip,
            masked_summary=(
                f"扫描结果：{cidr}，完成 {summary['scanned']}/"
                f"{summary['address_count']}，可达 {summary['reachable']}，"
                f"超时 {summary['timed_out']}，截断 {summary['truncated']}"
            ),
        )


class NodeDiscoverHandler(ApiHandler):
    """`POST /api/v1/nodes/discover`：手动发现本机回环或已登记私网里的候选节点。

    权限是 `node.operate`（平台锁定动作：仅当前有效 SUPER 且启用 node 模块），
    不沿用 `node.read`；GET/刷新/后台/登记/缓存失效都不探测（契约 §8.6 :1318）。

    收窄口径由 `dfc/services/node/discover.py` 强制：缺省只探 API 进程所在
    netns 的 `127.0.0.1/32`，显式放行 `::1/128`；非回环只接受部署清单
    （`DFC_NODE_DISCOVER_CIDRS`）登记、且与本机接口 on-link 的 RFC1918 网段；
    整段候选 ≤1024，超数先拒绝而不是截前 1024；只做 TCP/22 建连，建连即关闭，
    不发 SSH 握手、不试口令、不安装、不注册。TCP 成功只代表「该地址 22 端口可
    建连」，不冒充 SSH/DFC/身份证据。

    响应 `data`：`{cidr, items[{ip, port, reachable, latency_ms, timed_out}],
    reachable[{ip, reachable}], truncated, scanned, generated_at, cached,
    deadline_exceeded}`；前端 `Nodes.vue` 的 `scanLan()` 读 `items` 并按
    `reachable === true` 取 ip，`reachable` 精简视图同时给出。
    """

    #: 契约 :1318 要求「仅当前有效 SUPER」，`node.operate` 是平台锁定动作。
    required_perms = {"POST": NODE_OPERATE}

    #: 断连/撤权时让服务层取消未完成的连接（契约 :1323）。
    _cancel: asyncio.Event | None = None

    async def post(self) -> None:
        body = self.body_json()
        if body is None:
            body = {}
        if not isinstance(body, dict):
            raise bad_param("body", "请求体必须是 JSON 对象")
        unknown = sorted(set(body) - {"cidr"})
        if unknown:
            raise bad_param("body", "不支持的字段：" + "、".join(unknown))
        user = self.current_user or {}
        cancel = asyncio.Event()
        self._cancel = cancel
        try:
            data = await discover.discover(
                body.get("cidr", None),
                subject=str(user.get("id") or user.get("account") or ""),
                permission_version=(
                    f"{user.get('role', '')}|"
                    + ",".join(sorted(perm.role_modules(user)))
                ),
                audit=_DiscoverAudit(self),
                cancel=cancel,
            )
        finally:
            self._cancel = None
        self.write_json(data)

    def on_connection_close(self) -> None:
        """客户端断开即视为撤权/放弃：取消尚未完成的建连。"""
        cancel = self._cancel
        if cancel is not None:
            cancel.set()
        super().on_connection_close()


ROUTES = [
    (API_PREFIX + r"/nodes", NodeListHandler),
    # 必须排在 `/nodes/([^/]+)` 之前：Tornado 首个匹配即命中，否则 `discover` 会被
    # 当成节点 id 打进 NodeHandler。
    (API_PREFIX + r"/nodes/discover", NodeDiscoverHandler),
    (API_PREFIX + r"/nodes/([^/]+)/bootstrap", NodeBootstrapHandler),
    # 必须排在 `/nodes/([^/]+)` 之前：Tornado 首个匹配即命中。
    (API_PREFIX + r"/nodes/([^/]+)/credentials", NodeCredentialsHandler),
    (API_PREFIX + r"/nodes/([^/]+)", NodeHandler),
]
