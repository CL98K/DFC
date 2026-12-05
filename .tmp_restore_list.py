# -*- coding: utf-8 -*-
"""重建 node.py 里被误删的 NodeListHandler 及其两个小助手（task-78 ① 事故恢复）。"""
from pathlib import Path

PATH = Path("dfc/web/handlers/node.py")
data = PATH.read_bytes()
marker = b"class NodeHandler(ApiHandler):"
assert data.count(marker) == 1

CODE = '''def include_deleted_flag(handler: Any) -> bool:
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
            revision=perm.gate().revision(),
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


'''

data = data.replace(marker, CODE.encode("utf-8") + marker, 1)
PATH.write_bytes(data)
print("restored, lines:", len(data.decode("utf-8").splitlines()))
