"""WS topic 的快照与授权：payload 与对应 HTTP 接口**同构**（架构 §8.14.3/§8.14.4）。

为什么必须同构而不是各算一遍：
- §8.14.3 明确 `subscribed` 里每个 topic 的 payload 与对应 HTTP 接口的 `data` 一致，
  前端因此可以用同一套渲染逻辑处理「首屏 HTTP」与「实时推送」。
- §8.14.4 明确全部 topic 使用与 HTTP **同一**权限矩阵与实体过滤函数，禁止另写一套。

授权分两步（这里如实记录限制）：
1. `authorize(user, ref)` 是同步的矩阵判定（`perm.can`），只回答「这个模块能不能进」；
2. `execution:<id>` 的**实体级归属**（§9.6.5 按执行冻结的 `workspace_id`）无法同步判定，
   故由 `can_view_entity()` 异步复用 `execution_service.get_execution()` 的 404 语义；
   hub 在**订阅校验与周期复核**两处都调它（审计 R02：只判矩阵会让 delta 重放绕过快照
   里的实体校验），`snapshot()` 自身也照旧判一次；不可见与不存在都变成 `ws.forbidden`
   （不确认资源存在，防枚举）。
   冻结 `workspace_id` 在 `dfc_execution` 落库后不随流程迁移变化，所以订阅存续期间不会
   出现「归属已变但缓存未刷新」的漂移；成员/动作撤销由 hub 的 `permission_revision`
   校验 + `revalidate()` 负责。
"""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass
from typing import Any

from dfc.common.errors import ApiError
from dfc.services.auth import perm
from dfc.services.exec import execution as execution_service
from dfc.services.node import node as node_service
from dfc.services.realtime import protocol as ws
from dfc.services.realtime.hub import HubError
from dfc.services.system import alerts as alerts_service
from dfc.services.system import overview as overview_service
from dfc.services.workspace import scope as workspace

#: 每个 topic 的矩阵权限对（与 HTTP 路由表 §8.8 完全一致）
OVERVIEW_PERM = ("runtime", "execution.read")
EXECUTIONS_PERM = ("runtime", "execution.read")
EXECUTION_PERM = ("runtime", "execution.read")
ALERTS_PERM = ("runtime", "execution.read")
NODES_PERM = ("node", "node.read")

PERM_BY_KIND: dict[str, tuple[str, str]] = {
    ws.TOPIC_OVERVIEW: OVERVIEW_PERM,
    ws.TOPIC_EXECUTIONS: EXECUTIONS_PERM,
    "execution": EXECUTION_PERM,
    ws.TOPIC_ALERTS: ALERTS_PERM,
    ws.TOPIC_NODES: NODES_PERM,
}

#: `executions` 聚合 topic 的快照页大小。契约未规定 WS 侧分页，取一个足够覆盖首屏的
#: 固定值；更早的执行由 HTTP `GET /executions` 分页补（与日志事件的处理方式一致）。
EXECUTIONS_SNAPSHOT_SIZE = 50

# ---- 节点页快照（接口契约 §7.6 :443、§9.6 :1278-1279） -------------------------
# 页身份的**唯一来源**是 HTTP 侧 `dfc.services.node.node.list_nodes_page`（契约 :1278/:1279
# 的 `create_page/load_page` 落地形态）：`snapshot_id`（`snp_` 前缀）绑定会话主体 +
# 权限版本 + 规范化过滤 + page/size，60 秒固定到期（不滑动），每会话最多 2 页。
# WS 首帧与 `GET /nodes?snapshot_id=` 因此是**同一个**冻结页，不再是两套身份。
#
# 下面的 `NodePage`/`_PAGES` 只在 HTTP 侧不可用时作为**回落**（纯单测里的假 db、或未来
# 该函数被移走）：那时自建 `np-` 前缀的页身份，语义与 HTTP 侧逐条对齐，并带
# `source="local"` + `fallback_reason` 便于排障。


@dataclass
class NodePage:
    """一页冻结节点。`items` 是授权过滤 + 状态过滤 + `id ASC` 排序后的切片。"""

    snapshot_id: str
    subject: str
    permission_revision: int
    page: int
    size: int
    status: str | None
    include_deleted: bool
    items: list[dict]
    total: int
    online_count: int
    created_at: float

    @property
    def ids(self) -> frozenset[str]:
        """页内节点 id 集：`_emit` 用它判断增量属于本页还是要求重取快照。"""
        return frozenset(str(item.get("id") or "") for item in self.items)

    def filter_key(self) -> tuple[int, int, str | None, bool]:
        return (self.page, self.size, self.status, self.include_deleted)


#: 回落自建页的 id 前缀；HTTP 侧 `list_nodes_page` 用 `snp_*`，两者一眼可分。
_LOCAL_PAGE_PREFIX = "np-"

_PAGES: dict[str, NodePage] = {}
_PAGES_BY_SUBJECT: dict[str, list[str]] = {}


def reset_node_pages() -> None:
    """测试与进程重启用：冻结页不落库，重启即失效（§9.6 :1279）。"""
    _PAGES.clear()
    _PAGES_BY_SUBJECT.clear()


def _subject_of(user: dict[str, Any] | None) -> str:
    """会话主体：与 HTTP `GET /nodes` 的 `subject` 口径一致（`user["id"]`）。

    `id` 缺失时回退 `account`，只为兼容纯单测里手写的简化 user 字典；生产链路上
    `current_user` 一定带 `id`（`auth_service` 的会话投影），两处主体因此必然相同，
    同一个 `snapshot_id` 才能在 WS 与 HTTP 之间互认。
    """
    data = user or {}
    return str(data.get("id") or data.get("account") or "")


def _drop_page(snapshot_id: str) -> None:
    page = _PAGES.pop(snapshot_id, None)
    if page is None:
        return
    remaining = [sid for sid in _PAGES_BY_SUBJECT.get(page.subject, ()) if sid != snapshot_id]
    if remaining:
        _PAGES_BY_SUBJECT[page.subject] = remaining
    else:
        _PAGES_BY_SUBJECT.pop(page.subject, None)


def _purge_expired(now: float) -> None:
    for snapshot_id, page in list(_PAGES.items()):
        if now - page.created_at >= ws.NODES_PAGE_TTL_SECONDS:
            _drop_page(snapshot_id)


def _remember(page: NodePage) -> None:
    """记住新页，并按「每会话最多 2 页」淘汰最早的页（§9.6 :1279）。"""
    owned = _PAGES_BY_SUBJECT.setdefault(page.subject, [])
    owned.append(page.snapshot_id)
    _PAGES[page.snapshot_id] = page
    while len(owned) > ws.MAX_NODES_PAGES_PER_SESSION:
        _drop_page(owned[0])


def _descriptor(page: NodePage, *, reason: str = "") -> dict:
    """给 hub 的页描述：身份、统计、页内 id 集（远端只读，不再回表）。"""
    described = {
        "snapshot_id": page.snapshot_id,
        "revision": page.permission_revision,
        "page": page.page,
        "size": page.size,
        "status": page.status,
        "include_deleted": page.include_deleted,
        "total": page.total,
        "online_count": page.online_count,
        "items": page.items,
        "ids": page.ids,
        "source": "local",
    }
    if reason:
        described["fallback_reason"] = reason
    return described


def _descriptor_from_envelope(envelope: dict[str, Any], spec: ws.TopicSpec) -> dict:
    """把 HTTP `list_nodes_page` 的 7 键 envelope 转成 hub 认的页描述。

    `items` 原样透传（与 HTTP `data.items` 逐字段相同，前端一套渲染），`ids` 由本函数
    现算，供 `hub._node_text` 判断增量是否落在本页。
    """
    items = [item for item in (envelope.get("items") or []) if isinstance(item, dict)]
    return {
        "snapshot_id": str(envelope.get("snapshot_id") or ""),
        "revision": int(envelope.get("revision") or 0),
        "page": int(envelope.get("page") or spec.page),
        "size": int(envelope.get("size") or spec.size),
        "status": spec.status,
        "include_deleted": spec.include_deleted,
        "total": int(envelope.get("total") or 0),
        "online_count": int(envelope.get("online_count") or 0),
        "items": items,
        "ids": frozenset(str(item.get("id") or "") for item in items),
        "source": "http",
    }


def _filter_nodes(rows: list[dict], status: str | None) -> list[dict]:
    """状态过滤 + `id ASC` 稳定排序（§9.6 :1278 要求按 `id ASC`）。"""
    selected = [
        row
        for row in rows
        if status is None or str(row.get("status") or "") == status
    ]
    return sorted(selected, key=lambda row: str(row.get("id") or ""))


async def node_page(
    db: Any,
    user: dict[str, Any] | None,
    spec: ws.TopicSpec,
    *,
    now: float | None = None,
) -> dict:
    """取（或复用）一页冻结节点，返回 hub 认的页描述。

    主路径直接复用 HTTP `GET /nodes` 的 `list_nodes_page`（模块 docstring 第 1 条：WS 与
    HTTP 的 payload 必须同构）。因此：

    - 不带 `spec.snapshot_id`：由 HTTP 侧新建一页（`snp_*`）。WS 首帧的
      `snapshot_id/revision/total/online_count/page/size/items` 与同过滤的
      `GET /api/v1/nodes` 逐字段相同，HTTP 也能拿这个 ID 取回同一页；
    - 带 `spec.snapshot_id`：交给 HTTP 侧按「同主体 + 同权限版本 + 同过滤集 + 同
      page/size」校验，任一不符 400。HTTP 抛 `node.snapshot_not_found`，WS 原样透传
      这个**既有登记码**（不为 WS 新造码）；
    - 仅当 `list_nodes_page` 不可用（纯单测的假 db、或该函数被移走）时，回落到本模块
      自带的 `np-*` 页身份，并在描述里标 `source="local"` + `fallback_reason`。
    """
    stamp = time.monotonic() if now is None else now
    _purge_expired(stamp)
    subject = _subject_of(user)
    permission_revision = await revision(db)
    if spec.snapshot_id and str(spec.snapshot_id).startswith(_LOCAL_PAGE_PREFIX):
        return _resume_local(spec, subject, permission_revision)
    try:
        envelope = await node_service.list_nodes_page(
            db,
            page=spec.page,
            size=spec.size,
            status=spec.status,
            include_deleted=spec.include_deleted,
            subject=subject,
            revision=permission_revision,
            snapshot_id=spec.snapshot_id or None,
        )
    except ApiError as exc:
        raise HubError(exc.err, exc.message, close_code=None) from exc
    except (AttributeError, ImportError, TypeError) as exc:
        return await _local_page(
            db,
            subject,
            spec,
            permission_revision,
            stamp,
            reason=f"{type(exc).__name__}: {exc}",
        )
    return _descriptor_from_envelope(envelope, spec)


def _resume_local(spec: ws.TopicSpec, subject: str, permission_revision: int) -> dict:
    """复用本机回落的 `np-*` 页；主体/权限版本/过滤集任一不符即拒绝。"""
    page = _PAGES.get(str(spec.snapshot_id))
    if (
        page is not None
        and page.subject == subject
        and page.permission_revision == permission_revision
        and page.filter_key() == (spec.page, spec.size, spec.status, spec.include_deleted)
    ):
        return _descriptor(page)
    raise HubError(ws.ERR_BAD_PARAM, "snapshot_id 不存在、已过期或参数不符，请重新取快照")


async def _local_page(
    db: Any,
    subject: str,
    spec: ws.TopicSpec,
    permission_revision: int,
    stamp: float,
    *,
    reason: str,
) -> dict:
    """回落实现：语义与 HTTP 侧逐条对齐（`id ASC`、status 过滤、固定 60s、每会话 2 页）。"""
    rows = await node_service.list_nodes(db, include_deleted=spec.include_deleted)
    items = _filter_nodes(rows, spec.status)
    total = len(items)
    online_count = sum(1 for item in items if str(item.get("status") or "") == "online")
    start = (spec.page - 1) * spec.size
    window = items[start : start + spec.size]
    page = NodePage(
        snapshot_id=f"{_LOCAL_PAGE_PREFIX}{uuid.uuid4().hex}",
        subject=subject,
        permission_revision=permission_revision,
        page=spec.page,
        size=spec.size,
        status=spec.status,
        include_deleted=spec.include_deleted,
        items=window,
        total=total,
        online_count=online_count,
        created_at=stamp,
    )
    _remember(page)
    return _descriptor(page, reason=reason)


def perm_of(ref: ws.TopicRef) -> tuple[str, str] | None:
    """topic → 权限对；未登记的 kind 返回 None（调用方按无权处理）。"""
    return PERM_BY_KIND.get(ref.kind)


def authorize(user: dict[str, Any] | None, ref: ws.TopicRef) -> bool:
    """矩阵级授权（同步）。实体级归属见模块 docstring 第 2 条。"""
    pair = perm_of(ref)
    if pair is None:
        return False
    group, action = pair
    return perm.can(user, group, action, "read")


async def can_view_entity(db: Any, user: dict[str, Any] | None, ref: ws.TopicRef) -> bool:
    """执行 topic 的实体级复核（审计 R02；与 `snapshot()` 的 404 判定同源）。

    增量重放（delta）不产生快照，若不复核，账号带上 `since_seq` 就能继续收自己无权
    看的执行事件；周期复核同理。非 execution topic 一律放行（各自的可见范围在
    payload/谓词里），不可见与不存在都按无权处理、不确认资源存在。
    """
    if ref.kind != "execution":
        return True
    # 契约 §498：AUDITOR 仅 audit，不得因 `is_global` 类合并判断取得业务运行数据。
    if str((user or {}).get("role") or "") == "auditor":
        return False
    try:
        await execution_service.get_execution(db, user, ref.execution_id)
    except (ApiError, HubError):
        return False
    except Exception:  # 查询失败 / 缺归属都不得放行，也不向上抛
        return False
    return True


async def snapshot(
    db: Any,
    user: dict[str, Any] | None,
    ref: ws.TopicRef,
    spec: ws.TopicSpec | None = None,
) -> Any:
    """给出一个 topic 的全量快照（与 HTTP `data` 同构）。

    失败一律转 `HubError`（WS 的 `error` 帧带 `code`，不关连接），不把 `ApiError`
    泄漏到 hub 层——hub 只认 `HubError`。
    """
    try:
        if ref.kind == ws.TOPIC_OVERVIEW:
            return await overview_service.payload(db, user)
        if ref.kind == ws.TOPIC_EXECUTIONS:
            return await execution_service.list_executions(
                db, user, page=1, size=EXECUTIONS_SNAPSHOT_SIZE
            )
        if ref.kind == ws.TOPIC_ALERTS:
            return await alerts_service.snapshot(db, user)
        if ref.kind == ws.TOPIC_NODES:
            # §7.6 :443 快照含 snapshot_id/revision/items/total/page/size/online_count；
            # 未带页参数时按默认页（≠ 旧的裸数组，前端需按页渲染）。
            page = await node_page(db, user, spec or ws.TopicSpec(topic=ws.TOPIC_NODES))
            return {
                "snapshot_id": page["snapshot_id"],
                "revision": page["revision"],
                "page": page["page"],
                "size": page["size"],
                "total": page["total"],
                "online_count": page["online_count"],
                "items": page["items"],
            }
        if ref.kind == "execution":
            # 与 `GET /executions/{id}` 的 data 完全同构（§8.14.3）；不可见/不存在 → 404
            return await execution_service.get_execution(db, user, ref.execution_id)
    except ApiError as exc:
        raise HubError(exc.err, exc.message, close_code=None) from exc
    raise HubError(ws.ERR_UNKNOWN_TOPIC, f"未知 topic「{ref.name}」")


async def alert_visibility(db: Any, user: dict[str, Any] | None) -> frozenset[str] | None:
    """告警事件的可见范围：`None` = 全局可见，`frozenset` = 成员空间集合。

    与 `alerts_service._visible_where()` 是同一谓词的服务化包装：全局角色（super/auditor）
    能收平台告警与全部 workspace 告警；普通角色只收自己 active workspace 的业务告警。
    """
    role = str((user or {}).get("role") or "")
    if role == "super":
        # 只有 SUPER 全局可管；AUDITOR 不得借 `is_global` 拿到业务告警范围（§498）。
        return None
    if not perm.can(user, alerts_service.ALERT_BUSINESS_MODULE, alerts_service.ALERT_BUSINESS_ACTION, "read"):
        return frozenset()
    return frozenset(await workspace.member_workspace_ids(db, user) or ())


async def revision(db: Any) -> int:
    """当前权限版本（§8.14.4 订阅绑 revision）。读不到按 0 处理。"""
    value = await db.fetch_value(
        "SELECT value FROM dfc_setting WHERE key = %s",
        (perm.PERMISSION_REVISION_KEY,),
    )
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0