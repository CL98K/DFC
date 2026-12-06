"""模型发布受理：`dfc_build_intent` + `dfc_model_version(status='building')`（契约 §9.3）。

**只受理，不构建**（架构设计 §9.7 三层拦截）：真正编译 model package 是 P3 运行时的
事——服务端按租约领取 `dfc_build_intent`、逐节点分发、校验完整产物后才把版本状态推到
`grayscale/published`。所以这里：

1. 同一个事务里锁住 `expected_draft_revision`（乐观锁，§6.1），把**同一份**画布快照冻进
   `snapshot_json`，候选算子指纹冻进 `frozen_candidates`；
2. 写一条 `dfc_build_intent(state='pending')` 与一条 `dfc_model_version(status='building')`，
   并把冻结快照的 `snapshot_id` **在受理事务里**就落到版本行上（`snapshot_hook` 由发布门禁
   传入，见 `publication.gate.request_model_publication`）；
3. 返回 `{version, build_status:"building", build_id, message:"已受理构建"}`——**不宣称**包已
   生成、预同步已完成（那些只能靠 `GET /models/{id}/versions` 轮询）；发布操作 id 与
   `operation_url` 由 `publication.gate.request_model_publication` 在收下本函数的 data 后补上。

本模块不 import tornado、不起子进程。
"""

from __future__ import annotations

import json
import os
import socket
from typing import Any, Awaitable, Callable

from dfc.common import timeutil
from dfc.common.errors import ApiError, bad_param
from dfc.common.ids import new_id
from dfc.runtime.resources import store as resource_store
from dfc.services.auth import audit as audit_service
from dfc.services.model import shared as shared_contract
from dfc.services.model.model import (
    _HEAD_SQL,
    _detail,
    _node_out,
    _num,
    _reader,
    can_see,
    flat_operator_problem,
    graph_semantics_problem,
    lookup_gate_problem,
    operator_pin,
    visible_workspace_ids,
)
from dfc.services.resource.lookup import lookup_index_demands
from dfc.services.workspace import guard as reference_guard

#: 本实例标识：写进 `dfc_build_intent.owner_instance_id`，租约/重试按实例归属
INSTANCE_ID = f"{socket.gethostname()}:{os.getpid()}"


def _ts(value: Any) -> str | None:
    """TIMESTAMPTZ → 控制面时间串（`YYYY-MM-DD HH:MM:SS`，Asia/Shanghai）。

    迁移 0034 把 `dfc_model_version.created_at` 改成 TIMESTAMPTZ，读出值是 datetime；
    不格式化就会在响应里冒出带 T/Z 的 ISO8601。`timeutil.fmt(None)` 会返回当前时刻，
    所以 NULL 单独处理。
    """
    return None if value is None else timeutil.fmt(value)

_EDGE_SQL = (
    "SELECT edge_id, from_node, to_node, label, edge_type"
    "  FROM dfc_model_edge WHERE model_id = %s"
)
_NODE_SQL = (
    "SELECT node_id, node_type, title, sub, x, y, w, h, spec_json"
    "  FROM dfc_model_node WHERE model_id = %s"
)

#: 这些版本状态说明「上一趟构建还没落地」，不允许再叠加一次发布
_BLOCKING_VERSION_STATES = ("building", "grayscale")


def _version_number(text: Any) -> int:
    """`v3` → 3；无法解析按 0。"""
    if not isinstance(text, str):
        return 0
    raw = text.strip().lower().lstrip("v")
    return int(raw) if raw.isdigit() else 0


async def next_version(one: Any, model_id: str, current: Any) -> str:
    """下一个发布版本号：取 `dfc_model.version` 与全部 `dfc_model_version` 的最大值 +1。"""
    rows = await one(
        "SELECT max(v) AS v FROM ("
        "  SELECT NULLIF(regexp_replace(version, '\\D', '', 'g'), '')::int AS v"
        "    FROM dfc_model_version WHERE model_id = %s"
        "  UNION ALL SELECT %s"
        ") t",
        (model_id, _version_number(current)),
    )
    highest = 0
    if isinstance(rows, dict):
        highest = int(rows.get("v") or 0)
    return f"v{max(highest, _version_number(current)) + 1}"


# ----------------------------------------------------------------------
# 画布校验（发布前置条件）
# ----------------------------------------------------------------------
def _canvas_problem(nodes: list[dict[str, Any]], edges: list[dict[str, Any]]) -> str | None:
    """返回第一处不通过的中文原因；通过返回 None。

    规则（契约 §9.3 只写「画布校验不通过」，口径按架构设计的 DAG 约束收紧）：
    至少一个节点；`start` / `input` / `end` **各恰好一个**（架构 §5.2 不变量第 1 条
    `docs/design/数织云DFC架构设计.md:510`：「开始、结束、输入节点各只有一个」）；
    至少一个 output（出口节点）；除 start 外都有入边；除 output 与 end（终点节点）外
    都有出边；边两端都必须存在；不许成环。

    节点类型闭集见 `dfc/services/model/model.py` 的 `NODE_TYPES`（迁移 0069 后的七类），
    旧名 `sink` 已改名为 `output`。`end` 是终点而不是出口（出口要声明字段子集），
    但按 :510 它同样必须恰好一个——「至多 1 个」的形状判定在保存路径
    （`model._structure_problems`），这里补「至少 1 个」的完整性判定，与 `start` 同构。
    """
    if not nodes:
        return "画布为空"
    starts = [node["id"] for node in nodes if node["type"] == "start"]
    inputs = [node["id"] for node in nodes if node["type"] == "input"]
    ends = [node["id"] for node in nodes if node["type"] == "end"]
    outputs = [node["id"] for node in nodes if node["type"] == "output"]
    if len(starts) != 1:
        return "必须有且只有一个 start 节点"
    if len(inputs) != 1:
        return "必须有且只有一个 input 节点（接入节点声明第一层结构与测试样例）"
    if len(ends) != 1:
        return "必须有且只有一个 end 节点（终点节点）"
    if not outputs:
        return "至少需要一个 output 节点"
    ids = {node["id"] for node in nodes}
    incoming: dict[str, int] = {node_id: 0 for node_id in ids}
    outgoing: dict[str, int] = {node_id: 0 for node_id in ids}
    for edge in edges:
        if edge["from"] not in ids or edge["to"] not in ids:
            return "边引用了不存在的节点"
        outgoing[edge["from"]] += 1
        incoming[edge["to"]] += 1
    for node in nodes:
        if node["type"] != "start" and incoming[node["id"]] == 0:
            return f"节点 {node['id']} 没有入边"
        if node["type"] not in ("output", "end") and outgoing[node["id"]] == 0:
            return f"节点 {node['id']} 没有出边"
    # 拓扑序走一遍：走不完就是有环
    indegree = dict(incoming)
    queue = [node_id for node_id, count in indegree.items() if count == 0]
    visited = 0
    while queue:
        current = queue.pop()
        visited += 1
        for edge in edges:
            if edge["from"] != current:
                continue
            indegree[edge["to"]] -= 1
            if indegree[edge["to"]] == 0:
                queue.append(edge["to"])
    if visited != len(ids):
        return "画布里有环"
    return None


async def _materialize_lookup_indexes(
    conn: Any, demands: list[dict[str, Any]]
) -> None:
    """把 lookup 需要的唯一索引冻进对应资源版本的只读物化产物。

    同一个资源版本可能被多个 lookup 节点用不同键引用，按 (resource_id, version_id)
    合并成一次物化；索引列只取 lookup 的 `key` 一列且要求唯一——解析器
    `lookup(base, table, key)` 只按单值命中，多列/重复值索引在这里就被拒掉。
    """
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for demand in demands:
        pair = (str(demand["resource_id"]), str(demand["resource_version_id"]))
        grouped.setdefault(pair, []).append(
            {
                "binding_id": str(demand["binding_id"]),
                "columns": [str(name) for name in demand["columns"]],
                "unique": True,
            }
        )
    for (resource_id, version_id), specs in sorted(grouped.items()):
        try:
            await resource_store.materialize_version(
                conn,
                resource_id,
                version_id=version_id,
                keep=True,
                index_specs=specs,
            )
        except ApiError as exc:
            raise ApiError(
                "model.not_publishable",
                f"lookup 要用的维表索引物化失败：{exc.message}",
            ) from None
        except OSError as exc:  # pragma: no cover - 磁盘满/权限等
            raise ApiError(
                "model.not_publishable", f"lookup 要用的维表索引物化失败：{exc}"
            ) from None


async def _frozen_candidates(one: Any, nodes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """冻结算子引用：候选节点上引用的用户算子必须钉死到具体版本 + 代码指纹。

    节点形状只认契约 §9.3 的 `spec.operator_ref={op,version}`；历史的平铺
    `spec.op` / `spec.op_version` 不再读取，出现即按 400 定位拒绝（接口契约 :915）。
    两种形状都必须带版本：没有版本的引用不是
    不可变绑定，发布后 runner 拿到的代码可能和画布上看到的不是同一份，所以直接拒绝，
    绝不退化成「取最新已发布」。
    """
    # 延迟 import：算子服务反向引用模型模块，顶层 import 会成环
    from dfc.services.operator import operator as operator_service

    frozen: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for node in nodes:
        spec = node["spec"] if isinstance(node["spec"], dict) else {}
        node_id = node.get("id")
        label = node_id if isinstance(node_id, str) and node_id else "未知节点"
        legacy = flat_operator_problem(spec, label)
        if legacy is not None:
            raise bad_param("nodes", legacy)
        pin = operator_pin(spec)
        if pin is None:
            continue
        op, pinned = pin
        if op in operator_service.BUILTIN_BY_OP:
            continue
        if pinned is None:
            raise ApiError(
                "model.not_publishable",
                f"画布校验不通过：节点 {node['id']} 还没有选定算子版本，请先选一个已发布的版本",
            )
        row = await one(
            # 冻结时一并取 IO 声明摘要：构建期核「冻结值 == 行现值 == 由行内声明复算值」
            # 三者一致（差异 D-263），所以冻结是唯一能保住「发布时那份声明」的地方。
            "SELECT op, version, status, code_sha256, io_schema_sha256 FROM dfc_operator_version"
            "  WHERE op = %s AND version = %s AND status = 'published'",
            (op, pinned),
        )
        if row is None:
            # 「版本存在但没发布」和「版本不存在」要分开说，否则用户会去改版本号
            found = await one(
                "SELECT status FROM dfc_operator_version WHERE op = %s AND version = %s",
                (op, pinned),
            )
            raise ApiError(
                "model.not_publishable",
                f"画布校验不通过：节点 {node['id']} 引用的算子 {op}@v{pinned} "
                f"状态为{found['status'] if found else '未知'}，只有已发布的版本才能发布",
            )
        key = (row["op"], f"v{row['version']}")
        if key in seen:
            continue
        seen.add(key)
        # 摘要未确认就发布，构建期只能退回「拿当前行现算」——那等于构建自证，
        # 声明与摘要被一起改掉也检不出来（差异 D-263）。所以在这里就拦住。
        io_digest = str(row.get("io_schema_sha256") or "").strip()
        if not io_digest:
            raise ApiError(
                "model.not_publishable",
                f"画布校验不通过：节点 {node['id']} 引用的算子 {op}@v{pinned} "
                "的 IO 声明摘要未确认，不能发布；请在算子详情里重新保存该版本以补齐摘要",
            )
        frozen.append(
            {
                "op": row["op"],
                "version": f"v{row['version']}",
                "code_sha256": row["code_sha256"],
                "io_schema_sha256": io_digest,
            }
        )
    return frozen


def _parse_expected(body: dict[str, Any]) -> int:
    raw = body.get("expected_draft_revision")
    if raw is None:
        raise bad_param("expected_draft_revision", "缺少草稿版本号（整数，从详情接口的 draft_revision 取）")
    if not isinstance(raw, int) or isinstance(raw, bool) or raw <= 0:
        raise bad_param("expected_draft_revision", "必须是正整数")
    return int(raw)


def _parse_note(body: dict[str, Any]) -> str | None:
    note = body.get("note")
    if note is None:
        return None
    if not isinstance(note, str):
        raise bad_param("note", "必须是字符串")
    note = note.strip()
    if len(note) > 500:
        raise bad_param("note", "不能超过 500 个字符")
    return note or None


# ----------------------------------------------------------------------
# 受理
# ----------------------------------------------------------------------
#: 冻结快照回调：`(head, version, draft_revision, build_id) -> snapshot_id`。
#: 由 `publication.gate` 传入（门禁负责快照 schema、wire 预算与 `dfc_asset_snapshot` 落行），
#: 本模块只负责把拿到的 `snapshot_id` 与版本行一起写进受理事务。
SnapshotHook = Callable[..., Awaitable[str]]


async def request_publish(
    conn: Any,
    user: dict[str, Any],
    model_id: str,
    body: dict[str, Any],
    *,
    ip: str | None = None,
    snapshot_hook: SnapshotHook | None = None,
) -> tuple[int, dict[str, Any]]:
    """在幂等事务（`conn`）里受理一次发布，返回 `(200, data)`。

    `snapshot_hook` 在版本行落库**之前**被 await，返回冻结快照的 `snapshot_id`，随
    `INSERT dfc_model_version` 一起写入。旧实现在受理后才由调用方 `UPDATE ... SET
    snapshot_id` 补写，中间态里「版本已受理但快照 id 为空」会被 `GET /models/{id}/versions`
    与回滚读成「不可恢复」（契约 §8.3 `:847`、§9.11 `:1598`）；缺省 `None` 只为兼容
    直接调用本函数的测试夹具，正式路径（发布门禁）必传。
    """
    expected = _parse_expected(body)
    note = _parse_note(body)
    one, all_ = _reader(conn)

    head = await one(_HEAD_SQL + " FOR UPDATE", (model_id,))
    if (
        head is None
        or head.get("deleted_at") is not None
        or not can_see(user, head, await visible_workspace_ids(conn, user))
    ):
        raise ApiError("model.not_found")
    current = int(head["draft_revision"])
    if current != expected:
        raise ApiError(
            "model.version_conflict",
            f"模型已被另一个会话修改（当前 {current}，你基于 {expected}），请刷新后重试",
        )

    blocking = await one(
        "SELECT version, status FROM dfc_model_version"
        "  WHERE model_id = %s AND status = ANY(%s) ORDER BY version DESC LIMIT 1",
        (model_id, list(_BLOCKING_VERSION_STATES)),
    )
    if blocking is not None:
        raise ApiError(
            "model.not_publishable",
            f"模型当前状态为{blocking['status']}，不能发布（{blocking['version']} 尚未落地）",
        )

    node_rows = await all_(_NODE_SQL + " ORDER BY node_id", (model_id,))
    edge_rows = await all_(_EDGE_SQL + " ORDER BY edge_id", (model_id,))
    nodes = [_node_out(row) for row in node_rows]
    edges = [
        {
            "id": row["edge_id"],
            "from": row["from_node"],
            "to": row["to_node"],
            "label": row["label"] or "",
            # 边语义闭集（架构 :484 / :3205）：冻结进 snapshot_json，发布快照与草稿同源
            "kind": row.get("edge_type") or "stream",
        }
        for row in edge_rows
    ]
    problem = _canvas_problem(nodes, edges)
    if problem is not None:
        raise ApiError("model.not_publishable", f"画布校验不通过：{problem}")
    # lookup 能力门禁（架构 :318「发布/受理能力门禁核实冻结绑定、真实索引与 resolver」）：
    # 运行期还没有解析器/索引时，在受理这一步就拒绝，不把「跑不起来」留到任务中途。
    lookup_problem = lookup_gate_problem(nodes)
    if lookup_problem is not None:
        raise ApiError(
            "model.not_publishable", f"画布校验不通过：{lookup_problem}"
        )
    # lookup 的维表索引是发布的一部分：读侧只认冻结在只读物化产物 manifest 里的索引，
    # 所以这里必须真的把它物化出来（跨节点按基表版本合并）。物化/校验失败按发布失败
    # 处理（409 `model.not_publishable`），不把 500 留给运行期。
    await _materialize_lookup_indexes(conn, lookup_index_demands(nodes))

    # 历史旧键图（resource_kind/resource_version/datasource_id/datasource_table 或平铺 op）
    # 在读取/保存/构建/试算/发布时都必须 400 定位（契约 :917）。受理是最后一道，
    # 保存门禁与发布预检都拒、只有这里放行时会把旧键图落进版本与快照。
    # 「算子版本没选定 / 没发布 / 声明闭集不合」不在这里报 400：契约 :951 规定发布受理的
    # 画布校验失败是 409 `model.not_publishable`，这几条由下面 `_frozen_candidates`
    # （`publish.py:157-210`，文案说清 v 未发布或状态）与 `publication.gate._operator_pins`
    # （契约 :997）以 409 报出，所以这里传 `operator_pin_status=False` 让它们拦。
    legacy = await graph_semantics_problem(conn, nodes, edges, operator_pin_status=False)
    if legacy is not None:
        raise bad_param("nodes", legacy)

    frozen = await _frozen_candidates(one, nodes)
    # 冻结期复验跨空间引用（A13/P1：按**目标空间**权限判定，架构 :178、契约 :1596）。
    # 判据是「调用者有本空间 model/publish + 引用 active + 源资产/版本存活且契约兼容」，
    # 不再要求调用人是源空间成员或对源模块有 read；引用已固化源版本与合约摘要。
    # 同事务、在写 `dfc_build_intent` / `dfc_model_version` 之前，失败即整体回滚；无引用是空操作。
    await reference_guard.assert_references_usable(
        conn,
        user,
        head.get("workspace_id"),
        [
            *reference_guard.usages_of_operators(frozen),
            # 资源节点同样要在发布期复验：跨空间资源必须有指向**本模型空间**的
            # 精确版本 active 引用（契约 :1689），源资源删除或版本摘要变化即拒绝。
            *reference_guard.usages_of_model(nodes),
        ],
        target_module="model",
        target_action="publish",
    )
    target = await next_version(one, model_id, head["version"])

    snapshot = {
        "model": {
            "id": head["id"],
            "name": head["name"],
            "version": target,
            "owner": head["owner"],
            "desc": head["descr"],
        },
        "draft_revision": current,
        "nodes": nodes,
        "edges": edges,
        "frozen_at": timeutil.fmt(),
    }

    build_id = new_id("bld", 12)
    now = timeutil.utcnow()
    await conn.execute(
        "INSERT INTO dfc_build_intent"
        " (id, model_id, draft_revision, target_version, owner_instance_id,"
        "  frozen_candidates, snapshot_json, state, attempt, created_at, updated_at)"
        " VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, 'pending', 0, %s, %s)",
        (
            build_id,
            model_id,
            current,
            target,
            INSTANCE_ID,
            json.dumps(frozen, ensure_ascii=False),
            json.dumps(snapshot, ensure_ascii=False),
            now,
            now,
        ),
    )
    #: 冻结快照必须与版本身份（version/build_id）一起进库：先冻结、后写版本行，
    #: 版本行一出现就带着 `snapshot_id`，外部读到的任何中间态都是自洽的。
    snapshot_id: str | None = None
    contract_hash: str | None = None
    if snapshot_hook is not None:
        snapshot_id = await snapshot_hook(
            head=head,
            version=target,
            draft_revision=current,
            build_id=build_id,
        )
        # 契约摘要必须从**刚落库的那份冻结快照**算：共享读侧按同一 `snapshot_id`
        # join 同一行、走同一算法（shared.contract_hash_from_row），所以写入值与
        # 读侧重算值天然一致；`snapshot_hook` 缺省时留 NULL，由首次读取回填。
        frozen_row = await one(
            "SELECT snapshot_json FROM dfc_asset_snapshot WHERE snapshot_id = %s",
            (snapshot_id,),
        )
        contract_hash = shared_contract.contract_hash_from_row(str(model_id), str(target), frozen_row or {})

    await conn.execute(
        "INSERT INTO dfc_model_version (model_id, version, workspace_id, status, owner, note, build_id,"
        " snapshot_id, contract_hash, created_at)"
        " VALUES (%s, %s, %s, 'building', %s, %s, %s, %s, %s, %s)",
        (
            model_id,
            target,
            head.get("workspace_id"),
            user.get("account"),
            note,
            build_id,
            snapshot_id,
            contract_hash,
            timeutil.utcnow(),
        ),
    )
    await audit_service.record_for(
        db=None,
        user=user,
        action="发布模型",
        target=f"{model_id}@{target}",
        ip=ip,
        conn=conn,
    )
    return 200, {
        "version": target,
        "build_status": "building",
        "build_id": build_id,
        "message": "已受理构建",
    }


def _version_status(row: dict[str, Any]) -> str:
    """版本状态读侧归一化：没有上线时间（`promoted_at`）的 ``published`` 视为 ``built``。

    构建成功只把版本推到 ``built``；``published`` 只由 promote 与 `promoted_at` 一起写
    （契约 §8.3 `:847`、§9.3 `:859`）。旧版构建把成功直接写成 ``published`` 且不写
    `promoted_at`，这些历史行在版本表里会显示成「已上线」，而模型头根本没有线上指针。
    迁移 0024 只回填了它之前的行，之后产生的行只能读侧兜底：不改库、不加迁移。
    """
    status = str(row.get("status") or "building")
    if status == "published" and row.get("promoted_at") is None:
        return "built"
    return status


async def list_versions(db: Any, user: dict[str, Any], model_id: str) -> list[dict[str, Any]]:
    """`GET /models/{id}/versions`：发布历史（含还在构建的版本）。

    每项按契约 §9.3 `:857` 给出 `{version,status,owner,ts,note,fp_source,fp_package,
    fp_env,snapshot_schema_version,snapshot_id,package_ref,operation_id}`：
    `operation_id` 是该版本最近一次发布操作的 id（尚未建操作时为 None）；
    `snapshot_schema_version` 优先读 `dfc_asset_snapshot.schema_version` 列（迁移 0034
    落列，2026-11 起的新快照都带该值），列缺失的老快照回退到 `SNAPSHOT_SCHEMA_VERSION`
    常量；`ts` 由 TIMESTAMPTZ 格式化成 `YYYY-MM-DD HH:MM:SS`。
    """
    #: 延迟 import：`gate` 在模块层 import 本模块，顶层再 import 会成环
    from dfc.services.publication.gate import SNAPSHOT_SCHEMA_VERSION

    one, all_ = _reader(db)
    head = await one(_HEAD_SQL, (model_id,))
    if head is None or head.get("deleted_at") is not None:
        raise ApiError("model.not_found")
    if not can_see(user, head, await visible_workspace_ids(db, user)):
        # 非成员：只列「当前允许新引用」的已发布版本，逐项走共享 10 键投影
        # （契约 §9.3 `:930`）；连一个都没有就按不存在处理。
        shared_rows = await shared_contract.shared_model_versions(db, head, user=user)
        if not shared_rows:
            raise ApiError("model.not_found")
        return shared_rows
    rows = await all_(
        "SELECT v.version, v.status, v.owner, v.note, v.created_at, v.promoted_at,"
        "       v.fp_source, v.fp_package, v.fp_env, v.snapshot_id, v.package_ref,"
        "       s.schema_version AS snapshot_schema_version,"
        "       (SELECT o.id FROM dfc_publication_operation o"
        "         WHERE o.asset_kind = 'model' AND o.asset_id = v.model_id"
        "           AND o.version = v.version"
        "         ORDER BY o.created_at DESC LIMIT 1) AS operation_id"
        "  FROM dfc_model_version v"
        "  LEFT JOIN dfc_asset_snapshot s ON s.snapshot_id = v.snapshot_id"
        " WHERE v.model_id = %s"
        # `version` 在 JOIN 后有两份（快照表也有 version 列），必须限定 v.
        " ORDER BY NULLIF(regexp_replace(v.version, '\\D', '', 'g'), '')::int DESC",
        (model_id,),
    )
    return [
        {
            "version": row["version"],
            "status": _version_status(row),
            "owner": row["owner"],
            "ts": _ts(row["created_at"]),
            "note": row["note"],
            "fp_source": row["fp_source"],
            "fp_package": row["fp_package"],
            "fp_env": row["fp_env"],
            "snapshot_schema_version": (
                row["snapshot_schema_version"]
                if row["snapshot_schema_version"] is not None
                else (SNAPSHOT_SCHEMA_VERSION if row["snapshot_id"] else None)
            ),
            "snapshot_id": row["snapshot_id"],
            "package_ref": row["package_ref"],
            "operation_id": row["operation_id"],
        }
        for row in rows
    ]
