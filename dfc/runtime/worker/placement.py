"""计划编排：flow release 快照 + 冻结产物 → worker 可执行的 `StepPlan`。

**为什么需要这一层**（Lead m01347）：scheduler 把 step 从 `pending` 派成 `leased` 之后，
执行侧没有任何人能知道「这个 step 该读哪张表、跑哪串算子、写到哪」，于是
`data/plans/` 永远是空的、step 只能等到租约过期变 `lost`。`dfc/flow release` 的快照里
（`dfc_flow_release.snapshot_json`）确实带了 `read`/`write`/`model_ref`/`package_ref`，
但它是**建模面的表达**，worker 认的是 `dfc/runtime/step/plan.py` 的 `StepPlan`；
把前者翻成后者、并落成计划文件，就是这个模块的职责（§2.4：执行循环只吃冻结产物）。

**物化口径（重要，见报告「已知偏差」）**：当前单机形态没有跨进程块传输——本机没有
nats-server（`local` 总线只在同进程内），也没有 transform/sink 计划表，而 `StepRunner`
是一条进程内 `source → transform → sink` 的循环。**A05（P1）之后**改为冻结块口径：

* `extract` step：计划只带自己的 `read`（读源、算块摘要、落 `dfc_source_chunk`/`dfc_exec_chunk`），
  并把源计划登记进 `dfc_source_plan` + `dfc_source_partition`（先写定计划，再写块）；
* `transform` step：计划**不带** `source`，只带血缘内（含自身）按拓扑序拼接的算子链；
* `load` step：不带 `source`，带全部上游算子 + 自己的 `write`。

`transform`/`load` 的输入是**本执行已确认的冻结块**，由 `StepRunner` 经
`store.read_frozen_inputs` 按 `plan_id` 取，不再沿血缘重建上游 `SourcePlan`、也不再回源重读
（`数据源块切分设计.md:19`、`数织云DFC架构设计.md:1717/1720/1727`）：源在两次重跑之间变了，
本次重跑仍然只处理同一批冻结块。写副作用仍靠 UPSERT + `dfc_sink_effect` 幂等键收敛
（§3.9 at-least-once：不承诺阻止已发出的外部副作用）。
"""

from __future__ import annotations

import json
import logging
import re
from pathlib import Path
from typing import Any

from dfc import config
from dfc.common import jsonx, timeutil
from dfc.common.errors import ApiError
from dfc.runtime.connectors.base import (
    DEFAULT_BLOCK_LATENCY_MS,
    MAX_CHUNK_BYTES,
    MAX_CHUNK_ROWS,
)
from dfc.runtime.operators import bridge
from dfc.runtime.step import store as step_store
from dfc.runtime.resources import refresh as refresh_mod
from dfc.runtime.step.plan import (
    SOURCE_PLAN_FORMAT,
    ChunkLimits,
    SinkPlan,
    SourcePlan,
    StepPlan,
    TransformPlan,
    load_limits,
)
from dfc.runtime.transport.protocol import OUTPUT_EDGE, subject_for
from dfc.runtime import ports as runtime_ports
from dfc.runtime.worker import dispatch

log = logging.getLogger(__name__)

PLAN_ID_PREFIX = "sp_"
DEFAULT_WRITE_BATCH_ROWS = 800
DEFAULT_WRITE_BATCH_BYTES = 1024 * 1024


class PlacementError(RuntimeError):
    """编排失败。`kind` 是给结构化事件/`fail_reason` 用的词表，不是自然语言。"""

    def __init__(self, kind: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind
        self.message = message


# ---- 路径口径 -----------------------------------------------------------
def default_plan_root() -> Path:
    """计划根目录。与 `dfc/cli/worker.py` 共用同一口径：`<DATA_DIR>/plans`。"""
    return Path(config.DATA_DIR) / "plans"


_UNSAFE_NODE_CHARS = re.compile(r'[<>:"/\\|?*\x00-\x1f]')
_WINDOWS_RESERVED = {
    "CON", "PRN", "AUX", "NUL",
    *(f"COM{i}" for i in range(1, 10)),
    *(f"LPT{i}" for i in range(1, 10)),
}


def safe_node_dirname(node_id: str) -> str:
    """把 ``node_id`` 转成可作单级目录名的安全形式。

    默认节点 id 是 ``<host>:<pid>``（见 ``dfc.cli.common.instance_id``）。冒号在
    Windows 上非法，直接建目录会抛 ``WinError 267``/``OSError 22``；这里只替换
    文件系统非法字符，**不改台账里的 node_id**（租约 scope、``dfc_node.id`` 仍用
    原值），两端（编排侧与本机 worker）都走同一函数即可保持目录口径一致。
    """
    text = _UNSAFE_NODE_CHARS.sub("_", str(node_id or "").strip()).strip(" .")
    if not text:
        text = "worker"
    if text.split(".")[0].upper() in _WINDOWS_RESERVED:
        text = f"_{text}"
    return text


def node_plan_dir(plan_root: str | Path | None = None, *, node_id: str) -> Path:
    """节点子目录 `<root>/<safe_node_dirname(node_id)>`。

    为什么要分节点子目录：`dispatch.discover_plans` 只列一层 `.json`、不递归，
    而多个执行机可能共享同一个 `DATA_DIR`；把每个节点关在自己的目录里，
    既满足「不递归」，又不会让 A 节点的 worker 抢走 B 节点的计划。

    目录名经 ``safe_node_dirname`` 处理：默认节点 id 含冒号，不能直接作目录名
    （Windows 非法字符，Linux 上虽可建但会与 ``<host>:<pid>`` 语义混淆）。
    """
    root = Path(plan_root) if plan_root else default_plan_root()
    return root / safe_node_dirname(node_id)


def plan_filename(plan: StepPlan) -> str:
    """`<execution_id>__<step_id>__<epoch>.json`。

    把 epoch 写进文件名：`LOST` 重派后 epoch 会递增（§6.3），旧代际的计划文件
    与新代际天然是两个文件，worker 不会拿错文件去跑；`load_plan` 里还会再校验
    `dfc_exec_step.epoch`（旧代际控制事件一律拒收）。
    """
    return f"{plan.execution_id}__{plan.step_id}__{int(plan.epoch)}.json"


# ---- 快照读取 -----------------------------------------------------------
async def _execution_row(db: Any, execution_id: str) -> dict[str, Any]:
    row = await db.fetch_one(
        "SELECT id, flow_id, release, run_id, status, trace_id, home_node, flow_owner,"
        "       eval_context"
        "  FROM dfc_execution WHERE id = %s",
        (execution_id,),
    )
    if not row:
        raise PlacementError("execution_missing", f"执行不存在：{execution_id}")
    return row


async def _step_row(db: Any, execution_id: str, step_id: str) -> dict[str, Any]:
    row = await db.fetch_one(
        "SELECT step_id, name, status, epoch, attempt, worker, owner_instance_id"
        "  FROM dfc_exec_step WHERE execution_id = %s AND step_id = %s",
        (execution_id, step_id),
    )
    if not row:
        raise PlacementError("step_missing", f"step 不存在：{execution_id}/{step_id}")
    return row


async def _release_snapshot(db: Any, execution: dict[str, Any]) -> dict[str, Any]:
    """取执行的 `release` 对应的 flow release 快照（`snapshot_json`，jsonb → dict）。"""
    row = await db.fetch_one(
        "SELECT snapshot_json FROM dfc_flow_release WHERE flow_id = %s AND release = %s",
        (str(execution["flow_id"]), str(execution["release"])),
    )
    if not row:
        raise PlacementError(
            "release_missing",
            f"找不到 flow release 快照：{execution['flow_id']}@{execution['release']}",
        )
    snapshot = row["snapshot_json"]
    if isinstance(snapshot, str):
        snapshot = json.loads(snapshot or "{}")
    snapshot = dict(snapshot or {})
    if not snapshot.get("nodes"):
        raise PlacementError(
            "snapshot_broken", f"release 快照没有节点：{execution['flow_id']}@{execution['release']}"
        )
    return snapshot


def _nodes_by_step(snapshot: dict[str, Any]) -> dict[str, dict[str, Any]]:
    nodes: dict[str, dict[str, Any]] = {}
    for raw in snapshot.get("nodes") or []:
        node = dict(raw or {})
        step_id = str(node.get("step_id") or node.get("id") or "").strip()
        if not step_id:
            continue
        nodes[step_id] = node
    return nodes


def _kind(node: dict[str, Any], *, ports: runtime_ports.RuntimePorts) -> str:
    """节点的阶段：优先 `kind`，否则按 `role` 兜底（两者在快照里都写了）。"""
    kind = str(node.get("kind") or "").strip().lower()
    if kind:
        return kind
    role = str(node.get("role") or "").strip().lower()
    return {"source": "extract", "transform": "transform", "sink": "load"}.get(role, "")


def _parents(snapshot: dict[str, Any], nodes: dict[str, dict[str, Any]]) -> dict[str, list[str]]:
    """上游映射：`pairs` → `edges` → 节点自己的 `inputs`，三处任一处有就够（快照都写了）。"""
    parents: dict[str, list[str]] = {step_id: [] for step_id in nodes}
    pairs = snapshot.get("pairs") or []
    for pair in pairs:
        try:
            src, dst = str(pair[0]), str(pair[1])
        except (TypeError, IndexError):
            continue
        parents.setdefault(dst, []).append(src)
    for edge in snapshot.get("edges") or []:
        src = str((edge or {}).get("from") or "")
        dst = str((edge or {}).get("to") or "")
        if dst and src and src not in parents.get(dst, []):
            parents.setdefault(dst, []).append(src)
    for step_id, node in nodes.items():
        for item in node.get("inputs") or []:
            src = str((item or {}).get("from") or "")
            if src and src not in parents.get(step_id, []):
                parents.setdefault(step_id, []).append(src)
    return parents


def declared_output_edges(
    snapshot: dict[str, Any],
    step_id: str,
    execution_id: str,
    *,
    ports: runtime_ports.RuntimePorts,
) -> list[str]:
    """本步**已声明**的输出边（R11）：快照 `topic_out` 与冻结 stream 出边必须一致。

    为什么用 `topic_out` 而不是「下游订阅了什么」来判定：`topic_out` 是发布建快照时
    冻结的声明（`dfc/services/release/release.py:134-170`），下游边是同一份快照的
    `edges`。两者不一致说明快照本身自相矛盾——按 lead m01365 的口径，这种不一致
    **在入口拒绝**，既不补边（凭空多一条没人声明的边），也不静默不发（下游永远等不到
    数据）。运行期只发这里返回的边，绝不再按血缘推断。

    返回的是总线 subject 而非快照里的 topic 模板：模板里的 `{execution_id}` 要到执行期
    才替换，真正的 wire 名字由 `subject_for` 定（`transport/protocol.py:96`）。
    """
    nodes = _nodes_by_step(snapshot)
    node = nodes.get(step_id)
    if node is None:
        raise PlacementError("step_missing", f"release 快照里没有 step：{step_id}")
    if _kind(node, ports=ports) == ports.flow.KIND_LOAD:
        # 装载步骤把数据写进目标库，不往总线发块：`topic_out` 在快照里恒为 None。
        return []
    topic_out = str(node.get("topic_out") or "").strip()
    out_edges = [
        edge
        for edge in snapshot.get("edges") or []
        if str((edge or {}).get("from") or "") == step_id
        and str((edge or {}).get("role") or ports.flow.ROLE_STREAM) == ports.flow.ROLE_STREAM
    ]
    if topic_out and not out_edges:
        raise PlacementError(
            "output_edge_missing",
            f"step {step_id} 的快照声明了输出主题 topic_out={topic_out!r}，"
            f"但冻结拓扑里没有从它出发的 stream 边（声明了却没人订阅）",
        )
    if out_edges and not topic_out:
        raise PlacementError(
            "output_undeclared",
            f"step {step_id} 在冻结拓扑里有 {len(out_edges)} 条 stream 出边，"
            f"但快照没有为它声明 topic_out；缺声明的边不能由运行期猜",
        )
    if not topic_out:
        return []
    return [subject_for(execution_id, step_id, OUTPUT_EDGE)]


def lineage(snapshot: dict[str, Any], step_id: str) -> list[str]:
    """返回 `[最上游, …, step_id]` 的血缘链（含自身）。

    单父假设：DAG 上多父聚合（两流 join）本机形态跑不了，取首个上游并留痕——
    §6.4/附录 C.5 明确「两流按块 join」属拒绝清单，不在这里假装支持。
    """
    nodes = _nodes_by_step(snapshot)
    if step_id not in nodes:
        raise PlacementError("step_missing", f"release 快照里没有 step：{step_id}")
    parents = _parents(snapshot, nodes)
    chain: list[str] = []
    cursor = step_id
    seen: set[str] = set()
    while cursor:
        if cursor in seen:
            raise PlacementError("cycle", f"release 快照的血缘成环：{cursor}")
        seen.add(cursor)
        chain.append(cursor)
        upstream = parents.get(cursor) or []
        if len(upstream) > 1:
            log.warning("step %s 有多个上游 %s，单机重算口径只取第一个（附录 C.5 不支持两流 join）",
                        cursor, upstream)
        cursor = upstream[0] if upstream else ""
    chain.reverse()
    return chain


# ---- 冻结产物 -----------------------------------------------------------
def _manifest_path(node: dict[str, Any]) -> Path:
    """从节点上的 `package_ref` 解析出 `manifest.json`。

    `package_ref` 在库里是**相对 `data/packages/` 的目录**（迁移 0006 的列注释），
    但早期 release 快照里出现过绝对路径，两种都认；都没有就按
    `<packages>/<model_id>/<version>/manifest.json` 兜底。
    """
    packages_root = Path(config.DATA_DIR) / "packages"
    ref = str(node.get("package_ref") or "").strip()
    candidates: list[Path] = []
    if ref:
        path = Path(ref)
        candidates.append(path if path.suffix else path / "manifest.json")
        if not path.is_absolute():
            candidates.append(packages_root / (path / "manifest.json"))
    model_ref = str(node.get("model_ref") or "")
    if model_ref and "@" in model_ref:
        model_id, version = model_ref.split("@", 1)
        candidates.append(packages_root / model_id / version / "manifest.json")
    for candidate in candidates:
        if candidate.exists():
            return candidate
    raise PlacementError(
        "package_missing",
        f"找不到冻结产物（package_ref={ref or '-'}，model_ref={model_ref or '-'}）",
    )


def _package_chain(node: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """冻结包 → `(operators, 入边字段声明)`。

    包里的 `steps` 是按拓扑顺序插入的（`compiler._step_drafts`），所以把每个 step 的
    `operators` 顺序拼起来就是完整算子链；链的入边类型取第一个 step 的 `input_schema`
    （§4.13：整包的唯一入口就是第一张虚拟表）。
    """
    package = bridge.load_package(_manifest_path(node))
    operators: list[dict[str, Any]] = []
    fields: list[dict[str, Any]] = []
    for step in package.steps.values():
        if not fields:
            fields = [dict(item) for item in step.input_schema.to_json()]
        operators.extend(dict(spec) for spec in step.operators)
    if not operators:
        raise PlacementError(
            "package_empty", f"冻结产物 {package.model_id}@{package.target_version} 没有算子"
        )
    return operators, fields


# ---- 数据源身份 ---------------------------------------------------------
def _keyring_or_none(keyring: Any) -> Any:
    if keyring is not None:
        return keyring
    try:
        return config.load_keyring()
    except config.ConfigError as exc:
        log.warning("没有可用的密钥环，凭据无法解密：%s", exc)
        return None


async def _identity(
    db: Any, ds_id: str, *, keyring: Any, ports: runtime_ports.RuntimePorts
) -> dict[str, Any]:
    """`ds_id` → `{ds_type, ds, secret}`（口令只在这里解密一次，不进日志、不进审计）。"""
    if not ds_id:
        raise PlacementError("no_datasource", "节点配置缺少 ds_id，无法定位数据源")
    row = await refresh_mod.load_datasource(db, ds_id)
    blob = row.get("cred_cipher")
    secret = ""
    if blob:
        try:
            secret = refresh_mod.secret_of(ports.crypto.unpack_credentials(keyring, ds_id, blob))
        except ports.crypto.credential_error as exc:
            raise PlacementError("credential_broken", f"数据源 {ds_id} 凭据解不开：{exc}") from exc
    return {
        "ds_type": str(row.get("type") or ""),
        "ds": refresh_mod.ds_document(row),
        "secret": secret,
    }


def _plan_ds_id(identity: dict[str, Any]) -> str:
    """从计划里的身份取 `ds_id`（`dispatch.plan_to_json` 会显式写上）。

    兜底：本改动之前写的计划文件只有 `ds.id`，照样能回解，免得旧文件跑不动。
    """
    ds = identity.get("ds")
    return str(identity.get("ds_id") or (ds.get("id") if isinstance(ds, dict) else "") or "")


def _plan_identities(plan: StepPlan) -> list[dict[str, Any]]:
    """计划里需要口令的两处身份（源、汇）；纯 transform 计划为空。"""
    identities: list[dict[str, Any]] = []
    if plan.source is not None:
        identities.append(plan.source.source_identity)
    if plan.sink is not None:
        identities.append(plan.sink.target_identity)
    return identities


async def attach_credentials(
    db: Any, plan: StepPlan, *, ports: runtime_ports.RuntimePorts, keyring: Any = None
) -> StepPlan:
    """把源/目标口令从元库现解进计划（**worker 父进程**调用）。

    §3.4.1：凭据不落库、不落日志。计划文件只带 `ds_id`（见 `dispatch._identity_for_disk`），
    父进程持 PG 连接与 keyring，在拉起子进程之前把明文补进内存里的计划对象；子进程
    只从 IPC 收到补好的计划，自己仍然不连元数据库（§2.2）。

    `ds` 文档一起刷新：计划可能躺了几十秒，数据源配置（主机、库名、连接参数）以
    现读的为准更安全，也避免「计划里的旧配置连到别处去」。
    """
    for identity in _plan_identities(plan):
        ds_id = _plan_ds_id(identity)
        if not ds_id:
            continue
        resolved = await _identity(db, ds_id, keyring=keyring, ports=ports)
        identity["ds_type"] = resolved["ds_type"]
        identity["ds"] = resolved["ds"]
        identity["secret"] = resolved["secret"]
    return plan


def _source_class_of(identity: dict[str, Any], *, ports: runtime_ports.RuntimePorts) -> str:
    """从 `_identity` 的 `ds` 文档里取 `source_class`；拿不到就当关系型。

    「当关系型」是保守选择：只有关系型才会被 `schema.table` 切分，取不到类别时保持
    历史行为，避免存量 SQL 流程（`public.t` 形式）无声改变语义。
    """
    ds = identity.get("ds") or {}
    return str(ds.get("source_class") or ports.vocabulary.SOURCE_CLASS_SQL)


# ---- 读/写规格 ----------------------------------------------------------
def _split_sql_table(
    table: str, source_class: str, *, ports: runtime_ports.RuntimePorts
) -> tuple[str, str]:
    """`schema.table` 只在**关系型**源上切分。

    MQ 的 topic、NoSQL 的 namespace 都允许带点（实测 Kafka 主题 `dfc.smoke`）。
    早先无条件 `split(".", 1)` 会把 `dfc.smoke` 切成 schema=`dfc` / table=`smoke`，
    connector 于是去订阅一个不存在的主题，`read_chunks` 空转到封口时限、静默读 0 行
    （execution `exe_f6c9344733f5` 的 `read_spec` 就是这样来的）。
    """
    if source_class == ports.vocabulary.SOURCE_CLASS_SQL and "." in table:
        schema, rest = table.split(".", 1)
        return schema, rest
    return "", table


def _declared_row_schema(read: dict[str, Any]) -> dict[str, Any] | None:
    """释放快照里已声明的冻结行 schema 文档（§6.3.3）。

    只做形状闸门（必须是 JSON 对象）：放置期不推导类型、不按列名或样本补一个出来。
    形状对但内容不合法的文档由 `plan._row_schema_of` 在正式调用路径上明确拒绝
    （`冻结行 schema 不合法`），不会静默降级成「没有 schema」。
    """
    document = read.get("row_schema")
    if not isinstance(document, dict):
        return None
    return dict(document)


def _read_spec(
    node: dict[str, Any],
    limits: ChunkLimits,
    *,
    ports: runtime_ports.RuntimePorts,
    source_class: str | None = None,
) -> dict[str, Any]:
    """释放快照的 `read` → `ReadSpec` 的 JSON 形状（块上限在这里就夹住，§3.6.1）。"""
    read = dict(node.get("read") or {})
    if source_class is None:
        # 用 `is None` 而不是 `or`：显式空串（"类别未知"）不能被当成"没给"。
        source_class = ports.vocabulary.SOURCE_CLASS_SQL
    schema, table = _split_sql_table(str(read.get("table") or ""), source_class, ports=ports)
    return {
        "schema": schema,
        "table": table,
        "sql": str(read.get("sql") or ""),
        "columns": [],
        "order_by": [],
        "start_after": None,
        "end_at": None,
        "partition_id": "__single__",
        "block_rows": min(MAX_CHUNK_ROWS, limits.block_rows),
        "block_bytes": min(MAX_CHUNK_BYTES, limits.block_bytes),
        "block_latency_ms": min(DEFAULT_BLOCK_LATENCY_MS, limits.block_latency_ms),
        "params": {},
        #: 抽取步骤的行 schema（§6.3.3）。快照里**已经声明**的 `dfc-row-schema-v1` 文档
        #: 原样透传（放置期不做类型推导，也不按列名/样本猜）。R09：快照没声明时
        #: `build_plan` 直接按 `schema_unknown` 拒绝，不再回退到下游变换的入边声明。
        "row_schema": _declared_row_schema(read),
    }


def _write_spec(
    node: dict[str, Any],
    limits: ChunkLimits,
    *,
    ports: runtime_ports.RuntimePorts,
    source_class: str | None = None,
) -> dict[str, Any]:
    """释放快照的 `write` → `WriteSpec` 的 JSON 形状；只允许 UPSERT（§3.7）。"""
    write = dict(node.get("write") or {})
    if source_class is None:
        source_class = ports.vocabulary.SOURCE_CLASS_SQL
    schema, table = _split_sql_table(str(write.get("table") or ""), source_class, ports=ports)
    match_keys = [str(item) for item in (write.get("match_keys") or [])]
    if not match_keys:
        # connector 层同样会拒（`write_chunks` 只做 UPSERT），这里提前给出可读原因
        raise PlacementError("no_match_keys", f"写回缺少匹配键：{write.get('table')!r}")
    return {
        "schema": schema,
        "table": table,
        "mode": str(write.get("mode") or "upsert"),
        "match_keys": match_keys,
        "mapping": {str(k): str(v) for k, v in (write.get("mapping") or {}).items()},
        "update_columns": [str(item) for item in (write.get("update_columns") or [])],
        "batch_rows": min(DEFAULT_WRITE_BATCH_ROWS, max(1, limits.block_rows)),
        "batch_bytes": min(DEFAULT_WRITE_BATCH_BYTES, limits.block_bytes),
    }


# ---- 编排 ---------------------------------------------------------------
async def build_plan(
    db: Any,
    *,
    ports: runtime_ports.RuntimePorts,
    execution_id: str,
    step_id: str,
    node_id: str,
    keyring: Any = None,
    plan_root: str | Path | None = None,
    limits: ChunkLimits | None = None,
) -> StepPlan:
    """把一个 step 翻成 `StepPlan`（不落盘；落盘见 `place_step`）。

    `plan_root` 只用来填 `manifest` 里的相对说明，不参与 `StepPlan` 字段——
    这样计划内容与存放位置解耦，换目录不需要重算计划。
    """
    execution = await _execution_row(db, execution_id)
    # O09（设计 `:712`）：受理时冻结的求值上下文是执行身份的一部分，派工必须拿到它。
    # 新受理的执行缺它 → 拒绝派工（`eval_context_missing`），不允许静默退化成
    # 「用了行内容种子、看起来能跑、其实不可重放」；历史执行只有运维显式放行才继续。
    try:
        eval_context = ports.eval_context.for_step(
            ports.eval_context.dispatch_context(execution, execution_id=execution_id),
            step_id=step_id,
        )
    except ports.eval_context.error as exc:
        raise PlacementError(exc.kind, exc.message) from exc
    step = await _step_row(db, execution_id, step_id)
    snapshot = await _release_snapshot(db, execution)
    nodes = _nodes_by_step(snapshot)
    chain = lineage(snapshot, step_id)
    self_node = nodes[step_id]
    if limits is None:
        limits = await load_limits(db)

    kind = _kind(self_node, ports=ports)
    # A05：SourcePlan 只属于**提取阶段**。设计原文：
    # - `数据源块切分设计.md:19`「源读取使用冻结的 ReadPlan……计划在真正读取前原子写定，随后只读」；
    # - `数织云DFC架构设计.md:1717`「显式重放须冻结来源与范围」；`:1720`「变换输出身份关联输入块身份及输出序位」；
    # - `:1727`「（变换）块内计算不保存跨块业务状态，但必须持久化输入处理账及完整输出清单，冻结后再发布」。
    # 因此 transform/load 不再「沿血缘重新构造上游 extract 的 SourcePlan」，它们的输入是当前执行里
    # 已被确认的上游冻结块（`dfc_source_chunk`）；源库此刻变成什么样都不影响这次重跑。
    source_node = self_node if kind == "extract" else None
    if source_node is None and kind not in ("transform", "sink", "load"):
        raise PlacementError(
            "no_source", f"step {step_id} 的 stage={kind} 既不是提取也不是变换/汇，找不到输入"
        )

    keyring = _keyring_or_none(keyring)
    epoch = int(step.get("epoch") or 0)
    attempt = int(step.get("attempt") or 0) or 1
    trace_id = str(execution.get("trace_id") or "")
    # D2（设计裁决 `数织云DFC架构设计.md:320`、契约 `接口契约.md:1266`）：lookup 的
    # base→资源版本必须来自**发布期冻结**的 `resources`，编排期只做投影、不按资源名
    # 现查最新版本。快照里没有本 step 的绑定 → 明确失败（不空跑、不降级）。
    try:
        from dfc.build.lookup_bindings import resources_for_step as _resources_for_step

        lookup_pins = _resources_for_step(list(snapshot.get("resources") or []), step_id)
    except ApiError as exc:
        raise PlacementError("lookup_unfrozen", exc.message) from exc
    # O09：上面闸门已把上下文收窄到本 step（身份第 1 段 = step_id）。这里只做
    # **原样搬运**：不生成 seed、不读墙钟；`None` 只会出现在运维显式放行历史执行时，
    # 运行期据此如实在执行日志里标「不可重放」。
    plan = StepPlan(
        execution_id=execution_id,
        step_id=step_id,
        name=str(step.get("name") or self_node.get("name") or step_id),
        epoch=epoch,
        attempt=attempt,
        partition_id="__single__",
        trace_id=trace_id,
        worker=str(node_id),
        eval_context=(dict(eval_context) if isinstance(eval_context, dict) else None),
        # R11：本步**已声明**的输出边（快照 `topic_out` × 冻结 stream 出边，校验在
        # `declared_output_edges`）。运行期只往这些边发块，不按下游需要推断补边；
        # 装载步骤恒为空，保持「写目标库、不上总线」的既有形态。
        output_edges=declared_output_edges(snapshot, step_id, execution_id, ports=ports),
        # 本 step 冻结的维表四键（`{base: {version_id, resource_id, base, table}}`）：
        # 无 lookup 需求时为 `{}`，旧计划文件同样落在空值上，行为不变。
        lookup_pins=lookup_pins,
    )

    if source_node is not None:
        read = dict(source_node.get("read") or {})
        if not read.get("sql") and not read.get("table"):
            raise PlacementError("no_source", f"step {step_id} 的 extract 节点没有 read 配置")
        identity = await _identity(
            db, str(read.get("ds_id") or ""), keyring=keyring, ports=ports
        )
        read_spec = _read_spec(
            source_node, limits, ports=ports, source_class=_source_class_of(identity, ports=ports)
        )
        if read_spec["row_schema"] is None:
            # R09：源块的行 schema 必须在发布快照里冻结（§6.3.3）。放置期不做「自动
            # extract」——不按样本推断、不按下游变换的入边声明顶替、也不补空：那样读出来
            # 的块在账本里没有 schema（`dfc/services/exec/chunks.py::_source_row_schema`
            # 视 `read_spec.row_schema` 为唯一权威），下游与恢复只能把它当缺 schema 隔离。
            # 所以入口就拒绝并点名要冻结的东西，失败原因可观测。
            raise PlacementError(
                "schema_unknown",
                f"step {step_id} 的 extract 缺少冻结行 schema（read.row_schema）："
                "§6.3.3 要求源读取的列序/类型随发布快照冻结，放置期不从样本或下游声明推断",
            )
        source_version = {
            "ds_id": str(read.get("ds_id") or ""),
            "table": str(read.get("table") or ""),
            "sql": str(read.get("sql") or ""),
            "fp_source": str(source_node.get("fp_source") or ""),
            "package_id": str(source_node.get("package_id") or ""),
            "read_from_step": str(source_node.get("step_id") or ""),
        }
        plan_hash = jsonx.canonical_digest(
            {"read_spec": read_spec, "source_version": source_version, "lineage": chain}
        )
        # `plan_id` 是 `dfc_source_plan.plan_id` 的**唯一键**（0009 DDL），所以它必须
        # 带上执行身份：同一个 release 的同一 step 在两次执行里 `plan_hash`（读配置 +
        # 血缘）完全相同，只用 hash 当 id 会让第二次执行撞
        # `dfc_source_plan_plan_id_key`；而 `place_step` 的 upsert 冲突目标是
        # `(execution_id, step_id)`，撞的是另一行的唯一键，改不回来。
        # 因此：`plan_hash` 保持「内容指纹」语义（用于对账/冻结校验），
        # `plan_id` = 内容指纹 + (execution_id, step_id, epoch) 的身份摘要。
        plan_id = PLAN_ID_PREFIX + jsonx.canonical_digest(
            {
                "plan_hash": plan_hash,
                "execution_id": execution_id,
                "step_id": step_id,
                "epoch": epoch,
            }
        )[:24]
        plan.source = SourcePlan(
            execution_id=execution_id,
            step_id=step_id,
            plan_id=plan_id,
            source_identity=identity,
            read_spec=read_spec,
            source_version=source_version,
            manifest={
                "format": SOURCE_PLAN_FORMAT,
                "stage": kind,
                "lineage": chain,
                "read_from_step": source_version["read_from_step"],
                "package_id": source_version["package_id"],
                "plan_root": str(plan_root or "") or None,
            },
            plan_hash=plan_hash,
            created_at=timeutil.fmt(),
        )

    if kind != "extract":
        operators: list[dict[str, Any]] = []
        fields: list[dict[str, Any]] = []
        for upstream_id in chain:
            node = nodes[upstream_id]
            if _kind(node, ports=ports) != "transform":
                continue
            ops, op_fields = _package_chain(node)
            if not fields:
                fields = op_fields
            operators.extend(ops)
        if not operators:
            raise PlacementError(
                "no_operators", f"step {step_id}（{kind}）的血缘上没有可用的 transform 算子"
            )
        # D2：lookup 算子必须有冻结绑定。放置期不查库、不按名字找「最新版本」；
        # 缺绑定就在派工前拒绝（`dispatch` 侧对空 pins 也是 `lookup_unfrozen`）。
        missing = sorted(
            {
                str(op.get("base") or "")
                for op in operators
                if op.get("op") == "lookup" and str(op.get("base") or "") not in plan.lookup_pins
            }
        )
        if missing:
            raise PlacementError(
                "lookup_unfrozen",
                f"step {step_id} 的 lookup 在发布快照里没有冻结绑定：{missing}",
            )
        plan.transform = TransformPlan(
            execution_id=execution_id,
            step_id=step_id,
            operators=operators,
            input_schema={"fields": fields},
            partition_id="__single__",
            attempt=attempt,
            epoch=epoch,
            trace_id=trace_id,
        )

    write = dict(self_node.get("write") or {})
    if write.get("table"):
        identity = await _identity(
            db, str(write.get("ds_id") or ""), keyring=keyring, ports=ports
        )
        write_spec = _write_spec(
            self_node, limits, ports=ports, source_class=_source_class_of(identity, ports=ports)
        )
        plan.sink = SinkPlan(
            execution_id=execution_id,
            step_id=step_id,
            partition_id="__single__",
            target_identity=identity,
            write_spec=write_spec,
            idempotency={
                "execution_id": execution_id,
                "step_id": step_id,
                "partition_id": "__single__",
                "target_table": write_spec["table"],
                "match_keys": list(write_spec["match_keys"]),
            },
            attempt=attempt,
            epoch=epoch,
        )

    if plan.source is None and plan.transform is None and plan.sink is None:
        raise PlacementError("empty_plan", f"step {step_id} 既没有读源、也没有算子、也没有写回")
    log.info(
        "编排 step %s/%s（阶段 %s，epoch=%s，算子 %s 个，plan_dir=%s）",
        execution_id,
        step_id,
        plan.stage,
        epoch,
        len(plan.transform.operators) if plan.transform else 0,
        plan_root or default_plan_root(),
    )
    return plan


async def record_source_plan(db: Any, plan: StepPlan) -> bool:
    """把源侧计划登记进 `dfc_source_plan`（摘要口径：凭据不入库，见 `to_row`）。

    这张表的 PK 是 `(execution_id, step_id)`、另有 `plan_id` 唯一键：同一 step 重派后
    epoch 变、`plan_id` 也变，所以用 upsert 覆盖而不是追加，避免历史代际堆积。
    """
    if plan.source is None:
        return False
    # 计划与分区一起写定（`store.record_source_plan` 里是同一段事务），块行的外键
    # `(plan_id, partition_id)` 因此总是满足；`数据源块切分设计.md:19` 要求计划在真正
    # 读取前原子写定、随后只读，所以这里不接受「先读、事后补计划」。
    await step_store.record_source_plan(
        db, dict(plan.source.to_row()), worker=plan.worker or "", epoch=int(plan.epoch or 0)
    )
    return True


async def place_step(
    db: Any,
    *,
    ports: runtime_ports.RuntimePorts,
    execution_id: str,
    step_id: str,
    node_id: str,
    keyring: Any = None,
    plan_root: str | Path | None = None,
    limits: ChunkLimits | None = None,
) -> tuple[StepPlan, Path]:
    """编排 + 落盘 + 登记 `dfc_source_plan`，返回 `(plan, 计划文件路径)`。

    落盘用 `dispatch.write_plan`（原子写 + POSIX 0600），因为计划文件里有解密后的口令。
    """
    plan = await build_plan(
        db,
        ports=ports,
        execution_id=execution_id,
        step_id=step_id,
        node_id=node_id,
        keyring=keyring,
        plan_root=plan_root,
        limits=limits,
    )
    directory = node_plan_dir(plan_root, node_id=node_id)
    # 计划落盘之前先把资源输入清单准备好：`dispatch.write_plan` 只按「清单在不在」
    # 给 `expect_inputs` 盖章，它自己不会物化。不先备好，子进程就会把「这一步应当
    # 读冻结版本」静默降级成「没有输入」（D-229 路径②，task-143）。
    await dispatch.prepare_step_inputs(
        db,
        ports=ports,
        execution_id=execution_id,
        step_id=step_id,
        node_id=node_id,
        attempt=getattr(plan, "attempt", 0),
        epoch=getattr(plan, "epoch", 0),
    )
    path = dispatch.write_plan(directory / plan_filename(plan), plan)
    await record_source_plan(db, plan)
    return plan, path
