"""step 子进程的输入模型：与运行时表 DDL 逐字段对齐（§9.5、附录 D.3）。

为什么单独一个模块：`StepRunner` 的输入必须是**可持久、可重建**的计划，而不是
「拿到手的 Python 对象」。计划里有三类东西：

- `dfc_source_plan.read_spec`：抽取规格，重派/new epoch 后靠它重放（§6.3 LOST 重派）；
- `dfc_transform_chunk` 的冻结载体：输出块的摘要与（可选）payload 暂存；
- `dfc_sink_effect` 的幂等键：块级副作用收据（§5 幂等）。

字段名一律照 DDL 原名，避免「内存里叫 a、库里叫 b」这种事后对不上的坑。

块上限（rows/bytes/latency）不写在计划里而每轮从 `dfc_setting` 读：运营改
`block_rows` 之后下一次派发就生效，不需要重编译模型（§3.6 块上限）。
这里直接读 `dfc_setting` 而不 import `dfc.services.setting`，理由是 §2.4 的依赖
方向：执行面 `runtime` 不得反向依赖配置面 `services`（会成环）。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping

from dfc.runtime.connectors.base import (
    DEFAULT_BLOCK_LATENCY_MS,
    ENCODING_VERSION,
    MAX_CHUNK_BYTES,
    MAX_CHUNK_ROWS,
    ReadSpec,
    WriteSpec,
)

#: `dfc_source_plan.format_version` 的当前值；格式变更必须升版本号（§10 版本化）
SOURCE_PLAN_FORMAT = "dfc.source_plan.v1"
#: `dfc_transform_input.input_identity` 的约定前缀
TRANSFORM_INPUT_IDENTITY = "dfc.transform_input.v1"


@dataclass
class ChunkLimits:
    """块上限三件套（`dfc_setting` 的 block_rows / block_bytes_mb / block_max_latency_ms）。"""

    block_rows: int = MAX_CHUNK_ROWS
    block_bytes: int = MAX_CHUNK_BYTES
    block_latency_ms: int = DEFAULT_BLOCK_LATENCY_MS

    def __post_init__(self) -> None:
        # 平台硬上限不可被设置放大（§3.6.1：DRIVER 上限夹取在 connector 侧也做一次）
        self.block_rows = min(max(1, int(self.block_rows)), MAX_CHUNK_ROWS)
        self.block_bytes = min(max(1, int(self.block_bytes)), MAX_CHUNK_BYTES)
        self.block_latency_ms = max(1, int(self.block_latency_ms))

    def to_json(self) -> dict[str, int]:
        return {
            "block_rows": self.block_rows,
            "block_bytes": self.block_bytes,
            "block_latency_ms": self.block_latency_ms,
        }


async def load_limits(db: Any) -> ChunkLimits:
    """从 `dfc_setting` 读块上限；缺行时回退到 `connectors.base` 的平台常量。

    用一条 SQL 读三行，不做 3 次往返：step 启动路径上少一次往返就少一次失败点。
    """
    if getattr(db, "is_remote_store", False):
        # §2.2 / §3.6.3：子进程不连 PG，块上限也向父进程要；远端门面会缓存结果，
        # 所以整条 step 生命周期只会多这一次 IPC 往返。
        data = await db.store_call("load_limits", {})
        return ChunkLimits(
            block_rows=data.get("block_rows", MAX_CHUNK_ROWS),
            block_bytes=data.get("block_bytes", MAX_CHUNK_BYTES),
            block_latency_ms=data.get("block_latency_ms", DEFAULT_BLOCK_LATENCY_MS),
        )
    rows = await db.fetch_all(
        "SELECT key, value FROM dfc_setting WHERE key = ANY(%s)",
        (["block_rows", "block_bytes_mb", "block_max_latency_ms"],),
    )
    raw = {str(row["key"]): str(row["value"]) for row in rows}
    try:
        block_rows = int(raw.get("block_rows", MAX_CHUNK_ROWS))
    except (TypeError, ValueError):
        block_rows = MAX_CHUNK_ROWS
    try:
        block_bytes = int(raw.get("block_bytes_mb", MAX_CHUNK_BYTES // (1024 * 1024))) * 1024 * 1024
    except (TypeError, ValueError):
        block_bytes = MAX_CHUNK_BYTES
    try:
        latency = int(raw.get("block_max_latency_ms", DEFAULT_BLOCK_LATENCY_MS))
    except (TypeError, ValueError):
        latency = DEFAULT_BLOCK_LATENCY_MS
    return ChunkLimits(block_rows=block_rows, block_bytes=block_bytes, block_latency_ms=latency)


def _row_schema_of(document: Any) -> Any:
    """把计划 JSON 里的冻结行 schema 还原成 `rowschema.RowSchema`。

    没有就不给（`None`）——绝不退化成按列名/样本推断；调用方拿不到 schema 时
    封块与解码都会明确报错，而不是编出一份对不上摘要的载荷。
    """
    if not isinstance(document, dict):
        return None
    from dfc.common import rowschema

    try:
        return rowschema.RowSchema.from_document(document)
    except rowschema.RowCodecError as exc:
        raise ValueError(f"冻结行 schema 不合法（{exc.code}）：{exc.message}") from None


@dataclass
class SourcePlan:
    """`dfc_source_plan` 的等价值（字段名照 DDL）。

    `source_identity` 里放连接所需信息：`ds_type` 决定 registry 走哪个 connector，
    `ds` 是数据源文档（不含口令），`secret` 只在进程内存里出现，绝不进
    `plan_hash`（§3.4.1 第三条纪律：凭据不落库、不进日志）。
    """

    execution_id: str
    step_id: str
    plan_id: str
    source_identity: dict[str, Any] = field(default_factory=dict)
    read_spec: dict[str, Any] = field(default_factory=dict)
    source_version: dict[str, Any] = field(default_factory=dict)
    manifest: dict[str, Any] | None = None
    format_version: str = SOURCE_PLAN_FORMAT
    encoding_version: str = ENCODING_VERSION
    plan_hash: str = ""
    created_at: Any = None

    @property
    def ds_type(self) -> str:
        return str(self.source_identity.get("ds_type") or "").strip().lower()

    @property
    def ds(self) -> dict[str, Any]:
        return dict(self.source_identity.get("ds") or {})

    @property
    def secret(self) -> str:
        return str(self.source_identity.get("secret") or "")

    def build_read_spec(self, limits: ChunkLimits, *, start_after: list[Any] | None = None) -> ReadSpec:
        """把计划里的 JSON 恢复成 `ReadSpec`，并把块上限夹到 `dfc_setting` 的值。

        为什么要 `min()` 而不是直接覆盖：模型作者可以把块调小（比如为了降内存），
        但不能把块调到超过平台/运营上限（§3.6.1）。
        """
        raw = dict(self.read_spec or {})
        row_schema = _row_schema_of(raw.get("row_schema"))
        spec = ReadSpec(
            schema=str(raw.get("schema") or ""),
            table=str(raw.get("table") or ""),
            sql=str(raw.get("sql") or ""),
            columns=[str(item) for item in (raw.get("columns") or [])],
            order_by=[str(item) for item in (raw.get("order_by") or [])],
            start_after=list(start_after) if start_after is not None else raw.get("start_after"),
            end_at=raw.get("end_at"),
            partition_id=str(raw.get("partition_id") or "__single__"),
            block_rows=min(int(raw.get("block_rows") or limits.block_rows), limits.block_rows),
            block_bytes=min(int(raw.get("block_bytes") or limits.block_bytes), limits.block_bytes),
            block_latency_ms=min(
                int(raw.get("block_latency_ms") or limits.block_latency_ms), limits.block_latency_ms
            ),
            params=dict(raw.get("params") or {}),
            row_schema=row_schema,
        )
        return spec

    def to_row(self) -> dict[str, Any]:
        return {
            "execution_id": self.execution_id,
            "step_id": self.step_id,
            "plan_id": self.plan_id,
            "source_identity": {k: v for k, v in self.source_identity.items() if k != "secret"},
            "read_spec": dict(self.read_spec or {}),
            "source_version": dict(self.source_version or {}),
            "manifest": self.manifest,
            "format_version": self.format_version,
            "encoding_version": self.encoding_version,
            "plan_hash": self.plan_hash,
        }

    @classmethod
    def from_row(cls, row: dict[str, Any], *, secret: str = "") -> "SourcePlan":
        identity = dict(row.get("source_identity") or {})
        if secret:
            identity["secret"] = secret
        return cls(
            execution_id=str(row["execution_id"]),
            step_id=str(row["step_id"]),
            plan_id=str(row["plan_id"]),
            source_identity=identity,
            read_spec=dict(row.get("read_spec") or {}),
            source_version=dict(row.get("source_version") or {}),
            manifest=row.get("manifest"),
            format_version=str(row.get("format_version") or SOURCE_PLAN_FORMAT),
            encoding_version=str(row.get("encoding_version") or ENCODING_VERSION),
            plan_hash=str(row.get("plan_hash") or ""),
            created_at=row.get("created_at"),
        )


@dataclass
class TransformPlan:
    """块内算子链的输入（算子规格来自 `dfc/build` 的冻结产物，见 operators/bridge.py）。

    `operators` 是冻结的算子规格列表（顺序即执行顺序），`input_schema` 是入边字段
    类型声明（形状同 `operators.types.Schema.to_json()`）。step 子进程**只做块内
    求值**：跨块聚合/去重/全局排序在冻结期就被拒（附录 C.5）。
    """

    execution_id: str
    step_id: str
    operators: list[dict[str, Any]] = field(default_factory=list)
    # 字段声明可以是 `Schema.to_json()` 的裸列表，也可以是 `{"fields": [...]}`；
    # 计划文件统一写后者（见 dispatch.plan_to_json），读的时候两种都认。
    input_schema: Any = field(default_factory=dict)
    partition_id: str = "__single__"
    attempt: int = 1
    epoch: int = 0
    trace_id: str = ""

    @property
    def is_passthrough(self) -> bool:
        return not self.operators

    def schema_fields(self) -> list[dict[str, Any]]:
        """把 `input_schema` 归一成 `Schema.from_json()` 认的字段列表。

        为什么需要这一步：`plan_to_json` 写的是 JSON，而算子层要的是 `Schema` 对象；
        直接把 dict 交给 `compile_chain` 会在 `schema.require()` 上抛 AttributeError
        （附录 C.1：算子链编译必须先有入边类型声明）。

        三种声明都认：`Schema.to_json()` 的裸列表、`{"fields": [...]}`、以及模型
        发布期的 `{"structure": <dfc-io-tree-v1 table>, "mapping": ...}`（§4.2.1）。
        表分支的列顺序即结构里的字段顺序；json 分支在计划层没有列概念，交给
        `mapping` 的逐记录绑定，这里返回空表让算子链按空入边编译。
        """
        raw = self.input_schema
        if isinstance(raw, list):
            return [dict(item) for item in raw if isinstance(item, dict)]
        if isinstance(raw, Mapping):
            structure = raw.get("structure")
            if isinstance(structure, Mapping):
                if str(structure.get("kind") or "") != "table":
                    return []
                declared = structure.get("fields")
                if isinstance(declared, list):
                    return [
                        {
                            "name": item.get("name"),
                            "type": item.get("type"),
                            "nullable": item.get("nullable", True),
                        }
                        for item in declared
                        if isinstance(item, Mapping) and item.get("name")
                    ]
                return []
            fields = raw.get("fields")
            if isinstance(fields, list):
                return [dict(item) for item in fields if isinstance(item, dict)]
            if raw:
                return [dict(raw)]
        return []

    def build_schema(self) -> Any:
        """构造算子链的入边 `Schema`（空声明 = 空 schema，纯 direct 链仍可跑）。"""
        from dfc.runtime.operators.types import Schema

        return Schema.from_json(self.schema_fields())


@dataclass
class SinkPlan:
    """写回计划：`WriteSpec` + `dfc_sink_effect` 的幂等键素材（§3.7、§5）。

    `idempotency` 里放不随重试变化的东西（execution/step/partition/目标表/匹配键）；
    块级幂等键在运行期由 `sink_effect_key()` 生成——同一块同一 payload 摘要重放
    得到同一个键，这正是 at-least-once 下把重复副作用收敛成一次的依据。
    """

    execution_id: str
    step_id: str
    partition_id: str = "__single__"
    target_identity: dict[str, Any] = field(default_factory=dict)
    write_spec: dict[str, Any] = field(default_factory=dict)
    idempotency: dict[str, Any] = field(default_factory=dict)
    attempt: int = 1
    epoch: int = 0

    @property
    def ds_type(self) -> str:
        return str(self.target_identity.get("ds_type") or "").strip().lower()

    @property
    def ds(self) -> dict[str, Any]:
        return dict(self.target_identity.get("ds") or {})

    @property
    def secret(self) -> str:
        return str(self.target_identity.get("secret") or "")

    def build_write_spec(self, limits: ChunkLimits) -> WriteSpec:
        raw = dict(self.write_spec or {})
        return WriteSpec(
            schema=str(raw.get("schema") or ""),
            table=str(raw.get("table") or ""),
            mode=str(raw.get("mode") or "upsert"),
            match_keys=[str(item) for item in (raw.get("match_keys") or [])],
            mapping={str(k): str(v) for k, v in (raw.get("mapping") or {}).items()},
            # 区分「显式空数组」与「规格根本没给」：前者=不更新任何列，后者是缺必填项，
            # 交给 connector 拒绝，不能悄悄改成更新所有列（接口契约「写回」A01）。
            update_columns=(
                None
                if raw.get("update_columns") is None
                else [str(item) for item in raw.get("update_columns") or []]
            ),
            # 写批大小跟块上限走：块是 ≤8MiB 的，批再大也只会在 connector 内部切
            batch_rows=min(int(raw.get("batch_rows") or 800), max(1, limits.block_rows)),
            batch_bytes=min(int(raw.get("batch_bytes") or 1024 * 1024), limits.block_bytes),
        )


@dataclass
class StepPlan:
    """一个 step 的完整执行计划：source → transform → sink 三段可缺省。"""

    execution_id: str
    step_id: str
    name: str = ""
    epoch: int = 0
    attempt: int = 1
    partition_id: str = "__single__"
    trace_id: str = ""
    worker: str = ""
    #: 父进程是否已经为本步骤准备过执行期资源输入（清单文件写在
    #: `dfc/runtime/resources/execution_inputs.py`）。由 `dispatch.write_plan` 落盘时盖章：
    #: 清单存在即为真。为真时子进程**必须**读到清单，读不到就是失败——「没有清单」不能
    #: 再被当成「没有资源输入」（D-160 残留洞 2，task-85）。默认 False 保证旧计划文件与
    #: 直接构造的 `StepPlan`（测试、工具）仍然可用。
    expect_inputs: bool = False
    #: 父进程落盘时绑定下来的「证据令牌」（设计 §3.2.5 第 5/6 步：计算前绑定、
    #: 块间切换只认已绑定的完整集）。三项都由 `dispatch.write_plan` 从**已经落盘的
    #: 清单**盖章，因此它们是「父进程当时看到的绑定」的持久事实；子进程
    #: `open_step_inputs` 必须逐项与清单比对，任何一项不符都 fail-closed——宁可
    #: 本步骤失败，也不能读到一个已切换/被替换的旧版本（A18 的 fencing 要求）。
    #: 默认空串 = 旧计划文件或直接构造的计划，此时只做清单自证，不做令牌比对。
    input_resource_set_id: str = ""
    input_manifest_sha256: str = ""
    #: `dfc_transform_input.input_identity`（前缀见本模块 TRANSFORM_INPUT_IDENTITY）。
    #: 它是「首个新版输入已绑定」的审计锚点（§3.2.5 第 6 步的首采用证据）。
    input_identity: str = ""
    #: 父进程实际使用的清单/产物目录（绝对路径）。跨主机部署（Windows 派工 + WSL/远程
    #: 执行）下两侧的默认目录各是各的 temp，父进程写下的清单子进程找不到；父进程落计划时
    #: 把目录写进来，子进程据此打开。空串 = 旧计划/单机部署，走本机默认目录。
    input_manifest_dir: str = ""
    #: 冻结上游输入描述符（A05）：仅 transform/load 步骤使用，extract 为 None。
    #: 形状 `{"step_id","plan_id","partition_id","chunk_count","digest","materialized_path"}`。
    #: 由编排侧（placement）产出，`write_plan` 不根据落盘清单改写它；老计划没有该键时为
    #: None，运行侧据此把「非 extract 却没有冻结上游」当失败封闭，不回退去读源。
    upstream: dict[str, Any] | None = None
    #: 冻结快照里本步**已声明**的输出边（总线 subject，形状见
    #: `dfc/runtime/transport/protocol.py:96 subject_for(execution_id, step_id, "out")`）。
    #: R11：变换产物原来只写 sink + 账本、不上总线，下游只能回退成 PG 直读；这里明确
    #: 「本步声明要发哪几条边」，运行期**只发这些边、不按下游需要推断补边**（lead m01365）。
    #: 空 = 旧计划或未声明（装载步骤恒为空），保持既有「落库即已发布」形态。
    #: 入口校验（放置期）保证「声明了却没冻结边」与「有冻结边却没声明」都直接拒绝。
    output_edges: list[str] = field(default_factory=list)
    #: 冻结执行上下文（设计 `数织云DFC架构设计.md:712`，`dfc-eval-context-v1`）：
    #: `{"version":1,"clock_ms":<UTC epoch ms>,"seed_hex":<CSPRNG 32B 小写十六进制>,"rng_algorithm":"hmac-sha256-counter-v1"}`。
    #: 由执行受理侧随执行身份原子持久化、经冻结链路下发；运行期**只能原样复用**，
    #: 不得按墙钟或行内容重新生成（重启/接管/自动重试都要复现同一序列）。
    #: None = 旧计划或受理侧尚未持久化：只能走非重放默认，并如实标 `fallback`。
    eval_context: dict[str, Any] | None = None
    #: 冻结的 lookup（维表）绑定：`base -> {version_id, resource_id, base, table}`。
    #: 形状与口径见 `docs/design/数织云DFC架构设计.md:320`「lookup生产接线裁决（2026-12-07）」：
    #: 前两键标识不可变资源，`base`/`table` 是本次目标 worker 经验证的物化位置与表绑定。
    #: 四项只是定位绑定，**不能**替代原 hash/schema、完整 manifest、真实索引与准备收据。
    #: 由编排侧（placement 冻结环节）从已发布的精确资源绑定产出；运行期只读、只核验，
    #: **不从 current/latest 重解引用**，也不接受「只给版本号」或 `version`/`resource`
    #: 别名等旧形态（`dispatch.plan_from_dict` 当场拒）。
    #: 空 = 本 step 不用 lookup（旧计划文件同样落在空值上，行为不变）。
    lookup_pins: dict[str, dict[str, str]] = field(default_factory=dict)

    #: 派发期注入（**不落计划文件**）：本 step 的数据块必须经数据总线传输。
    #: 父进程 provision 成功后才置真；`DFC_BUS` 未显式设置的单机开发/测试保持
    #: False，继续走「落库即已发布」的直连账本老路。
    use_bus: bool = False
    #: 生产角色置真（`dfc/cli/worker.py`）：拿不到 Bus 必须失败，不得退回直连账本。
    require_bus: bool = False
    source: SourcePlan | None = None
    transform: TransformPlan | None = None
    sink: SinkPlan | None = None

    @property
    def stage(self) -> str:
        """这条 step 的阶段名，只用于日志/告警标题。"""
        if self.source is not None and self.sink is not None:
            return "source+sink"
        if self.source is not None:
            return "source"
        if self.sink is not None:
            return "sink"
        return "transform"