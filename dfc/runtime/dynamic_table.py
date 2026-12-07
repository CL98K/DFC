"""执行内动态虚拟表（execution 内只读物化视图）。

裁决来源：

* ``docs/design/数织云DFC架构设计.md`` §4.3.2 第 2、5、6、7 步：虚拟表的完整加工结果
  可以作为**当前 execution 内**的动态资源表；它必须是只读句柄、每子进程每快照一份
  ``dcg.Table`` 且索引一次 ``dcg.prepare`` 绑齐；ready 后原子绑定具体快照，同一调用/
  后续重投不换快照。
* §8 D1：**不伪造 resource_id / resource_version_id、不进入发布 pin**。本模块的身份
  ``DynamicIdentity`` 只覆盖 execution_id / producer_step / snapshot_id / schema_sha256 /
  payload_sha256 / row_count / index_evidence，任何资源标识字段都不得出现。

边界（与发布型资源分开）：

* 发布型资源的四键 ``lookup_pins`` 由 placement 生成、由
  ``dfc.runtime.worker.lookup.lookup_pin`` 精确校验。本模块**不碰**四键，也不产生 pin。
* 动态表只对**同一个 execution** 可见；execution 结束 ``release()`` 后不可复活。
* 重启残留：``RESIDUE_POLICY`` 是唯一策略——只有「READY + 完成清单 + 行数可核」的
  记录算已完成；其余一律作为半成品丢弃并隔离，隔离期间拒查、拒重新物化，直到显式
  ``purge_residue()``。无法证明同一完整内容时拒绝整张表，不回填、不查询。

完成屏障复用 ``dfc/runtime/step/store.py`` 的现有语义（不 import 该模块，避免把
async/psycopg 依赖拖进轻模块）：DATA 块连续发布前缀 + 独立的 EOF 确认 = 上游完整；
半成品（``eof_confirmed`` 为假或仍有 ``pending`` 块）**不 ready 且不查**。空表同样是
合法 ready 表（设计 §4.3.2「空表也须合法 schema 与完成清单」），查询得 ``[]``。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterable, Mapping, Sequence

import dcg

from dfc.build import vtable_index
from dfc.common.jsonx import canonical_digest

#: 与 ``dfc.runtime.step.store.STAGE_COMPLETE`` 同值（镜像常量，不 import store）。
STAGE_COMPLETE = "COMPLETE"

#: 动态表就绪态（执行内状态，不是资源发布状态）。
STATE_PENDING = "PENDING"
STATE_READY = "READY"
STATE_RELEASED = "RELEASED"

#: 动态表不可用的原因（``DynamicTableUnavailable.kind``）。
KIND_SPEC_INVALID = "dynamic_spec_invalid"
KIND_BUILD_FAILED = "dynamic_build_failed"
KIND_INDEX_ABSENT = "dynamic_index_absent"
KIND_INCOMPLETE = "dynamic_incomplete"
KIND_PENDING = "dynamic_pending"
KIND_ABSENT = "dynamic_absent"
KIND_RELEASED = "dynamic_released"
KIND_RESIDUE = "dynamic_residue"
KIND_EXECUTION_MISMATCH = "dynamic_execution_mismatch"
KIND_SNAPSHOT_MISMATCH = "dynamic_snapshot_mismatch"
KIND_STALE = "dynamic_stale"

#: 重启残留的处置策略（写死在这里，证据与单测都引用它）。
RESIDUE_POLICY = (
    "半成品残留一律不复活：重启后只认「READY + 完成清单（eof_confirmed 且无 pending）+ "
    "可核行数」的记录为已完成；其余记录判为残留，丢弃已物化内容并隔离该节点"
    "（拒查、拒重新物化），必须显式 purge_residue 才能重来。无法证明同一完整内容时"
    "拒绝整张表——不回填、不查询、不进入发布 pins。"
)

#: 身份里**禁止**出现的字段（设计 §8 D1：不伪造资源标识）。
_FORBIDDEN_IDENTITY_KEYS = frozenset(
    {"resource_id", "resource_version_id", "version_id", "base", "lookup_pins"}
)


class DynamicTableUnavailable(RuntimeError):
    """动态表不可用：``kind`` 给 step/路由器判因，``message`` 给人看。"""

    def __init__(self, kind: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind
        self.message = message


# ---------------------------------------------------------------------------
# 完成屏障
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Completion:
    """一次上游完成度的快照（只读）。

    ``from_checkpoint`` 直接吃 ``store.source_publish_checkpoint`` 的返回形状：
    ``{"confirmed_prefix": n, "confirmed": [...], "pending": [...], "eof_confirmed": bool}``。
    ``pending`` 非空或 EOF 未确认即半成品。
    """

    eof_confirmed: bool
    pending: tuple[int, ...] = ()
    confirmed_prefix: int = 0

    @property
    def ready(self) -> bool:
        return bool(self.eof_confirmed) and not self.pending

    @classmethod
    def from_checkpoint(cls, checkpoint: Mapping[str, Any]) -> "Completion":
        if not isinstance(checkpoint, Mapping):
            raise DynamicTableUnavailable(
                KIND_INCOMPLETE, "完成清单必须是 checkpoint 映射（confirmed_prefix/pending/eof_confirmed）"
            )
        pending = checkpoint.get("pending") or ()
        if isinstance(pending, (str, bytes)) or not isinstance(pending, Sequence):
            raise DynamicTableUnavailable(
                KIND_INCOMPLETE, "完成清单的 pending 必须是块号序列"
            )
        prefix = checkpoint.get("confirmed_prefix") or 0
        try:
            prefix = int(prefix)
        except (TypeError, ValueError) as exc:
            raise DynamicTableUnavailable(
                KIND_INCOMPLETE, "完成清单的 confirmed_prefix 必须是整数"
            ) from exc
        return cls(
            eof_confirmed=bool(checkpoint.get("eof_confirmed")),
            pending=tuple(int(x) for x in pending),
            confirmed_prefix=prefix,
        )

    @classmethod
    def from_state(cls, state: Any, *, eof_confirmed: bool = True) -> "Completion":
        """按 ``store.STAGE_*`` 风格的状态串判完成（``COMPLETE`` 才算）。"""
        complete = str(state or "") == STAGE_COMPLETE
        return cls(eof_confirmed=bool(eof_confirmed and complete))


# ---------------------------------------------------------------------------
# 身份与只读句柄
# ---------------------------------------------------------------------------
def _digest(value: Any) -> str:
    return canonical_digest(value)


def _index_evidence(prepared: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """把 ``build_table`` 的 prepared 槽位收缩成可序列化的顺序证据（不含表对象）。"""
    out: list[dict[str, Any]] = []
    for item in prepared:
        key = item.get("key")
        out.append(
            {
                "slot": str(item["slot"]),
                "id": str(item["id"]),
                "role": str(item.get("role") or "index"),
                "kind": str(item["kind"]),
                "key": list(key) if isinstance(key, (list, tuple)) else key,
                "mode": str(item["mode"]),
                "strategy": str(item["strategy"]),
                "hi": item.get("hi"),
            }
        )
    return out


@dataclass(frozen=True)
class DynamicIdentity:
    """执行内动态表的身份：**没有** resource_id / resource_version_id。"""

    execution_id: str
    producer_step: str
    snapshot_id: str
    schema_sha256: str
    payload_sha256: str
    row_count: int
    index_evidence: tuple[dict[str, Any], ...]

    def as_dict(self) -> dict[str, Any]:
        """给证据/日志用的纯 JSON 形态（深拷贝，调用方可改）。"""
        return {
            "execution_id": self.execution_id,
            "producer_step": self.producer_step,
            "snapshot_id": self.snapshot_id,
            "schema_sha256": self.schema_sha256,
            "payload_sha256": self.payload_sha256,
            "row_count": self.row_count,
            "index_evidence": [dict(item, key=list(item["key"]) if isinstance(item["key"], (list, tuple)) else item["key"]) for item in self.index_evidence],
        }

    def __post_init__(self) -> None:
        missing = [
            name
            for name in ("execution_id", "producer_step", "snapshot_id", "schema_sha256")
            if not str(getattr(self, name) or "")
        ]
        if missing:
            raise DynamicTableUnavailable(
                KIND_INCOMPLETE, f"动态表身份缺少 {missing}：身份必须可追溯到 execution/producer/快照"
            )
        bad = sorted(set(self.as_dict()) & _FORBIDDEN_IDENTITY_KEYS)
        if bad:
            raise DynamicTableUnavailable(
                KIND_SPEC_INVALID, f"动态表身份不得携带资源标识字段 {bad}（设计 §8 D1）"
            )
        if self.row_count < 0:
            raise DynamicTableUnavailable(KIND_INCOMPLETE, "动态表身份的行数不能为负")
        for item in self.index_evidence:
            if not str(item.get("slot") or ""):
                raise DynamicTableUnavailable(KIND_INDEX_ABSENT, "索引证据缺少槽位：顺序不可证")


class DynamicTableHandle:
    """只读句柄：一份已 prepare 的 ``dcg.Table`` + 身份 + 索引槽位表。

    不提供写入口，也不暴露 ``dcg.Table`` 的可变包装（``table`` 属性只读引用；调用方
    只能读）。释放后 ``table`` 为 ``None``、索引表清空，查询明确拒绝。
    """

    def __init__(
        self,
        *,
        table: Any,
        table_name: str,
        node_id: str,
        identity: DynamicIdentity,
        prepared: Sequence[Mapping[str, Any]],
        columns: tuple[str, ...],
    ) -> None:
        self._table = table
        self.table_name = table_name
        self.node_id = node_id
        self._identity = identity
        self._columns = columns
        self._slots = {str(p["slot"]): p for p in prepared}
        self._indexes: dict[str, dict[str, Any]] = {}
        for p in prepared:
            ident = str(p["id"])
            if ident in self._indexes:
                raise DynamicTableUnavailable(
                    KIND_SPEC_INVALID, f"索引 id 重复：{ident}（同表多索引必须可区分）"
                )
            self._indexes[ident] = dict(p)
        self._released = False

    # ---- 身份与只读面 ---------------------------------------------------
    @property
    def identity(self) -> DynamicIdentity:
        return self._identity

    @property
    def snapshot_id(self) -> str:
        return self._identity.snapshot_id

    @property
    def execution_id(self) -> str:
        return self._identity.execution_id

    @property
    def columns(self) -> tuple[str, ...]:
        return self._columns

    @property
    def row_count(self) -> int:
        return self._identity.row_count

    @property
    def index_ids(self) -> tuple[str, ...]:
        return tuple(self._indexes)

    @property
    def released(self) -> bool:
        return self._released

    @property
    def table(self) -> Any:
        return None if self._released else self._table

    def slot_of(self, index_id: str) -> str:
        item = self._indexes.get(str(index_id))
        if item is None:
            raise DynamicTableUnavailable(
                KIND_INDEX_ABSENT,
                f"动态表 {self.node_id} 没有索引 {index_id!r}；可用：{sorted(self._indexes)}",
            )
        return str(item["slot"])

    # ---- 查询 -----------------------------------------------------------
    def _resolve_index(
        self, key: Any, *, index_id: str | None, mode: str | None, strategy: str | None
    ) -> dict[str, Any]:
        if self._released:
            raise DynamicTableUnavailable(
                KIND_RELEASED, f"动态表 {self.node_id} 已随 execution 释放：不可再查"
            )
        if index_id:
            return self._indexes[str(index_id)]
        wanted = [str(v) for v in (key if isinstance(key, (list, tuple)) else (key,))]
        candidates: list[dict[str, Any]] = []
        for item in self._indexes.values():
            if mode and str(item["mode"]) != mode:
                continue
            if strategy and str(item["strategy"]) != strategy:
                continue
            columns = item.get("key")
            width = len(columns) if isinstance(columns, (list, tuple)) else 1
            if width != len(wanted):
                continue
            candidates.append(item)
        if not candidates:
            raise DynamicTableUnavailable(
                KIND_INDEX_ABSENT,
                f"动态表 {self.node_id} 没有可解析 {len(wanted)} 键的索引；"
                "必须在图里精确给出 index_id，不做模糊匹配",
            )
        if len(candidates) > 1:
            primary = [c for c in candidates if str(c.get("role")) == "primary"]
            if len(primary) == 1:
                return primary[0]
            raise DynamicTableUnavailable(
                KIND_INDEX_ABSENT,
                f"动态表 {self.node_id} 有多个候选索引 {[c['id'] for c in candidates]}："
                "同表多索引必须由调用方精确选 index_id，不猜",
            )
        return candidates[0]

    def query(self, key: Any, *, index_id: str | None = None) -> list[dict[str, Any]]:
        """按索引取行副本；未命中 ``[]``（never ``None``：``None`` 是协议错）。"""
        item = self._resolve_index(key, index_id=index_id, mode=None, strategy=None)
        if self._released:  # 释放与查询的竞态：以释放为准
            raise DynamicTableUnavailable(
                KIND_RELEASED, f"动态表 {self.node_id} 已随 execution 释放：不可再查"
            )
        slot = getattr(self._table, str(item["slot"]))
        kind = str(item["kind"])
        strategy = str(item["strategy"])
        probe = tuple(key) if isinstance(key, list) else key
        if kind == "range":
            if isinstance(probe, (list, tuple)):
                raise DynamicTableUnavailable(
                    KIND_SPEC_INVALID, "range 索引只接受单值键（区间端点），复合键没有语义"
                )
            rows = slot.pra(probe) if strategy == "all" else [slot.pr(probe)]
        else:
            rows = slot.gar(probe) if strategy == "all" else [slot.gr(probe)]
        out: list[dict[str, Any]] = []
        for row in rows:
            if row is _UNDEFINED:
                continue
            out.append(dict(row))
        return out

    def release(self) -> None:
        """释放句柄（幂等）：丢掉表与索引引用，保留身份供审计。"""
        if self._released:
            return
        self._released = True
        self._table = None
        self._slots = {}
        self._indexes = {}


# `dcg` 的「未命中」单例。
from dcg.runtime import UNDEF as _UNDEFINED  # noqa: E402  (放在类后避免循环导入歧义)


# ---------------------------------------------------------------------------
# 执行内物化器
# ---------------------------------------------------------------------------
def _inner_spec(spec: Mapping[str, Any]) -> Mapping[str, Any]:
    """接受 vtable 节点 ``{name, fields, spec}`` 或裸 ``{pk_index}``/``{spec...}``。"""
    if not isinstance(spec, Mapping):
        raise DynamicTableUnavailable(KIND_SPEC_INVALID, "虚拟表节点 spec 必须是映射")
    if "pk_index" in spec:
        inner = spec
    elif isinstance(spec.get("spec"), Mapping):
        inner = spec["spec"]
    else:
        inner = spec
    if not isinstance(inner, Mapping):  # pragma: no cover - 防御
        raise DynamicTableUnavailable(KIND_SPEC_INVALID, "虚拟表节点 spec.spec 必须是映射")
    return inner


def _normalise_columns(columns: Any) -> tuple[str, ...]:
    if isinstance(columns, (str, bytes)) or not isinstance(columns, Sequence):
        raise DynamicTableUnavailable(KIND_SPEC_INVALID, "虚拟表列名必须是序列")
    out = tuple(str(c) for c in columns)
    if not out:
        raise DynamicTableUnavailable(KIND_SPEC_INVALID, "虚拟表列名不能为空")
    return out


def _table_name(spec: Mapping[str, Any], node_id: str) -> str:
    for key in ("table", "name", "id"):
        value = spec.get(key)
        if isinstance(value, str) and value:
            return value
    return node_id


class DynamicTableDraft:
    """一张动态表的物化草稿：先喂完整行，再由完成清单决定是否 ready。"""

    def __init__(
        self,
        store: "DynamicTableMaterializer",
        *,
        node_id: str,
        table: str,
        spec: Mapping[str, Any],
        producer_step: str,
        snapshot_id: str,
    ) -> None:
        self._store = store
        self.node_id = node_id
        self.table_name = table
        self.spec = dict(spec)
        self.producer_step = producer_step
        self.snapshot_id = snapshot_id
        self._columns: tuple[str, ...] | None = None
        self._rows: list[Any] = []
        self._committed = False

    @property
    def columns(self) -> tuple[str, ...]:
        return tuple(self._columns or ())

    @property
    def rows(self) -> int:
        return len(self._rows)

    def feed(self, columns: Any, rows: Iterable[Any]) -> None:
        """追加一块行（必须与首块列名逐项一致，不静默补齐/丢列）。"""
        if self._committed:
            raise DynamicTableUnavailable(
                KIND_INCOMPLETE, f"动态表 {self.node_id} 已完成提交：不能再喂行"
            )
        names = _normalise_columns(columns)
        if self._columns is None:
            self._columns = names
        elif names != self._columns:
            raise DynamicTableUnavailable(
                KIND_SPEC_INVALID,
                f"动态表 {self.node_id} 的列名变化：首块 {list(self._columns)}，本块 {list(names)}",
            )
        if isinstance(rows, Mapping) or isinstance(rows, (str, bytes)):
            raise DynamicTableUnavailable(KIND_SPEC_INVALID, "行数据必须是行的序列")
        for row in rows:
            self._rows.append(row)

    def commit(self, completion: Any = None) -> "DynamicTableHandle | None":
        """提交完成清单：完整→ready 句柄；半成品→登记 pending 并返回 ``None``。"""
        if self._committed:
            raise DynamicTableUnavailable(
                KIND_INCOMPLETE, f"动态表 {self.node_id} 已提交过完成清单"
            )
        self._committed = True
        parsed = _completion(completion)
        if not parsed.ready:
            self._store._hold(self, parsed)
            return None
        return self._store._finalise(self, parsed)


class DynamicTableMaterializer:
    """**一个 execution** 内的动态表物化与查询（执行结束整体释放）。"""

    def __init__(self, execution_id: str, *, snapshot_id: str | None = None) -> None:
        if not str(execution_id or ""):
            raise DynamicTableUnavailable(
                KIND_EXECUTION_MISMATCH, "动态表必须绑定 execution_id：跨 execution 不可见"
            )
        self.execution_id = str(execution_id)
        #: 可选：把本 execution 的所有动态表钉在同一个快照上（重投不换快照）。
        self.snapshot_id = str(snapshot_id) if snapshot_id else None
        self._ready: dict[str, DynamicTableHandle] = {}
        self._pending: dict[str, DynamicTableDraft] = {}
        self._pending_completion: dict[str, Completion] = {}
        self._quarantine: dict[str, str] = {}
        self._released = False
        self.quarantined: dict[str, str] = {}

    # ---- 生命周期 -------------------------------------------------------
    @property
    def released(self) -> bool:
        return self._released

    @property
    def ready_nodes(self) -> tuple[str, ...]:
        return tuple(self._ready)

    @property
    def pending_nodes(self) -> tuple[str, ...]:
        return tuple(self._pending)

    def release(self) -> tuple[str, ...]:
        """释放本 execution 的全部动态表；幂等，返回本次释放的节点。"""
        if self._released:
            return ()
        released = tuple(self._ready)
        for handle in self._ready.values():
            handle.release()
        self._ready.clear()
        self._pending.clear()
        self._pending_completion.clear()
        self._released = True
        return released

    # ---- 物化 -----------------------------------------------------------
    def begin(
        self,
        *,
        node_id: str,
        spec: Mapping[str, Any],
        producer_step: str,
        snapshot_id: str | None = None,
        table: str | None = None,
    ) -> DynamicTableDraft:
        if self._released:
            raise DynamicTableUnavailable(
                KIND_RELEASED, f"execution {self.execution_id} 已结束：不能新建动态表"
            )
        node = str(node_id or "")
        if not node:
            raise DynamicTableUnavailable(KIND_INCOMPLETE, "动态表缺少 node_id")
        if node in self._quarantine:
            raise DynamicTableUnavailable(
                KIND_RESIDUE,
                f"动态表 {node} 有崩溃残留（{self._quarantine[node]}）："
                "必须先 purge_residue，不能复活半成品",
            )
        if node in self._ready or node in self._pending:
            raise DynamicTableUnavailable(
                KIND_INCOMPLETE, f"动态表 {node} 已在物化中/已物化：一个节点一份快照"
            )
        step = str(producer_step or "")
        if not step:
            raise DynamicTableUnavailable(
                KIND_INCOMPLETE, f"动态表 {node} 缺少 producer_step：身份必须可追溯"
            )
        snap = str(snapshot_id) if snapshot_id else (self.snapshot_id or "")
        if not snap:
            raise DynamicTableUnavailable(
                KIND_INCOMPLETE, f"动态表 {node} 缺少 snapshot_id：必须钉到具体快照"
            )
        if self.snapshot_id and snap != self.snapshot_id:
            raise DynamicTableUnavailable(
                KIND_SNAPSHOT_MISMATCH,
                f"动态表 {node} 请求快照 {snap} 与本 execution 钉住的 {self.snapshot_id} 不符",
            )
        inner = _inner_spec(spec)
        return DynamicTableDraft(
            self,
            node_id=node,
            table=_table_name(spec, node),
            spec=inner,
            producer_step=step,
            snapshot_id=snap,
        )

    def _hold(self, draft: DynamicTableDraft, completion: Completion) -> None:
        self._pending[draft.node_id] = draft
        self._pending_completion[draft.node_id] = completion

    def complete(self, node_id: str, completion: Any = None) -> DynamicTableHandle:
        """补上完成证据：``COMPLETE``/EOF 齐了才转 ready 并建索引绑槽位。"""
        node = str(node_id or "")
        if self._released:
            raise DynamicTableUnavailable(
                KIND_RELEASED, f"execution {self.execution_id} 已结束：不再物化"
            )
        draft = self._pending.get(node)
        if draft is None:
            raise DynamicTableUnavailable(
                KIND_PENDING, f"动态表 {node} 没有待完成的草稿：不能凭空 ready"
            )
        parsed = _completion(completion)
        if not parsed.ready:
            self._pending_completion[node] = parsed
            raise DynamicTableUnavailable(
                KIND_PENDING,
                f"动态表 {node} 上游仍未完整（pending={list(parsed.pending)}，"
                f"eof_confirmed={parsed.eof_confirmed}）：半成品不 ready、不查",
            )
        return self._finalise(draft, parsed)

    def _finalise(self, draft: DynamicTableDraft, completion: Completion) -> DynamicTableHandle:
        if draft._columns is None:
            raise DynamicTableUnavailable(
                KIND_INCOMPLETE, f"动态表 {draft.node_id} 没有列名/行数据：不能建表"
            )
        if not completion.ready:  # pragma: no cover - 防御
            raise DynamicTableUnavailable(KIND_PENDING, "完成清单不完整")
        try:
            specs = vtable_index.index_specs(draft.spec)
        except vtable_index.VTableIndexError as exc:
            raise DynamicTableUnavailable(
                KIND_SPEC_INVALID, f"动态表 {draft.node_id} 索引规格不合法：{exc}"
            ) from exc
        columns = list(draft._columns)
        try:
            table, prepared = vtable_index.build_table(columns, draft._rows, specs)
        except vtable_index.VTableIndexError as exc:
            raise DynamicTableUnavailable(
                KIND_BUILD_FAILED, f"动态表 {draft.node_id} 建表失败：{exc}"
            ) from exc
        if prepared:
            # prepared 项不含表名；补上后一次 prepare 绑齐全部槽位（顺序即证据）。
            bound = dcg.prepare(
                [dict(item, table=draft.table_name) for item in prepared],
                {draft.table_name: table},
            )
            table = bound[draft.table_name]
        evidence = _index_evidence(prepared)
        identity = DynamicIdentity(
            execution_id=self.execution_id,
            producer_step=draft.producer_step,
            snapshot_id=draft.snapshot_id,
            schema_sha256=_digest(
                {"columns": columns, "pk_index": draft.spec, "index_specs": specs}
            ),
            payload_sha256=_digest(
                {"columns": columns, "rows": [_row_canonical(r, columns) for r in draft._rows]}
            ),
            row_count=len(draft._rows),
            index_evidence=tuple(evidence),
        )
        handle = DynamicTableHandle(
            table=table,
            table_name=draft.table_name,
            node_id=draft.node_id,
            identity=identity,
            prepared=prepared,
            columns=tuple(columns),
        )
        self._pending.pop(draft.node_id, None)
        self._pending_completion.pop(draft.node_id, None)
        self._ready[draft.node_id] = handle
        return handle

    # ---- 查询 -----------------------------------------------------------
    def handle(self, node_id: str) -> DynamicTableHandle:
        if self._released:
            raise DynamicTableUnavailable(
                KIND_RELEASED, f"execution {self.execution_id} 已结束：动态表不可用"
            )
        node = str(node_id or "")
        if node in self._quarantine:
            raise DynamicTableUnavailable(
                KIND_RESIDUE, f"动态表 {node} 有崩溃残留：拒绝查询（{self._quarantine[node]}）"
            )
        handle = self._ready.get(node)
        if handle is not None:
            return handle
        if node in self._pending:
            raise DynamicTableUnavailable(
                KIND_PENDING, f"动态表 {node} 尚未完整（半成品）：不查，不补 NULL"
            )
        raise DynamicTableUnavailable(
            KIND_ABSENT, f"execution {self.execution_id} 没有动态表 {node}"
        )

    def lookup(
        self,
        base: Any,
        table: Any,
        key: Any,
        *,
        index_id: str | None = None,
        snapshot_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """动态维表查询入口：``base`` 是 vtable 节点 id，``table`` 是表名或 ``表#索引``。"""
        handle = self.handle(str(base or ""))
        snap = str(snapshot_id) if snapshot_id else None
        if snap and snap != handle.snapshot_id:
            raise DynamicTableUnavailable(
                KIND_SNAPSHOT_MISMATCH,
                f"动态表 {handle.node_id} 的快照 {handle.snapshot_id} 与本次调用钉住的 {snap} 不符："
                "同一调用不换快照",
            )
        name = str(table or "")
        qualifier = ""
        if "#" in name:
            name, qualifier = name.split("#", 1)
        if name and name != handle.table_name:
            raise DynamicTableUnavailable(
                KIND_ABSENT,
                f"动态表 {handle.node_id} 的表名是 {handle.table_name!r}，本次要查 {name!r}",
            )
        return handle.query(key, index_id=qualifier or index_id)

    # ---- 重启残留 -------------------------------------------------------
    def load_residue(self, records: Iterable[Mapping[str, Any]]) -> "ResidueReport":
        """重启后核对残留记录：只认可证完成的；其余丢弃并隔离（策略见 ``RESIDUE_POLICY``）。"""
        clean: list[str] = []
        discarded: list[str] = []
        rejected: list[str] = []
        reasons: dict[str, str] = {}
        for record in records or ():
            if not isinstance(record, Mapping):
                raise DynamicTableUnavailable(KIND_SPEC_INVALID, "残留记录必须是映射")
            node = str(record.get("node_id") or "")
            if not node:
                raise DynamicTableUnavailable(KIND_SPEC_INVALID, "残留记录缺少 node_id")
            execution = str(record.get("execution_id") or "")
            if execution and execution != self.execution_id:
                rejected.append(node)
                reasons[node] = (
                    f"执行不匹配：记录属于 {execution}，本 execution 是 {self.execution_id}"
                )
                self._quarantine[node] = reasons[node]
                continue
            state = str(record.get("state") or "")
            completion = _completion(record.get("completion"))
            row_count = record.get("row_count")
            complete = (
                state == STATE_READY
                and completion.ready
                and isinstance(row_count, int)
                and row_count >= 0
            )
            if complete:
                clean.append(node)
                continue
            discarded.append(node)
            if state != STATE_READY:
                reasons[node] = f"半成品残留（state={state or '缺失'}）：不复活"
            elif not completion.ready:
                reasons[node] = "完成清单不完整（EOF 未确认或有 pending）：不复活"
            else:
                reasons[node] = "行数不可核：无法证明与上次同一完整内容"
            self._quarantine[node] = reasons[node]
        self.quarantined = dict(self._quarantine)
        return ResidueReport(
            clean=tuple(clean),
            discarded=tuple(discarded),
            rejected=tuple(rejected),
            reasons=dict(reasons),
        )

    def purge_residue(self, node_id: str | None = None) -> tuple[str, ...]:
        """清理残留并解除隔离（显式动作；不做自动复活）。"""
        if node_id is None:
            removed = tuple(self._quarantine)
            self._quarantine.clear()
        else:
            node = str(node_id)
            removed = (node,) if self._quarantine.pop(node, None) is not None else ()
        self.quarantined = dict(self._quarantine)
        return removed


@dataclass(frozen=True)
class ResidueReport:
    clean: tuple[str, ...]
    discarded: tuple[str, ...]
    rejected: tuple[str, ...]
    reasons: dict[str, str]


def _completion(value: Any) -> Completion:
    if isinstance(value, Completion):
        return value
    if isinstance(value, Mapping):
        return Completion.from_checkpoint(value)
    if isinstance(value, str):
        return Completion.from_state(value)
    if value is None:
        return Completion(eof_confirmed=False)
    raise DynamicTableUnavailable(
        KIND_INCOMPLETE, "完成证据必须是 Completion / checkpoint 映射 / 状态串"
    )


def _row_canonical(row: Any, columns: Sequence[str]) -> Any:
    """行摘要用的规范形态：dict 行按列序取值，列表行按列名配列。"""
    if isinstance(row, Mapping):
        return [row.get(name) for name in columns]
    if isinstance(row, (list, tuple)):
        return list(row)
    raise DynamicTableUnavailable(
        KIND_SPEC_INVALID, "动态表的行必须是映射或与列名等长的序列"
    )