"""step 计划的文件载体与调度侧 SQL 助手（worker/scheduler 入口共用）。

为什么计划走文件而不是库表：现有迁移里只有源侧的 `dfc_source_plan`，transform 的
算子链（冻结产物）与 sink 的写回计划都没有对应的计划表（我逐表核对过
`dfc_stage_node_reservation`/`dfc_source_plan`/`dfc_transform_*`/`dfc_edge_*`/
`dfc_sink_effect`，没有一处能存整条 step 计划）。在没有新迁移的前提下，`dfc-sched`
派工时能写的只有 `dfc_exec_step` 的状态位与租约，计划本体只能由构建产物目录落到磁盘，
worker 父进程按目录取件。这是**明确的偏差**，已列入「需要 Lead 处理」。

编排三条纪律（§6.2）：
- 派工是**条件 UPDATE**：只有 `status='pending'` 且没有 owner 才能被认领，杜绝双分派。
- 过期回收写 `lost` 而不是删行，并把执行标成 `recovery_state='checking'`。
- 每次授租（`lease_pending_steps`）都 `epoch = epoch + 1`：同一 step 的每一次新租约
  拿到唯一递增的代次，旧代次的计划文件、IPC 收据与状态写入一律被 fence（§6.2/§6.3）。
  代次在授租时推进而不是回收时推进——`lost` 是终态式状态的旁路标记，生产代码里没有
  `lost → pending` 的转移，把递增挂在回收上就永远不会有人执行到。
- 所有状态写入都带 `rev = rev + 1`，与 `dfc/services/exec` 的乐观锁约定一致。
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import tempfile
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any, Mapping, Sequence

from psycopg.types.json import Jsonb

from dfc.common import timeutil
from dfc.common.errors import ApiError
from dfc.runtime import ports as runtime_ports
from dfc.runtime.step.plan import SinkPlan, SourcePlan, StepPlan, TransformPlan

log = logging.getLogger(__name__)

PLAN_FORMAT = "dfc.step_plan.v1"
PLAN_SUFFIX = ".json"


class PlanError(RuntimeError):
    """计划文件不可用；`kind` 给结构化事件用。"""

    def __init__(self, kind: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind
        self.message = message


# --------------------------------------------------------------------------
# 计划文件
# --------------------------------------------------------------------------
def _identity_for_disk(identity: dict[str, Any]) -> dict[str, Any]:
    """落盘用的身份副本：去口令、补 `ds_id`。

    §3.4.1：凭据不落库、不落日志。计划文件是普通文件（0600 只是纵深防御），
    复核实证过 `data/plans/node_*/done/*.json` 里 `source.source_identity.secret`
    是明文口令。所以口令不写盘，只写 `ds_id` 作回解线索：worker 父进程在拉起
    子进程前用 keyring 现解（`placement.attach_credentials`），子进程仍然只从
    IPC 拿计划（§2.2 子进程不连元数据库）。
    """
    clean = {key: value for key, value in identity.items() if key != "secret"}
    ds = clean.get("ds")
    ds_id = str(clean.get("ds_id") or (ds.get("id") if isinstance(ds, dict) else "") or "")
    if ds_id:
        clean["ds_id"] = ds_id
    return clean


def plan_to_json(plan: StepPlan) -> dict[str, Any]:
    """`StepPlan` → JSON（**不含口令**，只留 `ds_id`，见 `_identity_for_disk`）。"""
    payload: dict[str, Any] = {
        "format": PLAN_FORMAT,
        "execution_id": plan.execution_id,
        "step_id": plan.step_id,
        "name": plan.name,
        "epoch": plan.epoch,
        "attempt": plan.attempt,
        "partition_id": plan.partition_id,
        "trace_id": plan.trace_id,
        "worker": plan.worker,
        # 父进程是否已为本步骤准备过资源输入清单。子进程据此决定「没有清单」是空输入
        # 还是失败（D-160 残留洞 2）。旧计划没有这个键 → `plan_from_dict` 取 False。
        "expect_inputs": bool(getattr(plan, "expect_inputs", False)),
        # 父进程落盘时绑定下来的证据令牌（设计 §3.2.5 第 5/6 步）：子进程打开资源输入时
        # 逐项与清单比对，失配 fail-closed，不允许读到切换后的另一个版本。
        "input_resource_set_id": str(getattr(plan, "input_resource_set_id", "") or ""),
        "input_manifest_sha256": str(getattr(plan, "input_manifest_sha256", "") or ""),
        "input_identity": str(getattr(plan, "input_identity", "") or ""),
        # 清单/产物目录也随计划下发：父进程写、子进程读，跨主机时两侧默认目录不同。
        "input_manifest_dir": str(getattr(plan, "input_manifest_dir", "") or ""),
    }
    upstream = getattr(plan, "upstream", None)
    if upstream is not None:
        payload["upstream"] = dict(upstream)
    # 冻结执行上下文随计划下发：子进程只复用，不重新生成（设计 `:712`）。
    eval_context = getattr(plan, "eval_context", None)
    if isinstance(eval_context, dict) and eval_context:
        payload["eval_context"] = dict(eval_context)
    # R11：本步已声明的输出边随计划下发。子进程只能往这里列的 subject 发块，不会因为
    # 「下游是谁」临时多算一条边（`worker/placement.py::declared_output_edges`）。
    output_edges = getattr(plan, "output_edges", None)
    if output_edges:
        payload["output_edges"] = [str(edge) for edge in output_edges]
    # 冻结的 lookup 绑定随计划下发：每项精确 `{version_id, resource_id, base, table}`。
    # 运行期只读、只核验，不从 current/latest 重解引用；旧形态（仅版本号、`version`/
    # `resource` 别名、二元组）在序列化这一步就拒，不静默降级成缺键的绑定
    # （设计 `数织云DFC架构设计.md:320`「lookup生产接线裁决（2026-12-07）」）。
    pins = getattr(plan, "lookup_pins", None)
    if pins:
        payload["lookup_pins"] = lookup_pins_from_raw(pins)
    if plan.source is not None:
        payload["source"] = {
            "plan_id": plan.source.plan_id,
            "source_identity": _identity_for_disk(plan.source.source_identity),
            "read_spec": dict(plan.source.read_spec),
            "source_version": dict(plan.source.source_version),
            "manifest": plan.source.manifest,
            "format_version": plan.source.format_version,
            "encoding_version": plan.source.encoding_version,
            "plan_hash": plan.source.plan_hash,
        }
    if plan.transform is not None:
        payload["transform"] = {
            "operators": list(plan.transform.operators),
            # 写 `{"fields": [...]}` 而不是裸列表：`plan_from_dict` 用 `dict(...)` 还原，
            # 裸列表会在那里炸；两种形状 `TransformPlan.schema_fields()` 都认。
            "input_schema": {"fields": plan.transform.schema_fields()},
        }
    if plan.sink is not None:
        payload["sink"] = {
            "target_identity": _identity_for_disk(plan.sink.target_identity),
            "write_spec": dict(plan.sink.write_spec),
            "idempotency": dict(plan.sink.idempotency),
        }
    return payload


def plan_from_dict(raw: dict[str, Any]) -> StepPlan:
    """JSON → `StepPlan`；格式号不符直接拒（不同版本的计划不能被旧进程猜着跑）。"""
    if not isinstance(raw, dict):
        raise PlanError("bad_plan", "计划必须是 JSON 对象")
    fmt = str(raw.get("format") or "")
    if fmt and fmt != PLAN_FORMAT:
        raise PlanError("bad_plan", f"计划格式号不认识：{fmt!r}，期望 {PLAN_FORMAT}")
    execution_id = str(raw.get("execution_id") or "").strip()
    step_id = str(raw.get("step_id") or "").strip()
    if not execution_id or not step_id:
        raise PlanError("bad_plan", "计划缺少 execution_id 或 step_id")
    source = raw.get("source")
    transform = raw.get("transform")
    sink = raw.get("sink")
    if source is None and sink is None and transform is None:
        raise PlanError("bad_plan", f"计划 {execution_id}/{step_id} 三段全空，没有可做的事")
    return StepPlan(
        execution_id=execution_id,
        step_id=step_id,
        name=str(raw.get("name") or ""),
        epoch=int(raw.get("epoch") or 0),
        attempt=max(1, int(raw.get("attempt") or 1)),
        partition_id=str(raw.get("partition_id") or "__single__"),
        trace_id=str(raw.get("trace_id") or ""),
        worker=str(raw.get("worker") or ""),
        expect_inputs=bool(raw.get("expect_inputs")),
        input_resource_set_id=str(raw.get("input_resource_set_id") or ""),
        input_manifest_sha256=str(raw.get("input_manifest_sha256") or ""),
        input_identity=str(raw.get("input_identity") or ""),
        input_manifest_dir=str(raw.get("input_manifest_dir") or ""),
        upstream=(dict(raw.get("upstream")) if isinstance(raw.get("upstream"), dict) else None),
        eval_context=(
            dict(raw.get("eval_context")) if isinstance(raw.get("eval_context"), dict) else None
        ),
        # 旧计划没有这个键 → 空列表 = 不发布（老 worker 视角下行为不变，R11）。
        output_edges=[str(edge) for edge in (raw.get("output_edges") or [])],
        # 冻结 lookup 绑定（每项精确四键）：旧计划没有这个键 → {}，行为不变；形状不符
        # （只给版本号、`version`/`resource` 别名、二元组）当场拒，不猜着跑。
        lookup_pins=lookup_pins_from_raw(
            raw.get("lookup_pins"), where=f"计划 {execution_id}/{step_id} 的 lookup_pins"
        ),
        source=(
            SourcePlan(
                execution_id=execution_id,
                step_id=step_id,
                plan_id=str(source.get("plan_id") or ""),
                source_identity=dict(source.get("source_identity") or {}),
                read_spec=dict(source.get("read_spec") or {}),
                source_version=dict(source.get("source_version") or {}),
                manifest=source.get("manifest"),
                plan_hash=str(source.get("plan_hash") or ""),
            )
            if isinstance(source, dict)
            else None
        ),
        transform=(
            TransformPlan(
                execution_id=execution_id,
                step_id=step_id,
                operators=list(transform.get("operators") or []),
                input_schema=dict(transform.get("input_schema") or {}),
                partition_id=str(raw.get("partition_id") or "__single__"),
                attempt=max(1, int(raw.get("attempt") or 1)),
                epoch=int(raw.get("epoch") or 0),
                trace_id=str(raw.get("trace_id") or ""),
            )
            if isinstance(transform, dict)
            else None
        ),
        sink=(
            SinkPlan(
                execution_id=execution_id,
                step_id=step_id,
                partition_id=str(raw.get("partition_id") or "__single__"),
                target_identity=dict(sink.get("target_identity") or {}),
                write_spec=dict(sink.get("write_spec") or {}),
                idempotency=dict(sink.get("idempotency") or {}),
                attempt=max(1, int(raw.get("attempt") or 1)),
                epoch=int(raw.get("epoch") or 0),
            )
            if isinstance(sink, dict)
            else None
        ),
    )


def _plan_mode_check_applies() -> bool:
    """这个宿主上是否需要按 POSIX 权限位检查计划文件（Windows 没有权限位）。"""
    return os.name == "posix"


def _posix_mode_bits_enforced(directory: Path) -> bool:
    """同目录探针：这个文件系统到底认不认 POSIX 权限位。

    `/mnt/c`（drvfs）、CIFS、vboxsf 这类挂载恒报 `0o777` 且 `chmod` 无效：在它们上面坚持
    0600 等于把「Windows 侧调度器写计划、WSL 侧执行机读计划」这种跨系统部署整体判死
    （每一个计划都被判 insecure 并归档，step 永不 ack，执行只能在心跳超时后收尾成 lost）。
    探测失败按「认权限位」处理，保持 fail-closed：宁可在真 POSIX 上拒绝，也不放宽判据。
    """
    probe = None
    try:
        fd, name = tempfile.mkstemp(prefix=".plan-mode-", dir=str(directory))
        probe = Path(name)
        os.close(fd)
        os.chmod(probe, 0o600)
        return (probe.stat().st_mode & 0o777) == 0o600
    except OSError:
        return True
    finally:
        if probe is not None:
            try:
                probe.unlink()
            except OSError:
                pass


def load_plan(path: Path | str) -> StepPlan:
    """读一个计划文件。

    §3.4.1：凭据不能落库、不能进日志。计划文件里**已经没有口令**（`plan_to_json`
    只写 `ds_id`，口令由 worker 父进程用 keyring 现解，见 `_identity_for_disk`），
    这里仍然检查文件权限：POSIX 上要求 owner-only（`0o600`），不满足就拒绝读——
    计划内容（读配置、血缘、表名）本身也不该让别的用户看见，且这是凭据不落盘的
    第二道防线。判据是**文件系统能力**而不是进程平台：Windows 卷（`/mnt/c` 这类
    drvfs 挂载）上没有可用的 POSIX 权限位，Linux 进程读它时跳过该检查并由本函数记一条
    info；真 POSIX 文件系统上仍然 fail-closed。
    """
    file_path = Path(path)
    if not file_path.is_file():
        raise PlanError("missing", f"计划文件不存在：{file_path}")
    if _plan_mode_check_applies():
        mode = file_path.stat().st_mode & 0o777
        if mode & 0o077:
            if _posix_mode_bits_enforced(file_path.parent):
                raise PlanError(
                    "insecure",
                    f"计划文件 {file_path} 权限过宽（{oct(mode)}），计划文件必须 0600",
                )
            log.info(
                "计划文件所在文件系统不支持 POSIX 权限位，跳过 0600 检查：%s（mode=%s）",
                file_path,
                oct(mode),
            )
    try:
        raw = json.loads(file_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise PlanError("bad_plan", f"计划文件不是合法 JSON：{file_path}：{exc}") from exc
    return plan_from_dict(raw)


def _inputs_expected(plan: StepPlan) -> bool:
    """本步骤的父进程侧资源输入清单是否已经落盘（`expect_inputs` 的盖章依据）。

    只看「清单文件是否存在」，不看文件名猜内容：清单由
    `dfc/runtime/resources/execution_inputs.py::ensure_lease_inputs` 在派工后、编排前写好，
    写成功（含「这步没有资源输入」也在清单里显式记一条空清单）才可能为真。父进程准备失败
    时该步骤已被判失败、不会再走到这里落计划（见 `lease_pending_steps`）。
    """
    from dfc.runtime.resources import execution_inputs

    try:
        path = execution_inputs.manifest_path(
            execution_id=plan.execution_id,
            step_id=plan.step_id,
            attempt=plan.attempt,
            epoch=plan.epoch,
        )
    except OSError:  # 目录建不出来：当作没有清单，交给子进程的空输入/失败判定
        return False
    return os.path.exists(path)


def _stamp_input_tokens(plan: StepPlan) -> None:
    """把**已落盘清单**的绑定事实盖进计划（证据令牌，设计 §3.2.5 第 5/6 步）。

    为什么由父进程盖章而不是子进程自己读：令牌必须来自「派发时父进程实际看到的那一份
    清单」。子进程据此在 `open_step_inputs` 里逐项比对（execution/step/attempt/epoch、
    resource_set_id、manifest_sha256、input_identity），任何不符都 fail-closed——宁可本步
    失败，也不能读到切换后的另一个版本（A18 fencing）。

    清单读不到或坏：**不猜**绑定，三项留空。不要在这里抛错：清单兜底判定属于
    `open_step_inputs`（`expect_inputs` 已经由 `write_plan` 盖过章），在这里抛会把
    「清单坏了」错报成「计划写不出来」。
    """
    from dfc.runtime.resources import execution_inputs
    from dfc.runtime.step.plan import TRANSFORM_INPUT_IDENTITY

    try:
        path = execution_inputs.manifest_path(
            execution_id=plan.execution_id,
            step_id=plan.step_id,
            attempt=plan.attempt,
            epoch=plan.epoch,
        )
        # 记下父进程实际找过的目录：子进程（可能在另一台机器上）必须能在同一目录找到
        # 清单与产物，不能各按各的本机默认目录去猜。
        plan.input_manifest_dir = os.path.dirname(path)
        if not os.path.exists(path):
            return
        manifest = execution_inputs.StepInputManifest.load(path)
    except (OSError, ApiError):
        return
    plan.input_resource_set_id = str(getattr(manifest, "resource_set_id", "") or "")
    plan.input_manifest_sha256 = str(getattr(manifest, "manifest_sha256", "") or "")
    if plan.input_manifest_sha256:
        plan.input_identity = f"{TRANSFORM_INPUT_IDENTITY}:{plan.input_manifest_sha256}"


def write_plan(path: Path | str, plan: StepPlan) -> Path:
    """写计划文件（POSIX 上落盘即 0600）。

    落盘时给 `expect_inputs` 与三个输入证据令牌盖章：清单已存在 → 计划里记 True 并抄下
    清单的绑定事实，子进程据此在清单读不到时直接失败（D-160 残留洞 2）、在令牌不符时
    失败而不是读旧版本（A18）。编排侧（`placement.place_step`）不做这个判断，避免把
    「清单还没写」和「清单丢了」两种状态混在一起。
    """
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    if not getattr(plan, "expect_inputs", False):
        plan.expect_inputs = _inputs_expected(plan)
    _stamp_input_tokens(plan)
    temporary = target.with_suffix(target.suffix + ".tmp")
    temporary.write_text(
        json.dumps(plan_to_json(plan), ensure_ascii=False, indent=2), encoding="utf-8"
    )
    if os.name == "posix":
        os.chmod(temporary, 0o600)
    os.replace(temporary, target)
    return target


def discover_plans(directory: Path | str, *, limit: int = 32) -> list[Path]:
    """列目录里待跑的计划（跳过 `done/`、`failed/` 与临时文件），**上游步骤排在前面**。

    为什么不能只按文件名排：worker 一次只跑一个 step（`dfc/cli/worker.py::_drain` 串行），
    而文件名是 `<execution>__<step>__<attempt>.json`，排序键退化成了 step id 的字典序
    （`s_mdl` < `s_read`）。于是同一次派工写下来的整条链会按字母序被逐个拉起：transform/
    sink 先起、src 后起，下游在 `read_frozen_inputs` 里撞上「上游还没有冻结块（A05）」而
    fail-closed——一条本该流水的链每次都死在第一块上。架构 §6.2 要求的是「预留可以整段给，
    但内部各 step 按首 DATA/EOF 条件**逐个**启动」，串行 worker 里能表达「逐个」的唯一方式
    就是**按拓扑序取件**：先把源跑完（它冻结出 DATA+EOF 并提交终态），再让下游启动。
    """
    root = Path(directory)
    if not root.is_dir():
        return []
    found = [item for item in sorted(root.iterdir()) if item.is_file() and item.suffix == PLAN_SUFFIX]
    return _upstream_first(found)[: max(1, int(limit))]


def _plan_rank(path: Path) -> tuple[str, str, str, int] | None:
    """只读计划头里的 `(execution_id, step_id, upstream_step_id, 阶段等级)`。

    「阶段等级」是计划内容自带的、不依赖库表的依赖提示：带 `source` 段的 step 是源
    （A05 规定源不得读冻结块，因此它没有上游），只有 `transform` 的是中间计算，带
    `sink` 的是写回——三者天然构成 source → transform → sink 的先后。`upstream.step_id`
    是更精确的显式依赖（`StepPlan.upstream`），编排侧写了就用它。

    容错是刻意的：这里是「取件顺序」的提示，不是校验点。计划文件损坏时保持原顺序，
    让随后的 `load_plan` 按它自己的规则判 rejected，行为与改动前一致。
    """
    try:
        with path.open("r", encoding="utf-8") as fh:
            raw = json.load(fh)
    except Exception:  # noqa: BLE001 - 顺序提示读不出来不该影响取件
        return None
    if not isinstance(raw, dict):
        return None
    upstream = raw.get("upstream")
    upstream_step = upstream.get("step_id") if isinstance(upstream, dict) else ""
    if isinstance(raw.get("source"), dict):
        tier = 0
    elif isinstance(raw.get("sink"), dict):
        tier = 2
    elif isinstance(raw.get("transform"), dict):
        tier = 1
    else:
        tier = 1
    return (
        str(raw.get("execution_id") or ""),
        str(raw.get("step_id") or ""),
        str(upstream_step or ""),
        tier,
    )


def _upstream_first(paths: list[Path]) -> list[Path]:
    """稳定的拓扑排序：同一执行内，被依赖的 step 一定排在依赖它的 step 之前。

    两级判据：①显式依赖 `upstream.step_id`（逐级回溯到根，A→B→C 的长链也排对）；
    ②阶段等级与文件名（源 → transform → sink）。跨执行互不影响，读不出头的文件按原位置保留。
    """
    if len(paths) < 2:
        return list(paths)
    headers = {path: _plan_rank(path) for path in paths}
    #: execution_id → step_id → 直接的 upstream step_id（只覆盖本批）
    graph: dict[str, dict[str, str]] = {}
    for header in headers.values():
        if header is not None:
            execution_id, step_id, upstream_step, _tier = header
            graph.setdefault(execution_id, {})[step_id or ""] = upstream_step
    #: 先按「阶段等级 + 文件名」排一次，作为无显式依赖时的稳定次序
    remaining = sorted(
        paths,
        key=lambda item: (
            headers[item][3] if headers.get(item) is not None else 1,
            item.name,
        ),
    )
    ordered: list[Path] = []

    def _blocked(path: Path) -> bool:
        header = headers.get(path)
        if header is None:
            return False
        execution_id, _step_id, upstream_step, _tier = header
        pending_steps = {
            other_header[1]
            for other, other_header in headers.items()
            if other is not path
            and other_header is not None
            and other_header[0] == execution_id
            and other in remaining
        }
        chained = graph.get(execution_id, {})
        seen: set[str] = set()
        step = upstream_step
        while step and step not in seen:
            if step in pending_steps:
                return True
            seen.add(step)
            step = chained.get(step, "")
        return False

    while remaining:
        picked = None
        for path in remaining:
            if not _blocked(path):
                picked = path
                break
        if picked is None:  # 环路：保持原顺序，交给 load_plan 判
            ordered.extend(remaining)
            break
        ordered.append(picked)
        remaining.remove(picked)
    return ordered


def archive_plan(path: Path | str, directory: Path | str, *, ok: bool) -> Path:
    """跑完的计划挪进 `done/` 或 `failed/`，避免同一份计划被反复拾取。"""
    source = Path(path)
    bucket = Path(directory) / ("done" if ok else "failed")
    bucket.mkdir(parents=True, exist_ok=True)
    target = bucket / source.name
    if target.exists():
        target = bucket / f"{source.stem}.{timeutil.fmt().replace(':', '').replace(' ', '-')}{source.suffix}"
    shutil.move(str(source), str(target))
    return target


# --------------------------------------------------------------------------
# 调度侧 SQL
# --------------------------------------------------------------------------
RECLAIM_REASON_TEMPLATE = "租约过期（epoch={epoch}，owner={owner}），按 §6.2 标 lost 待重派"
#: 编排失败到上限时的兜底原因（`fail_step_plan`），让阶段能终结、预留能归还。
PLAN_FAILED_REASON_TEMPLATE = "步骤计划编排连续失败，达到上限后判失败（受控撤销，见 §7.4）"


@dataclass(frozen=True)
class StepPointer:
    """被调度动作命中的 step（只带定位与代际，不带计划本体）。"""

    execution_id: str
    step_id: str
    epoch: int
    owner_instance_id: str | None = None
    #: 这次租约是该 step 的第几次领取（`dfc_exec_step.attempt`，领取时 `+1`）。
    #: 只用于「编排失败不能无限重试」的判定：一次次编排失败会把阶段预留永久挂在节点上，
    #: 配额从此再也不释放（设计 §7.4 只允许「原阶段终结、受控撤销」后释放），所以必须有界。
    attempt: int = 0

    def to_json(self) -> dict[str, Any]:
        return {
            "execution_id": self.execution_id,
            "step_id": self.step_id,
            "epoch": self.epoch,
            "owner_instance_id": self.owner_instance_id,
            "attempt": self.attempt,
        }


async def reclaim_expired_steps(
    db: Any, *, limit: int = 50, now: Any = None
) -> list[StepPointer]:
    """把租约过期的 leased/running step 标成 `lost`（§6.2 LOST 重派的前置）。

    只动「执行还没终结」的那些：执行已经 failed/stopped 时 step 留着原状态便于取证。

    R14：回收的同一个 UPDATE 里推进 `epoch`。原来只在重派（`lease_pending_steps`）时
    才 `epoch + 1`，于是「已判 lost、还没被重派」的窗口里，旧子进程拿着同一代次还能
    继续写账本/续活。回收即换代，让旧写从判 lost 那一刻起就作废（重派会再 +1，
    单调跳号无害：代次只用于相等比较）。
    """
    import psycopg
    from psycopg.types.json import Jsonb

    moment = now or timeutil.now()
    async with db.transaction() as conn:
        rows = await (
            await conn.execute(
                "WITH picked AS ("
                "  SELECT s.execution_id, s.step_id FROM dfc_exec_step s"
                "    JOIN dfc_execution e ON e.id = s.execution_id"
                "   WHERE s.status IN ('leased', 'running')"
                "     AND s.lease_expire IS NOT NULL AND s.lease_expire < %s"
                "     AND e.status IN ('queued', 'running')"
                "   ORDER BY s.lease_expire LIMIT %s"
                "   FOR UPDATE OF s SKIP LOCKED)"
                " UPDATE dfc_exec_step t"
                "    SET status = 'lost',"
                "        epoch = t.epoch + 1,"
                "        fail_reason = COALESCE(t.fail_reason, %s),"
                "        finished_at = %s, rev = t.rev + 1"
                "   FROM picked p"
                "  WHERE t.execution_id = p.execution_id AND t.step_id = p.step_id"
                " RETURNING t.execution_id, t.step_id, t.epoch, t.owner_instance_id, t.attempt",
                (moment, int(limit), RECLAIM_REASON_TEMPLATE, moment),
            )
        ).fetchall()
        pointers = [
            StepPointer(
                execution_id=str(row["execution_id"]),
                step_id=str(row["step_id"]),
                epoch=int(row["epoch"] or 0),
                owner_instance_id=row["owner_instance_id"],
                attempt=int(row["attempt"] or 0),
            )
            for row in rows
        ]
        for pointer in pointers:
            reason = RECLAIM_REASON_TEMPLATE.format(
                epoch=pointer.epoch, owner=pointer.owner_instance_id or "-"
            )
            await conn.execute(
                "UPDATE dfc_exec_step SET fail_reason = %s"
                " WHERE execution_id = %s AND step_id = %s AND fail_reason LIKE '%%租约过期%%'",
                (reason, pointer.execution_id, pointer.step_id),
            )
            await conn.execute(
                "UPDATE dfc_execution SET recovery_state = 'checking', recovery_reason = %s,"
                "       finalized_at = NULL, rev = rev + 1"
                " WHERE id = %s AND recovery_state NOT IN ('blocked_unknown', 'unrecoverable')",
                (f"step {pointer.step_id} 租约过期（epoch {pointer.epoch}）", pointer.execution_id),
            )
        return pointers


async def pick_node(
    db: Any, conn: Any, *, ports: runtime_ports.RuntimePorts
) -> dict[str, Any] | None:
    """§6.2.5 最小可用放置：只挑在线且还有槽位的节点，最闲的优先。

    **不再作为配额授权依据。** 设计 §7.4（:1439-1445）把配额权威定为「未释放的阶段节点
    预留账」`dfc_stage_node_reservation`；`running` 只是「正在跑的 step 数」这个展示快照
    （派工时 `+n`、终态时 `-1`、每轮由 `sync_node_running` 重算），它看不见「已授租但 step
    还没领」的占位，也扛不住加减漂移。配额准入请走
    `dfc.runtime.worker.reservation.pick_node_for_stage` + `reserve_stage`。
    本函数保留给「没有冻结发布快照、切不出阶段」的**回退路径**
    （`dfc/cli/scheduler.py::_tick` 找不到可授租的阶段时用它），以及既有测试场景。

    节点状态词表来自 `dfc/store/migrations/0002_node.sql:9`：`pending|online|lost|draining`。
    只有 `online` 能接活——`pending` 还没报到、`lost` 样本过期、`draining` 正在下线
    （§2.2：成功样本超过 180 秒即 `unknown`，接管不能拿旧样本当在线证明）。

    **隔离门禁**（D-035）：节点上只要还有「已撤销但隔离未确认」的身份，就不得接新任务
    （《部署与运维》§1.1；契约 :1637「pending/unknown 均禁止相关新任务，PG revoked 不等于
    数据面隔离」）。谓词来自 `dfc.services.node.identity.isolation_block_sql`，与
    `pick_node_for_stage`/`reserve_stage`/`lease_pending_steps` 共用同一份定义。
    """
    row = await (
        await conn.execute(
            "SELECT id, quota, running FROM dfc_node"
            " WHERE status = 'online' AND quota > 0 AND running < quota"
            "   AND NOT "
            + ports.identity.isolation_block_sql("dfc_node.id")
            + " ORDER BY running ASC, id ASC LIMIT 1"
        )
    ).fetchone()
    return dict(row) if row else None


async def lease_pending_steps(
    db: Any,
    *,
    ports: runtime_ports.RuntimePorts,
    node_id: str,
    limit: int = 20,
    lease_seconds: int = 120,
    now: Any = None,
    lease_until: Any = None,
    reservation_id: str | None = None,
    execution_id: str | None = None,
    step_ids: Sequence[str] | None = None,
) -> list[StepPointer]:
    """把 pending step 派给一个节点（条件 UPDATE 防双分派，§6.2 不允许双分派）。

    `reservation_id`：把租约挂到阶段预留上（设计 §7.4 :1443「执行步骤租约引用阶段预留」）。
    **这里不扣槽位**——槽位在 `reservation.reserve_stage` 授租时已经按整阶段扣过了，领 step
    只是引用。传 None 时保持旧行为（`reservation_id = COALESCE(%s, t.reservation_id)` 不会
    清掉既有引用）。

    `execution_id` / `step_ids`：可选的收窄条件，给「只领这个阶段的 pending step」用；
    都不传时行为与旧版一致（任意执行的 pending step 都能领）。

    末尾的 `running + n` 只是**派生展示值**（「该节点正在跑的 step 数」），不是配额权威，
    漂移由 `sync_node_running` 每轮对账修正。

    **心跳策略快照**（架构 :3696「授租时原子写入完整快照；无快照不能授租」，:1054-1063
    「任务父进程在授租回执中取得固定周期」「设置更新只用于新租约，不能追溯缩短」）：

    - 节点侧：该节点必须有可用的在线周期快照（`dfc_node.heartbeat_policy`）。没有或
      结构不合法时不授租——`online` 但无快照的节点按「无快照不可调度」处理；
    - 节点侧隔离（D-035）：`identity.isolation_block_reason` 非空（该节点存在「已撤销但
      隔离未确认」的身份）时不授租——PG `state='revoked'` 不等于数据面隔离（契约 :1637）；
    - 步骤侧：用**当前**设置冻结本次租约的六键写进 `dfc_exec_step.heartbeat_policy`，
      与 `status='leased'` 在同一条 UPDATE 里原子落库，之后设置怎么改都不动这份租约；
    - 拒绝时**返回空列表而不抛异常**：`dfc/cli/scheduler.py::_tick` 的回退路径直接调本函数
      且没有 try/except，抛异常会让整个调度 tick 崩掉，反而掩盖真正的原因；调用方看到
      「没领到 step」与日志里的原因即可（`lease_stage_steps` 会因此释放阶段预留）。
    """
    if int(limit) <= 0:
        return []
    moment = now or timeutil.now()
    # `lease_expire` 是 TIMESTAMPTZ：必须写带时区 datetime（`dfc.common.timeutil` 没有
    # `shift_seconds`，直接加 timedelta）
    expires = lease_until or timeutil.utcnow() + timedelta(seconds=int(lease_seconds))
    wanted_steps = [str(step_id) for step_id in step_ids] if step_ids else None
    async with db.transaction() as conn:
        node_row = await (
            await conn.execute(
                "SELECT heartbeat_policy FROM dfc_node WHERE id = %s", (node_id,)
            )
        ).fetchone()
        node_policy_raw = dict(node_row)["heartbeat_policy"] if node_row else None
        blocked = await ports.identity.isolation_block_reason(conn, node_id)
        if blocked:
            # 隔离未确认（撤销后待确认 / 撤销结论未知）的节点一律不接新任务：与
            # `pick_node`、`reserve_stage` 同一判据（D-035，契约 :1637）。
            log.warning("节点 %s 隔离未确认，拒绝授租：%s", node_id, blocked)
            return []
        try:
            node_policy = ports.heartbeat.normalize_policy(node_policy_raw)
        except ports.heartbeat.policy_error as exc:
            log.error("节点 %s 的心跳策略快照非法，拒绝授租：%s", node_id, exc)
            return []
        if node_policy is None:
            log.warning(
                "节点 %s 无心跳策略快照，拒绝授租（架构 :3696 无快照不可调度）", node_id
            )
            return []
        try:
            step_policy = await ports.heartbeat.snapshot_from_settings(conn)
        except ApiError as exc:
            log.error("心跳配置不可用，拒绝授租（不能凭猜测的周期建租约）：%s", exc)
            return []
        rows = await (
            await conn.execute(
                "WITH picked AS ("
                "  SELECT s.execution_id, s.step_id FROM dfc_exec_step s"
                "    JOIN dfc_execution e ON e.id = s.execution_id"
                "   WHERE s.status = 'pending'"
                "     AND s.owner_instance_id IS NULL"
                "     AND e.status IN ('queued', 'running')"
                # A08（设计 `数织云DFC架构设计.md:2025`「阻止新派发」）：执行已受理停止/强制
                # 停止时不再授出新租约。服务层 `stop_execution` 会把未开跑的 pending 步骤判
                # `cancelled`，这里是同一件事的第二道闸：两侧并发时（停止事务与派工 tick 交错）
                # 不能靠「谁先提交」决定是否又起了一个新步骤。
                "     AND e.control_intent NOT IN ('stop', 'abort')"
                "     AND (%s::text IS NULL OR s.execution_id = %s)"
                "     AND (%s::text[] IS NULL OR s.step_id = ANY(%s))"
                "   ORDER BY s.execution_id, s.step_id LIMIT %s"
                "   FOR UPDATE OF s SKIP LOCKED)"
                " UPDATE dfc_exec_step t"
                "    SET status = 'leased', owner_instance_id = %s, worker = %s,"
                "        lease_expire = %s, heartbeat_policy = %s,"
                "        started_at = COALESCE(t.started_at, %s),"
                "        reservation_id = COALESCE(%s, t.reservation_id),"
                "        attempt = t.attempt + 1,"
                "        epoch = t.epoch + 1, rev = t.rev + 1"
                "   FROM picked p"
                "  WHERE t.execution_id = p.execution_id AND t.step_id = p.step_id"
                " RETURNING t.execution_id, t.step_id, t.epoch, t.owner_instance_id, t.attempt",
                (
                    execution_id,
                    execution_id,
                    wanted_steps,
                    wanted_steps,
                    int(limit),
                    node_id,
                    node_id,
                    expires,
                    Jsonb(step_policy),
                    moment,
                    reservation_id,
                ),
            )
        ).fetchall()
        pointers = [
            StepPointer(
                execution_id=str(row["execution_id"]),
                step_id=str(row["step_id"]),
                epoch=int(row["epoch"] or 0),
                owner_instance_id=row["owner_instance_id"],
                attempt=int(row["attempt"] or 0),
            )
            for row in rows
        ]
        if pointers:
            await conn.execute(
                "UPDATE dfc_node SET running = running + %s WHERE id = %s",
                (len(pointers), node_id),
            )
    # 租约提交之后才做采用登记：登记自己要开事务、锁 scope 与请求行，留在派工事务
    # 里会嵌套取第二个连接（D-080）。
    failures = await _register_resource_inputs(db, pointers, node_id=node_id, ports=ports)
    if not failures:
        return pointers
    # 资源输入没准备好就不能把这一步交给子进程（D-160 残留洞 1，task-85）：判成终态失败
    # 并写明原因，同批**其它**步骤照常返回，绝不用一条失败把兄弟步骤带成脏租约。
    failed = {(pointer.execution_id, pointer.step_id) for pointer, _ in failures}
    for pointer, reason in failures:
        terminal = await fail_step_plan(
            db, pointer, reason=f"资源输入准备失败：{reason}", ports=ports
        )
        if terminal:
            await release_node_slots(db, node_id, count=1)
        log.error(
            "派工中止：%s/%s 的资源输入没有准备好（%s）；步骤%s，本次不派发",
            pointer.execution_id,
            pointer.step_id,
            reason,
            "已判终态失败" if terminal else "状态已被别处改过，未改",
        )
    return [pointer for pointer in pointers if (pointer.execution_id, pointer.step_id) not in failed]


def _failure_reason(exc: BaseException) -> str:
    """把失败折成「已注册码: 脱敏文案」，写进步骤的 `fail_reason` 便于定位。"""
    kind = str(getattr(exc, "err", "") or "") or "common.internal_error"
    message = str(getattr(exc, "message", "") or "") or str(exc) or type(exc).__name__
    return f"{kind}: {message}"[:400]


async def prepare_step_inputs(
    db: Any,
    *,
    ports: runtime_ports.RuntimePorts,
    execution_id: str,
    step_id: str,
    node_id: str,
    owner_instance_id: str | None = None,
    lease_id: str = "",
    epoch: int = 0,
    attempt: int = 0,
) -> dict[str, Any]:
    """为一步准备执行期资源输入清单（父进程侧物化 + 摘要校验，D-160）。

    这段原来只写在「领到租约之后」那条路径里；`placement.place_step` 自己的派工链路
    （不经 `lease_pending_steps`）根本没有它，于是「这一步应当读冻结版本」会被子进程
    当成空输入继续跑。抽成公开入口后两条路径共用同一份实现，不留第二份物化代码
    （D-229 A/B 路径，task-143）。

    幂等：同一 attempt 重复调用时清单已经存在，`ensure_lease_inputs` 直接复用。
    """
    return await ports.resource_update.register_lease_input(
        db,
        execution_id=execution_id,
        step_id=step_id,
        node_id=node_id,
        owner_instance_id=owner_instance_id,
        lease_id=lease_id,
        epoch=epoch,
        attempt=attempt,
    )



async def _register_resource_inputs(
    db: Any,
    pointers: Sequence[StepPointer],
    *,
    node_id: str,
    ports: runtime_ports.RuntimePorts,
) -> list[tuple[StepPointer, str]]:
    """派工后登记首采用（`ready → applied`，D-080）**并**准备好执行期资源输入（D-160）。

    服务层早就有 `adopt_input`，缺的只是生产调用点；派工是两条执行入口
    （`cli/scheduler.py`、`runtime/worker/reservation.py`）都经过的唯一交汇处，
    所以挂在这里。请求还在 `accepted/preparing` 时什么也不做——准备收据是 worker
    「已对目标集做过兼容性校验」的证据，派工侧不写（D-080 后半段仍是缺口）。

    **失败即不派发**（D-160 残留洞 1，task-85）：物化或校验没成功时，这一步不可能读到
    正确的冻结版本；返回失败清单由 `lease_pending_steps` 判终态失败并归还槽位。这里不抛，
    因为两个调用点（`cli/scheduler.py` 的 tick、`reservation.lease_stage_steps`）都没有
    try/except 包裹本函数：抛出去会中断整个 tick、跳过计划编排的善后，把同批健康 pointer
    连同阶段预留一起留成 120 秒的脏状态。
    """
    failures: list[tuple[StepPointer, str]] = []
    if not pointers:
        return failures

    for pointer in pointers:
        try:
            await prepare_step_inputs(
                db,
                ports=ports,
                execution_id=pointer.execution_id,
                step_id=pointer.step_id,
                node_id=node_id,
                owner_instance_id=pointer.owner_instance_id,
                lease_id=f"{node_id}:{pointer.epoch}:{pointer.attempt}",
                epoch=pointer.epoch,
                attempt=pointer.attempt,
            )
        except Exception as exc:  # noqa: BLE001 - 统一折成原因，由调用点判终态
            reason = _failure_reason(exc)
            log.warning(
                "派工后登记资源输入失败 execution=%s step=%s node=%s：%s",
                pointer.execution_id,
                pointer.step_id,
                node_id,
                reason,
                exc_info=True,
            )
            failures.append((pointer, reason))
    return failures


#: 一条冻结 lookup 绑定的精确四键（顺序即报错文案顺序）。
_LOOKUP_PIN_KEYS: tuple[str, ...] = ("version_id", "resource_id", "base", "table")


def _lookup_pin_dict(base: Any, value: Any, *, where: str) -> dict[str, str]:
    """把一条冻结绑定规整成精确四键；缺键/多键/别名/旧形态一律拒（不静默补空）。

    设计裁决（`docs/design/数织云DFC架构设计.md:320`）：每项精确
    `{version_id, resource_id, base, table}`，**不兼容仅版本号、别名或其他旧绑定形态**。
    拒绝点放在计划层是为了让「错绑定」在落盘/重载/派发之前就暴露，而不是到 worker
    打开材料时才把「未冻结」误报成「未命中」。
    """
    key = str(base or "").strip()
    if not key:
        raise PlanError("bad_plan", f"{where} 里有空的 base 键：lookup 绑定必须按 base 索引，不能匿名")
    if not isinstance(value, Mapping):
        raise PlanError(
            "bad_plan",
            f"{where}[{key!r}] 的绑定是 {type(value).__name__}：只认精确四键 "
            f"{list(_LOOKUP_PIN_KEYS)}，不接受只给版本号/二元组/别名的旧形态"
            "（资源绑定必须重新发布，不在运行期猜）",
        )
    given = {str(name) for name in value}
    missing = [name for name in _LOOKUP_PIN_KEYS if name not in value]
    extra = sorted(given - set(_LOOKUP_PIN_KEYS))
    if missing or extra:
        raise PlanError(
            "bad_plan",
            f"{where}[{key!r}] 必须是精确四键 {list(_LOOKUP_PIN_KEYS)}："
            f"实际键 {sorted(given)}，缺 {missing}，多 {extra}；"
            "`version`/`resource` 别名与只给版本号的旧形态都不兼容",
        )
    pin = {name: str(value.get(name) or "").strip() for name in _LOOKUP_PIN_KEYS}
    blank = [name for name, text in pin.items() if not text]
    if blank:
        raise PlanError(
            "bad_plan",
            f"{where}[{key!r}] 的四键有空值 {blank}：定位绑定必须完整，缺项不能当空表继续",
        )
    if pin["base"] != key:
        raise PlanError(
            "bad_plan",
            f"{where}[{key!r}] 项内 base={pin['base']!r} 与键不一致："
            "同一份绑定不能有两个 base（否则查表时按哪个分派都可能读错表）",
        )
    return pin


def lookup_pins_from_raw(raw: Any, *, where: str = "lookup_pins") -> dict[str, dict[str, str]]:
    """把计划里的 `lookup_pins` 规整成 `{base: 四键}`；`None` = 空（旧计划/本步不用 lookup）。"""
    if raw is None:
        return {}
    if not isinstance(raw, Mapping):
        raise PlanError(
            "bad_plan",
            f"{where} 必须是 {{base: {{version_id, resource_id, base, table}}}} 对象，"
            f"实际是 {type(raw).__name__}",
        )
    return {str(base).strip(): _lookup_pin_dict(base, value, where=where) for base, value in raw.items()}


def lookup_pins_of(plan: Any) -> dict[str, dict[str, str]]:
    """本 step 冻结的 `base → {version_id, resource_id, base, table}`（维表四键钉子）。

    来源是编排侧写进计划的 `lookup_pins`。**不在运行期按资源名现查「最新版本」**：那会让
    同一份已发布 flow 在两次重跑里读到不同维表，而账本只记 execution_id，事后无法解释
    「同一执行两段数据为什么不同」。

    只认精确四键（设计裁决 `数织云DFC架构设计.md:320`）：仅版本号、`version`/`resource`
    别名、`[version, resource]` 二元组等旧形态都明确拒绝；`resource_pins` 这个旧字段名
    也不再回退。坏形状抛 `lookup_unfrozen`（而不是 `PlanError`），因为调用方
    （`supervisor._lookup_router_for`）只把 `LookupUnavailable` 翻成 worker 的 lookup
    失败口径；计划文件自身的形状在 `plan_from_dict` 已按 `PlanError` 拒过一遍。
    """
    try:
        return lookup_pins_from_raw(getattr(plan, "lookup_pins", None))
    except PlanError as exc:
        from dfc.runtime.worker import lookup as worker_lookup

        raise worker_lookup.LookupUnavailable(
            worker_lookup.KIND_UNFROZEN, exc.message
        ) from exc


async def open_lookup_router(
    db: Any, plan: Any, *, ports: runtime_ports.RuntimePorts
) -> Any:
    """父进程侧构造 `LookupRouter`：冻结绑定 → 资源层解析器 → 按 base 分派。

    三种「拿不到」全部是明确失败（不回空表）：计划里没有 `lookup_pins` → `lookup_unfrozen`；
    绑定里缺 `resource_id` → `lookup_unfrozen`；资源层没交付/版本没有索引 →
    `lookup_resolver_absent` / `lookup_index_absent`（由 `dfc/runtime/worker/lookup.py` 判定）。
    """
    from dfc.runtime.worker import lookup as worker_lookup

    pins = lookup_pins_of(plan)
    if not pins:
        raise worker_lookup.LookupUnavailable(
            worker_lookup.KIND_UNFROZEN,
            f"step {getattr(plan, 'step_id', '')} 需要维表解析器，但计划里没有冻结的 "
            "base→资源版本（lookup_pins）：编排侧必须把 lookup 用到的资源版本钉进计划；"
            "运行期不按资源名现查最新版本，也不以空维表继续。",
        )
    provider = await worker_lookup.open_provider(db, pins.values(), ports=ports)
    return worker_lookup.build_router(plan, provider=provider, pins=pins)


async def requeue_step(
    db: Any, pointer: StepPointer, *, node_id: str = ""
) -> bool:
    """把已经 `leased` 但没能落计划的 step 退回 `pending`（编排失败的唯一善后动作）。

    什么时候会用到：派工是「先抢租约、再落计划」两步（租约是数据库里的条件 UPDATE，
    计划是磁盘文件），第二步失败（凭据解不开、README 缺失、画布血缘断链、盘满）时
    必须把第一步的占用退回去，否则 step 会一直挂在这个节点上白等 120 秒租约到期，
    然后被 `reclaim_expired_steps` 判成 `lost`——把一次配置错误升级成一次事故。

    只退「还是我这一代、还没开跑」的行：`status='leased'`、`owner_instance_id` 是它，
    **并且 `epoch` 就是它这一代**。已经有 `epoch` 变化的（被重派过）、已经 `running`
    的、或换了一代但仍是同一节点的，一律不动，交给回收/上报路径。

    为什么还要核 `epoch`：`owner_instance_id` 只是节点 id，同一个节点把这一步退回后可以
    再领一次（`test_stage_reservation` 的「领→退」循环就是这条路径），此时代次变了而
    owner 没变。只按 owner 判会让**上一代的 pointer 退掉这一代的租约**，等于代次围栏失效。
    """
    if not pointer.execution_id or not pointer.step_id:
        return False
    async with db.transaction() as conn:
        cursor = await conn.execute(
            "UPDATE dfc_exec_step t SET status = 'pending', owner_instance_id = NULL,"
            "       worker = NULL, lease_expire = NULL, rev = t.rev + 1"
            " WHERE t.execution_id = %s AND t.step_id = %s AND t.status = 'leased'"
            "   AND t.owner_instance_id IS NOT DISTINCT FROM %s AND t.epoch = %s",
            (
                pointer.execution_id,
                pointer.step_id,
                pointer.owner_instance_id,
                int(pointer.epoch),
            ),
        )
        changed = int(cursor.rowcount or 0)
    if changed and node_id:
        await release_node_slots(db, node_id, count=1)
    return changed > 0


#: 同一 step 编排失败多少次后判死。`requeue_step` 只是把 step 退回 pending，「退回 → 再领 →
#: 再编排失败」会无限循环：阶段预留始终 active，`quota - 未释放预留槽位` 永远不回升，节点
#: 配额被一个坏步骤永久锁死。设计 §7.4（:1443）允许「受控撤销」终结阶段，所以必须有界。
MAX_PLAN_ATTEMPTS = 3


async def fail_step_plan(
    db: Any,
    pointer: StepPointer,
    *,
    ports: runtime_ports.RuntimePorts,
    reason: str = "",
) -> bool:
    """编排反复失败到上限后把 step 判成终态 `failed`（受控撤销，返回是否真的改了）。

    只动「还是我这一代、还没开跑」的行，判定条件与 `requeue_step` 一致（`status='leased'`、
    `owner_instance_id` 与 `epoch` 都对得上），避免把已被回收（`lost`）、被别的实例重派、
    或同一节点已换代的 step 误判成失败的终态。
    置终态的目的是让**阶段**满足终结条件，从而让
    `reservation._release_finished_within` 在下一轮对账里释放该阶段预留，配额得以归还；
    这里绝不直接释放预留（§7.4 :1443 「单步骤完成也不释放整个阶段」，释放只走比较后更新）。

    判成终态时**在同一事务内**补一条 step 级审计（D-229）：执行域此前完全没有审计，
    `failed` 这类需要人追的终态没有任何落痕。两个调用点（派工失败、编排重试到上限）
    都经过这里，钩子只写一次即可覆盖。审计只写「已注册错误码: 脱敏文案」，
    不写计划体、文件路径、载荷字节或凭据（`reason` 由 `_failure_reason` 折成，
    `record` 另有敏感词兜底）。
    """
    if not pointer.execution_id or not pointer.step_id:
        return False
    moment = timeutil.now()
    async with db.transaction() as conn:
        cursor = await conn.execute(
            "UPDATE dfc_exec_step t SET status = 'failed',"
            "       fail_reason = COALESCE(NULLIF(%s, ''), t.fail_reason, %s),"
            "       finished_at = COALESCE(t.finished_at, %s),"
            "       owner_instance_id = NULL, worker = NULL, lease_expire = NULL,"
            "       rev = t.rev + 1"
            " WHERE t.execution_id = %s AND t.step_id = %s AND t.status = 'leased'"
            "   AND t.owner_instance_id IS NOT DISTINCT FROM %s AND t.epoch = %s",
            (
                str(reason or ""),
                PLAN_FAILED_REASON_TEMPLATE,
                moment,
                pointer.execution_id,
                pointer.step_id,
                pointer.owner_instance_id,
                int(pointer.epoch),
            ),
        )
        changed = int(cursor.rowcount or 0)
        if changed:
            # 同一事务写审计：判终态与「留下为什么」要么一起落库，要么都不落，
            # 不能出现「步骤已 failed 而审计缺失」的中间态。
            await ports.audit.record(
                None,
                conn=conn,
                account="",
                name="",
                role="system",
                action="步骤派工失败",
                target=f"{pointer.execution_id}/{pointer.step_id}",
                result=ports.audit.RESULT_ERROR,
                target_kind="exec_step",
                target_id=f"{pointer.execution_id}/{pointer.step_id}",
                masked_summary=str(reason or "")[: ports.audit.SUMMARY_MAX],
            )
    return changed > 0


async def release_node_slots(db: Any, node_id: str, *, count: int = 1) -> None:
    """归还节点槽位（step 终态后调用；`GREATEST(0, ...)` 防重复归还把计数打成负数）。"""
    if not node_id or count <= 0:
        return
    await db.execute(
        "UPDATE dfc_node SET running = GREATEST(0, running - %s) WHERE id = %s",
        (int(count), node_id),
    )


async def sync_node_running(db: Any) -> list[str]:
    """按库里的真实活跃 step 重算每个节点的 `running`，返回被修正的节点 id。

    `running` 是「该节点上正在跑的 step 数」，派工时 `+n`、step 终态时 `-1`。可是进程可能
    在 `+n` 与 `-1` 之间被杀（`lost`/回收/运维重启），光靠加减必然漂移，一旦漂到
    `running >= quota`，`pick_node` 就再也选不到这台节点——节点明明空着却永远不再接活。
    所以调度每轮都以「活跃 step 的实际归属」为准对账一次：正确性不依赖任何一条
    `-1` 有没有走到。
    """
    rows = await db.fetch_all(
        "WITH live AS ("
        "  SELECT split_part(s.owner_instance_id, ':', 1) AS node_id, count(*) AS cnt"
        "    FROM dfc_exec_step s"
        "   WHERE s.status IN ('leased', 'running') AND s.owner_instance_id IS NOT NULL"
        "   GROUP BY 1)"
        " UPDATE dfc_node n SET running = COALESCE((SELECT cnt FROM live WHERE live.node_id = n.id), 0)"
        "  WHERE n.running IS DISTINCT FROM COALESCE((SELECT cnt FROM live WHERE live.node_id = n.id), 0)"
        " RETURNING n.id"
    )
    return [str(row["id"]) for row in rows]


async def finalize_ready_executions(
    db: Any, *, ports: runtime_ports.RuntimePorts, limit: int = 20
) -> list[dict[str, Any]]:
    """收尾「所有 step 都已终态但还没 finalized」的执行（§6.2.2 终态提交）。

    判定条件写在 SQL 里而不是内存里：收尾与 step 上报是并发进程，只有让数据库做
    那一次「还有没有活跃 step」的判断，才不会出现「刚判定完又冒出一个 running step」。
    """
    from dfc.runtime.worker.finalize import finalize_execution

    rows = await db.fetch_all(
        "SELECT e.id FROM dfc_execution e"
        " WHERE e.status IN ('queued', 'running') AND e.finalized_at IS NULL"
        "   AND EXISTS (SELECT 1 FROM dfc_exec_step s WHERE s.execution_id = e.id)"
        "   AND NOT EXISTS (SELECT 1 FROM dfc_exec_step s"
        "                    WHERE s.execution_id = e.id"
        "                      AND s.status NOT IN ('succeeded','failed','rejected','lost','cancelled'))"
        " ORDER BY e.id LIMIT %s",
        (int(limit),),
    )
    results: list[dict[str, Any]] = []
    for row in rows:
        results.append(
            await finalize_execution(db, str(row["id"]), ports=ports)
        )
    return results


async def pending_step_count(db: Any, execution_id: str) -> int:
    value = await db.fetch_value(
        "SELECT COUNT(*) FROM dfc_exec_step WHERE execution_id = %s"
        " AND status IN ('pending','leased','running')",
        (execution_id,),
    )
    return int(value or 0)


__all__ = [
    "PLAN_FORMAT",
    "PLAN_SUFFIX",
    "PlanError",
    "StepPointer",
    "archive_plan",
    "discover_plans",
    "finalize_ready_executions",
    "lease_pending_steps",
    "load_plan",
    "pending_step_count",
    "pick_node",
    "plan_from_dict",
    "plan_to_json",
    "prepare_step_inputs",
    "reclaim_expired_steps",
    "release_node_slots",
    "sync_node_running",
    "requeue_step",
    "write_plan",
]
