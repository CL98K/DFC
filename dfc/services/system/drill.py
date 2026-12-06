"""月度隔离库恢复演练的编排层（台账 §3.5 第 26 条「月度演练自动化」）。

**这一层只编排，不做数据库操作。** `execute()` 按固定顺序调用注入的 runner：

    create_db  建隔离库 <db>_drill_<ts>
    restore    pg_restore -d <隔离库> <产物>
    migrate    在恢复库上把结构收敛到当前冻结 manifest（apply_schema，只补不删）
    smoke      冒烟查询：schema 版本 + 核心表行数与源库比对
    metrics    埋点核对：dfc_role_module 行数 = 角色数 × 模块数、节点凭据密文可解
    cleanup    DROP DATABASE 隔离库（**失败也执行**；清理失败不掩盖验证结论）

每步记 `{step, status, duration_s, evidence}`；失败步骤立即中止后续（cleanup 除外，
它必须跑，否则会留下垃圾库）。

**为什么 runner 注入。** 生产实现留在 `dfc/cli/backup.py`（已有的 `pg_restore` /
psycopg 助手、口令只走 `PGPASSWORD` 的纪律），不在服务层再复制一份还原逻辑；单测则
可以用替身 runner 在没有 PostgreSQL 的机器上判定「dry-run 不触 DB / 步骤顺序 /
失败中止 / 清理必跑」。本模块因此只依赖标准库。

**授权（§6.4 逐次授权）。** `authorized=False` —— 或未显式给授权、且环境变量
`DFC_DRILL_AUTHORIZED` 不是真值 —— 时只产出计划：不调 runner、不连库、不写证据文件。
调度器同样不允许出现 `--drill`（`backup_schedule.build_spec` 会拒绝），所以「自动月度
演练」在代码侧的唯一入口就是人工带 `--authorized` 的 `dfc-backup drill`。

**证据。** 授权执行结束时写 `deploy/evidence/drill-<yyyymmdd-HHMMSS>.json`
（默认目录，可用 `DFC_DRILL_EVIDENCE_DIR` 覆盖；也可用 `evidence_dir=` 显式给）。
报告里**不含口令**：`DrillPlan` 不接收 DSN，只有 `endpoint`（host:port）与库名。

**诚实边界（写在这里，也写进 docs/impl/subagents/drill.md）。**

1. 本模块的六步都没有在真机上跑过（本卡只做代码 + 单测）；真机执行属于部署验证。
2. 覆盖范围仍是 **postgresql-only**：不含对象存储、异地副本、连续 WAL 归档、密钥本体。
3. 「迁移」不是版本链迁移：DFC 的结构是冻结 manifest，这一步是 `apply_schema` 的
   受控收敛（摘要一致只补缺对象，绝不重建、不回填历史数据），结果原样记进 evidence。
"""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable, Mapping, Protocol, Sequence, runtime_checkable

from dfc.common import timeutil

#: 人工授权开关：只有真值才执行真演练（§6.4 逐次授权）
AUTHORIZED_ENV = "DFC_DRILL_AUTHORIZED"
#: 证据目录覆盖（默认 <repo>/deploy/evidence）
EVIDENCE_DIR_ENV = "DFC_DRILL_EVIDENCE_DIR"
EVIDENCE_PREFIX = "drill"
#: 覆盖范围的一句话声明：任何报告都要带它，避免把片段当成全部
PROTECTS = "postgresql-only（不含对象存储/异地副本/连续 WAL/密钥本体）"

TRUTHY = frozenset({"1", "true", "yes", "on", "y", "t"})

#: 固定步骤顺序（顺序本身就是契约；测试按它断言）
STEP_ORDER: tuple[str, ...] = (
    "create_db",
    "restore",
    "migrate",
    "smoke",
    "metrics",
    "cleanup",
)
#: 清理步骤：前面的步骤失败/中止时它仍必须执行
CLEANUP_STEP = "cleanup"


@dataclass(frozen=True)
class DrillStep:
    """一个演练步骤的静态定义：名字、标题、动作说明、证据要求。"""

    name: str
    title: str
    action: str
    evidence_hint: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "title": self.title,
            "action": self.action,
            "evidence_hint": self.evidence_hint,
        }


STEP_CATALOG: dict[str, DrillStep] = {
    step.name: step
    for step in (
        DrillStep(
            name="create_db",
            title="建隔离库",
            action="CREATE DATABASE <drill_db>（隔离实例上的临时库，绝不在生产库上恢复）",
            evidence_hint="隔离库名、所在 host:port、建库耗时",
        ),
        DrillStep(
            name="restore",
            title="还原",
            action="pg_restore -d <drill_db> <artifact>（口令只经 PGPASSWORD）",
            evidence_hint="产物文件名、字节数、pg_restore 返回码与 stderr 尾部",
        ),
        DrillStep(
            name="migrate",
            title="迁移",
            action="在恢复库上执行 apply_schema，把结构收敛到当前冻结 manifest（只补不删）",
            evidence_hint="apply_schema 结论（ready/initialized/repaired）与 manifest 摘要",
        ),
        DrillStep(
            name="smoke",
            title="冒烟查询",
            action="核对 dfc_schema_version 摘要与核心表行数（与源库逐表比对）",
            evidence_hint="恢复库核心表张数、逐表行数差异、schema 版本",
        ),
        DrillStep(
            name="metrics",
            title="埋点核对",
            action="核对 dfc_role_module 行数 = 角色数 × 模块数，抽查 dfc_node 密文可解性",
            evidence_hint="grants/roles、密钥指纹、密文抽查结论（只记 key_id 与指纹，不落明文）",
        ),
        DrillStep(
            name="cleanup",
            title="清理",
            action="DROP DATABASE <drill_db>（先踢残留连接）",
            evidence_hint="是否删除成功；失败时记错误，隔离库可能残留",
        ),
    )
}


def step(name: str) -> DrillStep:
    """按名字取步骤定义；未知名字直接报错（不静默造步骤）。"""
    try:
        return STEP_CATALOG[name]
    except KeyError as exc:  # pragma: no cover - 只有代码写错才会走到
        raise KeyError(f"未定义的演练步骤：{name}") from exc


@dataclass(frozen=True)
class DrillPlan:
    """一次演练的计划：只含元数据与固定步骤，**不含 DSN / 口令**。"""

    drill_db: str
    source_db: str
    artifact: str = ""
    staging: str = ""
    operator: str = ""
    endpoint: str = ""
    app_version: str = ""
    created_at: str = ""
    steps: tuple[DrillStep, ...] = ()
    notes: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "drill_db": self.drill_db,
            "source_db": self.source_db,
            "artifact": self.artifact,
            "staging": self.staging,
            "operator": self.operator,
            "endpoint": self.endpoint,
            "app_version": self.app_version,
            "created_at": self.created_at,
            "steps": [item.to_dict() for item in self.steps],
            "notes": list(self.notes),
            "protects": PROTECTS,
        }


def default_drill_db(source_db: str, *, now: datetime | None = None) -> str:
    """隔离库默认名：`<source>_drill_<yyyymmddHHMMSS>`（与旧 `run_drill` 一致）。"""
    moment = now or timeutil.utcnow()
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return f"{source_db}_drill_{moment.astimezone(timezone.utc).strftime('%Y%m%d%H%M%S')}"


def _app_version() -> str:
    """已安装版本：取不到就是空串（不编造版本号）。"""
    try:
        from importlib.metadata import version

        return str(version("dfc"))
    except Exception:  # noqa: BLE001 - 未安装/元数据缺失都不是错误
        return ""


def build_plan(
    *,
    source_db: str,
    artifact: str | Path = "",
    drill_db: str | None = None,
    staging: str | Path = "",
    operator: str = "",
    endpoint: str = "",
    app_version: str | None = None,
    now: datetime | None = None,
    steps: Sequence[str] | None = None,
) -> DrillPlan:
    """构造演练计划。纯函数：不连库、不建目录、不读产物。

    `steps` 只用于测试/子集演练；缺省即 `STEP_ORDER` 全六步（顺序固定）。
    """
    names = tuple(steps) if steps is not None else STEP_ORDER
    unknown = [name for name in names if name not in STEP_CATALOG]
    if unknown:
        raise ValueError(f"未知演练步骤：{', '.join(unknown)}")
    if CLEANUP_STEP not in names:
        raise ValueError("计划必须包含 cleanup 步骤：演练不允许留下隔离库")
    moment = now or timeutil.utcnow()
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return DrillPlan(
        drill_db=drill_db or default_drill_db(source_db, now=moment),
        source_db=source_db,
        artifact=str(artifact or ""),
        staging=str(staging or ""),
        operator=operator,
        endpoint=endpoint,
        app_version=_app_version() if app_version is None else app_version,
        created_at=moment.astimezone(timezone.utc).isoformat(),
        steps=tuple(step(name) for name in names),
        notes=(
            "需人工逐次授权（§6.4）：本计划本身不构成授权，不自动执行",
            "隔离库必须在隔离实例上，不得在生产实例重建",
            f"覆盖范围：{PROTECTS}",
        ),
    )


def authorized_from_env(env: Mapping[str, str] | None = None) -> bool:
    """读 `DFC_DRILL_AUTHORIZED`：只有 `1/true/yes/on/...` 才算授权。"""
    source = os.environ if env is None else env
    return str(source.get(AUTHORIZED_ENV) or "").strip().lower() in TRUTHY


def describe_error(exc: BaseException) -> str:
    """把异常压成一行证据文字；带 `code/detail` 的（如 `BackupFailure`）保留错误码。"""
    code = getattr(exc, "code", None)
    detail = getattr(exc, "detail", None)
    if code and detail:
        return f"{code}: {detail}"
    return f"{type(exc).__name__}: {exc}"


def default_evidence_dir() -> Path:
    """默认证据目录：`<repo>/deploy/evidence`；可用 `DFC_DRILL_EVIDENCE_DIR` 覆盖。"""
    override = str(os.environ.get(EVIDENCE_DIR_ENV) or "").strip()
    if override:
        return Path(override).expanduser()
    try:
        from dfc import config

        return config.BASE_DIR / "deploy" / "evidence"
    except Exception:  # noqa: BLE001 - 配置不可用时退回本文件位置推导
        return Path(__file__).resolve().parents[3] / "deploy" / "evidence"


@runtime_checkable
class DrillRunner(Protocol):
    """演练执行器：一步一次调用，成功返回证据字典，失败**抛异常**（或返回 `ok=False`）。"""

    async def run_step(
        self, step: DrillStep, plan: DrillPlan
    ) -> Mapping[str, Any] | None:  # pragma: no cover - 协议
        ...


class FunctionRunner:
    """把 `{step_name: 可调用对象}` 适配成 `DrillRunner`（同步/异步 handler 都接受）。

    缺 handler 视为失败而不是跳过 —— 「这一步没实现」不能伪装成通过。
    """

    def __init__(
        self,
        handlers: Mapping[str, Callable[[DrillStep, DrillPlan], Awaitable[Mapping[str, Any] | None] | Mapping[str, Any] | None]],
    ) -> None:
        self.handlers = dict(handlers)
        self.calls: list[str] = []

    async def run_step(self, step_: DrillStep, plan: DrillPlan) -> Mapping[str, Any] | None:
        handler = self.handlers.get(step_.name)
        if handler is None:
            raise KeyError(f"没有为步骤 {step_.name} 提供 handler")
        self.calls.append(step_.name)
        result = handler(step_, plan)
        if inspect.isawaitable(result):
            return await result
        return result


def _now_pair(moment: datetime) -> tuple[str, str]:
    """返回 `(本地时刻, UTC 时刻)` 两个 ISO8601 字符串（证据文件里都写）。"""
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    local = moment.astimezone()
    return local.isoformat(timespec="seconds"), local.astimezone(timezone.utc).isoformat(timespec="seconds")


def _write_json_atomic(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    os.replace(tmp, path)


def _planned_rows(plan: DrillPlan) -> list[dict[str, Any]]:
    return [
        {
            "step": item.name,
            "title": item.title,
            "status": "planned",
            "duration_s": None,
            "evidence": None,
            "error": None,
        }
        for item in plan.steps
    ]


def _evidence_name(moment: datetime) -> str:
    """证据文件名按**本地时间**：`drill-<yyyymmdd-HHMMSS>.json`。"""
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return f"{EVIDENCE_PREFIX}-{moment.astimezone().strftime('%Y%m%d-%H%M%S')}.json"


def describe_interrupt(exc: BaseException) -> str:
    """取消/中断的可读说明（`CancelledError` 单独措辞，别的按异常名）。"""
    kind = type(exc).__name__
    label = "被取消" if isinstance(exc, asyncio.CancelledError) else "被中断"
    detail = str(exc).strip()
    return f"执行{label}（{kind}）：{detail}" if detail else f"执行{label}（{kind}）"


def _write_evidence(
    report: dict[str, Any],
    *,
    evidence_dir: str | Path | None,
    moment: datetime,
) -> Path:
    """把报告落成证据 JSON；路径先写进报告，文件里也要能看出它落在哪。"""
    target_dir = (
        Path(evidence_dir).expanduser() if evidence_dir is not None else default_evidence_dir()
    )
    path = target_dir / _evidence_name(moment)
    report["evidence_path"] = str(path)
    _write_json_atomic(path, report)
    return path


async def execute(
    plan: DrillPlan,
    runner: DrillRunner,
    *,
    authorized: bool | None = None,
    evidence_dir: str | Path | None = None,
    write_evidence: bool = True,
    now: datetime | None = None,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, Any]:
    """执行（或只输出）演练。返回可 `json.dumps` 的报告。

    - `authorized=None`：读 `DFC_DRILL_AUTHORIZED`（默认未授权）；
    - 未授权：**只**返回计划视图，不调 runner、不写文件；
    - 已授权：逐步调用 runner；任一步失败即中止后续（cleanup 仍执行），
      结束时写证据 JSON `drill-<yyyymmdd-HHMMSS>.json`（授权执行就留证；确实不想落盘
      的嵌入调用方传 `write_evidence=False`）。
    - 等待中被取消或抛 `BaseException`（Ctrl-C 等）：仍补跑一次 cleanup、写下终态报告
      （`interrupted=true`）后**原样上抛**，`CancelledError` 不被吞（SYS04）。
    """
    moment = now or timeutil.utcnow()
    local_at, utc_at = _now_pair(moment)
    granted = authorized_from_env() if authorized is None else bool(authorized)
    report: dict[str, Any] = {
        "ok": None,
        "executed": False,
        "authorized": granted,
        "dry_run": not granted,
        "drill_db": plan.drill_db,
        "source_db": plan.source_db,
        "artifact": plan.artifact,
        "staging": plan.staging,
        "operator": plan.operator,
        "endpoint": plan.endpoint,
        "app_version": plan.app_version,
        "plan_created_at": plan.created_at,
        "generated_at_local": local_at,
        "generated_at_utc": utc_at,
        "started_at": None,
        "finished_at": None,
        "duration_s": None,
        "steps": _planned_rows(plan),
        "aborted_at": None,
        "interrupted": False,
        "evidence_path": None,
        "protects": PROTECTS,
        "plan": plan.to_dict(),
    }
    if not granted:
        report["conclusion"] = (
            "未授权（authorized=false / "
            f"{AUTHORIZED_ENV} 未置真）：仅输出计划，未连接数据库、未执行任何步骤。"
        )
        return report

    report["executed"] = True
    report["dry_run"] = False
    started_local, _ = _now_pair(timeutil.utcnow())
    report["started_at"] = started_local
    clock_start = clock()
    rows: list[dict[str, Any]] = []
    aborted_at: str | None = None

    current: DrillStep | None = None
    try:
        for item in plan.steps:
            # 中止后只允许 cleanup 继续跑：留下隔离库比少一步更糟
            if aborted_at is not None and item.name != CLEANUP_STEP:
                rows.append(
                    {
                        "step": item.name,
                        "title": item.title,
                        "status": "skipped",
                        "duration_s": None,
                        "evidence": None,
                        "error": f"已在 {aborted_at} 中止",
                    }
                )
                continue
            current = item
            row: dict[str, Any] = {
                "step": item.name,
                "title": item.title,
                "status": "ok",
                "duration_s": None,
                "evidence": None,
                "error": None,
            }
            step_clock = clock()
            try:
                evidence = await runner.run_step(item, plan)
            except Exception as exc:  # noqa: BLE001 - 每一步的失败都要留证据，不能冒泡掉
                row["status"] = "failed"
                row["error"] = describe_error(exc)
                if item.name != CLEANUP_STEP:
                    aborted_at = item.name
            else:
                data = dict(evidence or {})
                if data.get("ok") is False:
                    row["status"] = "failed"
                    row["error"] = str(
                        data.get("error") or data.get("detail") or "步骤自报失败（ok=false）"
                    )
                    if item.name != CLEANUP_STEP:
                        aborted_at = item.name
                row["evidence"] = data
            row["duration_s"] = round(clock() - step_clock, 3)
            rows.append(row)
            current = None

    except BaseException as exc:  # noqa: BLE001 - 取消/中断也必须补 cleanup 并落终态
        # cleanup 原本只是循环里的最后一步：取消/中断时循环走不到它，这里显式补跑，
        # 否则隔离库会残留。CancelledError 不吞：补完 cleanup 后原样上抛（SYS04）。
        note = describe_interrupt(exc)
        if aborted_at is None:
            aborted_at = current.name if current is not None else "interrupt"
        if current is not None and not any(row["step"] == current.name for row in rows):
            rows.append(
                {
                    "step": current.name,
                    "title": current.title,
                    "status": "failed",
                    "duration_s": None,
                    "evidence": None,
                    "error": note,
                }
            )
        if not any(row["step"] == CLEANUP_STEP for row in rows):
            cleanup_step = next(
                (item for item in plan.steps if item.name == CLEANUP_STEP), None
            )
            if cleanup_step is not None:
                cleanup_row: dict[str, Any] = {
                    "step": cleanup_step.name,
                    "title": cleanup_step.title,
                    "status": "ok",
                    "duration_s": None,
                    "evidence": None,
                    "error": None,
                }
                cleanup_clock = clock()
                try:
                    cleanup_evidence = await runner.run_step(cleanup_step, plan)
                except Exception as cleanup_exc:  # noqa: BLE001 - 清理失败留证据，但不盖掉原始异常
                    cleanup_row["status"] = "failed"
                    cleanup_row["error"] = describe_error(cleanup_exc)
                except BaseException as cleanup_exc:  # 清理自己也被取消：记下，仍上抛原始取消
                    cleanup_row["status"] = "failed"
                    cleanup_row["error"] = describe_interrupt(cleanup_exc)
                else:
                    cleanup_data = dict(cleanup_evidence or {})
                    if cleanup_data.get("ok") is False:
                        cleanup_row["status"] = "failed"
                        cleanup_row["error"] = str(
                            cleanup_data.get("error")
                            or cleanup_data.get("detail")
                            or "步骤自报失败（ok=false）"
                        )
                    cleanup_row["evidence"] = cleanup_data
                cleanup_row["duration_s"] = round(clock() - cleanup_clock, 3)
                rows.append(cleanup_row)
        report["steps"] = rows
        report["aborted_at"] = aborted_at
        report["duration_s"] = round(clock() - clock_start, 3)
        report["finished_at"] = _now_pair(timeutil.utcnow())[0]
        report["ok"] = False
        report["interrupted"] = True
        cleanup_error = next(
            (
                row.get("error")
                for row in rows
                if row["step"] == CLEANUP_STEP and row["status"] == "failed"
            ),
            None,
        )
        report["conclusion"] = (
            f"演练中断（{note}）：在 {aborted_at} 处中止，已尝试清理隔离库 {plan.drill_db}"
        )
        if cleanup_error:
            report["conclusion"] += (
                f"；清理未完成：{cleanup_error}。隔离库 {plan.drill_db} 可能残留，"
                "需人工 DROP DATABASE"
            )
        if write_evidence:
            try:
                _write_evidence(report, evidence_dir=evidence_dir, moment=moment)
            except OSError as write_exc:  # 中断路径上写证据失败不能盖掉原始异常
                report["evidence_path"] = None
                report["evidence_error"] = describe_error(write_exc)
        raise
    report["steps"] = rows
    report["aborted_at"] = aborted_at
    report["duration_s"] = round(clock() - clock_start, 3)
    report["finished_at"] = _now_pair(timeutil.utcnow())[0]

    failed = [row["step"] for row in rows if row["status"] == "failed"]
    cleanup_row = next((row for row in rows if row["step"] == CLEANUP_STEP), None)
    cleanup_error = None if cleanup_row is None else cleanup_row.get("error")
    report["ok"] = not failed

    if not failed:
        report["conclusion"] = (
            f"六步全部通过：隔离库 {plan.drill_db} 建库→还原→迁移→冒烟→埋点→清理；"
            f"覆盖范围 {PROTECTS}；产物 {plan.artifact or '<未指定>'}"
        )
    else:
        first = rows[[row["step"] for row in rows].index(failed[0])]
        text = f"演练失败（{failed[0]}）：{first.get('error')}"
        if aborted_at and aborted_at != failed[-1]:
            text += f"；在 {aborted_at} 处中止后续步骤"
        report["conclusion"] = text
    if cleanup_error:
        report["conclusion"] += (
            f"；清理未完成：{cleanup_error}。隔离库 {plan.drill_db} 可能残留，需人工 DROP DATABASE"
        )

    if write_evidence:
        _write_evidence(report, evidence_dir=evidence_dir, moment=moment)
    return report


def describe_failure(report: Mapping[str, Any]) -> str:
    """取第一个失败步骤的错误文字（`BackupFailure` 的 `code: detail` 原样保留）。

    没有失败步骤时给中止位置的说明；连中止都没有就返回空串 —— 不编造原因。
    """
    for row in report.get("steps") or []:
        if row.get("status") == "failed":
            return str(row.get("error") or f"步骤 {row.get('step')} 失败（无错误信息）")
    if report.get("aborted_at"):
        return f"演练在 {report['aborted_at']} 处中止（无失败步骤记录）"
    return ""


def render_report_markdown(report: Mapping[str, Any]) -> str:
    """把报告渲染成人可读的 Markdown（dry-run 与执行两种都支持）。"""
    status_text = (
        "未执行（dry-run）"
        if report.get("dry_run")
        else ("通过" if report.get("ok") else "未通过")
    )
    lines = [
        "# DFC 隔离库恢复演练报告",
        "",
        f"- 生成时间：{report.get('generated_at_local')}（本地）/ {report.get('generated_at_utc')}（UTC）",
        f"- 计划状态：**{status_text}**（authorized={report.get('authorized')}，executed={report.get('executed')}）",
        f"- 源库：`{report.get('source_db') or '<未知>'}`；隔离库：`{report.get('drill_db')}`",
        f"- 接口：{report.get('endpoint') or '<未标注>'}；操作人：{report.get('operator') or '<未填>'}",
        f"- 产物：`{report.get('artifact') or '<未指定>'}`",
        f"- 版本：{report.get('app_version') or '<未知>'}",
        f"- 覆盖范围（诚实边界）：{report.get('protects')}",
        "",
        "## 各步输出",
        "",
        "| 步骤 | 状态 | 耗时(s) | 证据/错误 |",
        "| --- | --- | --- | --- |",
    ]
    for row in report.get("steps") or []:
        evidence = row.get("evidence")
        detail = row.get("error") or (
            json.dumps(evidence, ensure_ascii=False, default=str) if evidence else "-"
        )
        if len(detail) > 300:
            detail = detail[:300] + "…"
        lines.append(
            f"| {row.get('step')}（{row.get('title')}） | {row.get('status')} | "
            f"{row.get('duration_s') if row.get('duration_s') is not None else '-'} | "
            f"{detail.replace('|', '/')} |"
        )
    lines.extend(
        [
            "",
            "## 结论",
            "",
            f"{report.get('conclusion')}",
            "",
            f"证据文件：{report.get('evidence_path') or '<未写出（未授权执行）>'}",
            "",
        ]
    )
    return "\n".join(lines)


__all__ = [
    "AUTHORIZED_ENV",
    "CLEANUP_STEP",
    "DrillPlan",
    "DrillRunner",
    "DrillStep",
    "EVIDENCE_DIR_ENV",
    "EVIDENCE_PREFIX",
    "FunctionRunner",
    "PROTECTS",
    "STEP_CATALOG",
    "STEP_ORDER",
    "authorized_from_env",
    "build_plan",
    "default_drill_db",
    "default_evidence_dir",
    "describe_error",
    "describe_failure",
    "execute",
    "render_report_markdown",
    "step",
]
