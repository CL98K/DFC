"""构建意图消费者：把 `dfc_build_intent` 里 pending/running 的意图真正编译成包。

为什么必须有这个进程：发布接口（`dfc/services/model/publish.py`，不在我的写域）
只做两件事——同事务写一条 `dfc_build_intent(state='pending')` 和一条
`dfc_model_version(status='building')`，然后如实回「已受理构建」。编译是**事务外**的
重活（§4.14 第 ①–⑤ 步），必须在别的进程里跑。没有消费者，版本就永远卡在 `building`，
`_BLOCKING_VERSION_STATES=("building","grayscale")` 会让同一个模型再也发不出去。

循环约定：
- 轮询间隔 `POLL_SECONDS=2.0`；每轮最多取 `BATCH=4` 条——编译器是 CPU/IO 混活，
  单进程并发 4 条已经能打满一个核，再多只是排队。
- 抢权靠 `dfc/build/intent.py::run_build`（单事务 `ON CONFLICT DO NOTHING` +
  `attempt` 围栏），本模块不自己判重：多副本同时扫到同一行是正常的，只有一个能抢到。
- 构建期间**不共用连接**：`db_builder` 每次给一个新 `Database`（同 §3.3「执行面与接口面
  永不共用连接池」的道理，编译读元库与意图写库是两件事）。
- 心跳：单条构建可能超过租约（900 秒），这里起一个后台任务按 1/3 租约续；
  续租失败（返回 False）= 已被接管，立刻放弃写终态（§6.3 旧代际上报拒收）。
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from dfc.build import compiler as compiler_mod
from dfc.build import intent as intent_mod
from dfc.build.intent import DEFAULT_LEASE_SECONDS, IntentError, claim, finish, heartbeat
from dfc.common import timeutil

POLL_SECONDS = 2.0
BATCH = 4
PACKAGE_DIR_ENV = "DFC_PACKAGE_DIR"
HEARTBEAT_RATIO = 3  # 每 1/3 租约续一次

log = logging.getLogger("dfc.build.consumer")


@dataclass
class ConsumeResult:
    """一条意图的处理结果（结构化事件用）。"""

    intent_id: str
    model_id: str
    target_version: str
    status: str  # built | skipped | failed
    reason: str = ""
    package_id: str | None = None
    package_ref: str | None = None
    detail: str = ""

    def to_json(self) -> dict[str, Any]:
        return {
            "intent_id": self.intent_id,
            "model_id": self.model_id,
            "target_version": self.target_version,
            "status": self.status,
            "reason": self.reason,
            "package_id": self.package_id,
            "package_ref": self.package_ref,
            "detail": self.detail,
        }


def package_root(explicit: Path | str | None = None) -> Path:
    """冻结包的落盘根目录（默认 `data/packages`，与 §4.14 第 ④ 步「打包落盘」对应）。"""
    if explicit is not None:
        return Path(explicit)
    import os

    from dfc import config

    configured = os.environ.get(PACKAGE_DIR_ENV)
    if configured:
        return Path(configured)
    return Path(config.DATA_DIR) / "packages"


async def candidates(db: Any, *, limit: int = BATCH, now: Any = None) -> list[dict[str, Any]]:
    """待消费的意图：pending 的，或 running 但租约已过期的（接管）。"""
    moment = now or timeutil.utcnow()
    return list(
        await db.fetch_all(
            "SELECT id, model_id, target_version, draft_revision, snapshot_json,"
            "       frozen_candidates, state, attempt, lease_until"
            "  FROM dfc_build_intent"
            " WHERE state IN ('pending', 'running')"
            "   AND (lease_until IS NULL OR lease_until < %s)"
            " ORDER BY created_at, id LIMIT %s",
            (moment, int(limit)),
        )
    )


async def publish_package(
    db: Any,
    *,
    model_id: str,
    version: str,
    compiled: Any,
    package_ref: str,
    built_by: str | None = None,
    when: str | None = None,
    intent_id: str | None = None,
    attempt: int | None = None,
) -> None:
    """§4.14 第 ⑤ 步「写库」：`dfc_package` 落一行，`dfc_model_version` 推进到 ``built``。

    两张表在同一个事务里改：包行与版本状态对不上，会让运维看到「有包但版本还在
    building」，比看不到包更糟。

    构建**不是**上线：这里只把版本推到 ``built``，并把模型头的 `version` 记成「最近一次
    成功构建的版本」。`status='published'` 与线上指针（`current_version` / `promoted_at`
    / `publication_operation_id`）只由发布门禁的 promote 在同一事务里一起切（契约 §8.3
    `:847`、§9.3 `:859`）。旧实现把构建成功写成 ``published``，导致 `GET /models` 在
    没有 promote 的情况下宣称模型已上线——历史行由读侧归一化兜底
    （`dfc/services/model/model.py::_status_out`）。

    包状态词表以 `0006_package_and_build_intent.sql` 的列注释为准：
    ``built|grayscale|released|failed``。这里刚落盘的包就是 ``built``（可被流程引用），
    灰度/发布态由后续发布动作推进；**不能写成自定义词**，否则
    `dfc/services/flow/flow.py::_package_info` 的对账检查会把可用包判成不可用。

    R16：给了 `intent_id` + `attempt` 时，本事务的第一条语句就是**意图围栏**
    （`WHERE id = %s AND attempt = %s AND state = 'running'`）。围栏与包/版本/模型头
    的写入在同一个事务里：被接管（`attempt` 递增）就整笔回滚并抛 `intent_lost`。
    只在写库前查一次 `lost` 事件是不够的——检查与写入之间随时可能被接管（§6.3）。
    """
    import json

    # `stamp` 是瞬时（aware datetime）：`dfc_model.updated_at` 与 `dfc_package.built_at`
    # 都是 TIMESTAMPTZ（后者 0066 起），只能写瞬时，不能写 `timeutil.fmt()` 的墙钟串。
    stamp = timeutil.parse(when) if when else timeutil.utcnow()
    manifest = compiled.to_json()
    fingerprints = dict(compiled.fingerprints or {})
    async with db.transaction() as conn:
        if intent_id is not None and attempt is not None:
            cursor = await conn.execute(
                "UPDATE dfc_build_intent SET updated_at = %s"
                " WHERE id = %s AND attempt = %s AND state = %s",
                (stamp, intent_id, int(attempt), intent_mod.STATE_RUNNING),
            )
            if cursor.rowcount != 1:
                raise IntentError(
                    "intent_lost",
                    f"意图 {intent_id} 的 attempt={attempt} 已不是当前代际，构建结果作废（§6.3）",
                )
        await conn.execute(
            "INSERT INTO dfc_package (model_id, version, status, package_ref, manifest_json,"
            "                         fp_source, fp_package, fp_env, built_at, built_by)"
            " VALUES (%s, %s, 'built', %s, %s, %s, %s, %s, %s, %s)"
            " ON CONFLICT (model_id, version) DO UPDATE SET"
            "   status = EXCLUDED.status, package_ref = EXCLUDED.package_ref,"
            "   manifest_json = EXCLUDED.manifest_json, fp_source = EXCLUDED.fp_source,"
            "   fp_package = EXCLUDED.fp_package, fp_env = EXCLUDED.fp_env,"
            "   built_at = EXCLUDED.built_at, built_by = EXCLUDED.built_by, fail_reason = NULL",
            (
                model_id,
                version,
                package_ref,
                json.dumps(manifest, ensure_ascii=False, sort_keys=True),
                str(fingerprints.get("fp_source") or ""),
                str(fingerprints.get("fp_package") or ""),
                str(fingerprints.get("fp_env") or ""),
                stamp,
                built_by,
            ),
        )
        await conn.execute(
            "UPDATE dfc_model_version SET status = 'built', package_ref = %s,"
            "       fp_source = %s, fp_package = %s, fp_env = %s, build_id = %s, fail_reason = NULL"
            " WHERE model_id = %s AND version = %s",
            (
                package_ref,
                str(fingerprints.get("fp_source") or ""),
                str(fingerprints.get("fp_package") or ""),
                str(fingerprints.get("fp_env") or ""),
                compiled.package_id,
                model_id,
                version,
            ),
        )
        # 模型头的 version 是「最后一次 build 的版本」，不是草稿锁；同一模型同时只允许
        # 一个 building/grayscale 版本，所以这里直接覆盖是安全的。不补这一条的话，
        # `dfc_model_version` 已是 built，而 `GET /models` / `/lineage/models`
        # 仍读 `dfc_model.version` 显示 v0 / draft。
        # 只写 `version`：`status` / `current_version` / `promoted_at` 归 promote 管，
        # 构建成功不代表上线（契约 §8.3 `:847`）。
        await conn.execute(
            "UPDATE dfc_model SET version = %s, updated_at = %s WHERE id = %s",
            (version, stamp, model_id),
        )


async def fail_version(
    db: Any,
    *,
    model_id: str,
    version: str,
    reason: str,
    intent_id: str | None = None,
    attempt: int | None = None,
) -> bool:
    """构建失败：版本推进到 failed 并写清原因（否则模型永远发不出去，且没人知道为什么）。

    R16：给了 `intent_id` + `attempt` 时先过意图围栏（同一事务）。被接管后再把版本写成
    `failed` 会盖掉新代际正在建的这一版，所以围栏落空就放弃写入并返回 `False`。
    """
    async with db.transaction() as conn:
        if intent_id is not None and attempt is not None:
            cursor = await conn.execute(
                "UPDATE dfc_build_intent SET updated_at = %s WHERE id = %s AND attempt = %s",
                (timeutil.utcnow(), intent_id, int(attempt)),
            )
            if cursor.rowcount != 1:
                log.info(
                    "构建失败态被围栏挡下：意图 %s 的 attempt=%s 已被接管（§6.3）",
                    intent_id,
                    attempt,
                )
                return False
        await conn.execute(
            "UPDATE dfc_model_version SET status = 'failed', fail_reason = %s"
            " WHERE model_id = %s AND version = %s",
            (reason[:2000], model_id, version),
        )
    return True


async def _build_and_publish(
    db: Any,
    *,
    compiled: Any,
    intent_id: str,
    model_id: str,
    version: str,
    owner_instance_id: str,
    root: Path,
    attempt: int = 0,
    when: str | None = None,
) -> ConsumeResult:
    """落盘 + 写库（构建本身已由 `compiler` 在事务外完成）。

    `package_ref` 按 `0006_package_and_build_intent.sql` 的列注释存**相对目录**
    （`模型/版本`，相对 `DFC_PACKAGE_DIR`，默认 `data/packages`）——存绝对路径会把
    执行机的盘符写进元数据库，换节点就指向不存在的文件（§8.8 多节点部署）。
    """
    target = root / model_id / version
    compiled.write(target)
    package_ref = f"{model_id}/{version}"
    await publish_package(
        db,
        model_id=model_id,
        version=version,
        compiled=compiled,
        package_ref=package_ref,
        built_by=owner_instance_id,
        when=when,
        intent_id=intent_id,
        attempt=attempt,
    )
    return ConsumeResult(
        intent_id=intent_id,
        model_id=model_id,
        target_version=version,
        status="built",
        reason="new",
        package_id=compiled.package_id,
        package_ref=package_ref,
    )


async def _heartbeat_loop(db: Any, intent: Any, *, lease_seconds: int, lost: asyncio.Event) -> None:
    """按 1/3 租约续期；续不上就置 `lost`，让主流程放弃写终态。"""
    interval = max(1.0, lease_seconds / HEARTBEAT_RATIO)
    try:
        while not lost.is_set():
            await asyncio.sleep(interval)
            try:
                alive = await heartbeat(db, intent, lease_seconds=lease_seconds)
            except Exception as exc:  # noqa: BLE001 - 心跳失败按「可能被接管」处理，不吞
                log.warning("构建心跳失败：%s", exc)
                return
            if not alive:
                lost.set()
                return
    except asyncio.CancelledError:  # 正常取消
        raise


async def consume_once(
    db: Any,
    *,
    owner_instance_id: str,
    root: Path | str | None = None,
    limit: int = BATCH,
    lease_seconds: int = DEFAULT_LEASE_SECONDS,
    db_builder: Callable[[], Any] | None = None,
    when: str | None = None,
) -> list[ConsumeResult]:
    """扫一轮：逐条抢意图 → 编译 → 落盘 → 写库/写失败态。

    编译的输入只有 `dfc_build_intent.snapshot_json`（发布时冻结的那份），**不读草稿**
    （契约 §6.1），所以这条路径不需要额外的元库连接；`db_builder` 仍保留在签名里，
    供「构建后要回写元库/需要独立连接池」的扩展使用，当前实现不会调用它。
    意图表本身只用传进来的 `db`（事务内只写 PG，§10）。
    """
    results: list[ConsumeResult] = []
    for row in await candidates(db, limit=limit):
        model_id = str(row["model_id"])
        version = str(row["target_version"])
        snapshot = dict(row.get("snapshot_json") or {})
        claimed = await claim(
            db,
            model_id=model_id,
            target_version=version,
            snapshot=snapshot,
            draft_revision=int(row.get("draft_revision") or 0),
            frozen_candidates=row.get("frozen_candidates"),
            owner_instance_id=owner_instance_id,
            lease_seconds=lease_seconds,
        )
        if not claimed:
            results.append(
                ConsumeResult(
                    intent_id=claimed.intent.id,
                    model_id=model_id,
                    target_version=version,
                    status="skipped",
                    reason=claimed.reason,
                )
            )
            continue
        intent = claimed.intent
        lost = asyncio.Event()
        beat = asyncio.create_task(
            _heartbeat_loop(db, intent, lease_seconds=lease_seconds, lost=lost)
        )
        try:
            # 必须编译**发布时冻结的那份快照**（契约 §6.1：发布把快照与意图一起冻结，
            # 不得在事务外重新取草稿）。`compile_model` 会 `load_snapshot` 读
            # `dfc_model_node`/`dfc_model_edge` 的实时状态——发布后、构建前用户再改
            # 草稿就会产出与发布内容不一致的包，因此这里只走 `snapshot_json`。
            frozen = dict(intent.snapshot_json or {})
            if not frozen:
                raise compiler_mod.CompileError(
                    "snapshot_missing",
                    f"意图 {intent.id} 没有冻结快照，不能退回读取当前草稿（契约 §6.1）",
                )
            snapshot_obj = compiler_mod.parse_snapshot(
                frozen, model_id=str(frozen.get("model", {}).get("id") or model_id)
            )
            # 建包前核对算子 IO 声明摘要（差异 D-263）：冻结值、版本行现值、由行内声明复算值
            # 三者必须一致，否则 fail closed。只读算子版本表，不读草稿（契约 §6.1）。
            await compiler_mod._assert_operator_io_digest(db, intent.frozen_candidates)
            bindings = frozen.get("lookup_bindings")
            if bindings is not None and not isinstance(bindings, list):
                raise compiler_mod.CompileError(
                    "bad_lookup_binding", "冻结快照的 lookup_bindings 必须是数组"
                )
            compiled = compiler_mod.compile_snapshot(
                snapshot_obj,
                target_version=version,
                lookup_bindings=bindings or None,
            )
            if lost.is_set():
                raise IntentError("intent_lost", "构建期间已被接管，结果作废（§6.3）")
            result = await _build_and_publish(
                db,
                compiled=compiled,
                intent_id=intent.id,
                model_id=model_id,
                version=version,
                owner_instance_id=owner_instance_id,
                root=package_root(root),
                attempt=intent.attempt,
                when=when,
            )
            await finish(
                db,
                intent,
                ok=True,
                result={
                    "package_id": compiled.package_id,
                    "target_version": version,
                    "fingerprints": dict(compiled.fingerprints or {}),
                    "steps": sorted(str(step.step_id) for step in compiled.steps),
                },
            )
            results.append(result)
        except IntentError as exc:  # 被接管：不写终态，如实上报
            try:
                await finish(db, intent, ok=False, error=str(exc))
            except IntentError:
                # 代际已经丢了，再写也写不进去；这正是围栏想要的效果（§6.3）
                pass
            await fail_version(
                db,
                model_id=model_id,
                version=version,
                reason=str(exc),
                intent_id=intent.id,
                attempt=intent.attempt,
            )
            results.append(
                ConsumeResult(
                    intent_id=intent.id,
                    model_id=model_id,
                    target_version=version,
                    status="failed",
                    reason=exc.kind,
                    detail=str(exc),
                )
            )
        except Exception as exc:  # noqa: BLE001 - 编译错误要落到版本 fail_reason 上
            detail = f"{type(exc).__name__}: {exc}"
            await finish(db, intent, ok=False, error=detail)
            await fail_version(
                db,
                model_id=model_id,
                version=version,
                reason=detail,
                intent_id=intent.id,
                attempt=intent.attempt,
            )
            results.append(
                ConsumeResult(
                    intent_id=intent.id,
                    model_id=model_id,
                    target_version=version,
                    status="failed",
                    reason=str(getattr(exc, "kind", "build_failed")),
                    detail=detail,
                )
            )
        finally:
            beat.cancel()
    return results


async def run_forever(
    db: Any,
    *,
    owner_instance_id: str,
    root: Path | str | None = None,
    interval: float = POLL_SECONDS,
    limit: int = BATCH,
    lease_seconds: int = DEFAULT_LEASE_SECONDS,
    should_stop: Callable[[], bool] | None = None,
    on_result: Callable[[ConsumeResult], None] | None = None,
) -> int:
    """常驻循环（`dfc-sched` 起它）；`db` 必须是已打开的连接池，返回累计处理条数。"""
    handled = 0
    while should_stop is None or not should_stop():
        batch = await consume_once(
            db,
            owner_instance_id=owner_instance_id,
            root=root,
            limit=limit,
            lease_seconds=lease_seconds,
        )
        for item in batch:
            handled += 1
            if on_result is not None:
                on_result(item)
        await asyncio.sleep(interval)
    return handled


__all__ = [
    "BATCH",
    "PACKAGE_DIR_ENV",
    "POLL_SECONDS",
    "ConsumeResult",
    "candidates",
    "consume_once",
    "fail_version",
    "package_root",
    "publish_package",
    "run_forever",
]
