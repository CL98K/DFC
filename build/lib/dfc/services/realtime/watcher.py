"""库扫描 watcher：把数据库里的变化变成 WS 事件（架构 §8.19）。

为什么是「接口面自己扫库」而不是「worker 发事件、接口面订阅」
--------------------------------------------------------------
§8.19.1 明确否决了让 `dfc-worker` 发 NATS 事件、由接口面订阅的做法：实时性虽好，
但界面推送的可用性会因此依赖 NATS。所以 `dfc-api` 进程每 500ms 自己做一次**有界**
的库扫描，浏览器订阅复用同一次扫描的结果——查询频率不随订阅人数增长，只有分发成本
随订阅量增长。

怎么发现变更（§8.19.2 的硬规矩）
--------------------------------
- 以 `(entity_type, primary_key) → rev` 比较上次看过的值；`rev` 只在本实体内递增
  （每个影响读模型的 UPDATE 同事务 `rev = rev + 1`）。
- **绝不**用 `MAX(rev)`、也**绝不**用 `WHERE rev > 全局游标`：那样会漏事件（A 行
  rev=100 之后 B 行 rev=2 就永远看不见）。所以这里每轮都读回完整的有界读模型再逐行比。
- **先保留上轮监视集合再读本轮**：执行从「活跃」变成终态时仍要发终态事件，不能因为
  它离开活跃集合就静默消失。
- 实体消失时用「前后主键集差」发删除事件（`execution.removed`）。
- 轮次超过 500ms 时不并发堆积查询：`busy` 期间直接跳过本轮，并记录滞后（§8.19.2）。

本模块只读库 + 调 `Hub.publish*`，不 import tornado，便于确定性单测。
"""

from __future__ import annotations

import logging
import time
from datetime import timedelta
from typing import Any

from dfc.common import timeutil
from dfc.services.exec import execution as execution_service
from dfc.services.node import node as node_service
from dfc.services.realtime import protocol as ws
from dfc.services.system import alerts as alerts_service
from dfc.services.system import overview as overview_service

log = logging.getLogger(__name__)

#: 扫描周期（§8.19.1 写死 500ms）。
WATCH_INTERVAL_SECONDS = 0.5
#: 单轮最多看多少条执行 / 日志 / 块 / 节点 / 告警（有界，§8.19.2）。
MAX_WATCH_EXECUTIONS = 200
MAX_LOG_EVENTS = 200
MAX_CHUNK_EVENTS = 200
MAX_NODES = 200
MAX_ALERTS = 200
#: 块事件的时间回看窗口：`dfc_exec_chunk.created_at` 是秒级 TEXT，多回看几秒防漏。
CHUNK_LOOKBACK_SECONDS = 5
#: `overview` topic 的计数键（§8.15 `counters.updated` 只含变化字段）。
COUNTER_KEYS = (
    "datasources",
    "datasources_error",
    "models",
    "flows",
    "nodes_online",
    "nodes_total",
    "running_executions",
    "today_rows",
    # 全局总览「信息量」增量键（`overview_service.payload` 已算出，纳入差异比对即可
    # 让总览页的告警/今日执行/节点/已发布/下次调度/今日按小时行数在 WS 上同步刷新，
    # 不额外增加查询）。
    "alerts",
    "executions_today",
    "nodes",
    "published",
    "schedule_next",
    "rows_hourly",
)
TERMINAL_STATUSES = overview_service.TERMINAL_STATUSES
ACTIVE_STATUSES = execution_service.ACTIVE_STATUSES

EXECUTIONS_SQL = (
    "SELECT e.id, e.flow_id, e.release, e.run_id, e.status, e.trigger_kind,"
    " e.started_at, e.stopped_at, e.elapsed_ms, e.blocks_done, e.blocks_total,"
    " e.rows_total, e.steps_done, e.steps_total, e.rev"
    " FROM dfc_execution e"
    " WHERE e.status = ANY(%s) OR e.id = ANY(%s)"
    " ORDER BY e.started_at DESC NULLS LAST, e.id DESC"
    " LIMIT %s"
)
STEPS_SQL = (
    "SELECT execution_id, step_id, name, status, blocks_in, blocks_out, rows, lag,"
    " worker, started_at, finished_at, cost_ms, attempt, epoch, fail_reason, rev"
    " FROM dfc_exec_step WHERE execution_id = ANY(%s)"
    " ORDER BY execution_id, step_id"
    " LIMIT %s"
)
LOGS_SQL = (
    "SELECT id, execution_id, step_id, ts, level, msg, trace_id"
    " FROM dfc_exec_log WHERE execution_id = ANY(%s) AND id > %s"
    " ORDER BY id LIMIT %s"
)
CHUNKS_SQL = (
    "SELECT execution_id, step_id, partition_id, chunk_id, edge_id, attempt, epoch,"
    " revision, chunk_no, rows, bytes, status"
    " FROM dfc_exec_chunk WHERE execution_id = ANY(%s) AND created_at >= %s"
    " ORDER BY created_at DESC, chunk_no DESC"
    " LIMIT %s"
)
NODES_SQL = (
    "SELECT id, name, ip, os, arch, status, cpu_logical_cores, mem_total_mb, cpu_pct,"
    " mem_mb, quota, quota_source, quota_revision, running, heartbeat_at, sampled_at,"
    " sample_attempt_at, version, last_error"
    " FROM dfc_node ORDER BY id LIMIT %s"
)
ALERTS_SQL = (
    "SELECT id, level, type, title, target, ts, status, scope, workspace_id"
    " FROM dfc_alert ORDER BY ts DESC, id DESC LIMIT %s"
)


class Watcher:
    """一次扫描 = 一轮差分 = 若干 `Hub.publish`。"""

    def __init__(self, db: Any, hub: Any) -> None:
        self._db = db
        self._hub = hub
        #: (entity_type, primary_key) → rev，§8.19.2 的唯一比较依据
        self._revs: dict[tuple[str, str], int] = {}
        #: 上轮监视的执行集合（活跃 ∪ 已订阅），保证离开活跃集合时仍发终态
        self._watch: set[str] = set()
        #: 已发 `execution.finished` 的执行 → 见到终态的时刻（用于到期淘汰）
        self._finished_at: dict[str, float] = {}
        #: `dfc_exec_log.id` 全局游标（日志事件可丢，§8.15.1）
        self._log_cursor: int = 0
        #: 块身份 → revision（块的复合主键是 (执行,步骤,分区,块,尝试,世代)）
        self._chunk_revs: dict[tuple[str, str, str, str, int, int], int] = {}
        self._alert_state: dict[str, str] = {}
        self._node_state: dict[str, tuple] = {}
        self._counters: dict[str, Any] = {}
        self.busy = False
        self.last_lag_ms = 0.0
        self.rounds = 0

    # ---- 对外 ---------------------------------------------------------------

    async def tick(self, now: float | None = None) -> dict[str, int]:
        """跑一轮扫描；返回本轮各事件计数（便于日志与测试断言）。"""
        stats: dict[str, int] = {}
        if self.busy:
            # §8.19.2：上一轮还没完，绝不把查询堆起来
            return {"skipped": 1}
        topics = set(self._hub.subscribed_topics())
        if not topics:
            # 没人在看就不扫：扫描结果只服务订阅者，空转纯属浪费连接
            return {}
        self.busy = True
        started = time.monotonic()
        try:
            exec_topics = {
                name[len(ws.TOPIC_EXECUTION_PREFIX) :]
                for name in topics
                if name.startswith(ws.TOPIC_EXECUTION_PREFIX)
            }
            if exec_topics or ws.TOPIC_EXECUTIONS in topics or ws.TOPIC_OVERVIEW in topics:
                await self._scan_executions(stats, exec_topics, topics)
            if ws.TOPIC_NODES in topics:
                await self._scan_nodes(stats)
            if ws.TOPIC_ALERTS in topics:
                await self._scan_alerts(stats)
            if ws.TOPIC_OVERVIEW in topics:
                await self._scan_counters(stats)
        except Exception:  # 扫描失败不能让整个进程的推送停摆，下一轮重试即可
            log.exception("实时推送的库扫描失败")
            stats["error"] = stats.get("error", 0) + 1
        finally:
            self.busy = False
            self.rounds += 1
            self.last_lag_ms = (time.monotonic() - started) * 1000
        if self.last_lag_ms > WATCH_INTERVAL_SECONDS * 1000:
            # §8.19.2：慢了就如实记录，不宣称仍达 500ms
            log.warning(
                "库扫描耗时 %.0fms，超过 %.0fms 周期（已合并待发状态）",
                self.last_lag_ms,
                WATCH_INTERVAL_SECONDS * 1000,
            )
        return stats

    # ---- 执行与步骤（§8.15 execution:<id> / executions / overview） ----------

    async def _scan_executions(
        self, stats: dict[str, int], exec_topics: set[str], topics: set[str]
    ) -> None:
        previous = set(self._watch)
        wanted = previous | exec_topics
        rows = await self._db.fetch_all(
            EXECUTIONS_SQL, (list(ACTIVE_STATUSES), list(wanted), MAX_WATCH_EXECUTIONS)
        )
        seen: set[str] = set()
        for row in rows:
            execution_id = str(row.get("id") or "")
            if not execution_id:
                continue
            seen.add(execution_id)
            rev = _int(row.get("rev"))
            key = ("execution", execution_id)
            changed = self._revs.get(key) != rev
            status = str(row.get("status") or "")
            if changed:
                self._revs[key] = rev
                if execution_id in exec_topics:
                    self._hub.publish(
                        f"{ws.TOPIC_EXECUTION_PREFIX}{execution_id}",
                        "summary.updated",
                        execution_service.summary_block(row),
                    )
                    stats["summary"] = stats.get("summary", 0) + 1
                if ws.TOPIC_EXECUTIONS in topics:
                    self._hub.publish(
                        ws.TOPIC_EXECUTIONS, "execution.upserted", execution_service.list_item(row)
                    )
                    stats["upserted"] = stats.get("upserted", 0) + 1
            if status in TERMINAL_STATUSES and execution_id not in self._finished_at:
                # 终态事件不可丢（§8.15.1）：只在第一次看到终态时发一次
                self._finished_at[execution_id] = time.monotonic()
                if execution_id in exec_topics:
                    self._hub.publish(
                        f"{ws.TOPIC_EXECUTION_PREFIX}{execution_id}",
                        "execution.finished",
                        {
                            "status": status,
                            "stopped_at": (
                                timeutil.fmt(row["stopped_at"])
                                if row.get("stopped_at")
                                else ""
                            ),
                            "elapsed_ms": _int(row.get("elapsed_ms")),
                            "blocks_done": _int(row.get("blocks_done")),
                            "rows_total": _int(row.get("rows_total")),
                        },
                    )
                    stats["finished"] = stats.get("finished", 0) + 1
        # 执行被删除：前后主键集差（§8.19.2）
        gone = previous - seen
        if gone and ws.TOPIC_EXECUTIONS in topics:
            for execution_id in gone:
                self._hub.publish(ws.TOPIC_EXECUTIONS, "execution.removed", {"id": execution_id})
                stats["removed"] = stats.get("removed", 0) + 1
        for execution_id in list(self._finished_at):
            if time.monotonic() - self._finished_at[execution_id] > ws.FINISHED_TOPIC_TTL_SECONDS:
                self._finished_at.pop(execution_id, None)
                self._revs.pop(("execution", execution_id), None)
        # 下一轮的监视集合 = 本轮活跃 ∪ 正在被订阅的执行。
        # 终态执行留在集合里只为把终态事件发出去，之后由 sweep 的 TTL 负责淘汰。
        active = {
            str(row.get("id") or "")
            for row in rows
            if str(row.get("status") or "") in ACTIVE_STATUSES
        }
        self._watch = active | exec_topics

        watched = sorted(set(exec_topics) | active)
        if not watched:
            return
        await self._scan_steps(stats, watched, exec_topics)
        await self._scan_chunks(stats, sorted(exec_topics))
        await self._scan_logs(stats, sorted(exec_topics))

    async def _scan_steps(
        self, stats: dict[str, int], watched: list[str], exec_topics: set[str]
    ) -> None:
        rows = await self._db.fetch_all(STEPS_SQL, (watched, MAX_WATCH_EXECUTIONS * 4))
        for row in rows:
            execution_id = str(row.get("execution_id") or "")
            if execution_id not in exec_topics:
                continue  # 只有订阅了该执行才有 step.updated 的去处
            key = ("step", f"{execution_id}:{row.get('step_id') or ''}")
            rev = _int(row.get("rev"))
            if self._revs.get(key) == rev:
                continue
            self._revs[key] = rev
            self._hub.publish(
                f"{ws.TOPIC_EXECUTION_PREFIX}{execution_id}",
                "step.updated",
                execution_service.step_item(row),
            )
            stats["step"] = stats.get("step", 0) + 1

    async def _scan_chunks(self, stats: dict[str, int], exec_topics: list[str]) -> None:
        if not exec_topics:
            return
        since = timeutil.fmt(
            timeutil.now().replace(microsecond=0) - timedelta(seconds=CHUNK_LOOKBACK_SECONDS)
        )
        rows = await self._db.fetch_all(CHUNKS_SQL, (exec_topics, since, MAX_CHUNK_EVENTS))
        for row in rows:
            execution_id = str(row.get("execution_id") or "")
            identity = (
                execution_id,
                str(row.get("step_id") or ""),
                str(row.get("partition_id") or ""),
                str(row.get("chunk_id") or ""),
                _int(row.get("attempt")),
                _int(row.get("epoch")),
            )
            revision = _int(row.get("revision"))
            if self._chunk_revs.get(identity) == revision:
                continue
            self._chunk_revs[identity] = revision
            status = str(row.get("status") or "")
            self._hub.publish(
                f"{ws.TOPIC_EXECUTION_PREFIX}{execution_id}",
                "chunk.committed",
                {
                    "execution_id": execution_id,
                    "edge_id": str(row.get("edge_id") or ""),
                    "partition_id": identity[2],
                    "chunk_id": identity[3],
                    "attempt": identity[4],
                    "epoch": identity[5],
                    "revision": revision,
                    "state": execution_service.chunk_state(status),
                    "rows": _int(row.get("rows")),
                    "bytes": _int(row.get("bytes")),
                },
            )
            stats["chunk"] = stats.get("chunk", 0) + 1

    async def _scan_logs(self, stats: dict[str, int], exec_topics: list[str]) -> None:
        if not exec_topics:
            return
        rows = await self._db.fetch_all(
            LOGS_SQL, (exec_topics, self._log_cursor, MAX_LOG_EVENTS)
        )
        if not rows:
            return
        for row in rows:
            step_id = str(row.get("step_id") or "")
            text, truncated = ws.truncate_log(str(row.get("msg") or ""))
            payload = {
                "id": _int(row.get("id")),
                "ts": str(row.get("ts") or ""),
                "level": str(row.get("level") or ""),
                "step_id": step_id,
                "text": text,
                "truncated": truncated,
            }
            # 日志事件不消耗状态 seq、不进环形缓冲（§8.15.1）
            self._hub.publish_log(
                f"{ws.TOPIC_EXECUTION_PREFIX}{str(row.get('execution_id') or '')}",
                ws.LOG_EVENT_KIND,
                payload,
            )
            stats["log"] = stats.get("log", 0) + 1
            self._log_cursor = max(self._log_cursor, _int(row.get("id")))

    # ---- 节点 / 告警 / 概览计数 ---------------------------------------------

    async def _scan_nodes(self, stats: dict[str, int]) -> None:
        rows = await self._db.fetch_all(NODES_SQL, (MAX_NODES,))
        for row in rows:
            node_id = str(row.get("id") or "")
            if not node_id:
                continue
            signature = (
                str(row.get("status") or ""),
                _int(row.get("cpu_pct")),
                _int(row.get("mem_mb")),
                _int(row.get("quota")),
                _int(row.get("running")),
                str(row.get("heartbeat_at") or ""),
                str(row.get("sampled_at") or ""),
                str(row.get("version") or ""),
                str(row.get("last_error") or ""),
            )
            if self._node_state.get(node_id) == signature:
                continue
            self._node_state[node_id] = signature
            self._hub.publish(ws.TOPIC_NODES, "node.updated", node_service.node_item(row))
            stats["node"] = stats.get("node", 0) + 1

    async def _scan_alerts(self, stats: dict[str, int]) -> None:
        rows = await self._db.fetch_all(ALERTS_SQL, (MAX_ALERTS,))
        for row in rows:
            alert_id = str(row.get("id") or "")
            if not alert_id:
                continue
            status = str(row.get("status") or "")
            # 归属信息随事件下发：hub 要按订阅者过滤（§9.15 末段），
            # 没有 scope/workspace_id 就无法判断该不该推给这条连接。
            scope_value = str(row.get("scope") or "")
            workspace_id = str(row.get("workspace_id") or "") or None
            previous = self._alert_state.get(alert_id)
            if previous is None:
                self._alert_state[alert_id] = status
                payload = dict(alerts_service.shape(row))
                payload["scope"] = scope_value
                payload["workspace_id"] = workspace_id
                self._hub.publish(ws.TOPIC_ALERTS, "alert.created", payload)
                stats["alert"] = stats.get("alert", 0) + 1
            elif previous != status:
                self._alert_state[alert_id] = status
                self._hub.publish(
                    ws.TOPIC_ALERTS,
                    "alert.acked",
                    {
                        "id": alert_id,
                        "status": alerts_service.status_label(status),
                        "scope": scope_value,
                        "workspace_id": workspace_id,
                    },
                )
                stats["acked"] = stats.get("acked", 0) + 1

    async def _scan_counters(self, stats: dict[str, int]) -> None:
        payload = await overview_service.payload(self._db, None)
        current = {key: payload.get(key) for key in COUNTER_KEYS}
        changed = {key: value for key, value in current.items() if self._counters.get(key) != value}
        self._counters = current
        if not changed:
            return
        # §8.15：`counters.updated` 只含变化字段，前端浅合并
        self._hub.publish(ws.TOPIC_OVERVIEW, "counters.updated", changed)
        stats["counters"] = stats.get("counters", 0) + 1


# ---- 小工具 -----------------------------------------------------------------


def _int(value: Any) -> int:
    if value is None or isinstance(value, bool):
        return 0
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0
