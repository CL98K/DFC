"""`dfc-node` 的报告接收与状态协调（`docs/design/数织云DFC架构设计.md:1415`、`:1409`、`:1424-1428`、`:1487-1494`）。

设计口径把 `dfc-node` 定成「控制面单实例报告接收与状态协调服务，**不是节点守护进程**」
（:1415），所以本模块只有两条能力，没有第三条：

1. **接收**（:1424-1428）：节点在 TLS 上主动提交报告；身份、boot、`report_seq` 单调、
   结构、nonce、采样时刻的全部校验与原子去重都在 `dfc/services/node/identity.py` 的
   `record_report` 里（同序号同摘要幂等 200、同序号异内容 409 `node.report_conflict`、
   序号回退 409 `node.report_out_of_order`、时钟偏差 >60 s 只确认不续活）。本模块只补它
   缺的最后一步——**合格**报告把 `lost` 节点拉回 `online`（:1494「独立有效心跳恢复且
   身份/健康门禁满足」）。
2. **协调**（:1409、:1493）：每 ≤10 秒扫一次，把「距最后有效心跳满 180 秒」的 `online`
   节点判 `lost`。不按「连续三轮扫描缺失」提前判死（:1409），不探测端口、不扫描主机
   （:1415），也不让任何被动观察续活（:1428「页面、WS、10 s 总线采样及扫描不续活」）。

失联必须在**告警中心**持续可见，不能只写 `last_error` 与日志（用户 2026-11-29：节点失联
一整天只报了一次）。所以协调器拥有两条状态转换，也拥有与之配套的两条告警动作：

* `online→lost`：本轮真正发生跃迁的节点（`marked_lost`）落一条 `type='node.offline'`、
  `scope='platform'`、`level='warning'` 的**未恢复**告警；同一节点连续多轮失联只把这条
  告警的 `last_seen_at`/`revision` 往前推（一次故障一条告警，不是每轮一条）。
* `lost→online`：节点拿到**当前可信、新鲜**的心跳回到在线后，把该节点仍为 `active` 的
  失联告警按 `heartbeat_recovered` 收口（契约 :1900、可观测性 :178），不留悬挂的 active
  行；下次再失联才新建一条新告警。维护成功、人工 ACK、迟到旧心跳都不恢复。

状态转换只有四条（:1487-1494），协调器只拥有其中两条：`online→lost` 与 `lost→online`。
`pending`（待注册，:1434 不派活）与 `draining`（授权下线）一律不碰——把 pending 判失联会
把「从未接入」和「接入后失联」合并（:1432 明确要求分开）。

重启安全：本模块不缓存任何状态，每轮判定都从 `dfc_node`（`heartbeat_at`，只由独立心跳
`heartbeat_ingest` 推进，§9.13.0）与 `dfc_node_report_cursor`（报告游标）读
权威值，旧接收轮次不会覆盖新状态（:1430）。
"""

from __future__ import annotations

import contextlib
import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, AsyncIterator, Sequence

from dfc.common import timeutil
from dfc.services.node import identity as identity_service
from dfc.services.node import offline as offline_service

log = logging.getLogger("dfc.node.coordinator")

#: 节点失联阈值：距**最后有效心跳**满 180 秒（架构设计 :1409「默认节点 180 秒」、:1493）。
#: 心跳只由合格报告推进（:1428），所以这里量的就是「多久没收到合格报告」。
#:
#: **注意**：自「心跳策略快照冻结」起，判失联的阈值不再取自本常量，而是取该节点
#: `dfc_node.heartbeat_policy->>'node_timeout_seconds'`（架构 :3696「timeout =
#: period × missing_times」、:1054-1063「现存周期沿用原值」）。本常量只作为
#: 文档默认值（60s × 3）的展示口径与 `node_tick` 事件的 `timeout` 字段。
NODE_HEARTBEAT_TIMEOUT_SECONDS = 180.0

#: 超时扫描周期（架构设计 :1409「超时扫描每 10 秒一次」）。
DEFAULT_SCAN_INTERVAL_SECONDS = 10.0

#: 扫描周期的硬上限：超过 10 秒就无法兑现「满 180 秒后 0—10 秒内发现」（:1409、:1493）。
MAX_SCAN_INTERVAL_SECONDS = 10.0

#: 判失联时写进 `dfc_node.last_error` 的原因（页面与接口直接展示这句话）。
LOST_REASON = "距最后有效节点心跳满 180 秒，超时扫描判失联"

#: 节点失联告警的身份（`dfc_alert`）：`type` 由协调器自己定，`scope='platform'`
#: 是因为节点属于平台而不是某个业务空间（`ck_alert_scope` 只允许 platform|workspace，
#: 见 `dfc/store/migrations/0020_bus_alert_ops.sql:139`）。
#:
#: **不复用** `dfc/services/system/alerts.py` 的 `ensure_source_alert`：那个原语把
#: `type='source.no_data'`、`resource_kind='flow_source'` 与 `execution_id`/`resource_id`
#: 必填都钉死了，且 `ON CONFLICT` 只对齐迁移 `0035:135` 那条只管 `source.no_data` 的部分
#: 唯一索引（`alerts.py:1000-1073`）。节点失联是另一条告警，写这条只能自己发 SQL。
ALERT_TYPE = "node.offline"
ALERT_SCOPE = "platform"
ALERT_LEVEL = "warning"
#: 恢复原因：合格且足够新的心跳恢复（`heartbeat_recovered`，`alerts.py:205-217`）。
ALERT_RESOLUTION_REASON = offline_service.RESOLUTION_HEARTBEAT_RECOVERED

#: 失联判定事务（标 `lost` + 写唯一 active 告警）的有界重试次数。
#:
#: 提交前失败必须整体回滚（`lost` 与告警一个都不落），下一轮扫描自愈；**不**在重试用尽后
#: 单独提交 `lost`（交接表 §5.3-13：`lost` 与唯一 active incident 必须同一 PG 事务；单独
#: 提交会留下「已 lost、告警一条没有」，而下一轮只选 `online`，那条告警永久丢失）。
#: 失败原因落进 `SweepResult.alert_failures` 与 ERROR 日志，绝不谎报已写。
ALERT_ATTEMPTS = 3

#: 「这一行有可用的失联阈值」的唯一判据：`sweep` 的判定 CTE 与 `unjudged` 查询共用一份，
#: 免得两处表达式漂移（一处收紧另一处没跟上就会把故障态算成正常）。
#:
#: `heartbeat_policy IS NOT NULL` 必须显式写出来：jsonb 取键在 NULL 上返回 NULL，
#: `NOT (NULL AND ...)` 仍然是 NULL 而不是 TRUE——漏掉这一条，无快照的在线节点会从
#: `unjudged` 里静默消失（既不判活也不判死，却也没人知道）。
_USABLE_TIMEOUT = (
    "heartbeat_policy IS NOT NULL"
    " AND jsonb_typeof(heartbeat_policy -> 'node_timeout_seconds') = 'number'"
    " AND (heartbeat_policy ->> 'node_timeout_seconds') ~ '^[0-9]+$'"
)


def validate_scan_interval(seconds: float) -> float:
    """扫描周期必须落在 `(0, 10]` 秒：再大就破坏 0—10 秒发现窗口（架构设计 :1409）。"""
    try:
        value = float(seconds)
    except (TypeError, ValueError) as exc:
        raise ValueError("扫描周期必须是正数秒") from exc
    if not 0 < value <= MAX_SCAN_INTERVAL_SECONDS:
        raise ValueError(
            f"扫描周期必须在 0（不含）到 {MAX_SCAN_INTERVAL_SECONDS:g} 秒之间："
            "超过 10 秒就无法在「满 180 秒失联」后 0—10 秒内发现（架构设计 :1409）"
        )
    return value


# --------------------------------------------------------------------------- #
# 适配层：`Database`（自带事务）与 `psycopg` 连接（调用方开事务）都支持
# --------------------------------------------------------------------------- #
def _is_database(target: Any) -> bool:
    """`dfc.store.pg.Database` 有 `fetch_all`；`psycopg.AsyncConnection` 没有。"""
    return callable(getattr(target, "fetch_all", None))


async def _fetch_all(
    target: Any, sql: str, params: Sequence[Any] = ()
) -> list[dict[str, Any]]:
    if _is_database(target):
        return [dict(row) for row in await target.fetch_all(sql, params)]
    cursor = await target.execute(sql, params)
    return [dict(row) for row in await cursor.fetchall()]


async def _fetch_value(target: Any, sql: str, params: Sequence[Any] = ()) -> Any:
    if _is_database(target):
        return await target.fetch_value(sql, params)
    rows = await _fetch_all(target, sql, params)
    return next(iter(rows[0].values())) if rows else None


async def _execute(target: Any, sql: str, params: Sequence[Any] = ()) -> int:
    if _is_database(target):
        return int(await target.execute(sql, params) or 0)
    cursor = await target.execute(sql, params)
    return int(cursor.rowcount or 0)


@contextlib.asynccontextmanager
async def _marking_transaction(target: Any) -> AsyncIterator[Any]:
    """把「标 `lost`」与「写失联告警」收进**同一个事务**（审计 N11）。

    两条 SQL 分属两个事务时，进程死在中间就会留下「节点已 `lost`、告警一条没有」：下一轮
    扫描只选 `status='online'`，这次跃迁再也不会被选中，失联告警**永久丢失**。同事务后崩溃
    只会整体回滚，节点仍是 `online`，下一轮照常判失联并告警。

    `Database` 与 `psycopg.AsyncConnection` 都有 `.transaction()`（前者借池连接开事务，后者
    在当前事务上开嵌套事务/保存点）；只有没有该方法的最简适配层才沿用调用方事务。

    告警写入失败时的语义（交接表 §5.3-13）：「提交前失败回滚，提交后外部通知失败不回滚
    事实」。`sweep` 重放整段事务（有限次），用尽即**放弃本轮跃迁**——节点保持 `online`，
    失败进 ERROR 与 `SweepResult.alert_failures`，下一轮扫描照常判定（自愈）；绝不提交
    「无告警的 `lost`」。事务提交之后再发生的失败（COMMIT 回执未知、统计、通知）不回滚已
    提交的事实。
    """
    opener = getattr(target, "transaction", None)
    if not callable(opener):
        yield target
        return
    async with opener() as conn:
        yield conn


# --------------------------------------------------------------------------- #
# 失联告警：一次故障一条 `active`，恢复后收口（D-253）
# --------------------------------------------------------------------------- #
async def _raise_lost_alerts(
    target: Any,
    rows: Sequence[dict[str, Any]],
    *,
    now: datetime,
    reason: str,
) -> tuple[str, ...]:
    """给本轮**真正跃迁**成 `lost` 的节点写/续一条 `node.offline` 告警。

    写入口径全部收在 `dfc/services/node/offline.py`：`state_domain=node_health`、
    `data.state=lost|online`、同一 `(node_id,type)` 至多一条 `active`。这里只做转发，
    免得告警 DTO 的字段口径散落在两处（差异文档 §94-96）。
    """
    return await offline_service.raise_lost(target, rows, now=now, reason=reason)


async def _resolve_recovered_alerts(
    target: Any, node_id: str, *, now: datetime
) -> tuple[str, ...]:
    """节点心跳回来（`lost→online`）后收口它仍 `active` 的失联告警。

    判定收在 `offline.resolve`：库里节点状态必须是 `online`/`pending`，且
    `heartbeat_at` 必须晚于告警的 `last_seen_at`。幂等重放、迟到旧心跳、ACK 与维护
    成功都不会写 `online`，因此在这里一条也收口不了（差异文档 §94-96）。
    """
    return await offline_service.resolve(target, node_id, now=now)


def _int_or_none(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _text_or_none(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


# --------------------------------------------------------------------------- #
# 状态协调
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class SweepResult:
    """一轮超时扫描的结论；`dfc-node` 的 `node_tick` 事件是它的投影。"""

    nodes: int
    online: int
    marked_lost: tuple[str, ...] = ()
    by_status: dict[str, int] = field(default_factory=dict)
    #: `online` 但**没有可用心跳策略快照**的节点：按架构 :3696「无快照不能上线、不能授租」
    #: 处理——本模块既不判它活也不判它死，调度侧也不得给它授租。运维需要「受控重新
    #: 建立在线周期」（或迁移 0030 回填）才能把它带回可判定状态。
    unjudged: tuple[str, ...] = ()
    #: 本轮落/续了 `node.offline` 告警的节点（= `marked_lost` 的投影，单独成键是为了让
    #: 事件消费方能直接看出「告警中心这一轮是否被写过」，不必再去查库）。
    alerted: tuple[str, ...] = ()
    #: 写失联告警失败的尝试（`类型: 原因`），空元组表示这一轮告警写入没有出过错。
    #: 非空而 `alerted` 为空 = **节点已判失联但这轮没写成告警**（失败可见，不是静默）。
    alert_failures: tuple[str, ...] = ()

    @property
    def stale(self) -> int:
        """本轮被判失联的行数（`stale` 是页面/事件沿用的名字）。"""
        return len(self.marked_lost)

    @property
    def updated(self) -> int:
        """本轮真的发生状态写入的行数（只有 `online→lost` 会写）。"""
        return len(self.marked_lost)

    @property
    def skipped(self) -> int:
        """纳入统计但本轮未转换的行数（pending/draining/lost/未到阈值）。"""
        return self.nodes - self.updated

    def as_event(self) -> dict[str, Any]:
        return {
            # `nodes` = 本轮纳入协调的 dfc_node 行数（pending/draining/lost 也在内，
            # 它们只是不参与转换），`stale` = 本轮被判失联的行数，
            # `updated`/`skipped` = 实际写入 / 未转换的行数（两者之和 == `nodes`）。
            "nodes": self.nodes,
            "online": self.online,
            "stale": self.stale,
            "updated": self.updated,
            "skipped": self.skipped,
            "marked_lost": list(self.marked_lost),
            "by_status": dict(self.by_status),
            # 无快照的在线节点：既不判活也不判死，只能由运维「受控重新建立在线周期」。
            # 单独成键而不是塞进 `skipped`，因为它是**故障态**，需要告警而不是被平均数埋掉。
            "unjudged": list(self.unjudged),
            # 本轮真正写进 `dfc_alert` 的节点（一次跃迁一条告警；续写不新增行）。
            "alerted": list(self.alerted),
        }


#: 「本轮谁该被判失联」的唯一一份 SQL：重试与兜底（只提交标 `lost`）共用同一份判据，
#: 免得两处表达式漂移。只动 `online`，所以重复执行是幂等的（第二轮不会再多标一行）。
_MARK_LOST_SQL = (
    "WITH judged AS ("
    "  SELECT id, COALESCE(heartbeat_at, registered_at) AS last_seen,"
    f"         CASE WHEN {_USABLE_TIMEOUT}"
    "              THEN (heartbeat_policy ->> 'node_timeout_seconds')::int END AS timeout_s"
    "    FROM dfc_node WHERE status = 'online'"
    ") "
    "UPDATE dfc_node n SET status = 'lost', last_error = COALESCE(n.last_error, %s)"
    "  FROM judged j"
    " WHERE n.id = j.id AND n.status = 'online'"
    "   AND j.timeout_s IS NOT NULL AND j.timeout_s > 0"
    "   AND j.last_seen <= %s - make_interval(secs => j.timeout_s)"
    " RETURNING n.id, n.name, j.timeout_s, j.last_seen"
)


async def sweep(
    target: Any,
    *,
    now: datetime | None = None,
    reason: str = LOST_REASON,
) -> SweepResult:
    """把「距最后有效心跳满该节点**冻结阈值**」的 `online` 节点判 `lost`（架构设计 :1493）。

    - 只动 `online`：四条转换里只有 `online→lost` 归协调器（:1487-1494），
      `pending`/`draining`/`lost` 一律不碰。
    - **判据来自快照，不是全局常量**（架构 :3696、:1054-1063）：逐行取
      `heartbeat_policy->>'node_timeout_seconds'`（= 该节点上线时冻结的
      `node_period_seconds × missing_times`），所以设置被调小不会追溯缩短已建立的在线周期，
      同一轮扫描里两个节点用各自的阈值也不会互相影响。
    - **没有可用快照的在线节点既不判活也不判死**：`heartbeat_policy IS NULL`（或六键里
      `node_timeout_seconds` 不是正整数）时无法得知该节点的失联阈值，按架构 :3696
      「无快照不能上线/不能授租」处理——`sweep` 跳过它，并把它列进
      `SweepResult.unjudged` 供运维发现（`unjudged` 非空是故障态，不是正常空转）。
    - 判据是 `heartbeat_at`（只由独立心跳推进，§9.13.0；合格报告不再续租）；它为空时退回
      `registered_at`——
      已经 online 却一次心跳都没记过的行不能永远免检。
    - `>= 阈值` 即判失联（文档说「满 180 秒」），因此恰好 180 秒也算失联。
    - 不用 `sampled_at`：样例龄与心跳龄是两件事（:1428「成功样本龄超过 180 s 后无效」讲的是
      监控值展示，不是存活判定）；拿样例当活证会把「没带容量的合格报告」误判成失联。
    """
    now_dt = now or timeutil.utcnow()
    # `_USABLE_TIMEOUT` 是「该行能否被判」的唯一判据：jsonb 类型必须是 number 且文本形如
    # 非负整数（`revision`/坏数据/手工写进去的字符串都不会被 ::int 打崩整轮扫描）。
    # 标 `lost` 与写告警**同事务**（审计 N11）。分两个事务时，进程恰好死在中间会留下
    # 「节点已 `lost`、告警一条没有」；而下一轮只选 `status='online'`，这次跃迁再也不会
    # 被选中，失联告警永久丢失。同事务后崩溃只会整体回滚，下一轮照常判失联并告警。
    # 告警**写入报错**（不是崩溃）时：重放 `ALERT_ATTEMPTS` 次；用尽即**放弃本轮跃迁**
    # （不单独提交 `lost`）——交接表 §5.3-13 要求 `lost` 与唯一 active incident 同一事务，
    # 提交前失败一律回滚：节点留在 `online` 等下一轮自愈，失败进 `alert_failures`。
    marked: tuple[str, ...] = ()
    alerted: tuple[str, ...] = ()
    failures: list[str] = []
    committed = False
    for attempt in range(1, ALERT_ATTEMPTS + 1):
        try:
            async with _marking_transaction(target) as conn:
                rows = await _fetch_all(conn, _MARK_LOST_SQL, (reason, now_dt))
                marked = tuple(sorted(str(row["id"]) for row in rows))
                if marked:
                    log.warning("超时扫描判失联：%s", "、".join(marked))
                    # 一次跃迁一条告警：这里只喂 `marked`（本轮真正从 online 变成 lost 的
                    # 节点），已经 lost 的节点不会重复进榜，所以连续扫描不会把告警中心刷成
                    # 一串。写告警失败会连 `lost` 一起回滚，于是下面的重试重跑同一份判据。
                    alerted = await _raise_lost_alerts(conn, rows, now=now_dt, reason=reason)
            committed = True
            break
        except Exception as exc:  # noqa: BLE001 - 记录后重试；用尽即放弃本轮跃迁
            detail = f"{type(exc).__name__}: {str(exc)[:200]}"
            failures.append(detail)
            log.error(
                "失联判定事务（标 lost + 写失联告警）第 %d/%d 次失败：%s",
                attempt,
                ALERT_ATTEMPTS,
                detail,
            )
            marked, alerted = (), ()
    if not committed:
        # 用尽：**不**单独提交 `lost`（交接表 §5.3-13）。节点仍是 `online`，下一轮扫描照常
        # 判定；「已 lost、告警一条没有」不可自愈（下一轮只选 `online`），比晚一轮标失联
        # 危险得多。若上一轮其实是「COMMIT 回执未知」，事实已提交、节点已 lost、告警也在
        # 同一事务里写进去了，重试会看到 0 行 online 而不再重复跃迁。
        log.error(
            "失联判定事务连续 %d 次失败，本轮放弃标 lost（节点保持 online，下一轮重试）：%s",
            ALERT_ATTEMPTS,
            failures[-1] if failures else "unknown",
        )
    unjudged_rows = await _fetch_all(
        target,
        "SELECT id FROM dfc_node WHERE status = 'online'"
        f" AND NOT ({_USABLE_TIMEOUT})",
    )
    unjudged = tuple(sorted(str(row["id"]) for row in unjudged_rows))
    if unjudged:
        log.error(
            "在线但无可用心跳策略快照，不可判失联也不可调度（需受控重新建立在线周期）：%s",
            "、".join(unjudged),
        )
    counts = await _fetch_all(
        target, "SELECT status, count(*) AS n FROM dfc_node GROUP BY status"
    )
    by_status = {str(row["status"]): int(row["n"]) for row in counts}
    return SweepResult(
        nodes=sum(by_status.values()),
        online=by_status.get("online", 0),
        marked_lost=marked,
        by_status=by_status,
        unjudged=unjudged,
        alert_failures=tuple(failures),
        alerted=alerted,
    )


async def accept_report(
    conn: Any,
    node_id: str,
    node_identity: dict[str, Any],
    payload: dict[str, Any],
    *,
    ip: str | None = None,
) -> tuple[int, dict[str, Any]]:
    """接收一份节点报告并在同事务里协调节点状态（架构设计 :1424-1428、:1487-1494）。

    身份、结构、序号、采样时刻的校验全部走 `dfc/services/node/identity.py:925` 的
    `record_report`（本次不重写、不降级）。返回值与 `record_report` 一致：202 新收 / 200
    幂等重放，失败抛 `ApiError`（`node.report_conflict`、`node.report_out_of_order` 等）。

    「合格报告把失联节点拉回在线」（架构设计 :1494）由 `_advance_node_sample` 的
    `status = CASE WHEN status IN ('pending','lost') THEN 'online' ELSE status END`
    一次写完，`metric_quality == 'good'` 是它的前置条件。本函数因此**不再补写状态**：
    早先为了绕开 identity 侧缺 lost 分支而加的 `restore_online` 已随分支补齐删除
    （见 D-120），留着只会让读代码的人以为有两条路径。

    报告落库之后要收口告警：节点此刻若已回到 `online`/`pending`，把它仍为 `active` 的
    `node.offline` 告警按 `heartbeat_recovered` 关掉（契约 :1900；D-253 的旧口径
    `data_resumed` 已废弃）。判定读的是**库里刚写完的状态**，所以幂等重放（200）与
    不合格报告（`metric_quality != 'good'`，identity 侧不会把 `lost` 拉回在线）都
    不会误关告警。
    """
    status, body = await identity_service.record_report(
        conn, node_id, node_identity, payload, ip=ip
    )
    resolved = await _resolve_recovered_alerts(conn, node_id, now=timeutil.utcnow())
    if resolved:
        log.info("节点恢复，失联告警收口 %s 条：%s", len(resolved), "、".join(resolved))
    return status, body
