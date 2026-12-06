"""§6.3 四类目标的同步事实采样：身份、备份链、主机预算（+ broker 预算留位）。

分工（不新增写者）：

* **事实来源**：``dfc_node_identity``（身份集合）、``dfc_backup_run`` /
  ``dfc_backup_drill``（备份链 D05）、``dfc_node.quota`` / ``running``（主机
  slot 预算：登记硬配额与同口径可信计量）。全部**只读**，不写库、不改状态。
* **阈值判断**：留在 ``dfc/cli/monitor.py`` 的 Supervisor（与既有依赖/组件规则
  一致）；本模块只把「可观测到的原始事实」整理成 dict，不做 fault 判定。
* **失败语义**：任何读取失败/缺行都由调用方落 ``observation_unknown``，绝不返回
  0 或 healthy —— 「无观测不直接宣布链丢失」（``可观测性.md:220``）。

设计来源：``docs/design/可观测性.md:216-225`` §6.3 平台规则表的第 3–5 行。
取值假设与待确认项见 ``docs/impl/文档与实现差异.md`` §9.34。
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

import psycopg
from psycopg.rows import dict_row

from dfc.common import timeutil
from dfc.services.monitor.write import CONNECT_TIMEOUT, HOST_BUDGET_RESOURCE_EXEC_SLOTS

#: 备份链 RPO 目标（秒）：与 ``dfc/services/system/backup.py:55`` 的
#: ``RPO_TARGET_SECONDS = 900``（15min）同值；此处复制常量是为了让采样模块不
#: 依赖备份服务的写路径，改动两处必须同步（§9.34 待确认项 T1）。
BACKUP_RPO_TARGET_SECONDS = 900
#: 备份链保留目标（天）：与 ``dfc/services/system/backup.py:59`` 的
#: ``RETENTION_DAYS = 30`` 同值，同上需同步。
BACKUP_RETENTION_DAYS = 30
#: 单批读取多少条身份集合/预算目标；每次采样按主键游标翻页读全（审查 C05），
#: 既避免一次性把大表读进内存，也不再把第 201 个之后的节点永久漏掉。
FACT_TARGET_LIMIT = 200

#: 身份集合事实：只统计「未删除节点」名下的身份行；节点已删除的身份不参与
#: 判定（撤销是预期动作，不是故障）。无身份行的节点不出现在结果里 —— 没有
#: 登记预期就没有目标，绝不凭缺失判 fault。
_IDENTITY_SQL = (
    "SELECT i.node_id AS node_id,"
    " COUNT(*) FILTER (WHERE i.state = 'active') AS active_identities,"
    " COUNT(*) AS total_identities,"
    " MAX(i.revoked_at) AS last_revoked_at"
    " FROM public.dfc_node_identity i"
    " LEFT JOIN public.dfc_node n ON n.id = i.node_id"
    " WHERE (n.id IS NULL OR n.deleted_at IS NULL)"
    "   AND i.node_id > %s"
    " GROUP BY i.node_id"
    " ORDER BY i.node_id"
    " LIMIT %s"
)

#: 备份链事实：最近一条成功的全量/增量备份（RPO 判定用）与最近一次演练。
_BACKUP_RUN_SQL = (
    "SELECT finished_at, state, kind FROM public.dfc_backup_run"
    " WHERE state = 'succeeded' AND kind IN ('full', 'incremental')"
    " ORDER BY finished_at DESC NULLS LAST LIMIT 1"
)
_BACKUP_DRILL_SQL = (
    "SELECT finished_at, verified_ok FROM public.dfc_backup_drill"
    " ORDER BY finished_at DESC NULLS LAST LIMIT 1"
)
#: 保留目标事实：现存最近一次全量备份的时间（30d 保留判定的下界证据）。
_BACKUP_RETENTION_SQL = (
    "SELECT MIN(finished_at) AS oldest_full_at, MAX(finished_at) AS newest_full_at"
    " FROM public.dfc_backup_run"
    " WHERE state = 'succeeded' AND kind = 'full'"
)

#: 主机预算事实：登记硬配额（quota）与同口径计量（running）。两者都是
#: ``dfc_node`` 的 NOT NULL 列，缺行=计量缺失（不当作 0）。
_HOST_BUDGET_SQL = (
    "SELECT id AS node_id, quota, running, sampled_at FROM public.dfc_node"
    " WHERE deleted_at IS NULL"
    "   AND id > %s"
    " ORDER BY id"
    " LIMIT %s"
)


def _connect(dsn: str):
    return psycopg.connect(
        dsn,
        connect_timeout=CONNECT_TIMEOUT,
        autocommit=True,
        row_factory=dict_row,
    )


def read_identity_facts(dsn: str) -> list[dict[str, Any]]:
    """每个登记节点的身份集合摘要（``active_identities`` / ``total_identities``）。"""

    facts: list[dict[str, Any]] = []
    cursor = ""
    with _connect(dsn) as conn:
        while True:
            rows = conn.execute(_IDENTITY_SQL, (cursor, FACT_TARGET_LIMIT)).fetchall()
            facts.extend(
                {
                    "node_id": str(row["node_id"]),
                    "active_identities": int(row["active_identities"] or 0),
                    "total_identities": int(row["total_identities"] or 0),
                    "last_revoked_at": row["last_revoked_at"],
                }
                for row in rows
            )
            if len(rows) < FACT_TARGET_LIMIT:
                return facts
            cursor = str(rows[-1]["node_id"])


def read_backup_facts(dsn: str, *, now: datetime | None = None) -> dict[str, Any]:
    """备份链事实：``state`` ∈ ``ok`` / ``stale`` / ``missing`` + 年龄与目标值。

    ``missing``（没有任何成功备份行）**不是** fault：链是否丢失要由已登记 D05
    检查宣布，采样侧只报观测缺失。
    """

    moment = now or timeutil.utcnow()
    with _connect(dsn) as conn:
        run = conn.execute(_BACKUP_RUN_SQL).fetchone() or {}
        drill = conn.execute(_BACKUP_DRILL_SQL).fetchone() or {}
        retention = conn.execute(_BACKUP_RETENTION_SQL).fetchone() or {}
    finished_at = run.get("finished_at")
    age_seconds: int | None = None
    if isinstance(finished_at, datetime):
        age_seconds = int(max(0.0, (moment - finished_at).total_seconds()))
    if age_seconds is None:
        state = "missing"
    elif age_seconds > BACKUP_RPO_TARGET_SECONDS:
        state = "stale"
    else:
        state = "ok"
    oldest_full_at = retention.get("oldest_full_at")
    retention_age_days: int | None = None
    if isinstance(oldest_full_at, datetime):
        retention_age_days = int(max(0.0, (moment - oldest_full_at).total_seconds() // 86400))
    return {
        "state": state,
        "last_success_at": finished_at,
        "age_seconds": age_seconds,
        "rpo_target_seconds": BACKUP_RPO_TARGET_SECONDS,
        "retention_days": BACKUP_RETENTION_DAYS,
        "retention_age_days": retention_age_days,
        "drill_at": drill.get("finished_at"),
        "drill_verified_ok": drill.get("verified_ok"),
        "evidence_revision": age_seconds if age_seconds is not None else 0,
    }


def read_host_budget_facts(dsn: str) -> list[dict[str, Any]]:
    """每个未删除节点的一条 slot 预算事实：``quota``（硬配额）vs ``running``。"""

    facts: list[dict[str, Any]] = []
    cursor = ""
    with _connect(dsn) as conn:
        while True:
            rows = conn.execute(_HOST_BUDGET_SQL, (cursor, FACT_TARGET_LIMIT)).fetchall()
            facts.extend(
                {
                    "node_id": str(row["node_id"]),
                    "resource": HOST_BUDGET_RESOURCE_EXEC_SLOTS,
                    "quota": int(row["quota"]),
                    "running": int(row["running"]),
                    "sampled_at": row["sampled_at"],
                }
                for row in rows
            )
            if len(rows) < FACT_TARGET_LIMIT:
                return facts
            cursor = str(rows[-1]["node_id"])


def read_platform_facts(dsn: str, *, now: datetime | None = None) -> dict[str, Any]:
    """一次读齐 §6.3 四类目标的原始事实；任一子项失败由调用方按通道失败处理。"""

    return {
        "identity": read_identity_facts(dsn),
        "backup": read_backup_facts(dsn, now=now),
        "host_budget": read_host_budget_facts(dsn),
    }
