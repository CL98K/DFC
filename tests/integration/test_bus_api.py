"""契约 §9.14「全局总线概览与节点钻取」的集成测试（真实 Tornado + 真实 PostgreSQL）。

覆盖的核心口径（docs/design/接口契约.md §9.14 / §4.1）：

1. 两腿不混用：`producer_broker`（逻辑计算边）与 `broker_consumer`（宿主路径）
   各自聚合，`totals` 里只把各自的量放到自己那一栏；
2. 累计 ≠ 速率 ≠ 网线流量：`payload_bytes_total` 的同 epoch 首末差 ÷ covered 才是
   速率（客户端上报的 `payload_bytes_per_sec` / `wire_bytes_total` 只做透传，不参与）；
3. 积压 ≠ 延迟：`num_pending` / `num_ack_pending` / `oldest_unacked_age_s` 分别给，
   且只取 `broker_consumer` 腿（同一条队列在 producer 腿重复报也不相加）；
4. 未知 ≠ 0：没有样本时 `totals` 全 `null`、`quality=unknown`，只有一条腿有样本时
   另一条腿是 `null` 而不是 0；
5. 历史参数一律 400、分页/序列上限各自报错、超预算 422 且只回 `retry_after_s`、
   快照淘汰或授权范围变化 409；
6. stale 掩码：超过 30 秒没有新样本时当前数值全部 `null`（不补 0），只保留时刻元信息。

样本不再落库：`dfc_bus_metric_sample` 已被迁移 0028 删除，实时样本只活在
`dfc.services.system.bus_snapshot` 的进程内 ring 里。因此本文件用
`bus_snapshot.reset()` + `bus_snapshot.remember([...])` 在同进程造数（API 服务器
与测试在同一进程，内存共享），时间字段用**带时区**的 `datetime`（`leg_dto` 的
年龄判定会拿 `at - sample_time` 直接相减）。

`sample_time` 一律取窗口右端，且距 now ≤ 30 秒，样本才会被判 fresh。
"""

from __future__ import annotations

from datetime import datetime, timedelta
import json

import psycopg
import pytest

import dfc.web.routes as web_routes
import support
from dfc.common import timeutil
from dfc.services.auth import perm
from dfc.services.system import bus_snapshot
from dfc.web.handlers.ext import bus as bus_handler

NEW_ROUTES = [*bus_handler.ROUTES]

#: 概览 data 的顶层键（契约 §9.14 逐条列出）
OVERVIEW_KEYS = {
    "scope",
    "snapshot_id",
    "sampled_at",
    "quality",
    "quality_reason",
    "coverage",
    "totals",
    "items",
    "total",
    "limit",
    "next_cursor",
    "has_more",
}

#: 节点钻取 data 的顶层键（含 running_tasks）
NODE_KEYS = {
    "node_id",
    "snapshot_id",
    "quality",
    "quality_reason",
    "items",
    "total",
    "limit",
    "next_cursor",
    "has_more",
    "running_tasks",
}

#: totals 必须是 8 键（少一个键就是口径缺失）
TOTALS_KEYS = {
    "logical_blocks",
    "logical_bytes",
    "produce_bytes_per_s",
    "consume_bytes_per_s",
    "num_pending",
    "num_ack_pending",
    "oldest_unacked_age_s",
    "blocked_edges",
}

OVERVIEW_ITEM_KEYS = {
    "execution_id",
    "workspace_id",
    "bus_placement",
    "quality",
    "producer_broker",
    "broker_consumer",
    "blocked_edges",
}

NODE_ITEM_KEYS = {
    "execution_id",
    "bus_placement",
    "roles",
    "sampled_at",
    "quality",
    "producer_broker",
    "broker_consumer",
}

RUNNING_TASK_KEYS = {
    "execution_id",
    "step_id",
    "task_id",
    "epoch",
    "node_id",
    "state",
    "last_heartbeat_at",
}

#: stale 时必须被掩成 null 的「当前数值」字段（契约：不补 0）
MASKED_ON_STALE = (
    "payload_bytes_total",
    "rows_total",
    "chunks_total",
    "payload_bytes_per_sec",
    "wire_bytes_total",
    "num_pending",
    "num_ack_pending",
    "oldest_unacked_age_s",
    "pending_messages",
    "lag",
    "window_payload_bytes",
    "window_rows",
    "window_chunks",
    "window_messages",
    "messages_per_sec",
    "covered_seconds",
    "bytes_per_sec",
)

HISTORY_PARAMS = (
    ("from", "2026-11-20T10:00:00Z"),
    ("to", "2026-11-20T11:00:00Z"),
    ("resolution", "60s"),
    ("window_s", "60"),
    ("points_limit", "100"),
)


def _install_routes() -> None:
    """把 §9.14 的路由桥接到 `web_routes.ROUTES`（Lead 合并后自动跳过）。"""
    existing = {pattern for pattern, _handler in web_routes.ROUTES}
    extra = [(pattern, handler) for pattern, handler in NEW_ROUTES if pattern not in existing]
    if not extra:
        return
    index = len(web_routes.ROUTES)
    for position, (_pattern, handler) in enumerate(web_routes.ROUTES):
        if handler.__name__ == "ApiNotFoundHandler":
            index = position
            break
    web_routes.ROUTES[index:index] = extra


_install_routes()


def _seed(dsn: str, statements: list[tuple[str, tuple]]) -> None:
    with psycopg.connect(dsn) as conn:
        for sql, params in statements:
            conn.execute(sql, params)
        conn.commit()


def _fetch(dsn: str, sql: str, params: tuple = ()) -> list[tuple]:
    with psycopg.connect(dsn) as conn:
        return conn.execute(sql, params).fetchall()


def _run(api_db: str, scenario) -> None:
    async def _main() -> None:
        async with support.running_api(api_db) as api:
            await scenario(api)

    support.run(_main)


def _item(data: dict, execution_id: str) -> dict:
    for entry in data["items"]:
        if entry["execution_id"] == execution_id:
            return entry
    raise AssertionError(f"{execution_id} 不在 items 里：{data['items']}")


def _fmt(value: datetime) -> str:
    """响应里的时刻戳是 `timeutil.fmt` 的产物（Asia/Shanghai，秒级）。"""
    return timeutil.fmt(value)


# --------------------------------------------------------------------------- #
# 造数：进程内 ring
# --------------------------------------------------------------------------- #
def _apply(rows: list[dict]) -> int:
    """清空实时样本仓后注入样本，返回被接受的行数。"""
    bus_snapshot.reset()
    return bus_snapshot.remember(rows)


def _sample(
    execution_id: str,
    leg: str,
    *,
    sample_time: datetime,
    window_start: datetime,
    window_end: datetime,
    payload_total: int | None,
    workspace_id: str = "ws_test",
    rows_total: int | None = 0,
    chunks_total: int | None = 0,
    payload_bytes_per_sec: float | None = None,
    wire_bytes_total: int | None = None,
    num_pending: int | None = None,
    num_ack_pending: int | None = None,
    oldest_unacked_age_s: float | None = None,
    quality: str = "fresh",
    quality_reason: str | None = None,
    counter_epoch: int = 1,
    report_seq: int = 1,
    placement_revision: int = 1,
    producer_node_id: str = "nd_bus",
    broker_id: str = "nd_broker",
    consumer_node_id: str = "nd_bus",
) -> dict:
    """一条落进 `bus_snapshot.remember()` 的规范样本（时间字段全是 aware datetime）。"""
    return {
        "execution_id": execution_id,
        "leg": leg,
        "sample_time": sample_time,
        "observed_at": window_end,
        "window_start": window_start,
        "window_end": window_end,
        "payload_bytes_total": payload_total,
        "rows_total": rows_total,
        "chunks_total": chunks_total,
        "payload_bytes_per_sec": payload_bytes_per_sec,
        "wire_bytes_total": wire_bytes_total,
        "num_pending": num_pending,
        "num_ack_pending": num_ack_pending,
        "oldest_unacked_age_s": oldest_unacked_age_s,
        "quality": quality,
        "quality_reason": quality_reason,
        "counter_epoch": counter_epoch,
        "report_seq": report_seq,
        "placement_revision": placement_revision,
        "producer_node_id": producer_node_id,
        "broker_id": broker_id,
        "consumer_node_id": consumer_node_id,
        "workspace_id": workspace_id,
    }


def _fresh_two_legs(now: datetime, execution_id: str = "exe_bus") -> list[dict]:
    """两条腿各两条新样本（老→新），首末窗口拼成 covered=120s 的连续区间。

    最新一条的 `sample_time` 是 `now - 10s`（窗口右端），年龄 10 秒 ⇒ fresh。
    故意在 producer 腿塞 `payload_bytes_per_sec=1.0`、`num_pending=999`、
    `wire_bytes_total=999999` 这些诱饵：速率必须由首末差算出（60000/120=500），
    积压只认 consumer 腿（5/2/12.5）。
    """
    head = now - timedelta(seconds=130)
    middle = now - timedelta(seconds=70)
    tail = now - timedelta(seconds=10)
    return [
        _sample(
            execution_id,
            bus_snapshot.PRODUCER_LEG,
            sample_time=middle,
            window_start=head,
            window_end=middle,
            payload_total=0,
            rows_total=0,
            chunks_total=0,
            payload_bytes_per_sec=1.0,
            wire_bytes_total=999999,
            num_pending=999,
            num_ack_pending=999,
            oldest_unacked_age_s=99.0,
        ),
        _sample(
            execution_id,
            bus_snapshot.PRODUCER_LEG,
            sample_time=tail,
            window_start=middle,
            window_end=tail,
            payload_total=60000,
            rows_total=300,
            chunks_total=6,
            payload_bytes_per_sec=1.0,
            wire_bytes_total=999999,
            num_pending=999,
            num_ack_pending=999,
            oldest_unacked_age_s=99.0,
            report_seq=2,
        ),
        _sample(
            execution_id,
            bus_snapshot.CONSUMER_LEG,
            sample_time=middle,
            window_start=head,
            window_end=middle,
            payload_total=0,
            rows_total=0,
            chunks_total=0,
            wire_bytes_total=999999,
            num_pending=5,
            num_ack_pending=2,
            oldest_unacked_age_s=12.5,
        ),
        _sample(
            execution_id,
            bus_snapshot.CONSUMER_LEG,
            sample_time=tail,
            window_start=middle,
            window_end=tail,
            payload_total=12000,
            rows_total=120,
            chunks_total=3,
            wire_bytes_total=999999,
            num_pending=5,
            num_ack_pending=2,
            oldest_unacked_age_s=12.5,
            report_seq=2,
        ),
    ]


def _producer_only(now: datetime, execution_id: str = "exe_bus") -> list[dict]:
    """只有 producer 腿有样本（用来验证另一条腿是 null 而不是 0）。"""
    return [row for row in _fresh_two_legs(now, execution_id) if row["leg"] == bus_snapshot.PRODUCER_LEG]


def _stale_two_legs(now: datetime, execution_id: str = "exe_bus") -> list[dict]:
    """两条腿各两条样本，但最新一条已经是 120 秒前 ⇒ stale、当前数值全部掩成 null。"""
    head = now - timedelta(seconds=190)
    middle = now - timedelta(seconds=130)
    tail = now - timedelta(seconds=120)
    rows: list[dict] = []
    for leg, total in ((bus_snapshot.PRODUCER_LEG, 60000), (bus_snapshot.CONSUMER_LEG, 12000)):
        rows.append(
            _sample(
                execution_id,
                leg,
                sample_time=middle,
                window_start=head,
                window_end=middle,
                payload_total=0,
                wire_bytes_total=999999,
                num_pending=5,
                num_ack_pending=2,
                oldest_unacked_age_s=12.5,
            )
        )
        rows.append(
            _sample(
                execution_id,
                leg,
                sample_time=tail,
                window_start=middle,
                window_end=tail,
                payload_total=total,
                rows_total=300,
                chunks_total=6,
                wire_bytes_total=999999,
                num_pending=5,
                num_ack_pending=2,
                oldest_unacked_age_s=12.5,
                report_seq=2,
            )
        )
    return rows


def _base_seed() -> list[tuple[str, tuple]]:
    """两个空间各一条流程与执行，再加三台节点（nd_bus 承载两腿端点）。"""
    return [
        (
            "INSERT INTO dfc_workspace (id, name, status, revision, created_by, created_at,"
            " member_revision, direction, module_type) VALUES (%s, %s, 'active', 1, 'system', now(), 1, 'datasource', 'business')"
            " ON CONFLICT (id) DO NOTHING",
            ("ws_other", "另一个空间"),
        ),
        (
            "INSERT INTO dfc_asset_classification (id, workspace_id, name, shared, revision,"
            " created_by, created_at) VALUES ('cat_other', 'ws_other', '默认分类', false, 1,"
            " 'system', now()) ON CONFLICT DO NOTHING",
            (),
        ),
        (
            "INSERT INTO dfc_flow (id, name, status, owner, created_at, updated_at, workspace_id, category_id)"
            " VALUES (%s, %s, 'published', 'admin', '2026-11-20 10:00:00',"
            " '2026-11-20 10:00:00', %s, 'cat_test') ON CONFLICT (id) DO NOTHING",
            ("flw_bus", "总线流程", "ws_test"),
        ),
        (
            "INSERT INTO dfc_flow (id, name, status, owner, created_at, updated_at, workspace_id, category_id)"
            " VALUES (%s, %s, 'published', 'admin', '2026-11-20 10:00:00',"
            " '2026-11-20 10:00:00', %s, 'cat_other') ON CONFLICT (id) DO NOTHING",
            ("flw_other", "另一流程", "ws_other"),
        ),
        (
            # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不触发解密，占位形似即可。
            "INSERT INTO dfc_node (id, name, ip, status, registered_at, install_dir,"
            " os_username_cipher, os_password_cipher)"
            " VALUES (%s, %s, %s, 'online', now(), '/opt/dfc/nats', 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')"
            " ON CONFLICT (id) DO NOTHING",
            ("nd_broker", "broker-1", "10.0.0.11"),
        ),
        (
            # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不触发解密，占位形似即可。
            "INSERT INTO dfc_node (id, name, ip, status, registered_at, install_dir,"
            " os_username_cipher, os_password_cipher)"
            " VALUES (%s, %s, %s, 'online', now(), '/opt/dfc/nats', 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')"
            " ON CONFLICT (id) DO NOTHING",
            ("nd_bus", "compute-1", "10.0.0.13"),
        ),
        (
            # 0060 约束 B：活跃节点行必须同时有安装目录与两列凭据密文；本用例不触发解密，占位形似即可。
            "INSERT INTO dfc_node (id, name, ip, status, registered_at, install_dir,"
            " os_username_cipher, os_password_cipher)"
            " VALUES (%s, %s, %s, 'online', now(), '/opt/dfc/nats', 'v1:k1:AAAAAAAAAAAAAAAA:BBBBBBBBBBBBBBBB', 'v1:k1:CCCCCCCCCCCCCCCC:DDDDDDDDDDDDDDDD')"
            " ON CONFLICT (id) DO NOTHING",
            ("nd_idle", "idle-1", "10.0.0.12"),
        ),
        (
            "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind,"
            " trace_id, started_at, flow_owner, workspace_id, bus_state)"
            " VALUES (%s, %s, %s, %s, %s, 'cron', %s, %s, %s, %s, 'ready')"
            " ON CONFLICT (id) DO NOTHING",
            (
                "exe_bus",
                "flw_bus",
                "v1",
                "run_bus",
                "running",
                "trace-bus",
                "2026-11-20 10:00:00",
                "admin",
                "ws_test",
            ),
        ),
        (
            "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind,"
            " trace_id, started_at, flow_owner, workspace_id, bus_state)"
            " VALUES (%s, %s, %s, %s, %s, 'cron', %s, %s, %s, %s, 'ready')"
            " ON CONFLICT (id) DO NOTHING",
            (
                "exe_other",
                "flw_other",
                "v1",
                "run_other",
                "running",
                "trace-other",
                "2026-11-20 10:05:00",
                "admin",
                "ws_other",
            ),
        ),
        # 节点上的「正在跑什么」：预留是权威关联，exec_step 提供 step/状态
        (
            "INSERT INTO dfc_stage_node_reservation (id, execution_id, stage_id, node_id,"
            " placement_revision, generation, slots, cpu_units, memory_bytes, state)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'active')"
            " ON CONFLICT (id) DO NOTHING",
            ("res_1", "exe_bus", "stg_1", "nd_broker", 1, 1, 1, 1, 268435456),
        ),
        # 计算节点上的预留（没有对应 exec_step ⇒ 它的 running_tasks 必须是空集合）
        (
            "INSERT INTO dfc_stage_node_reservation (id, execution_id, stage_id, node_id,"
            " placement_revision, generation, slots, cpu_units, memory_bytes, state)"
            " VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'active')"
            " ON CONFLICT (id) DO NOTHING",
            ("res_2", "exe_bus", "stg_2", "nd_bus", 1, 1, 1, 1, 268435456),
        ),
        (
            "INSERT INTO dfc_exec_step (execution_id, step_id, name, status, epoch, attempt,"
            " reservation_id, lease_expire) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)"
            " ON CONFLICT DO NOTHING",
            ("exe_bus", "s1", "提取", "running", 1, 0, "res_1", timeutil.utcnow()),
        ),
        # 权威逻辑块账：只数已提交的 DATA 块
        (
            "INSERT INTO dfc_exec_chunk (execution_id, step_id, chunk_id, payload_sha256,"
            " trace_id, kind, attempt, epoch, rows, bytes, status, close_reason, created_at)"
            " VALUES (%s, %s, %s, %s, %s, 'DATA', 0, 1, %s, %s, 'committed', 'eof', %s)"
            " ON CONFLICT DO NOTHING",
            ("exe_bus", "s1", "ck_1", "a" * 64, "trace-bus", 100, 4096, "2026-11-20 10:01:00"),
        ),
        (
            "INSERT INTO dfc_exec_chunk (execution_id, step_id, chunk_id, payload_sha256,"
            " trace_id, kind, attempt, epoch, rows, bytes, status, close_reason, created_at)"
            " VALUES (%s, %s, %s, %s, %s, 'DATA', 0, 1, %s, %s, 'discarded', 'retry', %s)"
            " ON CONFLICT DO NOTHING",
            ("exe_bus", "s1", "ck_2", "b" * 64, "trace-bus", 50, 2048, "2026-11-20 10:02:00"),
        ),
    ]


#: 第三个执行：只用来验证分页稳定与授权范围指纹变化（无样本）
EXTRA_EXECUTION = [
    (
        "INSERT INTO dfc_execution (id, flow_id, release, run_id, status, trigger_kind,"
        " trace_id, started_at, flow_owner, workspace_id, bus_state)"
        " VALUES (%s, %s, %s, %s, %s, 'cron', %s, %s, %s, %s, 'ready')"
        " ON CONFLICT (id) DO NOTHING",
        (
            "exe_new",
            "flw_bus",
            "v1",
            "run_new",
            "running",
            "trace-new",
            "2026-11-20 10:10:00",
            "admin",
            "ws_test",
        ),
    ),
]

USER_PASSWORD = "Passw0rd#2026"


async def _create_user(api, admin: str, account: str, *, role: str = "normal") -> tuple[str, str]:
    resp = await api.create_user(admin, account, role=role, password=USER_PASSWORD)
    assert resp.status == 201, resp.json
    user_id = resp.data["id"]
    token = await api.login_token(account, USER_PASSWORD)
    return user_id, token


def _add_member(
    dsn: str,
    user_id: str,
    workspace_id: str = "ws_test",
    actions: dict[str, list[str]] | None = None,
) -> None:
    """把账号加为 `ws_test` 的 active 成员。

    业务投影读的是「角色模块布尔 ∩ active 成员 ∩ `module_actions`」，所以只插成员行
    是不够的——默认给 `runtime_monitor.read`（总线读唯一需要的空间动作），除非调用方
    显式传 `actions`。
    """
    payload = {"runtime_monitor": ["read"]} if actions is None else actions
    _seed(
        dsn,
        [
            (
                "INSERT INTO dfc_workspace_member (workspace_id, user_id, status, added_by,"
                " added_at, module_actions) VALUES (%s, %s, 'active', 'admin', now(),"
                " %s::jsonb)"
                " ON CONFLICT (workspace_id, user_id) DO UPDATE SET status = 'active',"
                " module_actions = EXCLUDED.module_actions",
                (workspace_id, user_id, json.dumps(payload)),
            )
        ],
    )
    # 绕过服务层直写成员行不会 bump `permission_revision`，进程内 `perm.gate()` 仍持有
    # 上一个请求的快照；显式失效，让下一次请求按新成员行重载（同 conftest 清库后的做法）。
    perm.gate().reset()


def _set_member_actions(
    dsn: str, user_id: str, actions: dict[str, list[str]], workspace_id: str = "ws_test"
) -> None:
    """给已有的 active 成员写 `module_actions`（业务投影 `runtime_monitor.read` 的来源）。"""
    _seed(
        dsn,
        [
            (
                "UPDATE dfc_workspace_member SET module_actions = %s::jsonb"
                " WHERE workspace_id = %s AND user_id = %s",
                (json.dumps(actions), workspace_id, user_id),
            )
        ],
    )
    perm.gate().reset()


# --------------------------------------------------------------------------- #
# 概览：两腿聚合
# --------------------------------------------------------------------------- #
def test_overview_aggregates_each_leg_separately(api_db):
    _seed(api_db, _base_seed())

    async def scenario(api):
        token = await api.ready_token()
        now = timeutil.now().replace(microsecond=0)
        assert _apply(_fresh_two_legs(now)) == 4

        resp = await api.get("/bus/overview", token=token)
        assert resp.status == 200, resp.json
        data = resp.data
        assert set(data) == OVERVIEW_KEYS
        assert data["scope"] == "platform"
        assert data["quality"] == "fresh"
        assert data["quality_reason"] is None
        assert data["sampled_at"] == _fmt(now - timedelta(seconds=10))
        assert data["total"] == 2
        assert data["limit"] == 50
        assert data["has_more"] is False
        assert data["next_cursor"] is None
        assert data["coverage"] == {"expected_legs": 4, "observed_legs": 2, "stale_legs": 0}

        totals = data["totals"]
        assert set(totals) == TOTALS_KEYS
        assert totals["produce_bytes_per_s"] == 500.0
        assert totals["consume_bytes_per_s"] == 100.0
        assert totals["num_pending"] == 5
        assert totals["num_ack_pending"] == 2
        assert totals["oldest_unacked_age_s"] == 12.5
        assert totals["blocked_edges"] == 0
        assert totals["logical_blocks"] == 1
        assert totals["logical_bytes"] == 4096

        entry = _item(data, "exe_bus")
        assert set(entry) == OVERVIEW_ITEM_KEYS
        assert entry["workspace_id"] == "ws_test"
        assert entry["bus_placement"] is None
        assert entry["quality"] == "fresh"
        assert entry["blocked_edges"] == 0

        producer = entry["producer_broker"]
        consumer = entry["broker_consumer"]
        assert producer["leg"] == "producer_broker"
        assert consumer["leg"] == "broker_consumer"

        # 速率只由累计值的首末差 ÷ covered 得出，不看客户端上报的 per-sec
        assert producer["payload_bytes_per_sec"] == 1.0
        assert producer["bytes_per_sec"] == 500.0
        assert producer["covered_seconds"] == 120.0
        assert producer["window_payload_bytes"] == 60000
        assert producer["window_rows"] == 300
        assert producer["window_chunks"] == 6
        assert producer["sample_count"] == 2
        assert producer["expected_samples"] == 12
        assert producer["missing_samples"] == 10
        # 网线流量只透传，不参与任何计算
        assert producer["wire_bytes_total"] == 999999
        # producer 腿也报了积压，但 DTO 原样透传、totals 不采信
        assert producer["num_pending"] == 999
        assert producer["pending_messages"] == 999
        assert producer["lag"] == 1998

        assert consumer["bytes_per_sec"] == 100.0
        assert consumer["window_payload_bytes"] == 12000
        assert consumer["covered_seconds"] == 120.0
        assert consumer["num_pending"] == 5
        assert consumer["num_ack_pending"] == 2
        assert consumer["pending_messages"] == 5
        assert consumer["lag"] == 7
        assert consumer["oldest_unacked_age_s"] == 12.5
        assert consumer["wire_bytes_total"] == 999999
        assert consumer["sample_time"] == _fmt(now - timedelta(seconds=10))

        other = _item(data, "exe_other")
        assert other["workspace_id"] == "ws_other"
        assert other["quality"] == "unknown"
        assert other["producer_broker"] is None
        assert other["broker_consumer"] is None
        assert other["blocked_edges"] is None

    _run(api_db, scenario)


def test_overview_unknown_is_not_zero(api_db):
    """一条样本都没有：数值全 null，只有逻辑块账是库里的可证事实。"""
    _seed(api_db, _base_seed())

    async def scenario(api):
        token = await api.ready_token()
        assert _apply([]) == 0

        resp = await api.get("/bus/overview", token=token)
        assert resp.status == 200, resp.json
        data = resp.data
        assert data["quality"] == "unknown"
        assert data["quality_reason"] == "no_samples"
        assert data["sampled_at"] is None
        assert data["coverage"] == {"expected_legs": 4, "observed_legs": 0, "stale_legs": 0}
        assert data["totals"] == {
            "logical_blocks": 1,
            "logical_bytes": 4096,
            "produce_bytes_per_s": None,
            "consume_bytes_per_s": None,
            "num_pending": None,
            "num_ack_pending": None,
            "oldest_unacked_age_s": None,
            "blocked_edges": None,
        }
        assert data["total"] == 2
        for entry in data["items"]:
            assert set(entry) == OVERVIEW_ITEM_KEYS
            assert entry["quality"] == "unknown"
            assert entry["producer_broker"] is None
            assert entry["broker_consumer"] is None
            assert entry["blocked_edges"] is None

    _run(api_db, scenario)


def test_overview_missing_leg_is_null(api_db):
    """只有一条腿有样本：另一条腿是 null（不是 0），totals 对应栏也是 null。"""
    _seed(api_db, _base_seed())

    async def scenario(api):
        token = await api.ready_token()
        now = timeutil.now().replace(microsecond=0)
        assert _apply(_producer_only(now)) == 2

        resp = await api.get("/bus/overview", token=token)
        assert resp.status == 200, resp.json
        data = resp.data
        assert data["coverage"] == {"expected_legs": 4, "observed_legs": 1, "stale_legs": 0}

        totals = data["totals"]
        assert set(totals) == TOTALS_KEYS
        assert totals["produce_bytes_per_s"] == 500.0
        assert totals["consume_bytes_per_s"] is None
        assert totals["num_pending"] is None
        assert totals["num_ack_pending"] is None
        assert totals["oldest_unacked_age_s"] is None
        assert totals["blocked_edges"] == 0

        entry = _item(data, "exe_bus")
        assert entry["quality"] == "fresh"
        assert entry["producer_broker"]["bytes_per_sec"] == 500.0
        assert entry["broker_consumer"] is None

    _run(api_db, scenario)


def test_overview_stale_masks_current_values(api_db):
    """超过 30 秒没有新样本：quality=stale，当前数值全 null，只留时刻元信息。"""
    _seed(api_db, _base_seed())

    async def scenario(api):
        token = await api.ready_token()
        now = timeutil.now().replace(microsecond=0)
        assert _apply(_stale_two_legs(now)) == 4

        resp = await api.get("/bus/overview", token=token)
        assert resp.status == 200, resp.json
        data = resp.data
        assert data["quality"] == "stale"
        assert data["quality_reason"] == "sample_not_updated"
        assert data["coverage"] == {"expected_legs": 4, "observed_legs": 2, "stale_legs": 2}

        totals = data["totals"]
        assert totals["produce_bytes_per_s"] is None
        assert totals["consume_bytes_per_s"] is None
        assert totals["num_pending"] is None
        assert totals["num_ack_pending"] is None
        assert totals["oldest_unacked_age_s"] is None
        assert totals["blocked_edges"] == 0

        entry = _item(data, "exe_bus")
        assert entry["quality"] == "stale"
        for leg_name in ("producer_broker", "broker_consumer"):
            leg = entry[leg_name]
            assert leg["quality"] == "stale"
            assert leg["quality_reason"] == "sample_not_updated"
            for field in MASKED_ON_STALE:
                assert leg[field] is None, (leg_name, field, leg[field])
            # 时刻与计数元信息不被掩掉
            assert leg["sample_time"] == _fmt(now - timedelta(seconds=120))
            assert leg["window_end"] == _fmt(now - timedelta(seconds=120))
            assert leg["sample_count"] == 2
            assert leg["expected_samples"] == 7
            assert leg["missing_samples"] == 5

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 概览：参数与预算
# --------------------------------------------------------------------------- #
def test_history_params_are_rejected(api_db):
    """from/to/resolution/window_s/points_limit 一律 400（两个端点都拒）。"""
    _seed(api_db, _base_seed())

    async def scenario(api):
        token = await api.ready_token()
        for param, value in HISTORY_PARAMS:
            resp = await api.get(f"/bus/overview?{param}={value}", token=token)
            assert resp.status == 400, (param, resp.json)
            assert resp.err == "common.bad_param", (param, resp.json)
            assert param not in resp.message

            resp = await api.get(f"/nodes/nd_broker/bus?{param}={value}", token=token)
            assert resp.status == 400, (param, resp.json)
            assert resp.err == "common.bad_param", (param, resp.json)
            assert param not in resp.message

    _run(api_db, scenario)


def test_paging_and_series_limits(api_db):
    """limit 非法 400 common.bad_param；limit/series_limit 超 200 → 400 bus.invalid_limit（不夹取）。"""
    _seed(api_db, _base_seed())

    async def scenario(api):
        token = await api.ready_token()

        # 下限与数字形态：非数字/低于 1 → 400 common.bad_param（page/size 仅兼容旧客户端）
        for query, param in (
            ("limit=0", "limit"),
            ("limit=abc", "limit"),
            ("limit=-3", "limit"),
            ("limit=1.5", "limit"),
            ("size=0", "size"),
            ("size=abc", "size"),
            ("page=0", "page"),
        ):
            resp = await api.get(f"/bus/overview?{query}", token=token)
            assert resp.status == 400, (query, resp.json)
            assert resp.err == "common.bad_param", (query, resp.json)
            assert param not in resp.message

        for value in ("0", "201", "abc", "-1"):
            resp = await api.get(f"/bus/overview?series_limit={value}", token=token)
            assert resp.status == 400, (value, resp.json)
            assert resp.err == "bus.invalid_limit", (value, resp.json)
            assert resp.data == {"param": "series_limit", "min": 1, "max": 200}

        # 超过 200 一律 400，**不夹取**（契约 §9.14：「超过 200 返回 400 bus.invalid_limit，不夹取」）
        for query, param in (("limit=1000", "limit"), ("size=1000", "size")):
            resp = await api.get(f"/bus/overview?{query}", token=token)
            assert resp.status == 400, (query, resp.json)
            assert resp.err == "bus.invalid_limit", (query, resp.json)
            assert resp.data == {"param": param, "min": 1, "max": 200}

        resp = await api.get("/bus/overview?limit=200", token=token)
        assert resp.status == 200, resp.json
        assert resp.data["limit"] == 200

        resp = await api.get("/bus/overview?limit=1&page=2", token=token)
        assert resp.status == 200, resp.json
        assert resp.data["limit"] == 1
        assert len(resp.data["items"]) == 1

        resp = await api.get("/bus/overview", token=token)
        assert resp.status == 200
        assert resp.data["limit"] == 50

    _run(api_db, scenario)


def test_series_budget_exceeded(api_db):
    """序列数超预算 422，安全详情只给 retry_after_s。"""
    _seed(api_db, _base_seed())

    async def scenario(api):
        token = await api.ready_token()
        now = timeutil.now().replace(microsecond=0)
        assert _apply(_fresh_two_legs(now)) == 4

        for path in ("/bus/overview?series_limit=1", "/nodes/nd_broker/bus?series_limit=1"):
            resp = await api.get(path, token=token)
            assert resp.status == 422, (path, resp.json)
            assert resp.err == "bus.query_budget_exceeded", (path, resp.json)
            assert resp.data == {"retry_after_s": 10}

        # 预算够用时同一个查询是 200
        resp = await api.get("/bus/overview?series_limit=2", token=token)
        assert resp.status == 200, resp.json

    _run(api_db, scenario)


def test_invalid_cursor_is_bad_param(api_db):
    _seed(api_db, _base_seed())

    async def scenario(api):
        token = await api.ready_token()
        for cursor in ("abc", "abc.xyz", ".5", "abc.-1", "abc."):
            resp = await api.get(f"/bus/overview?cursor={cursor}", token=token)
            assert resp.status == 400, (cursor, resp.json)
            assert resp.err == "common.bad_param", (cursor, resp.json)
            assert "cursor" not in resp.message

    _run(api_db, scenario)


def test_cursor_409_when_snapshot_evicted(api_db):
    """快照被淘汰（这里用 reset 模拟淘汰）后带 cursor 翻页 → 409。"""
    _seed(api_db, _base_seed())

    async def scenario(api):
        token = await api.ready_token()
        now = timeutil.now().replace(microsecond=0)
        assert _apply(_fresh_two_legs(now)) == 4

        first = await api.get("/bus/overview?size=1", token=token)
        assert first.status == 200, first.json
        assert first.data["has_more"] is True
        cursor = first.data["next_cursor"]
        assert isinstance(cursor, str) and cursor

        second = await api.get(f"/bus/overview?size=1&cursor={cursor}", token=token)
        assert second.status == 200, second.json
        assert second.data["limit"] == 1
        assert [entry["execution_id"] for entry in second.data["items"]] == ["exe_other"]

        bus_snapshot.reset()

        gone = await api.get(f"/bus/overview?size=1&cursor={cursor}", token=token)
        assert gone.status == 409, gone.json
        assert gone.err == "bus.snapshot_stale"
        assert gone.data == {"retry_after_s": 10}

    _run(api_db, scenario)


def test_cursor_409_when_scope_changes(api_db):
    """授权可见集合变了（新增一条可见执行）→ cursor 绑定的 scope 指纹失效 → 409。"""
    _seed(api_db, _base_seed())

    async def scenario(api):
        token = await api.ready_token()
        now = timeutil.now().replace(microsecond=0)
        assert _apply(_fresh_two_legs(now)) == 4

        first = await api.get("/bus/overview?size=1", token=token)
        assert first.status == 200, first.json
        cursor = first.data["next_cursor"]
        assert cursor

        _seed(api_db, EXTRA_EXECUTION)

        stale = await api.get(f"/bus/overview?size=1&cursor={cursor}", token=token)
        assert stale.status == 409, stale.json
        assert stale.err == "bus.snapshot_stale"
        assert stale.data == {"retry_after_s": 10}

        # 重新查询（不带 cursor）就能看到新的可见集合
        fresh = await api.get("/bus/overview?size=1", token=token)
        assert fresh.status == 200, fresh.json
        assert fresh.data["total"] == 3

    _run(api_db, scenario)


def test_pagination_is_stable(api_db):
    """同一快照内沿 cursor 翻页：不重不漏，末页 next_cursor=None。"""
    _seed(api_db, _base_seed())
    _seed(api_db, EXTRA_EXECUTION)

    async def scenario(api):
        token = await api.ready_token()
        now = timeutil.now().replace(microsecond=0)
        assert _apply(_fresh_two_legs(now)) == 4

        seen: list[str] = []
        resp = await api.get("/bus/overview?size=1", token=token)
        assert resp.status == 200, resp.json
        assert resp.data["total"] == 3
        assert resp.data["has_more"] is True
        seen.extend(entry["execution_id"] for entry in resp.data["items"])

        cursor = resp.data["next_cursor"]
        while cursor:
            page = await api.get(f"/bus/overview?size=1&cursor={cursor}", token=token)
            assert page.status == 200, page.json
            assert page.data["total"] == 3
            seen.extend(entry["execution_id"] for entry in page.data["items"])
            cursor = page.data["next_cursor"]

        assert seen == ["exe_bus", "exe_new", "exe_other"]

        # 不带 cursor 的 page=2 与 cursor 的第二页是同一批
        second = await api.get("/bus/overview?page=2&size=1", token=token)
        assert second.status == 200, second.json
        assert [entry["execution_id"] for entry in second.data["items"]] == ["exe_new"]
        assert second.data["has_more"] is True

        last = await api.get("/bus/overview?page=3&size=1", token=token)
        assert last.status == 200, last.json
        assert [entry["execution_id"] for entry in last.data["items"]] == ["exe_other"]
        assert last.data["has_more"] is False
        assert last.data["next_cursor"] is None

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 节点钻取
# --------------------------------------------------------------------------- #
def test_node_bus_drilldown(api_db):
    _seed(api_db, _base_seed())

    async def scenario(api):
        token = await api.ready_token()
        now = timeutil.now().replace(microsecond=0)
        assert _apply(_fresh_two_legs(now)) == 4

        missing = await api.get("/nodes/nd_nope/bus", token=token)
        assert missing.status == 404, missing.json
        assert missing.err == "node.not_found"

        resp = await api.get("/nodes/nd_broker/bus", token=token)
        assert resp.status == 200, resp.json
        data = resp.data
        assert set(data) == NODE_KEYS
        assert data["node_id"] == "nd_broker"
        assert data["quality"] == "fresh"
        assert data["total"] == 1
        assert data["limit"] == 50
        assert data["has_more"] is False
        assert data["next_cursor"] is None

        entry = data["items"][0]
        assert set(entry) == NODE_ITEM_KEYS
        assert entry["execution_id"] == "exe_bus"
        assert entry["roles"] == ["broker"]
        assert entry["quality"] == "fresh"
        assert entry["sampled_at"] == _fmt(now - timedelta(seconds=10))
        assert entry["producer_broker"]["leg"] == "producer_broker"
        assert entry["broker_consumer"]["leg"] == "broker_consumer"

        tasks = data["running_tasks"]
        assert len(tasks) == 1
        task = tasks[0]
        assert set(task) == RUNNING_TASK_KEYS
        assert task["execution_id"] == "exe_bus"
        assert task["step_id"] == "s1"
        assert task["task_id"] == "res_1"
        assert task["epoch"] == 1
        assert task["node_id"] == "nd_broker"
        assert task["state"] == "running"
        assert isinstance(task["last_heartbeat_at"], str)

        # 计算节点：两腿端点都在它上面；该节点没有 exec_step ⇒ running_tasks 空
        compute = await api.get("/nodes/nd_bus/bus", token=token)
        assert compute.status == 200, compute.json
        assert compute.data["items"][0]["roles"] == ["compute_producer", "consumer"]
        assert compute.data["running_tasks"] == []

        # 与任何执行都没关系的节点：200 + 空集合，不是 404
        idle = await api.get("/nodes/nd_idle/bus", token=token)
        assert idle.status == 200, idle.json
        assert idle.data["items"] == []
        assert idle.data["total"] == 0
        assert idle.data["quality"] == "unknown"
        assert idle.data["quality_reason"] == "no_samples"
        assert idle.data["running_tasks"] == []

    _run(api_db, scenario)


def test_node_bus_only_shows_visible_executions(api_db):
    """共享节点上无可见执行时给空集合（不是 404），有了成员关系才看到。"""
    _seed(api_db, _base_seed())

    async def scenario(api):
        admin = await api.ready_token()
        user_id, token = await _create_user(api, admin, "bus_node_viewer")
        now = timeutil.now().replace(microsecond=0)
        assert _apply(_fresh_two_legs(now)) == 4

        hidden = await api.get("/nodes/nd_broker/bus", token=token)
        assert hidden.status == 200, hidden.json
        assert hidden.data["items"] == []
        assert hidden.data["total"] == 0
        assert hidden.data["running_tasks"] == []
        assert hidden.data["quality"] == "unknown"

        _add_member(api_db, user_id)

        visible = await api.get("/nodes/nd_broker/bus", token=token)
        assert visible.status == 200, visible.json
        assert [entry["execution_id"] for entry in visible.data["items"]] == ["exe_bus"]
        assert visible.data["running_tasks"][0]["task_id"] == "res_1"

    _run(api_db, scenario)


# --------------------------------------------------------------------------- #
# 空间授权
# --------------------------------------------------------------------------- #
def test_overview_scope_follows_membership(api_db):
    _seed(api_db, _base_seed())

    async def scenario(api):
        admin = await api.ready_token()
        user_id, token = await _create_user(api, admin, "bus_scope_user")
        now = timeutil.now().replace(microsecond=0)
        assert _apply(_fresh_two_legs(now)) == 4

        # 非成员：workspace 作用域 + 空集合
        empty = await api.get("/bus/overview", token=token)
        assert empty.status == 200, empty.json
        assert empty.data["scope"] == "workspace"
        assert empty.data["total"] == 0
        assert empty.data["items"] == []
        assert empty.data["coverage"] == {"expected_legs": 0, "observed_legs": 0, "stale_legs": 0}
        assert empty.data["sampled_at"] is None
        assert empty.data["quality"] == "unknown"
        # 空授权集合不得暴露平台计数：连逻辑块账也是 null
        assert empty.data["totals"] == {
            "logical_blocks": None,
            "logical_bytes": None,
            "produce_bytes_per_s": None,
            "consume_bytes_per_s": None,
            "num_pending": None,
            "num_ack_pending": None,
            "oldest_unacked_age_s": None,
            "blocked_edges": None,
        }

        # 无权空间：404（不区分「不存在」与「无权限」）
        denied = await api.get("/bus/overview?workspace_id=ws_other", token=token)
        assert denied.status == 404, denied.json
        assert denied.err == "workspace.not_found"

        _add_member(api_db, user_id)

        joined = await api.get("/bus/overview", token=token)
        assert joined.status == 200, joined.json
        assert joined.data["scope"] == "workspace"
        assert joined.data["total"] == 1
        assert [entry["execution_id"] for entry in joined.data["items"]] == ["exe_bus"]
        assert joined.data["totals"]["produce_bytes_per_s"] == 500.0
        assert joined.data["totals"]["logical_blocks"] == 1

        scoped = await api.get("/bus/overview?workspace_id=ws_test", token=token)
        assert scoped.status == 200, scoped.json
        assert scoped.data["scope"] == "workspace"
        assert scoped.data["total"] == 1

        # 超管是全局角色：可见两条执行，可指定另一个空间
        platform = await api.get("/bus/overview", token=admin)
        assert platform.status == 200, platform.json
        assert platform.data["scope"] == "platform"
        assert platform.data["total"] == 2

        other = await api.get("/bus/overview?workspace_id=ws_other", token=admin)
        assert other.status == 200, other.json
        assert other.data["scope"] == "workspace"
        assert [entry["execution_id"] for entry in other.data["items"]] == ["exe_other"]

        # 分页仍在授权集合内：沿 cursor 取第二段
        first_page = await api.get("/bus/overview?limit=1", token=admin)
        assert first_page.status == 200, first_page.json
        assert first_page.data["total"] == 2
        assert first_page.data["has_more"] is True
        cursor = first_page.data["next_cursor"]
        assert cursor

        paged = await api.get(f"/bus/overview?limit=1&cursor={cursor}", token=admin)
        assert paged.status == 200, paged.json
        assert paged.data["total"] == 2
        assert len(paged.data["items"]) == 1
        assert paged.data["limit"] == 1

    _run(api_db, scenario)


def test_metric_sample_table_is_gone(api_db):
    """迁移 0028 已 DROP `dfc_bus_metric_sample`：总线不再有任何历史样本表。"""
    rows = _fetch(api_db, "SELECT to_regclass('dfc_bus_metric_sample') AS reg")
    assert rows == [(None,)]


# --------------------------------------------------------------------------- #
# 读权限：`settings.read` **或** `execution.read`∩成员（契约 :696、:697 / §9.14）
# --------------------------------------------------------------------------- #
#: 两个受「或」语义约束的端点：一个平台级总览，一个节点钻取。
BUS_READ_PATHS = ("/bus/overview", "/nodes/nd_broker/bus")


async def _perm_revision(api, token: str) -> int:
    """当前权限版本号（`PUT /permissions/{role}` 的 CAS 前置，契约 :1404）。"""
    resp = await api.get("/permissions", token=token)
    assert resp.status == 200, resp.json
    return resp.data["permission_revision"]


def test_bus_read_permission_accepts_either_half(api_db):
    """两端点读权限是**两段**（契约 §9.14 / §9.9.1 `:1532`），不是「或」：

    1. **平台半边（模块门）**：`/bus/overview` 要 `bus` 模块、`/nodes/{id}/bus` 要
       `node` 模块，由 `bus_service.assert_bus_read(user, platform_module)` 用
       `perm.can_platform` 判定。`super` 全通过；**`auditor` 只有 `audit` 模块，
       两个端点对它恒 403 `auth.forbidden`**（旧实现按 `scope.is_global` 整体放行，
       与契约 §9.9.1「不能以平台模块作业务明细旁路」冲突，已改）；
    2. **业务投影（行级）**：平台模块只回答「能不能进这个模块」，具体哪些 execution
       可见由 `_visible_executions` 逐行要求该执行所在空间 `runtime_monitor.read`
       ∩ active 成员。所以 normal 即便有 `bus`/`node` 模块布尔，没有成员动作也
       看不到任何 execution（`items` 为空、`total==0`），而不是 403。

    「execution_log」这个名字已不是判定依据：总线读与执行日志是两个模块。
    """
    _seed(api_db, _base_seed())

    async def scenario(api):
        admin = await api.ready_token()

        # 未登录：401。auth_only_methods 只声明「必须先登录」，不放行匿名。
        for path in BUS_READ_PATHS:
            anon = await api.get(path)
            assert anon.status == 401, anon.json
            assert anon.err == "auth.required"

        # super：平台模块全通过，业务投影因 SUPER 恒有全部空间动作而全可见
        for path in BUS_READ_PATHS:
            by_admin = await api.get(path, token=admin)
            assert by_admin.status == 200, by_admin.json

        # auditor：只有 audit 模块 → 平台半边 403，形状只给 module_id（不带 workspace_id）
        _, auditor = await _create_user(api, admin, "bus_perm_auditor", role="auditor")
        for path, module_id in zip(BUS_READ_PATHS, ("bus", "node"), strict=True):
            by_auditor = await api.get(path, token=auditor)
            assert by_auditor.status == 403, f"{path}: {by_auditor.json}"
            assert by_auditor.err == "auth.forbidden", by_auditor.json
            assert by_auditor.data == {"module_id": module_id}, by_auditor.data

        # normal：出厂有 bus/node 模块布尔（保留模块只有 identity/service_log），
        # 所以平台半边 200；但还不是 ws_test 的 active 成员 → 业务投影为空。
        user_id, token = await _create_user(api, admin, "bus_perm_reader")
        for path in BUS_READ_PATHS:
            no_member = await api.get(path, token=token)
            assert no_member.status == 200, no_member.json
        assert (await api.get("/bus/overview", token=token)).data["total"] == 0

        # 成为 ws_test 的 active 成员，但**不给** runtime_monitor 动作 → 仍看不到。
        _add_member(api_db, user_id, actions={})
        for path in BUS_READ_PATHS:
            no_action = await api.get(path, token=token)
            assert no_action.status == 200, no_action.json
        assert (await api.get("/bus/overview", token=token)).data["total"] == 0

        # 给成员 actions 里加 runtime_monitor.read（+ 一条 ws_other 的样本做对照）→
        # 只看到 ws_test 的 execution，ws_other 的必须被行级过滤掉。
        _set_member_actions(api_db, user_id, {"runtime_monitor": ["read"]})
        now = timeutil.now().replace(microsecond=0)
        _apply(
            _fresh_two_legs(now, "exe_bus")
            + [
                _sample(
                    "exe_other",
                    bus_snapshot.PRODUCER_LEG,
                    sample_time=now - timedelta(seconds=10),
                    window_start=now - timedelta(seconds=70),
                    window_end=now - timedelta(seconds=10),
                    payload_total=1000,
                    workspace_id="ws_other",
                )
            ]
        )
        overview = await api.get("/bus/overview", token=token)
        assert overview.status == 200, overview.json
        ids = {entry["execution_id"] for entry in overview.data["items"]}
        assert "exe_bus" in ids, overview.data
        assert "exe_other" not in ids, overview.data

        # 反向控制：把 normal 的 `bus` 模块关掉 → /bus/overview 平台半边 403；
        # `/nodes/{id}/bus` 仍 200（它要的是 node 模块，两个模块各自独立授权）。
        revoked = await api.put(
            "/permissions/normal",
            token=admin,
            body={
                "modules": {module_id: module_id == "audit" for module_id in perm.MODULE_IDS},
                "expected_permission_revision": await _perm_revision(api, admin),
            },
        )
        assert revoked.status == 200, revoked.json
        denied = await api.get("/bus/overview", token=token)
        assert denied.status == 403, denied.json
        assert denied.err == "auth.forbidden"
        assert denied.data == {"module_id": "bus"}, denied.data
        still_node = await api.get("/nodes/nd_broker/bus", token=token)
        assert still_node.status == 403, still_node.json
        assert still_node.data == {"module_id": "node"}, still_node.data

        # auditor 不受 normal 的模块集合影响（判权看的是它自己的角色），仍然 403。
        for path in BUS_READ_PATHS:
            still = await api.get(path, token=auditor)
            assert still.status == 403, f"{path}: {still.json}"

        # 恢复 normal 的出厂值（业务模块 + 平台读模块全开；identity 是唯一保留位，
        # service_log 初始化不自动授权，两者都必须保持 false）。
        restored = await api.put(
            "/permissions/normal",
            token=admin,
            body={
                "modules": {
                    module_id: (
                        module_id not in perm.RESERVED_MODULES
                        and module_id != "service_log"
                    )
                    for module_id in perm.MODULE_IDS
                },
                "expected_permission_revision": await _perm_revision(api, admin),
            },
        )
        assert restored.status == 200, restored.json
        for path in BUS_READ_PATHS:
            again = await api.get(path, token=token)
            assert again.status == 200, again.json

    _run(api_db, scenario)
