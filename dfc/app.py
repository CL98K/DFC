"""Tornado 应用装配与启动入口（`python -m dfc.app` / `dfc-api`）。

启动顺序（架构设计 §10.5，fail closed）：
    1. `--migrate-only`：唯一的 DDL 入口；`--bootstrap` 可在其后显式写种子；
    2. 正常启动严格按 **DB（心跳+时钟）→ schema/manifest（checksum+对象集合）→
       keyring（严格计数）→ NATS（连接+flush 心跳）→ bootstrap（默认只读校验，
       缺种子显式失败并提示运维命令）→ 监听**；
    3. 任一步失败或异常都拒绝启动（退出码 2），不进入下一步、不监听；
    4. 挂载 `/api/v1` 路由 + 前端静态资源与 SPA 回退；
    5. 起周期任务：每小时清理过期会话与登录尝试记录，每 10 秒扫描节点失联
       （`online→lost`，架构 `:1434`/`:4511`）。

前端构建产物在 `web/dist`，开发期用 vite dev server（5173）代理到这里。
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import logging.handlers
import os
import sys
from typing import Any, Sequence

import tornado.ioloop
import tornado.web

from dfc import config
from dfc.cli import preflight as startup_gate
from dfc.common import logging as logconf
from dfc.common import tempdir
from dfc.common import tls
from dfc.context import AppContext, build_context
from dfc.services import idempotency as idempotency_service
from dfc.services import setting as setting_service
from dfc.services.auth import bootstrap as bootstrap_service
from dfc.services.auth import session as session_service
from dfc.services.node import coordinator as coordinator_service
from dfc.services.node import node as node_service
from dfc.services.system import control_log
from dfc.services.system import self_status
from dfc.services.workspace import deletion_outbox
from dfc.services.workspace import purge as tombstone_purge
from dfc.store import schema as db_schema
from dfc.store.pg import Database
from dfc.web.body_limit import RequestBodyLimitServer, TORNADO_BODY_SIZE_PLACEHOLDER
from dfc.web.handlers import ws
from dfc.web.handlers.base import apply_security_headers
from dfc.web.routes import ROUTES

log = logging.getLogger("dfc.app")

#: 会话 / 登录尝试记录的清理周期（秒）。
CLEANUP_INTERVAL_SECONDS = 3600

#: 节点失联扫描周期（秒）。架构 `:1434`「超时扫描每 10 秒一次，按最近有效心跳索引作
#: 范围扫描」、`:4511`「节点心跳超时扫描（调度面每 10s 一次）」、`:1525`「`online`→`lost`
#: 由正常 0—10 秒扫描发现」——10 秒是硬上限（`coordinator.MAX_SCAN_INTERVAL_SECONDS`），
#: 调大就兑现不了「满阈值后 0—10 秒内发现」，所以这里与协调器常量同值。
NODE_SWEEP_INTERVAL_SECONDS = 10.0

#: 业务空间墓碑保留期清理周期（秒）。墓碑只在空间「永久删除」完成后才可能过期，
#: 而保留期本身以天计（`retention_audit_days`，下限 90 天），每小时跑一轮足够及时，
#: 也不会给审计表带来无谓写入（`purge_completed_tombstones` 删 0 行不落审计）。
TOMBSTONE_PURGE_INTERVAL_SECONDS = 3600.0

#: 删除 outbox 补投周期（秒）。同步路径已经尽力在 202 前确认日志，这一轮只兜住
#: 「journal 当时不可用 / 进程在写完后崩了」的残留事件。运维 §6.2 `:402` 要求这些
#: 事件按原 `event_id` 重投，而不是另开一次删除；几秒一轮能让停留窗口足够短，
#: 又因为 `dispatch_once` 每次最多领 `DISPATCH_BATCH` 条，不会压住库。
DELETION_OUTBOX_INTERVAL_SECONDS = 5.0

#: 单个 HTTP 请求体上限（字节），对应 D-242 的 8 MiB 裁定：这是「单个 JSON 请求体」
#: 与「单次原始上传内容请求体」的字节上限，与业务层的「资源块 8 MiB」是两个不同口径
#: （`docs/design/接口契约.md:1477`）。这是唯一权威值：实际执行闸门的是
#: :class:`dfc.web.body_limit.RequestBodyLimitServer`（超限回 413 `common.request_too_large`
#: 信封），不是 tornado 自带的检查。
MAX_BODY_SIZE = 8 * 1024 * 1024

#: 传给 `HTTPServer` 的参数（`make_http_server` 与测试共用同一份）。
#: `max_body_size` 只在这里出现一次：它是 HTTP 服务器参数，不是 `Application`
#: settings 键，散落到多处就会出现「配了但不生效」的假闸门。
#: 这里故意传一个不可能达到的占位值：tornado 自带的超限检查只会写 400 空响应并断连
#: （`tornado/http1connection.py:298-304`），关掉它才能由 :data:`MAX_BODY_SIZE` 的闸门
#: 给出契约要求的 413（见 `dfc/web/body_limit.py`）。
HTTP_SERVER_KWARGS: dict[str, Any] = {"max_body_size": TORNADO_BODY_SIZE_PLACEHOLDER}


def make_http_server(
    application: tornado.web.Application, *, ssl_options: Any = None
) -> RequestBodyLimitServer:
    """生产与测试共用的 HTTP 服务器装配：请求体闸门只认 :data:`MAX_BODY_SIZE`。

    `ssl_options` 必须经**构造函数**传入：tornado 6.5 的 `TCPServer.listen()` 已不再接受
    该关键字（只有 `HTTPServer.initialize()` 收，`tornado/tcpserver.py` 的 `listen` 签名
    里没有它），所以 `serve()` 不能把它透传给 `listen()`。
    """
    return RequestBodyLimitServer(
        application,
        body_limit=MAX_BODY_SIZE,
        ssl_options=ssl_options,
        **HTTP_SERVER_KWARGS,
    )

#: 单个日志文件上限与保留份数（口径统一在 `dfc/common/logging.py`，这里保留别名
#: 以免外部脚本/文档引用到旧名字时断掉）。
LOG_MAX_BYTES = logconf.DEFAULT_MAX_BYTES
LOG_BACKUP_COUNT = logconf.BACKUP_COUNT

NO_BUILD_HINT = """<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<title>数织云 DFC</title><style>
body{font-family:system-ui,-apple-system,"Segoe UI","Microsoft YaHei",sans-serif;
background:#0f172a;color:#e2e8f0;display:flex;align-items:center;justify-content:center;height:100vh;margin:0}
.box{max-width:640px;line-height:1.9;background:#1e293b;padding:40px 48px;border-radius:16px}
code{background:#0f172a;padding:2px 6px;border-radius:4px;color:#7dd3fc}
h1{font-size:20px;margin:0 0 16px}</style></head><body><div class="box">
<h1>前端还没构建</h1>
<p>API 已就绪（<code>/api/v1/auth/me</code>）。构建前端后再访问本页：</p>
<p><code>cd web &amp;&amp; npm install &amp;&amp; npm run build</code></p>
</div></body></html>"""


class FrontendHandler(tornado.web.StaticFileHandler):
    """静态资源 + SPA 回退：找不到文件就回 `index.html`。"""

    def set_default_headers(self) -> None:
        """`index.html` 每次回源校验：否则浏览器会继续用缓存里的旧 bundle。

        哈希资源走 `/assets/(.*)` 的 StaticFileHandler，不受这里影响（可长缓存）。
        安全头与 API 同源（`dfc/web/handlers/base.py` 的 `apply_security_headers`）：
        页面不经 API 基类，只挂基类会让 HTML 完全裸奔。
        """
        self.set_header("Cache-Control", "no-cache")
        apply_security_headers(self)

    def get(self, path: str = "", **kwargs: Any) -> None:
        index = os.path.join(config.WEB_DIST, "index.html")
        if not os.path.isfile(index):
            self.set_header("Content-Type", "text/html; charset=UTF-8")
            self.finish(NO_BUILD_HINT)
            return
        target = os.path.join(config.WEB_DIST, path) if path else ""
        if target and os.path.isfile(target):
            return super().get(path, **kwargs)
        return super().get("index.html", **kwargs)


class AssetHandler(tornado.web.StaticFileHandler):
    """`web/dist/assets` 下的哈希指纹资源：缓存策略沿用框架默认，只补安全头。"""

    def set_default_headers(self) -> None:
        apply_security_headers(self)


def make_app(ctx: AppContext | None = None) -> tornado.web.Application:
    """装配 Application；`ctx` 经 `settings["dfc"]` 注入所有 handler。"""
    handlers: list[Any] = list(ROUTES) + [
        (
            r"/assets/(.*)",
            AssetHandler,
            {"path": os.path.join(config.WEB_DIST, "assets")},
        ),
        (r"/(.*)", FrontendHandler, {"path": config.WEB_DIST}),
    ]
    # D-242 裁定（`docs/impl/文档与实现差异.md:50`、`docs/design/接口契约.md:87`/`:1477`）：
    # 「每个 JSON 请求体与每个原始上传内容请求的请求体上限 8 MiB」——两个类别的请求都
    # 适用，且 8 MiB 是**单次发送的实际字节数**上限，不是业务块大小（`:1477` 明说
    # 「8 MiB 业务块限制不等于所有 HTTP 请求体限制」）。上限由
    # :class:`dfc.web.body_limit.RequestBodyLimitServer` 在读取请求体时计字节并回 413
    # 信封（`common.request_too_large`），而不是让 handler 先把整块读进内存。
    #
    # 注意：`max_body_size` **不是** `Application` 的 settings 键（settings 里的同名项
    # 会被忽略），它是 `HTTPServer.initialize()` 的形参，只能经 `HTTPServer(...)` 传进
    # 去（tornado 6.5.7 `tornado/httpserver.py` 的 `conn_params`）；因此上限统一放在
    # :data:`HTTP_SERVER_KWARGS`，由 :func:`make_http_server` 展开。tornado 自带的检查
    # 只会写 400 空响应并断连，已被占位值关掉（见 `dfc/web/body_limit.py` 模块注释）。
    settings: dict[str, Any] = {
        "debug": config.DEBUG,
        "compress_response": True,
    }
    if ctx is not None:
        settings.update(ctx.settings)
    return tornado.web.Application(handlers, **settings)


def setup_logging(level: str = "INFO", *, role: str = "api") -> None:
    """控制台 + `logs/dfc-api.log`；格式、轮转与脱敏统一由 `dfc.common.logging` 决定。

    文件恒为单行 JSON（`ts`/`level`/`logger`/`message` + 有值时的身份字段），控制台
    默认人类可读文本、`DFC_LOG_FORMAT=json` 或 `DFC_ENV=production` 时转 JSON。
    """
    logconf.configure(
        level,
        role=role,
        file_path=logconf.log_directory(config.LOG_DIR) / "dfc-api.log",
    )


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """命令行参数（`--migrate-only` 是唯一执行 DDL 的入口）。"""
    parser = argparse.ArgumentParser(
        prog="dfc-api", description="数织云 DFC API 服务"
    )
    parser.add_argument("--host", default=config.HOST, help="监听地址")
    parser.add_argument("--port", type=int, default=config.PORT, help="监听端口")
    parser.add_argument(
        "--migrate-only",
        action="store_true",
        help="只执行数据库迁移（DDL）后退出",
    )
    parser.add_argument(
        "--bootstrap",
        action="store_true",
        help=(
            "显式写入种子数据（设置/角色/内置空间/引导超管）后继续或退出；"
            "不传时启动路径只读校验，缺种子即拒绝启动"
        ),
    )
    parser.add_argument(
        "--log-level", default="INFO", help="日志级别（默认 INFO）"
    )
    return parser.parse_args(argv)


def _apply_setting_log_level(level: str) -> None:
    """把根日志级别切到设置项 `log_level` 给的级别（DEBUG/INFO/WARNING/ERROR）。

    生效边界（契约 §9.16 `:1396`）：只调本进程的根 logger，**不重启进程、不重装
    handler**，控制台与 `logs/dfc-api.log` 一起跟着变。其他进程（worker、
    dfc-sched、agent）各自的日志级别要等它们观察到新的配置版本后再切，不宣称同时。
    """
    target = getattr(logging, str(level).upper(), None)
    if not isinstance(target, int):
        log.warning("日志级别设置值无法识别，保持当前级别：%r", level)
        return
    root = logging.getLogger()
    if root.level == target:
        return
    root.setLevel(target)
    log.info("日志级别已按设置调整：%s", logging.getLevelName(target))


async def _observe_log_level(db: Database) -> None:
    """启动时把 `dfc_setting.log_level` 应用到本进程的根日志级别。

    设置项可能晚于进程启动才写好（首次引导、库未就绪），读不到就沿用命令行
    `--log-level`，不因为读配置失败而拒绝启动。
    """
    try:
        level = await setting_service.get_enum(db, "log_level")
    except Exception:  # 配置未就绪/未迁移：命令行参数说了算
        log.info("日志级别设置暂不可读，沿用启动参数指定的级别", exc_info=True)
        return
    _apply_setting_log_level(level)


async def _cleanup_loop(db: Database) -> None:
    """每小时清理过期会话、登录尝试记录与幂等响应缓存。"""
    while True:
        await asyncio.sleep(CLEANUP_INTERVAL_SECONDS)
        try:
            sessions_removed = await session_service.cleanup_expired(db)
            attempts_removed = await session_service.cleanup_attempts(db)
            # 幂等缓存只删 `completed` 且已过期的行：`in_progress` 的行删掉会让同键
            # 重试重新执行一次副作用，必须留到状态收敛（§5 幂等）。
            idempotency_removed = await idempotency_service.cleanup_expired(db)
            log.info(
                "清理完成：过期会话 %s 条，登录记录 %s 条，幂等缓存 %s 条",
                sessions_removed,
                attempts_removed,
                idempotency_removed,
            )
        except asyncio.CancelledError:
            raise
        except Exception:  # 清理失败不能拖垮服务
            log.exception("定期清理失败")


async def _node_sweep_loop(db: Database) -> None:
    """每 10 秒把「距最后有效心跳满该节点冻结阈值」的 `online` 节点判 `lost`。

    架构 `:1434`/`:4511` 把超时扫描定成调度面的周期任务：`online→lost` 归协调器
    （`:1487-1494`），`pending`/`draining`/`lost` 不碰。协调器本身不缓存状态、每轮从
    `dfc_node.heartbeat_at` 读权威值（`coordinator` 模块 docstring「重启安全」），所以这里
    只要照周期调它，不需要补任何本地状态。

    在此之前平台侧**没有任何调用方**（唯一调用者是节点本机 agent 的 `node_tick`），
    结果是心跳断了 8 小时节点还挂在 `online` 上被授租——本循环就是补这个缺口。

    零命中时静默：每 10 秒刷一行「0 台」只会淹掉真正的告警。`unjudged`（在线但没有可用
    心跳策略快照）非空是故障态，必须记。异常绝不能拖垮服务（与 `_cleanup_loop` 同口径）。
    """
    while True:
        await asyncio.sleep(NODE_SWEEP_INTERVAL_SECONDS)
        try:
            result = await coordinator_service.sweep(db)
            if result.marked_lost or result.unjudged:
                log.info(
                    "节点失联扫描：判失联 %s 台，无法判定 %s 台",
                    len(result.marked_lost),
                    len(result.unjudged),
                )
        except asyncio.CancelledError:
            raise
        except Exception:  # 扫描失败不能拖垮服务
            log.exception("节点失联扫描失败")
        # 删除收尾：请求阶段只登记意图（契约 :1291-1292），墓碑与身份撤销必须由后台在
        # 同节点锁下复核后原子完成（设计 :1540）；失败只记日志，不影响下一轮与失联扫描。
        try:
            done = await node_service.sweep_delete_intents(db)
            if done["finalized"] or done["blocked"]:
                log.info(
                    "节点删除收尾：完成 %s 台，仍阻塞 %s 台（共 %s 台登记了删除意图）",
                    done["finalized"],
                    done["blocked"],
                    done["scanned"],
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("节点删除收尾扫描失败")


def _blocked_reason_summary(reasons: object) -> str:
    """把 `blocked_reasons` 折成一行「reason×count」文本，给日志用（不参与业务）。"""
    if not isinstance(reasons, list) or not reasons:
        return "无"
    parts: list[str] = []
    for item in reasons[:5]:
        if not isinstance(item, dict):
            continue
        reason = item.get("reason") or item.get("code") or "unknown"
        count = item.get("count")
        parts.append(f"{reason}×{count}" if count is not None else str(reason))
    return "、".join(parts) if parts else "无"


async def _tombstone_purge_loop(db: Database) -> None:
    """每小时清理一次「完成态且已过保留期」的业务空间删除墓碑（D-228 第 6 条）。

    只清 `state='completed'` 且 `completed_at` 早于 `now - retention_audit_days` 的行；
    `pending`/`blocked`/`unknown` 与没有 `completed_at` 的行一律留着——它们要么还有
    待办的清理动作，要么是给对账用的。保留期下限 90 天、删+审计同事务，都收在
    `dfc.services.workspace.purge` 里。

    零命中时静默：每小时刷一行「0 条」只会淹掉真正的告警。异常绝不能拖垮服务
    （与 `_cleanup_loop` 同口径）。
    """
    while True:
        await asyncio.sleep(TOMBSTONE_PURGE_INTERVAL_SECONDS)
        try:
            result = await tombstone_purge.purge_completed_tombstones(db)
            if result.get("deleted"):
                log.info(
                    "业务空间墓碑清理：删除 %s 条（保留 %s 天，分界 %s，备份证据 %s）",
                    result.get("deleted"),
                    result.get("retention_days"),
                    result.get("cutoff"),
                    result.get("backup_gate_mode"),
                )
            # 删除被拦时也必须留痕：早期实现只在真删了的时候打日志，于是「备份链没到期」
            # 「独立日志不可用」这类阻塞在 operator 侧完全不可见（launch 后无人能回答
            # 「为什么这一小时一条都没删」）。只记一行摘要，不逐条刷屏。
            if result.get("round_refused"):
                log.warning(
                    "业务空间墓碑清理本轮拒绝：%s（扫描 %s 条，删除 0 条）",
                    result.get("round_refused"),
                    result.get("scanned"),
                )
            if result.get("blocked") or result.get("frozen"):
                log.info(
                    "业务空间墓碑清理有保留：阻塞 %s 条 / 冻结 %s 条；原因 %s",
                    result.get("blocked"),
                    result.get("frozen"),
                    _blocked_reason_summary(result.get("blocked_reasons")),
                )
        except asyncio.CancelledError:
            raise
        except Exception:  # 清理失败不能拖垮服务
            log.exception("业务空间墓碑清理失败")


async def _deletion_outbox_loop(db: Database) -> None:
    """补投删除 outbox：把「已冻结但还没确认独立日志」的事件推向 journal。

    同步路径（DELETE 请求里 `deletion_outbox.settle_inline`）失败时，墓碑与 outbox
    都留在 pending（运维 §6.2 `:400`-`:402`：append/回读/PG 超时与网络不明必须保留
    冻结、原意图与 outbox）。这个循环按原 `event_id` 重投，成功后由
    `complete_deletion` 走 `finalize_deletion` 收尾；校验不过的进 quarantine，留给
    人工核对，循环本身绝不篡改已冻结内容。

    每轮补投之后还要跑一趟 `reconcile_confirmed`：只领 `OPEN_STATES` 的 claim 看不见
    「已确认、收尾却没落地」的意图（收尾被版本条件挡下时它永远停在 confirmed），
    这一趟按「锁内证据 + 严格归因」把它们推到终态（task-36/42）：可归因的收尾，
    不可归因/证据缺口的置 unknown 等人工对账（不再无条件按最新 head 收尾）。

    零命中时静默，异常只记日志（与其它循环同口径）。
    """
    while True:
        await asyncio.sleep(DELETION_OUTBOX_INTERVAL_SECONDS)
        try:
            result = await deletion_outbox.dispatch_once(db)
            if result.get("confirmed") or result.get("completed") or result.get("quarantine"):
                log.info(
                    "删除 outbox 补投：确认 %s、收尾 %s、隔离 %s、待重试 %s",
                    result.get("confirmed"),
                    result.get("completed"),
                    result.get("quarantine"),
                    result.get("retry"),
                )
            healed = await deletion_outbox.reconcile_confirmed(db)
            if (
                healed.get("completed")
                or healed.get("quarantine")
                or healed.get("blocked")
                or healed.get("retry")
            ):
                log.info(
                    "删除意图自愈：扫描 %s、收尾 %s、隔离 %s、待对账 %s、待重试 %s",
                    healed.get("scanned"),
                    healed.get("completed"),
                    healed.get("quarantine"),
                    healed.get("blocked"),
                    healed.get("retry"),
                )
        except asyncio.CancelledError:
            raise
        except Exception:  # 补投失败不能拖垮服务
            log.exception("删除 outbox 补投失败")


async def _cipher_rows(db: Database, table: str, columns: Sequence[str]) -> int:
    """数一张表里指定列的密文行数；表/列不存在（老库、迁移前）按 0 处理。

    启动期探测只读一次，且必须能承受「库里还没有这张表/这一列」：`dfc_node` 的两个
    密文列是 0056 才加的，`--skip-migrate-check` 或迁移未跑完的库上直接查会报
    `UndefinedTable/UndefinedColumn`，那会把一个本来能起的库挡住。表名与列名都来自
    `config.KEYRING_CIPHER_COLUMNS` 常量（不是用户输入），拼进 SQL 安全。
    """
    try:
        exists = await db.fetch_value("SELECT to_regclass(%s) IS NOT NULL", (table,))
        if not exists:
            return 0
        rows = await db.fetch_all(
            "SELECT column_name FROM information_schema.columns"
            " WHERE table_name = %s AND column_name = ANY(%s)"
            " AND table_schema = ANY (current_schemas(false))",
            (table, list(columns)),
        )
        usable = [str(row["column_name"]) for row in rows]
        if not usable:
            return 0
        where = " OR ".join(f"({name} IS NOT NULL AND {name} <> '')" for name in usable)
        value = await db.fetch_value(f"SELECT count(*) FROM {table} WHERE {where}")
        return int(value or 0)
    except Exception:  # 探测本身失败不阻塞启动：老库/权限受限时按「没有密文」处理
        log.warning("启动期密文探测失败，按没有密文处理：%s.%s", table, columns, exc_info=True)
        return 0


async def _keyring_gate(db: Database, keyring: Any) -> None:
    """启动期密钥门禁（D-183 / 架构 :2524-2528：缺钥但有密文即拒绝启动）。

    四种组合的口径：
    * 库里有密文 + 没配密钥 → `ConfigError` 拒启（只报行数，不打印密文/密钥）；
    * 密钥非法（非 base64 / 非 32 字节）→ 在 `config.load_keyring()` 就抛 `ConfigError`；
    * 有密文 + 有密钥 → 通过（不做任何数据库探测）；
    * 没有密文 + 没配密钥 → 正常启动（开发态），只留一行告警。

    已有的 `bootstrap.check_secret_key` 只覆盖 `dfc_datasource.cred_cipher`（契约 §9.5）；
    这里补上 `dfc_node` 的两个 OS 传输凭据列（§9.5.7），并保持同一套拒启语义。
    """
    if keyring is not None:
        return
    total = 0
    for table, columns in config.KEYRING_CIPHER_COLUMNS:
        total += await _cipher_rows(db, table, columns)
    if total > 0:
        raise config.ConfigError(config.keyring_gate_message(total))
    log.warning(
        "未配置 %s 且库里没有已加密凭据：节点远程维护与数据源凭据功能不可用（其余功能正常）",
        config.SECRET_KEY_ENV,
    )


async def _serve(
    args: argparse.Namespace,
    dsn: str,
    keyring: Any,
    *,
    nats_connect: Any = None,
) -> None:
    db = Database(
        dsn,
        name="dfc-api",
        min_size=config.DB_POOL_MIN,
        max_size=config.DB_POOL_MAX,
        wait_timeout=config.DB_WAIT_TIMEOUT,
        statement_timeout_ms=config.DB_STATEMENT_TIMEOUT_MS,
    )
    await db.open()
    # 契约 §21「满额 429 + 安全告警」：api 是 service_log 的登记入口，它在组合根注入
    # 平台告警发射器。钩子只在 256 槽/1GiB 触顶时触发（罕见），且异常被服务层吞掉，
    # 绝不改变 429 判定；`CapacityAlertGate` 负责 24h 指纹限速与恢复。
    from dfc.services.monitor import alerts as monitor_alerts
    from dfc.services.system import service_log as service_log_service

    _capacity_gate = monitor_alerts.CapacityAlertGate()
    service_log_service.set_capacity_alert_hook(
        lambda kind, used, limit: monitor_alerts.service_log_capacity_hook(
            used, limit, dsn=dsn, gate=_capacity_gate, kind=kind
        )
    )
    cleanup_task: asyncio.Task[None] | None = None
    sweep_task: asyncio.Task[None] | None = None
    purge_task: asyncio.Task[None] | None = None
    deletion_task: asyncio.Task[None] | None = None
    self_reporter: self_status.SelfStatusReporter | None = None
    log_sink: control_log.ControlLogSink | None = None
    ws_runtime = ws.runtime()
    try:
        # 启动顺序门禁（架构 §10.5）：DB → schema → keyring → NATS → bootstrap。
        # 每一步成功才进入下一步；任何一步失败都会抛 ConfigError，main 返回 2，
        # 因此失败路径绝不会执行到 listen()。
        await startup_gate.run_ordered(
            (
                ("database", lambda: startup_gate.check_db_clock(db)),
                (
                    "schema",
                    lambda: asyncio.to_thread(startup_gate.check_schema, dsn),
                ),
                ("keyring", lambda: startup_gate.check_keyring(db, keyring)),
                (
                    "nats",
                    lambda: startup_gate.check_nats(connect=nats_connect),
                ),
                (
                    "bootstrap",
                    lambda: startup_gate.check_bootstrap(
                        db,
                        keyring,
                        provision=bool(getattr(args, "bootstrap", False)),
                    ),
                ),
            )
        )
        # 设置项 `log_level` 的消费方：启动时应用一次，之后每次设置变更由
        # `setting_service.update` 通过这个 sink 立刻回调（见 `_apply_setting_log_level`）。
        setting_service.set_log_level_sink(_apply_setting_log_level)
        await _observe_log_level(db)
        ctx = build_context(db, keyring)
        app = make_app(ctx)
        ssl_options = tls.build_ssl_options()
        make_http_server(app, ssl_options=ssl_options).listen(args.port, args.host)
        # 实时推送（架构 §8.11–§8.18）：Hub + 50ms 滴答由进程级单例持有。
        ws_runtime.ensure(db)
        ws_runtime.start()
        # 控制面自报（契约 §9.17.4）：本进程是否活着、依赖是否就绪，由它自己报，
        # 不探测其它角色、也不在 GET 时采集；未启动的角色保持「无心跳」。
        self_reporter = self_status.SelfStatusReporter(
            db,
            "dfc-api",
            probe=self_status.db_probe_for(db),
            interval=self_status.HEARTBEAT_SECONDS,
        )
        self_reporter.start()
        # 控制面日志接入（契约 §9.17.3 console 来源）：实例串与自报一致，
        # 页面按 component + instance_id 精确匹配才不会显示「实例不匹配」。
        log_sink = control_log.start_control_log_sink(
            component="dfc-api", instance_id=self_reporter.instance
        )
        scheme = "https" if ssl_options else "http"
        log.info("数织云 DFC API 已启动：%s://%s:%d", scheme, args.host, args.port)
        if not os.path.isfile(os.path.join(config.WEB_DIST, "index.html")):
            log.warning("web/dist/index.html 不存在，页面将显示构建指引")
        cleanup_task = asyncio.create_task(_cleanup_loop(db))
        sweep_task = asyncio.create_task(_node_sweep_loop(db))
        purge_task = asyncio.create_task(_tombstone_purge_loop(db))
        deletion_task = asyncio.create_task(_deletion_outbox_loop(db))
        await asyncio.Event().wait()
    finally:
        ws_runtime.stop()
        if deletion_task is not None:
            deletion_task.cancel()
            try:
                await deletion_task
            except asyncio.CancelledError:
                pass
        if purge_task is not None:
            purge_task.cancel()
            try:
                await purge_task
            except asyncio.CancelledError:
                pass
        if sweep_task is not None:
            sweep_task.cancel()
            try:
                await sweep_task
            except asyncio.CancelledError:
                pass
        if cleanup_task is not None:
            cleanup_task.cancel()
            try:
                await cleanup_task
            except asyncio.CancelledError:
                pass
        # 自报退出必须是「明确退出证据」：先落 exited 再关连接池（§9.17.4）。
        if self_reporter is not None:
            await self_reporter.stop()
        # 日志接入必须最后卸载并做一次 flush，退出前的事件也留在 spool 里。
        if log_sink is not None:
            log_sink.stop()
        await db.close()


def _configure_event_loop() -> None:
    """Windows 上必须用 `SelectorEventLoop`。

    psycopg 3 的异步连接不支持 Windows 默认的 `ProactorEventLoop`（会报
    「Psycopg cannot use the 'ProactorEventLoop' to run in async mode」），
    连接永远建立不起来，连接池初始化超时。Linux 默认就是 selector，无需处理。
    """
    if sys.platform != "win32":
        return
    policy = getattr(asyncio, "WindowsSelectorEventLoopPolicy", None)
    if policy is not None:
        asyncio.set_event_loop_policy(policy())


async def _bootstrap_only(dsn: str, keyring: Any) -> None:
    """`--migrate-only --bootstrap` 的显式种子写入（唯一静默写入的替代路径）。"""
    db = Database(
        dsn,
        name="dfc-api-bootstrap",
        min_size=1,
        max_size=1,
        wait_timeout=config.DB_WAIT_TIMEOUT,
        statement_timeout_ms=config.DB_STATEMENT_TIMEOUT_MS,
    )
    await db.open()
    try:
        await bootstrap_service.bootstrap(db, keyring, log)
    finally:
        await db.close()


def main(argv: Sequence[str] | None = None) -> int:
    # 临时目录口径先于一切：日志轮转、上传暂存、node 执行器都要建临时文件，
    # 落在项目 `TEMP/` 才找得回来（`dfc/common/tempdir.py` 说明原因）。
    tempdir.configure()
    args = parse_args(argv)
    setup_logging(args.log_level)
    # 事件循环策略必须早于**任何** `asyncio.run`：`--bootstrap` 分支也要建异步连接池，
    # 在 Proactor 上会直接 pool timeout（不是配置错误，也不该等到 _serve 才修）。
    _configure_event_loop()
    try:
        dsn = config.require_dsn()
        # `DFC_ENV` 闭集：拼错的值直接拒启，不能静默当 production/误判 dev。
        config.environment()
        # 最小 secret 分发：api 启动前先校验自己该有的 secret，缺即拒启。
        startup_gate.check_role_secrets("api")
    except config.ConfigError as exc:
        log.error("配置错误：%s", exc)
        return 2
    if args.migrate_only:
        try:
            outcome = db_schema.apply_schema(dsn, rebuild=db_schema.rebuild_allowed(), log=log.info)
            db_schema.verify_schema(dsn)
        except db_schema.SchemaError as exc:
            log.error("目标 schema 初始化失败：%s", exc)
            return 1
        log.info("目标 schema 就绪：%s", outcome)
        if args.bootstrap:
            try:
                keyring = config.load_keyring()
                asyncio.run(_bootstrap_only(dsn, keyring))
            except config.ConfigError as exc:
                log.error("显式种子写入失败：%s", exc)
                return 2
        return 0
    try:
        keyring = config.load_keyring()
    except config.ConfigError as exc:
        log.error("配置错误：%s", exc)
        return 2
    try:
        asyncio.run(_serve(args, dsn, keyring))
    except config.ConfigError as exc:
        # 启动期门禁（时钟/schema/keyring/NATS/bootstrap）都是 fail closed：
        # 给一行结论就退出，不进入监听，也不留裸 traceback。
        log.error("拒绝启动：%s", exc)
        return 2
    except KeyboardInterrupt:
        log.info("收到中断，服务已停止")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
