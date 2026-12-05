"""日志格式、轮转与脱敏的唯一出口（部署与运维 §4、可观测性 §3）。

为什么集中一处：`dfc/app.py`（API 进程）与 `dfc/cli/common.py`（另外几个常驻进程）
原来各写一份 formatter 和轮转参数，两边的字段集与备份策略会悄悄分叉；而「日志里
不得出现口令 / 完整 DSN」这条要求只在唯一实现处才可能被一次审计覆盖干净。

口径（对齐 `docs/design/可观测性.md`）：
- 文件恒为单行 JSON，字段 `ts`（带时区的 ISO 8601，毫秒）/`level`/`logger`/`message`，
  并保留 `msg` 别名（既有采集侧按 `msg` 取消息，改名会打断线上检索）；
  身份字段 `node_id`/`role`/`instance` 有值时附带，`pid` 恒有；
- 控制台默认人类可读文本，`DFC_LOG_FORMAT=json` 切换；`DFC_ENV=production` 时默认 json；
- 轮转按日（`when="midnight"`，本地时区，`backupCount=14`），另以
  `DFC_LOG_MAX_BYTES`（默认 32MiB）作为单文件上限兜底——只按日轮转的话，一天内
  刷爆磁盘的故障仍然会把盘写满，两把尺子都要；
- 旧编码检疫：打开文件前若尾部不是合法 UTF-8（旧版把 stdout 按 Windows 控制台代码页
  写进同一文件），先改名成 `*.legacy-gbk-<时间戳>` 留档，避免新旧混合编码；
- 所有消息、结构化字段值、异常文本都过 `redact()`，驱动异常用 `redact_exception()`
  拼装后同样脱敏（psycopg 的连接错误里会带完整 DSN）。
- 每条记录带 `trace_id` 属性（上下文里没有就是 `""`）：它是给采集侧
  （`dfc/services/system/control_log.py`）读的，**不进** JSON / 文本输出，所以既有的
  字段集与行格式一个都没变。绑定用 `bind_trace()`；请求入口要把它绑上，否则页面上
  这一列仍是空的。

env 一律在调用时读取而不是模块导入时固化，测试与运维临时改环境变量都能生效。
"""

from __future__ import annotations

import contextvars
import json
import logging
import logging.handlers
import os
import re
import sys
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Iterator, Mapping

from dfc import config

#: 日志格式开关：`json` | `text`
LOG_FORMAT_ENV = "DFC_LOG_FORMAT"
#: 运行环境：`production` 时默认 json 格式
ENV_ENV = "DFC_ENV"
#: 单文件大小上限（字节），超过即滚动
MAX_BYTES_ENV = "DFC_LOG_MAX_BYTES"
#: 身份字段（不设则不附带）
NODE_ID_ENV = "DFC_NODE_ID"
ROLE_ENV = "DFC_ROLE"
INSTANCE_ENV = "DFC_INSTANCE"

#: 单文件大小上限默认值（16MiB）——设计《部署与运维》§6.4 `:221`
#: 「目标本地轮转 4×16MiB=64MiB，且最多 14 日先到者」。改写原因与取舍见
#: `docs/impl/文档与实现差异.md` §9.33。
DEFAULT_MAX_BYTES = 16 * 1024 * 1024
#: 按日保留上限（14 日）：与上面的容量上限「先到者」生效
BACKUP_COUNT = 14
#: 轮转文件总量上限（64MiB = 4 × 16MiB，同一句设计的「4×16MiB」）
MAX_TOTAL_BYTES = 4 * DEFAULT_MAX_BYTES
#: 容量上限下最多保留的轮转文件份数（仅作口径参照；实际按总量字节数删）
MAX_ROTATED_FILES = MAX_TOTAL_BYTES // DEFAULT_MAX_BYTES
#: 判定旧日志是否按非 UTF-8（旧版 Windows 控制台代码页）写出时，最多回看的字节数
LEGACY_ENCODING_PROBE_BYTES = 256 * 1024
FORMATS = ("json", "text")
#: 脱敏后的占位符
REDACTED = "***"


# --- trace_id 传递 -----------------------------------------------------------
#
# 为什么要有这一节：`dfc/services/system/control_log.py:220` 采集日志时读
# `getattr(record, "trace_id", None)`，但全库没有任何注入点，于是「系统状态 › 运行
# 日志」的 trace_id 列恒为空。注入点只能放在日志出口这一处：API / CLI / 各常驻进程
# 的 handler 都由本模块装配，放这里才可能一次覆盖干净。
#
# 用 `ContextVar` 而不是 threading.local：一次请求的日志可能跨越 `await`，甚至被
# 丢进后台任务，线程局部变量在协程切线程时会串味；contextvar 随上下文复制，异步
# 任务与线程天然隔离（新任务继承创建时的快照，之后各写各的）。
#
# 只在 formatter 里补是不够的：采集 handler 自带 `_build()`、不经过 formatter，读的
# 是记录对象本身，所以还包了一层 `Logger.makeRecord`（见 `install_trace_factory`）。

#: 当前执行上下文的 trace_id；空串表示未知（不是 None，免得下游要么 None 要么 ""）
current_trace_id: contextvars.ContextVar[str] = contextvars.ContextVar(
    "dfc_trace_id", default=""
)


def set_trace_id(trace_id: Any) -> contextvars.Token[str]:
    """把 `trace_id` 绑到当前上下文，返回交给 `reset_trace_id` 的 token。

    `None` / 空串绑定成空串：调用方常从请求头或 DB 行里取，值可能是 `None`。
    """
    return current_trace_id.set("" if trace_id is None else str(trace_id).strip())


def reset_trace_id(token: contextvars.Token[str]) -> None:
    """撤销一次 `set_trace_id`，恢复到绑定前的值（可重复嵌套）。"""
    current_trace_id.reset(token)


@contextmanager
def bind_trace(trace_id: Any) -> Iterator[str]:
    """`with bind_trace(trace_id):` —— 块内所有日志自动带上该 trace_id。

    退出时恢复进入前的值（而不是清空），所以「外层请求 ── 内层子任务」的嵌套绑定
    不会互相擦除。yield 出去的是最终生效的字符串，方便调用方回填响应头。
    """
    token = set_trace_id(trace_id)
    try:
        yield current_trace_id.get()
    finally:
        reset_trace_id(token)


def apply_trace(record: logging.LogRecord) -> str:
    """把当前上下文的 trace_id 写进日志记录，返回最终值。

    显式 `extra={"trace_id": ...}` 优先（调用方最清楚这条日志属于哪次请求）；上下文
    里有值才覆盖；两者都没有就是空串。`control_log` 采集时读的就是这个属性。
    """
    trace_id = current_trace_id.get() or getattr(record, "trace_id", "") or ""
    record.trace_id = trace_id
    return trace_id


def install_trace_factory() -> None:
    """让**每条**日志记录在创建时就带上 `trace_id` 属性。

    挂在 `Logger.makeRecord` 上而不是 `logging.setLogRecordFactory(...)`：后者在
    `extra` 之前执行，3.13 的 `makeRecord` 见到「键已在记录属性里」会直接抛
    `KeyError: Attempt to overwrite 'trace_id' in LogRecord`——先写属性就把调用方
    传 `extra={"trace_id": ...}` 的能力弄坏了。`makeRecord` 是 `extra` 之后、任何
    handler/filter 之前的必经点，包在这里既早于采集，又不会和显式值冲突。

    幂等：重复调用（或本模块被 reload）不会叠加包装。
    """
    maker = logging.Logger.makeRecord
    if getattr(maker, "_dfc_trace_factory", False):
        return

    def _makeRecord(self: logging.Logger, *args: Any, **kwargs: Any) -> logging.LogRecord:
        record = maker(self, *args, **kwargs)
        # 已有显式值就不覆盖（`extra={"trace_id": ...}` 走的就是这条路）
        if not getattr(record, "trace_id", ""):
            record.trace_id = current_trace_id.get()
        return record

    setattr(_makeRecord, "_dfc_trace_factory", True)
    logging.Logger.makeRecord = _makeRecord  # type: ignore[method-assign]


# 导入即装配：logging 配置之前就可能有人打日志（进程启动早期的失败最需要 trace_id）
install_trace_factory()


def _env(name: str) -> str:
    return (os.environ.get(name) or "").strip()


def log_directory(default: str | os.PathLike[str]) -> Path:
    """日志目录：只用调用方给的默认值（``config.LOG_DIR``）。

    设计 `docs/design/部署与运维.md:219` 明文写「`DATA_DIR=data` / `LOG_DIR=logs`
    是代码根常量，无 `DFC_DATA_DIR` / `DFC_LOG_DIR` env」。此前为了部署方便保留
    `DFC_LOG_DIR` 覆盖，结果同一个进程的文件日志和 spool 状态可能落在不同根下，
    写者重启后读不到自己的持久游标（差异文档 §9.30.2）。现按设计删除该 env 入口：
    路径只来自代码根常量，不发明环境键。
    """
    return Path(default)


def log_format() -> str:
    """当前生效的格式：显式 `DFC_LOG_FORMAT` 优先，否则生产环境 json、其他 text。

    非法取值不抛错：日志配置不该把服务挡在启动之外，按环境推导即可。
    """
    raw = _env(LOG_FORMAT_ENV).lower()
    if raw in FORMATS:
        return raw
    return "json" if _env(ENV_ENV).lower() == "production" else "text"


def max_bytes() -> int:
    """单文件大小上限；缺省或非法（含 <=0）时回落到 16MiB（设计 4×16MiB=64MiB）。"""
    raw = _env(MAX_BYTES_ENV)
    if not raw:
        return DEFAULT_MAX_BYTES
    try:
        value = int(raw, 10)
    except ValueError:
        return DEFAULT_MAX_BYTES
    return value if value > 0 else DEFAULT_MAX_BYTES


# --- 脱敏 -------------------------------------------------------------------

#: SQL 里的口令字面量：`PASSWORD 'x'`、`IDENTIFIED BY 'x'`
_SQL_SECRET_RE = re.compile(
    r"(?i)\b(password|identified\s+by)\s+('(?:[^']|'')*'|\"(?:[^\"]|\"\")*\")"
)
#: 连接串里的口令段：`postgresql://user:secret@host/db`
_DSN_SECRET_RE = re.compile(r"(?i)\b(postgres(?:ql)?(?:\+[a-z0-9]+)?://[^:/@\s]+:)([^@\s/]+)(@)")
#: `password=…` / `token: …` 这类键值对（引号值整体替换）
_KV_SECRET_RE = re.compile(
    r"(?i)\b(password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|secret[_-]?key)"
    r"(\s*[=:]\s*)"
    r"(\"[^\"]*\"|'[^']*'|[^\s,;&)\]}\"']+)"
)
#: `Authorization: Bearer <token>`
_BEARER_RE = re.compile(r"(?i)\b(bearer\s+)([A-Za-z0-9._~+/=-]{8,})")


def redact(text: Any) -> str:
    """把文本里的口令类内容替换成 `***`；`None` 得空串，其他类型先转字符串。"""
    if text is None:
        return ""
    if not isinstance(text, str):
        text = str(text)
    if not text:
        return text
    out = _SQL_SECRET_RE.sub(lambda m: f"{m.group(1)} {REDACTED}", text)
    out = _DSN_SECRET_RE.sub(lambda m: f"{m.group(1)}{REDACTED}{m.group(3)}", out)
    out = _KV_SECRET_RE.sub(lambda m: f"{m.group(1)}{m.group(2)}{REDACTED}", out)
    out = _BEARER_RE.sub(lambda m: f"{m.group(1)}{REDACTED}", out)
    return out


def redact_exception(exc: BaseException) -> str:
    """`类型: 消息` 形式的异常文本，同样过脱敏（驱动异常常带完整 DSN）。"""
    return redact(f"{type(exc).__name__}: {exc}")


# --- 格式化 -----------------------------------------------------------------


def _timestamp(created: float) -> str:
    """带本地时区偏移的 ISO 8601（毫秒），例：`2026-11-28T13:04:56.123+08:00`。"""
    return datetime.fromtimestamp(created).astimezone().isoformat(timespec="milliseconds")


def identity_fields(
    *,
    role: str | None = None,
    node_id: str | None = None,
    instance: str | None = None,
) -> dict[str, Any]:
    """进程身份字段：显式参数优先，其次 env，缺省不出现；`pid` 恒有。"""
    payload: dict[str, Any] = {}
    for key, value, env in (
        ("node_id", node_id, NODE_ID_ENV),
        ("role", role, ROLE_ENV),
        ("instance", instance, INSTANCE_ENV),
    ):
        raw = value if value is not None else _env(env)
        resolved = raw.strip() if raw else ""
        if resolved:
            payload[key] = resolved
    payload["pid"] = os.getpid()
    return payload


#: 不允许被 `extra.fields` 覆盖的键（固定字段优先）
RESERVED_KEYS = (
    "ts",
    "level",
    "logger",
    "message",
    "msg",
    "event",
    "error",
    "node_id",
    "role",
    "instance",
    "pid",
)


class JsonLogFormatter(logging.Formatter):
    """一行一条 JSON；`message` 与 `msg` 同时给出，其余扩展字段平铺。"""

    def __init__(self, identity: Mapping[str, Any] | None = None) -> None:
        super().__init__()
        # 不给身份也要有 `pid`：同一台机器上多进程共写一个文件时，这是唯一能把
        # 行归到进程的字段（角色/实例是可选信息，pid 不是）。
        payload = dict(identity) if identity is not None else identity_fields()
        payload.setdefault("pid", os.getpid())
        self._identity = payload

    def format(self, record: logging.LogRecord) -> str:
        apply_trace(record)
        message = redact(record.getMessage())
        payload: dict[str, Any] = {
            "ts": _timestamp(record.created),
            "level": record.levelname,
            "logger": record.name,
            "message": message,
            "msg": message,
        }
        event = getattr(record, "event", None)
        if event:
            payload["event"] = str(event)
        fields = getattr(record, "fields", None)
        if isinstance(fields, Mapping):
            for key, value in fields.items():
                name = str(key)
                if name in RESERVED_KEYS:
                    continue
                payload[name] = redact(value) if isinstance(value, str) else value
        payload.update(self._identity)
        if record.exc_info:
            payload["error"] = redact(self.formatException(record.exc_info))
        return json.dumps(payload, ensure_ascii=False, default=str)


class TextLogFormatter(logging.Formatter):
    """人类可读单行：`时间 级别 logger 身份 消息`，消息与异常同样脱敏。"""

    def __init__(self, identity: Mapping[str, Any] | None = None) -> None:
        super().__init__()
        payload = dict(identity) if identity is not None else identity_fields()
        payload.setdefault("pid", os.getpid())
        self._identity = payload

    def format(self, record: logging.LogRecord) -> str:
        apply_trace(record)
        identity = "".join(f" {key}={value}" for key, value in self._identity.items())
        line = (
            f"{_timestamp(record.created)} {record.levelname} {record.name}"
            f"{identity} {redact(record.getMessage())}"
        )
        if record.exc_info:
            line = f"{line}\n{redact(self.formatException(record.exc_info))}"
        return line


# --- 落盘 -------------------------------------------------------------------


#: 滚动失败（Windows 上文件仍被别的句柄打开）后的重试间隔
ROLLOVER_RETRY_SECONDS = 60.0


class DailySizeRotatingFileHandler(logging.handlers.TimedRotatingFileHandler):
    """按日滚动 + 单文件容量兜底。

    只用 `TimedRotatingFileHandler` 时，一个刷日志的故障能在一天内写满磁盘；
    只用 `RotatingFileHandler` 时，运维按日期找文件就对不上（可观测性 §3 要求
    「按日轮转并限容量」）。因此先按日切，写前再看文件是否已到 `max_bytes`。

    滚动在 Windows 上是「本进程把文件改名」：只要还有另一个句柄开着同一个文件
    （同进程第二份 handler、或采集器/编辑器正读它），`os.rename` 就会
    `PermissionError: [WinError 32]`。旧实现在 `emit()` 里直接调 `doRollover()`，
    异常一路冒到 logging 的默认错误处理，之后每条日志都打一次
    `--- Logging error ---`，把真正的业务日志淹没。现在的口径：滚动失败不抛错、
    不丢日志，继续写原文件，并在 `ROLLOVER_RETRY_SECONDS` 内不再重试（不然每条
    日志都去撞同一次改名锁）。

    保留口径（设计《部署与运维》§6.4 `:221`「4×16MiB=64MiB，且最多 14 日先到者」）：
    单文件 16MiB 由 `limit_bytes` 管，14 日由基类的 `backupCount` 管，总量 64MiB
    没有现成开关，所以在每次滚动后由 `_prune_by_total_bytes()` 从最旧的删起。
    """

    def __init__(
        self,
        filename: str | os.PathLike[str],
        *,
        limit_bytes: int | None = None,
        backup_count: int = BACKUP_COUNT,
        total_bytes: int | None = None,
        when: str = "midnight",
        encoding: str = "utf-8",
    ) -> None:
        super().__init__(
            str(filename),
            when=when,
            backupCount=backup_count,
            encoding=encoding,
            utc=False,
            # 延迟打开：启动时不占句柄，减少与上一份 handler / 运维工具抢同一文件。
            delay=True,
        )
        self.limit_bytes = DEFAULT_MAX_BYTES if limit_bytes is None else limit_bytes
        #: 轮转文件总量上限；0 表示只要 14 日时间上限、不限总量
        self.total_bytes = MAX_TOTAL_BYTES if total_bytes is None else total_bytes
        self._rollover_blocked_until = 0.0

    def rotate(self, source: str, dest: str) -> None:
        """改名失败就降级：接住 `OSError`，停用滚动一小段时间，继续写原文件。"""
        try:
            super().rotate(source, dest)
        except OSError as exc:
            self._rollover_blocked_until = time.monotonic() + ROLLOVER_RETRY_SECONDS
            logging.getLogger(__name__).warning(
                "日志滚动失败（%s -> %s），继续写入原文件，%.0fs 后再试：%s: %s",
                source,
                dest,
                ROLLOVER_RETRY_SECONDS,
                type(exc).__name__,
                exc,
            )
            return
        self._prune_by_total_bytes()

    def _rotated_files(self) -> list[Path]:
        """已轮转的文件（`<日志名>.<后缀>`），按修改时间从旧到新。

        `*.legacy-gbk-*` 是旧编码检疫留下的留档，不属于滚动容量预算，排除在外。
        """
        base = Path(self.baseFilename)
        try:
            candidates = list(base.parent.glob(base.name + ".*"))
        except OSError:
            return []
        result: list[tuple[int, str, Path]] = []
        for path in candidates:
            if ".legacy-gbk-" in path.name:
                continue
            try:
                if not path.is_file():
                    continue
                result.append((path.stat().st_mtime_ns, path.name, path))
            except OSError:  # 正被别的进程删掉/占用：跳过，下次滚动再看
                continue
        result.sort()
        return [path for _, _, path in result]

    def _prune_by_total_bytes(self) -> None:
        """总量兜底：从最旧的轮转文件删起，直到总量 ≤ `total_bytes`。

        设计给的是两个上限「先到者」：14 日（基类按时间戳删）与 64MiB（这里按字节删）。
        所以这里只做「总量超出就删最旧」，不参与时间判断；删除失败（文件被别的
        进程占着）也算一种降级，留到下次滚动再试，不抛错。
        """
        if self.total_bytes <= 0:
            return
        sizes: list[tuple[Path, int]] = []
        total = 0
        for path in self._rotated_files():
            try:
                size = path.stat().st_size
            except OSError:
                continue
            sizes.append((path, size))
            total += size
        for path, size in sizes:  # 从最旧删起
            if total <= self.total_bytes:
                break
            try:
                path.unlink()
            except OSError:
                continue
            total -= size

    def emit(self, record: logging.LogRecord) -> None:
        try:
            if self.stream is not None and self.limit_bytes > 0:
                if (
                    time.monotonic() >= self._rollover_blocked_until
                    and self.stream.tell() >= self.limit_bytes
                ):
                    self.doRollover()
        except (OSError, ValueError):  # 取不到位置就不做容量判断，别丢了这条日志
            pass
        super().emit(record)


def _file_has_non_utf8_bytes(path: Path) -> bool:
    """文件尾部是否含按 UTF-8 解码失败的行（旧版按控制台代码页写出的日志）。

    只看尾部：历史 GBK 文件可能很大，启动时没必要全量读。从中间切进来时第一段可能
    截断在多字节字符里，所以丢掉它（它不是一条完整的行）。
    """
    try:
        size = path.stat().st_size
        with path.open("rb") as handle:
            if size > LEGACY_ENCODING_PROBE_BYTES:
                handle.seek(size - LEGACY_ENCODING_PROBE_BYTES)
            data = handle.read()
    except OSError:
        return False
    if size > LEGACY_ENCODING_PROBE_BYTES:
        _, separator, data = data.partition(b"\n")
        if not separator:  # 半个窗口里连一个换行都没有：无法判断，按可续写处理
            return False
    for line in data.split(b"\n"):
        try:
            line.decode("utf-8")
        except UnicodeDecodeError:
            return True
    return False


def _quarantine_legacy_encoding(path: Path) -> Path | None:
    """把非 UTF-8 的旧日志改名留档，返回备份路径；失败返回 None。

    为什么要改名：写入端恒为 UTF-8，而旧版把这些进程的 stdout 按 cp936 重定向进了
    同一个文件；直接续写会得到新旧混合编码的文件，采集侧按哪种编码都读不干净。
    """
    if not path.is_file() or not _file_has_non_utf8_bytes(path):
        return None
    backup = path.with_name(f"{path.name}.legacy-gbk-{datetime.now():%Y%m%d-%H%M%S}")
    try:
        path.rename(backup)
    except OSError:
        return None
    return backup


def make_file_handler(
    path: str | os.PathLike[str],
    identity: Mapping[str, Any] | None = None,
    *,
    limit_bytes: int | None = None,
    total_bytes: int | None = None,
) -> DailySizeRotatingFileHandler:
    """文件处理器：恒 JSON（采集侧按行解析，与格式开关无关）。

    打开前先做一次「旧编码检疫」：历史版本把 python 的 stdout 按控制台代码页（cp936）
    重定向进日志文件，那种文件里是 GBK 字节；直接追加 UTF-8 会变成混合编码。这里把
    非 UTF-8 的旧文件改名成 ``*.legacy-gbk-<时间戳>`` 留档，新文件从空开始。

    `limit_bytes` 是单文件上限（默认 16MiB），`total_bytes` 是轮转文件总量上限
    （默认 64MiB = 4×16MiB，设计《部署与运维》`:221`）；两者先到者生效。
    """
    file_path = Path(path)
    if _file_has_non_utf8_bytes(file_path):
        backup = _quarantine_legacy_encoding(file_path)
        logger = logging.getLogger(__name__)
        if backup is not None:
            logger.warning(
                "旧日志不是 UTF-8，已改名留档：%s（新日志从 UTF-8 开始）", backup
            )
        else:  # 被其它进程占用等：改名失败也不能挡住服务，但要留痕
            logger.warning(
                "旧日志含非 UTF-8 字节且无法改名留档（可能被其它进程占用），"
                "本次在旧文件上追加 UTF-8，文件会混合编码：%s",
                file_path,
            )
    handler = DailySizeRotatingFileHandler(
        file_path,
        limit_bytes=max_bytes() if limit_bytes is None else limit_bytes,
        total_bytes=total_bytes,
    )
    handler.setFormatter(JsonLogFormatter(identity))
    return handler


def make_console_handler(
    stream: Any = None,
    identity: Mapping[str, Any] | None = None,
    *,
    fmt: str | None = None,
) -> logging.StreamHandler:
    """控制台处理器：默认文本，`DFC_LOG_FORMAT=json` 或生产环境转 JSON。"""
    handler = logging.StreamHandler(sys.stderr if stream is None else stream)
    chosen = log_format() if fmt is None else fmt
    handler.setFormatter(JsonLogFormatter(identity) if chosen == "json" else TextLogFormatter(identity))
    return handler


def configure(
    level: str = "INFO",
    *,
    role: str | None = None,
    node_id: str | None = None,
    instance: str | None = None,
    file_path: str | os.PathLike[str] | None = None,
    console_stream: Any = None,
) -> logging.Logger:
    """装配 root logger：控制台 + 可选 `logs/<service>.log`，返回 root。

    重复调用是幂等的（先摘掉旧 handler），`dfc/app.py` 的动态日志级别回调会再用。
    """
    numeric = logging.getLevelName(str(level).upper())
    if not isinstance(numeric, int):  # getLevelName 对未知名字返回字符串
        raise config.ConfigError(f"日志级别非法：{level!r}（可用 DEBUG/INFO/WARNING/ERROR）")
    identity = identity_fields(role=role, node_id=node_id, instance=instance)
    root = logging.getLogger()
    root.setLevel(numeric)
    # 采集类 handler（服务日志上报）不属于「控制台/文件」形态，重建时保留：
    # 动态调整日志级别不能顺手把 /service-logs 的 console 来源掐断。
    preserved = [
        handler for handler in root.handlers
        if getattr(handler, "preserve_on_reconfigure", False)
    ]
    for handler in list(root.handlers):
        if getattr(handler, "preserve_on_reconfigure", False):
            continue
        root.removeHandler(handler)
        try:
            handler.close()
        except Exception:  # 关闭失败不影响换新 handler
            pass
    root.addHandler(make_console_handler(console_stream, identity))
    for handler in preserved:
        if handler not in root.handlers:
            root.addHandler(handler)
    if file_path is not None:
        try:
            Path(file_path).parent.mkdir(parents=True, exist_ok=True)
            root.addHandler(make_file_handler(file_path, identity))
        except OSError as exc:  # 目录不可写时退化为仅控制台，不能因此停服务
            root.warning("日志文件不可用，仅输出到控制台：%s", exc)
    return root
