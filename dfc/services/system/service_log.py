"""服务运行日志 spool（契约 §9.17）。

只做三件事：**单写者追加、有界读取、来源目录描述**。

存储布局（每个来源一个目录，目录名是 `sha256(source_id)[:24]`）::

    <spool_root>/<digest>/
        meta.json                              # 原子替换的权威水位/代际/缺口/分段表
        b<gen>-<first>-<last>-<hash8>.jsonl    # 一批一个不可变分段，先 fsync 再 replace

`meta.json` 的提交顺序固定为「分段文件 fsync → replace → meta.tmp fsync → replace →
fsync(dir)」：任何时刻读方看到的 meta 只引用**已经完整落盘**的分段，所以崩溃既不会
出现半批数据，也不会先 ACK 后落盘。同一批重投时文件名由内容哈希决定，`os.replace`
天然幂等。

`source_id` 约定（服务端铸造口径，客户端只当 opaque 身份用）：

* NODE 源：``node:<node_id>:<component>``，component ∈ dfc-worker / dfc-report；
* 控制源：``control:<component>:<instance_id>``，component ∈ 五个固定控制服务；
  登记身份里的 ``instance_id`` **去掉尾部 pid**（`<role>@<host>`），同一组件同一主机
  重启后复用一个来源，避免 pid 型来源把 256 个上限吃满（见 `control_source_id`）。

这样 ingest 不需要先查登记表就能校验「这个 source_id 是否真的属于路径里的 node」，
也不接受主机、目录、文件名或任意日志路径。

条目只落白名单字段 ``{generation,ts,level,logger,msg,trace_id?,truncated}``（上传
wire 上条目**不带 generation**，generation 只在顶层）。超长 msg 按 UTF-8 边界安全
截断并标 ``truncated=true``，不做任何「拆一半秘密片段」的拼接。

预算（契约 §9.17.3 固定值）：单请求扫描 ≤4MiB 或 2s，响应 ≤256KiB、≤200 行；每源
保留 ≤64MiB 且 ≤14d 先到者；全局 ≤1GiB、≤256 个登记源。超出预算不静默丢页：返回
`partial=True` 并推进 cursor，容量/过期淘汰保留显式 `gap`。
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import shutil
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterable

from dfc import config
from dfc.common import jsonx
from dfc.common.errors import ApiError, bad_param

log = logging.getLogger(__name__)

#: 容量闸门（256 槽位 / 1GiB 全局预算）触发时的可注入告警钩子：
#: ``(kind, used, limit) -> None``，kind ∈ ``sources`` / ``global_bytes``。
#: 默认是 ``None``（只保留原有 ``log.warning``），不在服务层引入写库依赖；
#: 组合根用 :func:`set_capacity_alert_hook` 注入 ``dfc.services.monitor.alerts``
#: 的发射器。钩子异常**绝不**改变 429 判定，也不阻塞登记事务。
_capacity_alert_hook: Callable[[str, int, int], None] | None = None


def set_capacity_alert_hook(hook: Callable[[str, int, int], None] | None) -> None:
    """注入/清空容量告警钩子（契约 §21「满额 429 + 安全告警」）。"""

    global _capacity_alert_hook
    _capacity_alert_hook = hook


def _notify_capacity_alert(kind: str, used: int, limit: int) -> None:
    """把容量事实交给钩子；告警失败只记日志，429 仍按原样抛出。"""

    hook = _capacity_alert_hook
    if hook is None:
        return
    try:
        hook(kind, int(used), int(limit))
    except Exception:  # noqa: BLE001 - 告警面故障不能影响登记判定
        log.exception("service_log: 容量告警钩子调用失败（不影响 429 判定）")

#: 条目等级闭集（契约只认这四档）。
LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR")
#: 缺口原因闭集。
GAP_REASONS = ("capacity", "expired", "source_truncated")
#: NODE 运行日志允许的两个组件（按源拆分）。
NODE_COMPONENTS = ("dfc-worker", "dfc-report")
#: 控制端固定服务组件（来源登记的受控集合）。
CONTROL_COMPONENTS = ("dfc-api", "dfc-scheduler", "dfc-resource", "dfc-node", "dfc-monitor")

#: 每批条目 + gap 区间合计上限。
MAX_BATCH_ITEMS = 200
#: 整个上传请求体上限。
MAX_BATCH_BYTES = 256 * 1024
#: 单条日志编码上限（超出仅截断白名单 msg）。
MAX_ENTRY_BYTES = 8 * 1024
#: 单请求扫描字节上限。
MAX_SCAN_BYTES = 4 * 1024 * 1024
#: 单请求扫描时间上限（秒）。
SCAN_DEADLINE_SECONDS = 2.0
#: 响应整体字节上限。
MAX_RESPONSE_BYTES = 256 * 1024
#: 单页行数上限。
MAX_ROWS = 200
#: 默认页大小。
DEFAULT_LIMIT = 100
#: 每源保留字节上限。
SOURCE_QUOTA_BYTES = 64 * 1024 * 1024
#: 全局保留字节上限。
GLOBAL_QUOTA_BYTES = 1024 * 1024 * 1024
#: 最多登记来源数。
MAX_SOURCES = 256
#: 保留时长上限（秒）。
RETENTION_SECONDS = 14 * 24 * 3600
#: 超过该时长没有新数据即视为 stale（契约 §9.17.4 的 180s 口径）。
STALE_AFTER_SECONDS = 180
#: 最多保留的显式缺口区间（按时间最旧裁掉）。
MAX_GAPS = 40

#: 控制源实例串沿用组件状态口径 `<role>@<host>:<pid>`（`self_status.instance_id`），
#: 因此 `@` 必须允许；它仍是 opaque 身份，不参与路径拼接（目录名走 sha256）。
#: 但登记身份会去掉尾部 `:<pid>`（见 `control_source_id`）：pid 每次重启都变，
#: 带 pid 登记会让来源数随重启次数增长，撑满 `MAX_SOURCES` 后一律 429。
_SAFE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:@-]{0,127}$")
#: `<base>:<pid>` 的尾部 pid（`<base>` 形如 `resource@host`）。
_INSTANCE_PID = re.compile(r"^(?P<base>.+):(?P<pid>\d{1,10})$")
#: 同一槽位最多保留多少个被接管的旧实例身份（只做审计与页面提示，不参与裁决）。
MAX_REPLACED_INSTANCES = 8


def _instance_pid(instance: str) -> int | None:
    """从 `<role>@<host>:<pid>` 里取 pid；不在该口径下的身份返回 None。"""
    match = _INSTANCE_PID.match(instance or "")
    return int(match.group("pid")) if match else None


def _instance_alive(instance: str) -> bool:
    """登记实例的进程是否还在。

    只用来判断「旧写者是否已经退出」以允许同代次接管；拿不到 pid 或探测
    能力不可用时返回 True（保守拒绝接管，宁可让旧登记继续暴露，也不允许
    两个写者并写同一来源）。
    """
    pid = _instance_pid(instance)
    if pid is None or pid <= 0:
        return True
    try:
        import psutil  # 运行环境已依赖（节点/任务采样同样使用）
    except Exception:  # noqa: BLE001 - 探测不可用时保守视为存活
        try:
            os.kill(pid, 0)
        except OSError:
            return False
        except Exception:  # noqa: BLE001
            return True
        return True
    try:
        return bool(psutil.pid_exists(pid)) and not _is_dead_pid(pid)
    except Exception:  # noqa: BLE001
        return True


def _is_dead_pid(pid: int) -> bool:
    """Windows 上 `pid_exists` 对僵尸残留可能仍为 True；再取状态做一次确认。"""
    try:
        import psutil

        process = psutil.Process(pid)
        return process.status() in {psutil.STATUS_ZOMBIE, psutil.STATUS_DEAD}
    except Exception:  # noqa: BLE001
        return False
_NODE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")

_LEVEL_SET = frozenset(LEVELS)
_REASON_SET = frozenset(GAP_REASONS)

_LOCKS: dict[Any, asyncio.Lock] = {}
_LOCKS_GUARD = asyncio.Lock()
#: 每个来源保留的已关闭代次标记条数（关闭标记与可信当前代次受全局预算约束，
#: 只留最近若干条，更旧的标记随退役内容一起由 GC 清理）。
MAX_CLOSED_GENERATIONS = 8
#: 每轮 GC 最多处理的退役分段数（契约 §9.17.3「每轮 GC ≤16 源/≤1s」）。
RETIRED_GC_PER_ROUND = 16
#: 每轮 GC 的时间预算（秒）。
RETIRED_GC_BUDGET_SECONDS = 1.0
_INGEST_SLOTS: dict[str, int] = {}
_INGEST_TOTAL = 0
_INGEST_MAX_PER_NODE = 2
_INGEST_MAX_TOTAL = 8
_CURSOR_KEY: bytes | None = None


# ----------------------------------------------------------------------
# 路径与时间
# ----------------------------------------------------------------------
_SPOOL_DIGEST = re.compile(r"^[0-9a-f]{24}$")
_ADOPTED: dict[str, bool] = {}


def _spool_namespace() -> str:
    """同一台机器上不同数据库的 spool 必须隔离。

    dev/测试实例（例如另起 8901 端口的开发服务）与生产服务共用仓库
    ``data/`` 目录；若 spool 也共用，同名的 ``control:dfc-api:api@<host>``
    槽位会互相接管，组件日志页看到的就是另一个进程的 pid（"进程标识不一致"）。
    以数据库名作命名空间，来源 id / API 契约都不变。
    """
    raw = (os.environ.get("DFC_DB_DSN") or "").strip()
    name = ""
    if raw:
        try:
            from sqlalchemy.engine import make_url

            name = (make_url(raw).database or "").strip()
        except Exception:  # noqa: BLE001 - DSN 异常时退回环境名
            name = raw.rsplit("/", 1)[-1].split("?")[0]
    if not name:
        try:
            name = config.environment()
        except Exception:  # noqa: BLE001
            name = ""
    name = re.sub(r"[^A-Za-z0-9_.-]", "_", name or "default")[:48]
    return name or "default"


def _adopt_legacy_root(base: Path, target: Path) -> None:
    """生产升级：把旧的扁平淡 spool（`data/service-logs/<digest>`）搬进命名空间。

    只在 production 环境执行，且每个进程只尝试一次；移动失败（被占用）就
    留待下一次启动继续，绝不删除内容。旧 meta 结构不变，读路径照旧可用。
    """
    key = str(target)
    if _ADOPTED.get(key):
        return
    _ADOPTED[key] = True
    if base == target or not base.is_dir():
        return
    try:
        target.mkdir(parents=True, exist_ok=True)
    except OSError:
        return
    for child in base.iterdir():
        try:
            if not (child.is_dir() and _SPOOL_DIGEST.match(child.name)):
                continue
            destination = target / child.name
            if destination.exists():
                continue
            os.replace(child, destination)
        except OSError:
            continue


def spool_root() -> Path:
    """spool 根目录；环境变量 `DFC_SERVICE_LOG_DIR` 优先（测试用它指向 tmp_path）。"""
    raw = os.environ.get("DFC_SERVICE_LOG_DIR")
    if raw and raw.strip():
        return Path(raw.strip())
    base = Path(config.DATA_DIR) / "service-logs"
    target = base / _spool_namespace()
    try:
        production = config.environment() == "production"
    except Exception:  # noqa: BLE001
        production = False
    if production:
        _adopt_legacy_root(base, target)
    return target


def source_dir(source_id: str) -> Path:
    """来源目录名：不落原始 source_id，避免路径字符问题。"""
    digest = hashlib.sha256(source_id.encode("utf-8")).hexdigest()[:24]
    return spool_root() / digest


def node_source_id(node_id: str, component: str) -> str:
    """NODE 源的登记身份（服务端约定，见模块 docstring）。"""
    return f"node:{node_id}:{component}"


def control_source_id(component: str, instance_id: str) -> str:
    """控制源的登记身份：按组件 + 主机稳定的键，去掉尾部 `:<pid>`。

    `instance_id` 沿组件状态口径是 `<role>@<host>:<pid>`（`self_status.instance_id`），
    而 pid 每次进程重启都变。直接拿它当登记身份时，服务端每重启一次就多出一个来源
    目录，256 个来源上限很快被历史 pid 型来源占满，之后新来源一律 429
    「日志来源登记已达上限」。日志来源是一条连续的流：同一组件在同一主机上只应该有
    一个；pid 只用于区分「哪个实例在写」，换实例续写同一来源即可（generation 由批次
    自己带），因此登记身份里不带 pid。
    """
    stable = _INSTANCE_PID.sub(lambda match: match.group("base"), str(instance_id or "").strip())
    return f"control:{component}:{stable}"


def is_valid_node_id(node_id: Any) -> bool:
    """节点标识口径（与 dfc_node.id 一致）。"""
    return isinstance(node_id, str) and bool(_NODE_ID.match(node_id))


def parse_node_source_id(source_id: str) -> tuple[str, str]:
    """解析 NODE 源身份；格式非法即 `common.bad_param`（不猜主机/路径）。"""
    parts = source_id.split(":")
    if len(parts) != 3 or parts[0] != "node":
        raise bad_param("source_id", "只接受本机 report 登记的 worker/report 来源")
    node_id, component = parts[1], parts[2]
    if not _NODE_ID.match(node_id):
        raise bad_param("source_id", "来源不属于当前节点")
    if component not in NODE_COMPONENTS:
        raise bad_param("source_id", "组件只允许 dfc-worker 或 dfc-report")
    return node_id, component


def parse_rfc3339(text: str) -> datetime:
    """严格 RFC3339（必须带时区）→ UTC aware datetime。"""
    if not isinstance(text, str) or not text.strip():
        raise ValueError("空时间")
    value = text.strip()
    if value.endswith(("Z", "z")):
        value = value[:-1] + "+00:00"
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError("缺少时区")
    return parsed.astimezone(timezone.utc)


def fmt_rfc3339(moment: datetime) -> str:
    """统一输出 UTC RFC3339（毫秒非零时保留毫秒）。"""
    utc = moment.astimezone(timezone.utc)
    if utc.microsecond:
        return utc.strftime("%Y-%m-%dT%H:%M:%S.") + f"{utc.microsecond // 1000:03d}Z"
    return utc.strftime("%Y-%m-%dT%H:%M:%SZ")


def _now() -> datetime:
    return datetime.now(timezone.utc)


# ----------------------------------------------------------------------
# 原子文件操作
# ----------------------------------------------------------------------
def _fsync_dir(path: Path) -> None:
    """目录 fsync；Windows 不接受目录 fd，失败即忽略（rename 本身已原子）。"""
    try:
        fd = os.open(str(path), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _atomic_write(path: Path, payload: bytes) -> None:
    """tmp → flush → fsync → os.replace → fsync(dir)。"""
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{secrets.token_hex(4)}.tmp")
    try:
        with open(tmp, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
        _fsync_dir(path.parent)
    finally:
        if tmp.exists():
            try:
                tmp.unlink()
            except OSError:  # pragma: no cover - 清理失败不影响权威数据
                pass


def _read_meta(directory: Path) -> dict[str, Any] | None:
    path = directory / "meta.json"
    try:
        raw = path.read_bytes()
    except (FileNotFoundError, OSError):
        return None
    try:
        meta = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        log.warning("service_log: 来源 meta 损坏，按不可用处理：%s", directory.name)
        return None
    return meta if isinstance(meta, dict) else None


def _write_meta(directory: Path, meta: dict[str, Any]) -> None:
    _atomic_write(directory / "meta.json", jsonx.canonical_bytes(meta))


def _all_metas() -> list[dict[str, Any]]:
    """扫描 spool 根下所有来源描述（只读，不创建目录）。"""
    root = spool_root()
    if not root.is_dir():
        return []
    found: list[dict[str, Any]] = []
    for entry in root.iterdir():
        if not entry.is_dir():
            continue
        meta = _read_meta(entry)
        if meta:
            meta.setdefault("_dir", entry.name)
            found.append(meta)
    return found


def capacity_observation() -> tuple[int, int]:
    """当前 spool 的容量占用事实：(来源数, 含退役保留的字节数)。

    monitor 每轮用它生成**健康观测**：只在触顶 429 时告警、恢复后无人再读容量，
    告警就永远 open。这里只读目录与 meta，不清理、不建目录，供监护进程调用。
    """

    metas = _all_metas()
    total = sum(
        int(item.get("bytes") or 0) + int(item.get("retired_bytes") or 0)
        for item in metas
    )
    return len(metas), total


def _lock_for(source_id: str) -> asyncio.Lock:
    """同一事件循环内按来源串行化；不同循环（写者线程 / 调用方自己的循环）
    各自持锁，避免把 ``asyncio.Lock`` 跨循环共享（那会让等待者永远等不到
    唤醒）。跨进程/跨循环的互斥由原子替换与单写者约定保证。"""
    try:
        key: Any = (id(asyncio.get_running_loop()), source_id)
    except RuntimeError:  # 没有运行中的循环：退化为进程级键
        key = ("sync", source_id)
    lock = _LOCKS.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _LOCKS[key] = lock
    return lock


def reset_cursor_key() -> None:
    """测试用：清空进程内 cursor 密钥缓存。"""
    global _CURSOR_KEY
    _CURSOR_KEY = None


def _cursor_key() -> bytes:
    global _CURSOR_KEY
    if _CURSOR_KEY is None:
        raw = os.environ.get("DFC_SERVICE_LOG_CURSOR_KEY")
        if raw and raw.strip():
            _CURSOR_KEY = hashlib.sha256(raw.strip().encode("utf-8")).digest()
        else:
            _CURSOR_KEY = hashlib.sha256(
                (config.SECRET_KEY or "").encode("utf-8")
            ).digest() if getattr(config, "SECRET_KEY", "") else secrets.token_bytes(32)
    return _CURSOR_KEY


# ----------------------------------------------------------------------
# 游标（base64url + HMAC）
# ----------------------------------------------------------------------
def make_cursor(payload: dict[str, Any]) -> str:
    body = jsonx.canonical_bytes(payload)
    tag = hmac.new(_cursor_key(), body, hashlib.sha256).digest()[:16]
    return (
        base64.urlsafe_b64encode(body).decode("ascii").rstrip("=")
        + "."
        + base64.urlsafe_b64encode(tag).decode("ascii").rstrip("=")
    )


def read_cursor(token: str) -> dict[str, Any]:
    """校验完整性；任何非法/过期都折成 409 `log.cursor_expired`。"""
    expired = ApiError("log.cursor_expired", "日志游标已过期，请重新从尾部读取")
    if not isinstance(token, str) or token.count(".") != 1:
        raise expired
    body_b64, tag_b64 = token.split(".", 1)
    try:
        body = base64.urlsafe_b64decode(body_b64 + "=" * (-len(body_b64) % 4))
        tag = base64.urlsafe_b64decode(tag_b64 + "=" * (-len(tag_b64) % 4))
    except (ValueError, TypeError) as exc:
        raise expired from exc
    expected = hmac.new(_cursor_key(), body, hashlib.sha256).digest()[:16]
    if not hmac.compare_digest(expected, tag):
        raise expired
    try:
        payload = json.loads(body.decode("utf-8"))
    except (ValueError, UnicodeDecodeError) as exc:
        raise expired from exc
    if not isinstance(payload, dict):
        raise expired
    return payload


def filters_digest(*, level: str | None, trace_id: str | None,
                   from_ts: str | None, to_ts: str | None) -> str:
    """过滤器指纹：游标绑定它，换筛选条件必须重新取尾。"""
    return hashlib.sha256(
        jsonx.canonical_bytes(
            {"level": level, "trace_id": trace_id, "from": from_ts, "to": to_ts}
        )
    ).hexdigest()[:16]


# ----------------------------------------------------------------------
# 校验：上传 wire（契约 §9.17.3）
# ----------------------------------------------------------------------
_BATCH_KEYS = frozenset({"source_id", "source_generation", "entries", "gaps"})
_ENTRY_KEYS = frozenset(
    {"sequence", "ts", "level", "logger", "msg", "trace_id", "truncated"}
)
_GAP_KEYS = frozenset({"from_sequence", "to_sequence", "reason"})


def _positive_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise bad_param(name, "必须是正整数")
    return value


def _clean_text(value: Any, name: str, *, limit: int, allow_empty: bool = False) -> str:
    if not isinstance(value, str):
        raise bad_param(name, "必须是字符串")
    if not value and not allow_empty:
        raise bad_param(name, "不能为空")
    if len(value) > limit:
        raise bad_param(name, f"长度不能超过 {limit}")
    if "\x00" in value:
        raise bad_param(name, "包含非法控制字符")
    return value


def _fit_entry(entry: dict[str, Any]) -> dict[str, Any]:
    """整条编码 ≤8KiB；超长只截断白名单 msg 并置 truncated。"""
    if len(jsonx.canonical_bytes(entry)) <= MAX_ENTRY_BYTES:
        return entry
    msg = entry["msg"]
    raw = msg.encode("utf-8")
    over = len(jsonx.canonical_bytes(entry)) - MAX_ENTRY_BYTES
    cut = max(0, len(raw) - over - 8)
    while cut >= 0:
        candidate = raw[:cut].decode("utf-8", "ignore") + "…"
        trimmed = dict(entry)
        trimmed["msg"] = candidate
        trimmed["truncated"] = True
        if len(jsonx.canonical_bytes(trimmed)) <= MAX_ENTRY_BYTES:
            return trimmed
        cut -= 32
    raise bad_param("entries", "单条日志过长且无法安全截断")


def _norm_entry(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise bad_param("entries", "条目必须是 JSON 对象")
    unknown = set(raw) - _ENTRY_KEYS
    if unknown:
        raise bad_param("entries", "条目出现未知字段 " + "/".join(sorted(unknown)))
    for key in ("sequence", "ts", "level", "logger", "msg"):
        if key not in raw:
            raise bad_param("entries", f"条目缺少 {key}")
    sequence = _positive_int(raw["sequence"], "sequence")
    try:
        ts = fmt_rfc3339(parse_rfc3339(raw["ts"]))
    except (ValueError, TypeError) as exc:
        raise bad_param("ts", "必须是带时区的 RFC3339 时间") from exc
    level = raw["level"]
    if level not in _LEVEL_SET:
        raise bad_param("level", "只允许 DEBUG/INFO/WARNING/ERROR")
    logger_name = _clean_text(raw["logger"], "logger", limit=128)
    message = _clean_text(raw["msg"], "msg", limit=65536, allow_empty=True)
    entry: dict[str, Any] = {
        "sequence": sequence,
        "ts": ts,
        "level": level,
        "logger": logger_name,
        "msg": message,
    }
    trace_id = raw.get("trace_id")
    if trace_id is not None:
        entry["trace_id"] = _clean_text(trace_id, "trace_id", limit=128)
    truncated = raw.get("truncated")
    if truncated is not None and not isinstance(truncated, bool):
        raise bad_param("truncated", "必须是布尔值")
    entry["truncated"] = bool(truncated)
    return _fit_entry(entry)


def _norm_gap(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise bad_param("gaps", "缺口必须是 JSON 对象")
    unknown = set(raw) - _GAP_KEYS
    if unknown:
        raise bad_param("gaps", "缺口出现未知字段 " + "/".join(sorted(unknown)))
    for key in ("from_sequence", "to_sequence", "reason"):
        if key not in raw:
            raise bad_param("gaps", f"缺口缺少 {key}")
    start = _positive_int(raw["from_sequence"], "from_sequence")
    end = _positive_int(raw["to_sequence"], "to_sequence")
    if start > end:
        raise bad_param("from_sequence", "不能大于 to_sequence")
    reason = raw["reason"]
    if reason not in _REASON_SET:
        raise bad_param("reason", "只允许 capacity/expired/source_truncated")
    return {"from_sequence": start, "to_sequence": end, "reason": reason}


def _overlaps(left: tuple[int, int], right: tuple[int, int]) -> bool:
    return left[0] <= right[1] and right[0] <= left[1]


def validate_batch(payload: Any) -> tuple[str, int, list[dict[str, Any]], list[dict[str, Any]]]:
    """整批校验；任何不合规都抛错，调用方不会写入任何内容。"""
    if not isinstance(payload, dict):
        raise bad_param("body", "必须是 JSON 对象")
    unknown = set(payload) - _BATCH_KEYS
    if unknown:
        raise bad_param("body", "出现未知字段 " + "/".join(sorted(unknown)))
    for key in ("source_id", "source_generation", "entries", "gaps"):
        if key not in payload:
            raise bad_param("body", f"缺少 {key}")
    source_id = payload["source_id"]
    if not isinstance(source_id, str) or not _SAFE_ID.match(source_id):
        raise bad_param("source_id", "不是合法的来源标识")
    generation = _positive_int(payload["source_generation"], "source_generation")
    raw_entries = payload["entries"]
    raw_gaps = payload["gaps"]
    if not isinstance(raw_entries, list) or not isinstance(raw_gaps, list):
        raise bad_param("body", "entries/gaps 必须是数组")
    entries = [_norm_entry(item) for item in raw_entries]
    gaps = [_norm_gap(item) for item in raw_gaps]
    if not entries and not gaps:
        raise bad_param("body", "entries 与 gaps 至少一者非空")
    if len(entries) + len(gaps) > MAX_BATCH_ITEMS:
        raise ApiError(
            "common.request_too_large",
            f"上传批次超过 {MAX_BATCH_ITEMS} 条，请拆批后重试",
        )
    seen: set[int] = set()
    for entry in entries:
        if entry["sequence"] in seen:
            raise bad_param("sequence", "同一批出现重复序列")
        seen.add(entry["sequence"])
    ordered = sorted(gaps, key=lambda item: item["from_sequence"])
    for index in range(1, len(ordered)):
        if _overlaps(
            (ordered[index - 1]["from_sequence"], ordered[index - 1]["to_sequence"]),
            (ordered[index]["from_sequence"], ordered[index]["to_sequence"]),
        ):
            raise bad_param("gaps", "缺口区间不能互相重叠")
    for gap in ordered:
        for entry in entries:
            if gap["from_sequence"] <= entry["sequence"] <= gap["to_sequence"]:
                raise bad_param("gaps", "缺口区间不能与条目序列重叠")
    return source_id, generation, entries, gaps


# ----------------------------------------------------------------------
# 条目摘要（幂等/冲突判定）
# ----------------------------------------------------------------------
def _digest(entry: dict[str, Any]) -> str:
    return hashlib.sha256(jsonx.canonical_bytes(entry)).hexdigest()


def _segment_name(generation: int, first: int, last: int, digest: str) -> str:
    return f"b{generation}-{first}-{last}-{digest[:8]}.jsonl"


def _read_lines(path: Path) -> list[bytes]:
    try:
        raw = path.read_bytes()
    except (FileNotFoundError, OSError):
        return []
    return [line for line in raw.split(b"\n") if line]


def _iter_segment_lines(path: Path, segment: dict[str, Any],
                        start_index: int = 0) -> Iterable[bytes]:
    """从分段第 `start_index` 条记录开始顺序读出。

    分段内条目序列是稠密的（一批上传里不允许空洞），所以可以直接用
    `sequence - first` 定位字节偏移，避免每次前向读取都从头扫一遍已读过的行。
    """
    if start_index <= 0:
        yield from _read_lines(path)
        return
    offsets = segment.get("offsets") or []
    if len(offsets) <= start_index:
        return
    try:
        with path.open("rb") as handle:
            handle.seek(int(offsets[start_index]))
            for line in handle:
                line = line.rstrip(b"\n")
                if line:
                    yield line
    except OSError:
        return


def _segment_records(directory: Path, segment: dict[str, Any]) -> list[dict[str, Any]]:
    """读一个分段的所有 `{e,h}` 记录；坏行跳过（不把异常抛给客户）。"""
    records: list[dict[str, Any]] = []
    for line in _read_lines(directory / segment["name"]):
        try:
            item = json.loads(line.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            continue
        if isinstance(item, dict) and isinstance(item.get("e"), dict):
            records.append(item)
    return records


def _lookup_prior(directory: Path, segments: Iterable[dict[str, Any]],
                  sequence: int) -> tuple[str, dict[str, Any]] | None:
    for segment in segments:
        if segment["first"] <= sequence <= segment["last"]:
            for record in _segment_records(directory, segment):
                if record["e"].get("sequence") == sequence:
                    return record.get("h", ""), record["e"]
            return None
    return None


# ----------------------------------------------------------------------
# 来源描述
# ----------------------------------------------------------------------
def collection_state(meta: dict[str, Any], now: datetime | None = None) -> str:
    stamp = meta.get("last_received_at")
    if not stamp:
        return "unavailable"
    try:
        received = parse_rfc3339(stamp)
    except (ValueError, TypeError):
        return "unavailable"
    if (now or _now()) - received > timedelta(seconds=STALE_AFTER_SECONDS):
        return "stale"
    return "available"


def source_payload(meta: dict[str, Any]) -> dict[str, Any]:
    """契约 `Source`；只输出非敏感字段，控制源不带 node_id。"""
    payload: dict[str, Any] = {
        "source_id": meta["source_id"],
        "scope": meta.get("scope", "control"),
        "component": meta.get("component", ""),
        "instance_id": meta.get("instance_id", ""),
        "source_generation": int(meta.get("generation") or 1),
        "collection_state": collection_state(meta),
        "last_received_at": meta.get("last_received_at"),
        "gap": bool(meta.get("gaps")),
    }
    if payload["scope"] == "node":
        payload["node_id"] = meta.get("node_id")
    oldest = meta.get("oldest_available_at")
    if oldest:
        payload["oldest_available_at"] = oldest
    return payload


def _catalog_revision(metas: list[dict[str, Any]]) -> str:
    shape = sorted(
        (meta["source_id"], int(meta.get("generation") or 1)) for meta in metas
    )
    return hashlib.sha256(jsonx.canonical_bytes(shape)).hexdigest()[:16]


def _visible_gaps(meta: dict[str, Any], window_from: int, window_to: int) -> list[dict[str, Any]]:
    shown: list[dict[str, Any]] = []
    for gap in meta.get("gaps") or []:
        if gap["to_sequence"] < window_from or gap["from_sequence"] > window_to:
            continue
        shown.append(
            {
                "reason": gap["reason"],
                "from_sequence": gap["from_sequence"],
                "to_sequence": gap["to_sequence"],
            }
        )
    return shown


# ----------------------------------------------------------------------
# 写入：单写者、原子提交
# ----------------------------------------------------------------------
def _global_bytes(meta: dict[str, Any] | None = None) -> int:
    """spool 全局占用（当前代次 + 退役字节）；``meta`` 是尚未落盘的本源最新状态。"""
    own = str((meta or {}).get("source_id") or "")
    total = 0
    for item in _all_metas():
        if own and item.get("source_id") == own:
            continue
        total += int(item.get("bytes") or 0) + int(item.get("retired_bytes") or 0)
    if meta is not None:
        total += int(meta.get("bytes") or 0) + int(meta.get("retired_bytes") or 0)
    return total


def _enforce_global_budget(directory: Path, meta: dict[str, Any], now: datetime,
                           *, extra: int) -> None:
    """增长路径也守全局预算（SYS08）。

    登记闸门（`_register_checks`）只在新来源登记时裁量，既有来源持续增长仍可
    越过 ``GLOBAL_QUOTA_BYTES``（单源配额 × 槽位数远大于全局预算）。这里在
    落盘前按全局口径复查：先裁本来源最旧分段（全局压力，不是保留期到期），
    仍不够就拒写并告警，绝不"先写超再等 GC"。
    """
    projected = _global_bytes(meta) + int(extra)
    if projected <= GLOBAL_QUOTA_BYTES:
        return
    shortfall = projected - GLOBAL_QUOTA_BYTES
    own = int(meta.get("bytes") or 0)
    if own >= shortfall:
        _prune(directory, meta, now, budget=max(0, own - shortfall))
        projected = _global_bytes(meta) + int(extra)
        if projected <= GLOBAL_QUOTA_BYTES:
            return
    log.warning(
        "service_log: 全局 spool 预算已满，拒绝来源 %s 的新批次（%s > %s）",
        meta.get("source_id"), projected, GLOBAL_QUOTA_BYTES,
    )
    _notify_capacity_alert("global_bytes", projected, GLOBAL_QUOTA_BYTES)
    raise ApiError("common.rate_limited", "日志存储预算已满，请联系管理员")


def _prune(directory: Path, meta: dict[str, Any], now: datetime, *,
           budget: int | None = None) -> None:
    """按 ``budget``（默认 64MiB）/ 14d 淘汰最旧分段，并留显式 gap。

    ``budget`` 允许调用方按全局预算临时收紧（见 `_enforce_global_budget`）：
    全局 spool 越线时先把本来源最旧分段裁掉，裁剪原因如实记 ``capacity``。
    默认值在调用时读取模块常量（测试会 monkeypatch ``SOURCE_QUOTA_BYTES``）。
    """
    if budget is None:
        budget = SOURCE_QUOTA_BYTES
    segments: list[dict[str, Any]] = list(meta.get("segments") or [])
    dropped: list[dict[str, Any]] = []
    cutoff = now - timedelta(seconds=RETENTION_SECONDS)
    total = int(meta.get("bytes") or 0)
    while segments:
        oldest = segments[0]
        too_old = False
        # 保留期按“首次落盘时间”计算，而不是条目自身 ts：补传的历史日志刚到达时
        # 不应被立刻当成过期数据丢弃，否则 accepted_through 会留下假缺口。
        try:
            too_old = parse_rfc3339(oldest["stored_at"]) < cutoff
        except (KeyError, ValueError, TypeError):
            too_old = False
        if total <= budget and not too_old:
            break
        segments.pop(0)
        total -= int(oldest.get("bytes") or 0)
        dropped.append(oldest)
    if not dropped:
        return
    gaps = list(meta.get("gaps") or [])
    for segment in dropped:
        reason = "capacity" if total + int(segment.get("bytes") or 0) > budget else "expired"
        gaps.append(
            {
                "from_sequence": int(segment["first"]),
                "to_sequence": int(segment["last"]),
                "reason": reason,
                "kind": "retention",
            }
        )
        try:
            (directory / segment["name"]).unlink()
        except OSError:
            pass
    gaps.sort(key=lambda item: (item["from_sequence"], item["to_sequence"]))
    merged: list[dict[str, Any]] = []
    for gap in gaps:
        if (
            merged
            and merged[-1]["reason"] == gap["reason"]
            and gap["from_sequence"] <= merged[-1]["to_sequence"] + 1
            and merged[-1].get("kind") == gap.get("kind")
        ):
            merged[-1]["to_sequence"] = max(merged[-1]["to_sequence"], gap["to_sequence"])
        else:
            merged.append(dict(gap))
    meta["gaps"] = merged[-MAX_GAPS:]
    meta["segments"] = segments
    meta["bytes"] = total
    if segments:
        meta["oldest_available_at"] = segments[0].get("min_ts")
    else:
        meta.pop("oldest_available_at", None)


def _commit(directory: Path, meta: dict[str, Any], *,
            generation: int, entries: list[dict[str, Any]],
            gap_intervals: list[dict[str, Any]], accepted_through: int) -> dict[str, Any]:
    """把一批条目写成不可变分段，然后原子替换 meta。"""
    now = _now()
    if entries:
        ordered = sorted(entries, key=lambda item: item["sequence"])
        first, last = ordered[0]["sequence"], ordered[-1]["sequence"]
        records = [
            jsonx.canonical_bytes({"e": entry, "h": _digest(entry)}) + b"\n"
            for entry in ordered
        ]
        body = b"".join(records)
        _enforce_global_budget(directory, meta, now, extra=len(body))
        offsets: list[int] = []
        cursor = 0
        for record in records:
            offsets.append(cursor)
            cursor += len(record)
        name = _segment_name(generation, first, last, hashlib.sha256(body).hexdigest())
        target = directory / name
        if not target.exists():
            _atomic_write(target, body)
        min_ts = fmt_rfc3339(
            min(parse_rfc3339(item["ts"]) for item in ordered)
        )
        max_ts = fmt_rfc3339(
            max(parse_rfc3339(item["ts"]) for item in ordered)
        )
        meta.setdefault("segments", []).append(
            {
                "name": name,
                "generation": generation,
                "first": first,
                "last": last,
                "bytes": len(body),
                "count": len(ordered),
                "min_ts": min_ts,
                "max_ts": max_ts,
                "offsets": offsets,
                "stored_at": fmt_rfc3339(now),
            }
        )
        meta["bytes"] = int(meta.get("bytes") or 0) + len(body)
        meta.setdefault("oldest_available_at", min_ts)
    if gap_intervals:
        meta.setdefault("gaps", []).extend(dict(gap) for gap in gap_intervals)
        meta["gaps"].sort(key=lambda item: (item["from_sequence"], item["to_sequence"]))
    meta["generation"] = generation
    meta["accepted_through"] = int(accepted_through)
    meta["latest_sequence"] = max(
        int(meta.get("latest_sequence") or 0),
        max((item["sequence"] for item in entries), default=0),
        max((gap["to_sequence"] for gap in gap_intervals), default=0),
    )
    meta["last_received_at"] = fmt_rfc3339(now)
    _prune(directory, meta, now)
    _gc_retired(directory, meta, now)
    _write_meta(directory, meta)
    return {"accepted_through": meta["accepted_through"],
            "source_generation": meta["generation"]}


def _new_meta(source_id: str, *, scope: str, node_id: str | None,
              component: str, instance_id: str, generation: int) -> dict[str, Any]:
    now = fmt_rfc3339(_now())
    return {
        "version": 1,
        "source_id": source_id,
        "scope": scope,
        "node_id": node_id,
        "component": component,
        "instance_id": instance_id,
        "instance_updated_at": now,
        # 槽位是页面看到的稳定身份（去掉尾部 pid）；实例身份可以随进程重启
        # 在同一槽位内被接管，槽位本身不变（见 `_takeover_instance`）。
        "slot": source_id,
        "replaced_instances": [],
        "generation": generation,
        "accepted_through": 0,
        "latest_sequence": 0,
        "gaps": [],
        "segments": [],
        "bytes": 0,
        "created_at": now,
        "last_received_at": None,
    }


def _takeover_instance(directory: Path, meta: dict[str, Any], *,
                       instance_id: str) -> None:
    """同一代次内接管槽位：旧实例进程已退出时把登记身份换成当前写者。

    为什么不做成关闭代次：换代次会把已 ACK 的分段搬进 ``retired/`` 并要求
    新写者用更大 generation 重新开始，而控制端 sink 重启时若持久化状态还在，
    会沿用同一代次继续续写（见 ``dfc/services/system/control_log.py`` 的
    state.json）。这里保留历史：只换实例身份，序列由写者自己的持久游标续接，
    服务端绝不重编号或平移（契约 §9.17.3「不重置或自动修补旧状态」）。
    """
    old = str(meta.get("instance_id") or "")
    if old and old != instance_id:
        replaced = [item for item in meta.get("replaced_instances") or [] if item != old]
        replaced.append(old)
        meta["replaced_instances"] = replaced[-MAX_REPLACED_INSTANCES:]
    meta["instance_id"] = instance_id
    meta["instance_updated_at"] = fmt_rfc3339(_now())
    meta["slot"] = control_source_id(
        str(meta.get("component") or ""), instance_id
    )
    _write_meta(directory, meta)


def _retired_root(directory: Path) -> Path:
    path = directory / "retired"
    path.mkdir(parents=True, exist_ok=True)
    return path


def _close_generation(directory: Path, meta: dict[str, Any], *,
                      generation: int, instance_id: str, reason: str) -> None:
    """原子关闭当前代次并登记新代次（契约 §9.17.3 来源生命周期裁决）。

    关闭不是删除：已 ACK 的分段搬进 ``retired/`` 保留到 64MiB/14d 窗口结束，
    只是不再参与当前代次的读取与推进；旧代次的重投仍由上传路径按
    ``log.cursor_expired`` 拒绝，不会被当成新内容重新接收，也不会复活。
    同一槽位只允许一个当前代次，所以换实例必须先走这里，绝不合并两个写者。
    """
    retired_root = _retired_root(directory)
    retired: list[dict[str, Any]] = []
    for segment in list(meta.get("segments") or []):
        name = str(segment.get("name") or "")
        if not name:
            continue
        try:
            (directory / name).rename(retired_root / name)
        except FileNotFoundError:
            continue
        except OSError:
            try:
                (directory / name).unlink()
            except OSError:
                continue
            continue
        retired.append({"name": name, "bytes": int(segment.get("bytes") or 0)})
    closed = {
        "generation": int(meta.get("generation") or 1),
        "instance_id": meta.get("instance_id"),
        "closed_at": fmt_rfc3339(_now()),
        "reason": reason,
        "replaced_by": int(generation),
        "retired_bytes": sum(item["bytes"] for item in retired),
        "segments": retired,
    }
    markers = list(meta.get("closed_generations") or []) + [closed]
    meta["closed_generations"] = markers[-MAX_CLOSED_GENERATIONS:]
    meta["retired_bytes"] = sum(
        int(item.get("retired_bytes") or 0)
        for item in meta["closed_generations"]
    )
    meta["segments"] = []
    meta["bytes"] = 0
    meta["gaps"] = []
    meta["accepted_through"] = 0
    meta["latest_sequence"] = 0
    meta.pop("oldest_available_at", None)
    meta["generation"] = int(generation)
    if instance_id:
        meta["instance_id"] = instance_id
        meta["instance_updated_at"] = fmt_rfc3339(_now())
        meta["slot"] = control_source_id(str(meta.get("component") or ""), instance_id)
    # 关闭必须立刻落盘：这里把 `accepted_through` 归零，紧接着 `_apply_batch` 会按新
    # 游标拒绝旧序号。如果只改内存，磁盘上游标还是旧值，写者下一轮读到旧游标后
    # 「按游标重编号」位移为 0、队首不变，于是每次都重新归零、永远被拒
    # （线上表现：`common.bad_param 序列不连续` 每 60s 一次、日志永久丢失）。
    _write_meta(directory, meta)


def _gc_retired(directory: Path, meta: dict[str, Any], now: datetime) -> None:
    """有界清理退役分段：只删保留窗口外的文件，每轮 ≤16 个、≤1s。

    契约要求清理在后台进行、每轮 ≤16 源/≤1s、不阻塞事件循环、不在 GET 或登记
    事务里递归删目录；这里放在上传提交（``_commit``）的一次有界扫描里，只碰本
    来源自己的 ``retired/``，超预算就留给下一轮，绝不因为回收失败而影响上传。
    """
    retired_root = directory / "retired"
    markers = list(meta.get("closed_generations") or [])
    if not markers:
        meta.pop("retired_bytes", None)
        return
    cutoff = now - timedelta(seconds=RETENTION_SECONDS)
    deadline = time.monotonic() + RETIRED_GC_BUDGET_SECONDS
    removed = 0
    kept_markers: list[dict[str, Any]] = []
    for marker in markers:
        kept: list[dict[str, Any]] = []
        for item in list(marker.get("segments") or []):
            name = str(item.get("name") or "")
            if not name or removed >= RETIRED_GC_PER_ROUND or time.monotonic() > deadline:
                kept.append(item)
                continue
            target = retired_root / name
            try:
                stored = datetime.fromtimestamp(target.stat().st_mtime, timezone.utc)
            except OSError:
                removed += 1  # 已经不在了，视为清理完成
                continue
            if stored >= cutoff:
                kept.append(item)
                continue
            try:
                target.unlink()
            except OSError:
                kept.append(item)
                continue
            removed += 1
        if kept:
            marker = dict(marker, segments=kept,
                          retired_bytes=sum(int(item.get("bytes") or 0) for item in kept))
            kept_markers.append(marker)
    meta["closed_generations"] = kept_markers[-MAX_CLOSED_GENERATIONS:]
    meta["retired_bytes"] = sum(
        int(item.get("retired_bytes") or 0) for item in meta["closed_generations"]
    )
    if not meta["retired_bytes"]:
        meta.pop("retired_bytes", None)


def _register_checks(directory: Path, meta: dict[str, Any]) -> None:
    """新来源登记前的数量/容量闸门（契约 §9.17.3「来源生命周期裁决」）。

    256 是**固定登记槽位**上限：覆盖当前来源以及仍保留日志/去重窗口的退役来源。
    禁止按 LRU、1h 未写入或坏时间猜测死亡后删目录腾位——那会挤掉仍在保留窗口
    内、已承诺可核验的来源，把重投变成假成功。只有确实没有可安全回收的槽位才
    429 并告警，不承诺无限重启都能立刻登记（来源身份稳定复用才不会无限增长）。
    """
    metas = _all_metas()
    if len(metas) >= MAX_SOURCES:
        log.warning(
            "service_log: 登记来源已达上限 %s（当前与退役来源占用全部槽位），拒绝新来源 %s",
            MAX_SOURCES,
            directory.name,
        )
        _notify_capacity_alert("sources", len(metas), MAX_SOURCES)
        raise ApiError("common.rate_limited", "日志来源登记已达上限，请联系管理员")
    total = sum(
        int(item.get("bytes") or 0) + int(item.get("retired_bytes") or 0)
        for item in metas
    )
    if total + int(meta.get("bytes") or 0) > GLOBAL_QUOTA_BYTES:
        log.warning("service_log: 全局 spool 预算已满，拒绝新来源")
        _notify_capacity_alert("global_bytes", total + int(meta.get("bytes") or 0),
                               GLOBAL_QUOTA_BYTES)
        raise ApiError("common.rate_limited", "日志存储预算已满，请联系管理员")


def _apply_batch(directory: Path, meta: dict[str, Any], *,
                 generation: int, entries: list[dict[str, Any]],
                 gaps: list[dict[str, Any]]) -> dict[str, Any]:
    """幂等/冲突判定 + 连续前缀推进；返回 commit 结果。"""
    accepted = int(meta.get("accepted_through") or 0)
    segments = list(meta.get("segments") or [])
    known_gaps = list(meta.get("gaps") or [])
    retained_first = segments[0]["first"] if segments else None

    fresh: list[dict[str, Any]] = []
    for entry in entries:
        sequence = entry["sequence"]
        if sequence <= accepted:
            if any(
                gap["from_sequence"] <= sequence <= gap["to_sequence"]
                for gap in known_gaps
            ):
                raise ApiError("log.sequence_conflict", "该序列此前已声明为缺口")
            prior = _lookup_prior(directory, segments, sequence)
            if prior is None:
                raise ApiError("log.cursor_expired", "该序列已超出保留窗口，请重新取尾")
            prior_digest, prior_entry = prior
            if prior_digest != _digest(entry):
                raise ApiError("log.sequence_conflict", "同一序列的内容与已持久化内容冲突")
            continue
        if retained_first is not None and sequence < retained_first:
            raise ApiError("log.cursor_expired", "该序列已超出保留窗口，请重新取尾")
        fresh.append(entry)

    fresh.sort(key=lambda item: item["sequence"])
    new_gaps: list[dict[str, Any]] = []
    for gap in gaps:
        if gap["to_sequence"] <= accepted:
            if not any(
                item["from_sequence"] == gap["from_sequence"]
                and item["to_sequence"] == gap["to_sequence"]
                for item in known_gaps
            ):
                raise ApiError("log.sequence_conflict", "该区间此前不是缺口，内容冲突")
            continue
        new_gaps.append(dict(gap))
    new_gaps.sort(key=lambda item: item["from_sequence"])

    cursor = accepted + 1
    gap_index = 0
    for entry in fresh:
        sequence = entry["sequence"]
        while gap_index < len(new_gaps) and new_gaps[gap_index]["to_sequence"] < sequence:
            gap = new_gaps[gap_index]
            if gap["from_sequence"] > cursor:
                break
            cursor = max(cursor, gap["to_sequence"] + 1)
            gap_index += 1
        if sequence < cursor:
            continue
        if sequence == cursor:
            cursor += 1
            continue
        if gap_index < len(new_gaps):
            gap = new_gaps[gap_index]
            if (
                gap["from_sequence"] <= cursor
                and gap["to_sequence"] >= sequence - 1
            ):
                cursor = sequence + 1
                gap_index += 1
                continue
        raise bad_param("entries", "序列不连续，且未用 gap 显式声明缺口")
    while gap_index < len(new_gaps):
        gap = new_gaps[gap_index]
        if gap["from_sequence"] > cursor:
            raise bad_param("gaps", "缺口起点超出连续前缀，不能跳进度")
        cursor = max(cursor, gap["to_sequence"] + 1)
        gap_index += 1
    accepted_through = cursor - 1
    return _commit(
        directory,
        meta,
        generation=generation,
        entries=fresh,
        gap_intervals=new_gaps,
        accepted_through=accepted_through,
    )


@asynccontextmanager
async def ingest_slot(node_id: str):
    """每节点 ≤2、全局 ≤8 的在途上传名额；满即 429（不排队）。"""
    global _INGEST_TOTAL
    if _INGEST_SLOTS.get(node_id, 0) >= _INGEST_MAX_PER_NODE or _INGEST_TOTAL >= _INGEST_MAX_TOTAL:
        raise ApiError("common.rate_limited", "日志上传并发已满，请稍后重试")
    _INGEST_SLOTS[node_id] = _INGEST_SLOTS.get(node_id, 0) + 1
    _INGEST_TOTAL += 1
    try:
        yield
    finally:
        _INGEST_SLOTS[node_id] = max(0, _INGEST_SLOTS.get(node_id, 1) - 1)
        if _INGEST_SLOTS[node_id] == 0:
            _INGEST_SLOTS.pop(node_id, None)
        _INGEST_TOTAL = max(0, _INGEST_TOTAL - 1)


async def ingest_node_batch(*, node_id: str, payload: Any) -> dict[str, Any]:
    """NODE report 上传：只接受本节点 worker/report 源，整批原子提交。"""
    source_id, generation, entries, gaps = validate_batch(payload)
    bound_node, component = parse_node_source_id(source_id)
    if bound_node != node_id:
        raise ApiError("auth.forbidden", "该来源不属于当前节点")
    directory = source_dir(source_id)
    async with ingest_slot(node_id):
        async with _lock_for(source_id):
            directory.mkdir(parents=True, exist_ok=True)
            meta = _read_meta(directory)
            if meta is None:
                meta = _new_meta(
                    source_id,
                    scope="node",
                    node_id=node_id,
                    component=component,
                    instance_id=component,
                    generation=generation,
                )
                _register_checks(directory, meta)
            current = int(meta.get("generation") or 1)
            if generation < current:
                raise ApiError(
                    "log.cursor_expired",
                    "该日志代际已关闭，迟到的旧代际批次不再接收",
                )
            if generation > current:
                # 代际切换：原子关闭旧代际，旧段搬进 retired/ 保留（不立即删除），
                # 旧代次重投由上面的 `generation < current` 分支一律 cursor_expired。
                _close_generation(
                    directory, meta, generation=generation,
                    instance_id=component, reason="generation_switch",
                )
            return _apply_batch(
                directory, meta, generation=generation, entries=entries, gaps=gaps
            )


async def append_control_batch(*, source_id: str, component: str, instance_id: str,
                               generation: int, entries: list[Any],
                               gaps: list[Any] | None = None) -> dict[str, Any]:
    """控制端单写者的提交入口（同一套 spool 语义，便于测试与同进程服务写入）。

    控制服务是独立单写者，正常路径是直接调用本函数；API 只读目录描述符。
    """
    if component not in CONTROL_COMPONENTS:
        raise bad_param("component", "不是登记的控制服务")
    if not isinstance(source_id, str) or not _SAFE_ID.match(source_id):
        raise bad_param("source_id", "不是合法的来源标识")
    normalized_entries = [_norm_entry(item) for item in entries]
    normalized_gaps = [_norm_gap(item) for item in (gaps or [])]
    if not normalized_entries and not normalized_gaps:
        raise bad_param("body", "entries 与 gaps 至少一者非空")
    directory = source_dir(source_id)
    async with _lock_for(source_id):
        directory.mkdir(parents=True, exist_ok=True)
        meta = _read_meta(directory)
        if meta is None:
            meta = _new_meta(
                source_id,
                scope="control",
                node_id=None,
                component=component,
                instance_id=instance_id,
                generation=generation,
            )
            _register_checks(directory, meta)
        current = int(meta.get("generation") or 1)
        if generation < current:
            raise ApiError("log.cursor_expired", "该日志代际已关闭")
        if instance_id and meta.get("instance_id") and meta.get("instance_id") != instance_id:
            # 同槽位换实例：优先按代次隔离；旧进程已经退出时允许同代次接管，
            # 否则（旧写者仍在）继续拒绝，绝不允许两个实例并写同一来源。
            if generation > current:
                _close_generation(
                    directory, meta, generation=generation,
                    instance_id=instance_id, reason="instance_switch",
                )
            elif _instance_alive(str(meta.get("instance_id") or "")):
                raise ApiError(
                    "log.cursor_expired",
                    "同一日志槽位已由其它实例登记，请使用新代际",
                )
            else:
                _takeover_instance(directory, meta, instance_id=instance_id)
        elif generation > current:
            _close_generation(
                directory, meta, generation=generation,
                instance_id=instance_id, reason="generation_switch",
            )
        return _apply_batch(
            directory, meta, generation=generation,
            entries=normalized_entries, gaps=normalized_gaps,
        )


async def heartbeat_control_source(*, source_id: str, component: str,
                                   instance_id: str, generation: int) -> dict[str, Any]:
    """控制端采集存活心跳：登记来源并刷新 ``last_received_at``，不写日志行。

    为什么需要它：resource/node 空闲时没有任何 ``logging`` 记录，sink 自然
    没有批次可提交；``last_received_at`` 停在启动那一刻，180s 后来源被判
    ``stale``，页面就看不出「采集仍接通」。心跳只声明采集管道还活着：

    * 来源不存在时按当前代际登记（启动即登记，不必等第一条日志）；
    * 存在时只刷新 ``last_received_at``，不改代际、不生成 segment；
    * 读取侧仍是空页，**不伪造日志条目**，也不掩盖真实断更（进程退出后心跳
      停止，来源照旧在 180s 后转 stale）。
    """
    if component not in CONTROL_COMPONENTS:
        raise bad_param("component", "不是登记的控制服务")
    if not isinstance(source_id, str) or not _SAFE_ID.match(source_id):
        raise bad_param("source_id", "不是合法的来源标识")
    directory = source_dir(source_id)
    async with _lock_for(source_id):
        directory.mkdir(parents=True, exist_ok=True)
        meta = _read_meta(directory)
        if meta is None:
            meta = _new_meta(
                source_id,
                scope="control",
                node_id=None,
                component=component,
                instance_id=instance_id,
                generation=generation,
            )
            _register_checks(directory, meta)
        current = int(meta.get("generation") or 1)
        if generation < current:
            # 与批次入口同口径：已关闭代际的心跳不得把来源刷成"活着"。
            raise ApiError(
                "log.cursor_expired",
                "该日志代际已关闭，迟到的旧代际心跳不再接收",
            )
        if instance_id and meta.get("instance_id") and meta.get("instance_id") != instance_id:
            # 换实例：优先按代次隔离；旧进程已退出时同代次接管心跳，让页面
            # 看到当前进程身份；旧写者仍活着则继续拒绝。
            if generation > current:
                _close_generation(
                    directory, meta, generation=generation,
                    instance_id=instance_id, reason="instance_switch",
                )
            elif _instance_alive(str(meta.get("instance_id") or "")):
                raise ApiError(
                    "log.cursor_expired",
                    "同一日志槽位已由其它实例登记，请使用新代际",
                )
            else:
                _takeover_instance(directory, meta, instance_id=instance_id)
        elif generation > current:
            _close_generation(
                directory, meta, generation=generation,
                instance_id=instance_id, reason="generation_switch",
            )
        meta["last_received_at"] = fmt_rfc3339(_now())
        _write_meta(directory, meta)
        return source_payload(meta)


# ----------------------------------------------------------------------
# 读取
# ----------------------------------------------------------------------
def list_sources(*, node_id: str | None = None, after: str | None = None,
                 limit: int = DEFAULT_LIMIT) -> dict[str, Any]:
    """`GET /service-logs/sources` 的数据部分。"""
    # 早期版本按带 pid 的 source_id 登记过控制源（每次重启新增一个），这些
    # 重复来源不删存量、也不参与页面展示：槽位只留稳定身份一条（见
    # `control_source_id`），旧目录仍按保留窗口由 GC 回收。
    metas = [
        meta for meta in _all_metas()
        if not (
            meta.get("scope") == "control"
            and _INSTANCE_PID.match(str(meta.get("source_id") or ""))
        )
    ]
    metas.sort(key=lambda item: item["source_id"])
    revision = _catalog_revision(metas)
    selected = [
        meta for meta in metas
        if node_id is None or meta.get("node_id") == node_id
    ]
    if after:
        selected = [meta for meta in selected if meta["source_id"] > after]
    page = selected[:limit]
    items = [source_payload(meta) for meta in page]
    has_more = len(selected) > len(page)
    next_after = page[-1]["source_id"] if page else after
    return {
        "items": items,
        "has_more": has_more,
        "next_after": next_after,
        "catalog_revision": revision,
    }


def load_source(source_id: str) -> dict[str, Any] | None:
    return _read_meta(source_dir(source_id))


def _matches(entry: dict[str, Any], *, level: str | None, trace_id: str | None,
             start: datetime | None, end: datetime | None) -> bool:
    if level is not None and entry.get("level") != level:
        return False
    if trace_id is not None and entry.get("trace_id") != trace_id:
        return False
    if start is not None or end is not None:
        try:
            moment = parse_rfc3339(entry.get("ts") or "")
        except (ValueError, TypeError):
            return False
        if start is not None and moment < start:
            return False
        if end is not None and moment > end:
            return False
    return True


def read_page(source_id: str, *, after: int | None = None, limit: int = DEFAULT_LIMIT,
              level: str | None = None, trace_id: str | None = None,
              from_dt: datetime | None = None, to_dt: datetime | None = None) -> dict[str, Any]:
    """`LogPage` 的数据部分；`after=None` 表示取当前尾部最近 limit 条。"""
    directory = source_dir(source_id)
    meta = _read_meta(directory)
    if meta is None:
        raise ApiError("log.source_not_found", "日志来源不存在")
    segments = sorted(meta.get("segments") or [], key=lambda item: item["first"])
    latest = int(meta.get("latest_sequence") or 0)
    deadline = time.monotonic() + SCAN_DEADLINE_SECONDS
    scanned = 0
    partial = False
    has_more = False
    items: list[dict[str, Any]] = []
    position = int(after or 0)

    if after is None:
        # 尾页：从最新分段倒着扫，凑够 limit 条匹配项后按 sequence 升序返回
        collected: list[dict[str, Any]] = []
        stop = False
        for segment in reversed(segments):
            if stop:
                break
            for line in reversed(_read_lines(directory / segment["name"])):
                scanned += len(line)
                if scanned > MAX_SCAN_BYTES or time.monotonic() > deadline:
                    partial = True
                    stop = True
                    break
                try:
                    record = json.loads(line.decode("utf-8"))
                except (ValueError, UnicodeDecodeError):
                    partial = True
                    continue
                entry = record.get("e") if isinstance(record, dict) else None
                if not isinstance(entry, dict):
                    continue
                if _matches(entry, level=level, trace_id=trace_id, start=from_dt, end=to_dt):
                    collected.append(entry)
                    if len(collected) >= limit:
                        stop = True
                        break
        items = list(reversed(collected))
        position = latest
        has_more = False
    else:
        stopped_early = False
        for segment in segments:
            if segment["last"] <= position:
                continue
            start_index = 0
            if position >= int(segment["first"]):
                # `sequence - first` 定位只对「段内序列稠密」成立；显式 gap 会让
                # 段内出现空洞（审查 SYS06）：此时按差值算索引会越过真实位置、
                # 跳过未读条目。稠密时走 offsets 快路径，否则从头顺序扫并用
                # `sequence <= position` 去重。
                first_seq = int(segment["first"])
                last_seq = int(segment["last"])
                count = int(segment.get("count") or 0)
                if count == last_seq - first_seq + 1:
                    start_index = position - first_seq + 1
            for line in _iter_segment_lines(
                directory / segment["name"], segment, start_index
            ):
                scanned += len(line)
                if scanned > MAX_SCAN_BYTES or time.monotonic() > deadline:
                    partial = True
                    stopped_early = True
                    break
                try:
                    record = json.loads(line.decode("utf-8"))
                except (ValueError, UnicodeDecodeError):
                    partial = True
                    continue
                entry = record.get("e") if isinstance(record, dict) else None
                if not isinstance(entry, dict):
                    continue
                sequence = int(entry.get("sequence") or 0)
                if sequence <= position:
                    continue
                position = sequence
                if _matches(entry, level=level, trace_id=trace_id, start=from_dt, end=to_dt):
                    items.append(entry)
                    if len(items) >= limit:
                        stopped_early = True
                        break
            if stopped_early:
                break
        has_more = stopped_early and position < latest

    # 响应条目带上来源代际（上传 wire 上不带，读取结果带）
    generation = int(meta.get("generation") or 1)
    items = [dict(entry, generation=generation) for entry in items]

    # 响应体积闸门：超出就从头保留到刚好放下，cursor 落在最后一条保留项上
    total = 256
    kept = 0
    for entry in items:
        total += len(jsonx.canonical_bytes(entry)) + 16
        if total > MAX_RESPONSE_BYTES:
            partial = True
            break
        kept += 1
    if kept < len(items):
        items = items[:kept]
        has_more = has_more or position > (items[-1]["sequence"] if items else position)
        if items:
            position = items[-1]["sequence"]
        elif after is not None:
            position = int(after)

    window_from = (int(after) + 1) if after is not None else max(1, position - 1 if position else 1)
    window_to = position
    gaps = _visible_gaps(meta, window_from, max(window_to, window_from))
    state = collection_state(meta)
    return {
        "source": source_payload(meta),
        "items": items,
        "position": position,
        "partial": partial,
        "has_more": has_more,
        "gaps": gaps,
        "collection_state": state,
        "last_received_at": meta.get("last_received_at"),
        "generation": int(meta.get("generation") or 1),
        "latest_sequence": latest,
    }
