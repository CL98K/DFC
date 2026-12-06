"""备份的 WAL/LSN **元数据**解析与连续性校验（设计 §6.1 备份链 / §6.3 恢复）。

**边界（必须先读）**：本模块只处理「备份时刻的 WAL 位置证据」这一层元数据 ——
采集（`dfc/cli/backup.py::collect_wal_evidence`）、随 catalog manifest 一起落盘、
恢复前核对 start/checkpoint/timeline 是否自洽。**不做**真 WAL 归档（`archive_mode` /
`archive_command` / `pg_wal` 连续归档），也**不做**跨机回读或按 LSN 的时间点恢复
（PITR）。这两件事都需要真实归档链与 `recovery_target_lsn` 演练，当前仓库没有对应
能力，报告里如实标注「未做」。因此这里的校验只能拦住**证据自相矛盾/被改写**的备份
记录，不能证明「从 checkpoint_lsn 到 start_lsn 之间的 WAL 真的还在」。

LSN 语义（PG 原生）：`pg_current_wal_lsn()` 返回 `X/Y` 形式的 64 位位置，高 32 位与
低 32 位各用十六进制表示（大写、无前导零）。`pg_control_checkpoint()` 给出**最近一次
已完成 checkpoint** 的位置与 timeline。

区间方向：`checkpoint_lsn <= start_lsn`。checkpoint 是采集时刻之前已经落盘的位置，
`start_lsn` 是采集时刻的当前写入位置，所以前者不可能晚于后者；反过来（checkpoint 晚
于 start）只可能来自记录被改写、或两份不同实例/不同时间点的证据被拼在一起 —— 这必须
拒绝。start == checkpoint 不是错误（备份恰好落在 checkpoint 之后、尚无新 WAL），只标记
`interval_empty`。
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

__all__ = [
    "LSN_BITS",
    "LSN_MASK",
    "LSN_MAX",
    "REQUIRED_KEYS",
    "WalDiscontinuity",
    "evidence_from_manifest",
    "int_to_lsn",
    "lsn_to_int",
    "verify_interval",
]

#: LSN 由两个 32 位半段拼成 64 位无符号数
LSN_BITS = 32
LSN_MASK = (1 << LSN_BITS) - 1
LSN_MAX = (1 << 64) - 1

#: 能校验区间所必需的键。缺任一即视为「旧记录/采集不全」⇒ 跳过校验（不拦恢复），
#: 这也是向后兼容旧备份记录的**唯一**判据：老 manifest 里根本没有 `wal` 键。
REQUIRED_KEYS = ("start_lsn", "checkpoint_lsn")


class WalDiscontinuity(ValueError):
    """WAL 证据不连续/自相矛盾。恢复路径必须据此**拒绝**继续恢复。

    `reason` 是稳定的机器可读原因（写进日志与演练 detail），`detail` 是给人看的中文
    说明；两者都不含路径与凭据（备份证据里本来也没有）。
    """

    def __init__(self, reason: str, detail: str = "") -> None:
        self.reason = str(reason)
        self.detail = detail or self.reason
        super().__init__(self.detail)


# --------------------------------------------------------------------------- #
# LSN 编解码
# --------------------------------------------------------------------------- #
def lsn_to_int(value: Any) -> int:
    """`'X/Y'`（或已解析的整数）→ 64 位整数。非法输入抛 `ValueError`。

    只接受 PG 自己的文本形式与整数：布尔、浮点、负数、超 64 位一律拒绝 —— 宁可让调用
    方看到「证据读不懂」，也不要猜测出一个看似合法的位置。
    """
    if isinstance(value, bool):  # bool 是 int 的子类，必须先挡掉
        raise ValueError("LSN 不接受布尔值")
    if isinstance(value, int):
        if not 0 <= value <= LSN_MAX:
            raise ValueError(f"LSN 超出 64 位无符号范围：{value}")
        return value
    if not isinstance(value, str):
        raise ValueError(f"LSN 必须是 'X/Y' 形式字符串，收到 {type(value).__name__}")
    text = value.strip()
    parts = text.split("/")
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise ValueError(f"LSN 格式必须是 'X/Y'（两段十六进制），收到 {value!r}")
    # `int(..., 16)` 会放过 '0x1' 与 '1_0' 这类写法，PG 只会输出纯十六进制，
    # 所以先逐字符核对，免得把一份读不懂的文本「猜」成合法位置。
    for part in parts:
        if any(char not in "0123456789abcdefABCDEF" for char in part):
            raise ValueError(f"LSN 含非十六进制字符：{value!r}")
    high = int(parts[0], 16)
    low = int(parts[1], 16)
    if not (0 <= high <= LSN_MASK and 0 <= low <= LSN_MASK):
        raise ValueError(f"LSN 半段超出 32 位范围：{value!r}")
    return (high << LSN_BITS) | low


def int_to_lsn(number: int) -> str:
    """64 位整数 → 规范 `'X/Y'` 文本（大写、两段都不补零）。

    注意：这与 `pg_lsn::text` 并不逐字符相等 —— PG 会把低 32 位补足 8 位
    （`15/01B10580`），这里给的是 `15/1B10580`。采集端在落库前用
    `int_to_lsn(lsn_to_int(text))` 归一，存储/比较只认这一种写法。
    """
    if isinstance(number, bool) or not isinstance(number, int):
        raise ValueError(f"LSN 整数必须是 int，收到 {type(number).__name__}")
    if not 0 <= number <= LSN_MAX:
        raise ValueError(f"LSN 超出 64 位无符号范围：{number}")
    return f"{number >> LSN_BITS:X}/{number & LSN_MASK:X}"


# --------------------------------------------------------------------------- #
# 证据读取与校验
# --------------------------------------------------------------------------- #
def evidence_from_manifest(manifest: Any) -> Mapping[str, Any] | None:
    """从 catalog manifest 里取 `extra.wal`（没有就返回 None = 旧记录）。

    只做形状判断：manifest/extra 不是映射、wal 不是映射，一律当作「没有证据」，
    让调用方走跳过分支，而不是抛异常把老记录变成不可恢复。
    """
    if not isinstance(manifest, Mapping):
        return None
    extra = manifest.get("extra")
    if not isinstance(extra, Mapping):
        return None
    wal = extra.get("wal")
    return wal if isinstance(wal, Mapping) else None


def _skip(reason: str, detail: str) -> dict[str, Any]:
    return {
        "ok": True,
        "skipped": True,
        "reason": reason,
        "detail": detail,
        "start_lsn": None,
        "checkpoint_lsn": None,
        "timeline": None,
        "wal_bytes": None,
        "interval_empty": None,
    }


def verify_interval(
    record: Any,
    *,
    expected_timeline: Any = None,
) -> dict[str, Any]:
    """校验一份 WAL 证据的连续性，返回结论字典；不连续抛 `WalDiscontinuity`。

    参数：`record` 是 `run_backup` 采到的 `wal` 证据（或 manifest 里的 `extra.wal`），
    `expected_timeline` 是恢复方期望的 timeline（通常来自目标实例的
    `pg_control_checkpoint().timeline_id`），None 表示不做 timeline 比对。

    结论字典：`{ok, skipped, reason, detail, start_lsn, checkpoint_lsn, timeline,
    wal_bytes, interval_empty}`。`skipped=True` 表示**没法校验**（旧记录、采集失败、
    字段不全）而非「校验通过」—— 调用方必须把这两者分开报告，不得把它写成已验证。
    """
    if record is None:
        return _skip("no_evidence", "记录里没有 WAL 证据（旧备份记录），跳过连续性校验")
    if not isinstance(record, Mapping):
        raise WalDiscontinuity(
            "malformed_evidence",
            f"WAL 证据必须是映射，收到 {type(record).__name__}",
        )

    error = record.get("error")
    if error:
        # 采集失败是「没有证据」，不是「证据不连续」：备份本身仍可用，不能因此拦恢复。
        return _skip("collection_failed", f"备份时 WAL 采集失败：{error}")

    missing = [key for key in REQUIRED_KEYS if record.get(key) in (None, "")]
    if missing:
        return _skip(
            "incomplete",
            f"WAL 证据缺 {'/'.join(missing)}，无法校验区间（按旧记录跳过）",
        )

    try:
        start = lsn_to_int(record.get("start_lsn"))
    except ValueError as exc:
        raise WalDiscontinuity("invalid_lsn", f"start_lsn 不可解析：{exc}") from exc
    try:
        checkpoint = lsn_to_int(record.get("checkpoint_lsn"))
    except ValueError as exc:
        raise WalDiscontinuity("invalid_lsn", f"checkpoint_lsn 不可解析：{exc}") from exc

    start_text = int_to_lsn(start)
    checkpoint_text = int_to_lsn(checkpoint)
    if checkpoint > start:
        raise WalDiscontinuity(
            "reversed_interval",
            f"checkpoint LSN {checkpoint_text} 晚于采集时刻的当前 LSN {start_text}，"
            "两者不可能来自同一次采集",
        )

    timeline = record.get("timeline")
    timeline_value: int | None
    if timeline is None:
        timeline_value = None
    else:
        try:
            timeline_value = int(timeline)
        except (TypeError, ValueError) as exc:
            raise WalDiscontinuity(
                "invalid_timeline", f"timeline 不可解析：{timeline!r}"
            ) from exc

    if expected_timeline is not None and timeline_value is not None:
        try:
            expected = int(expected_timeline)
        except (TypeError, ValueError) as exc:
            raise WalDiscontinuity(
                "invalid_timeline", f"期望 timeline 不可解析：{expected_timeline!r}"
            ) from exc
        if timeline_value != expected:
            raise WalDiscontinuity(
                "timeline_changed",
                f"备份取自 timeline {timeline_value}，当前实例是 timeline {expected}，"
                "中间发生过时间线切换（恢复/切换后旧 WAL 不能直接续用）",
            )

    return {
        "ok": True,
        "skipped": False,
        "reason": "ok",
        "detail": (
            f"WAL 区间 {checkpoint_text} → {start_text}"
            f"（timeline {timeline_value if timeline_value is not None else '未记录'}）"
        ),
        "start_lsn": start_text,
        "checkpoint_lsn": checkpoint_text,
        "timeline": timeline_value,
        "wal_bytes": start - checkpoint,
        "interval_empty": start == checkpoint,
    }
