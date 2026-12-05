"""备份 catalog / 对象根与 PGDATA 的「同卷」配置守卫。

为什么要有这一层：catalog 和对象根是这套备份的**唯一**恢复路径。如果它们和
PGDATA 落在同一块盘上，一次盘满或一次盘坏就会同时带走主库与它的备份——这
正是 PITR 要防的那类故障，靠「运维记得分盘」不成立，所以在配置入口把它变成
可判定的检查（部署与运维 §6.1、差异台账 §3.4 第 22 条）。

判定口径：
- 能算出同卷 → 拒绝（抛闭集错误 ``common.bad_config``），退出码沿用各 CLI 的
  配置错误约定；
- 算不出来（远端 PG、无权限、连接失败）→ 记 warning 放行。这里的取舍是
  「不因为探不到就卡死正常部署」，但拒绝优先于放过：一旦能不假思索地判定，
  就不允许悄悄放过；
- 显式旁路 ``DFC_BACKUP_ALLOW_SAME_VOLUME=1``（或调用方传
  ``allow_same_volume=True``）→ 放行，但每次都写 ``log.warning``，并在调用方
  可审计的输出里留下 ``bypassed=True`` 的痕迹，便于事后追责。

本模块只做判定，不做任何迁移。
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any

from dfc.common.errors import ApiError

log = logging.getLogger(__name__)

#: 数据目录（PGDATA）的显式配置；设了它就不必每次去问 PG
PGDATA_ENV = "DFC_PGDATA"

#: 同卷旁路开关（默认关闭）。只在确认「catalog 另有异地副本」时才该打开
ALLOW_SAME_VOLUME_ENV = "DFC_BACKUP_ALLOW_SAME_VOLUME"

#: 闭集错误码（`dfc/common/errors.py` 的 ERR_SPEC 里登记）
BAD_CONFIG_ERR = "common.bad_config"

#: 视为「真」的取值
_TRUTHY = frozenset({"1", "true", "yes", "on", "y", "t"})


class BackupPathError(ApiError):
    """catalog/对象根与 PGDATA 同卷：属于配置错误，不是运行期故障。

    继承 `ApiError` 是为了让错误码落在闭集 ``common.bad_config`` 上；CLI 侧按
    类型把它映射成「配置错误」退出码。
    """

    def __init__(self, message: str, *, data: dict[str, Any] | None = None) -> None:
        super().__init__(BAD_CONFIG_ERR, message, data=data)


# --------------------------------------------------------------------------- #
# 同卷判定
# --------------------------------------------------------------------------- #
def same_volume(a: Path, b: Path) -> bool:
    """两个路径是否落在同一卷上（不要求路径存在，也不做写操作）。

    Windows/UNC：按 ``os.path.splitdrive`` 的盘符（或 ``\\\\host\\share``）比较，
    大小写不敏感。POSIX：按 ``os.stat().st_dev`` 比较；stat 失败（路径不存在、
    没权限、跨平台路径）时退回 ``os.path.commonpath`` 前缀判断，并且**倾向于
    判成同卷**（拒绝 > 放过），避免探测失败变成静默放行。
    """
    path_a = os.path.abspath(os.fspath(a))
    path_b = os.path.abspath(os.fspath(b))
    drive_a = os.path.splitdrive(path_a)[0]
    drive_b = os.path.splitdrive(path_b)[0]
    if drive_a or drive_b:
        return drive_a.casefold() == drive_b.casefold()
    try:
        return Path(path_a).stat().st_dev == Path(path_b).stat().st_dev
    except OSError:
        try:
            common = os.path.commonpath([path_a, path_b])
        except (OSError, ValueError):
            return False
        return common not in ("", os.sep)


# --------------------------------------------------------------------------- #
# PGDATA 解析
# --------------------------------------------------------------------------- #
def pgdata_dir() -> Path | None:
    """取数据目录：先看 ``DFC_PGDATA``，再问 PG（``SHOW data_directory``）。

    拿不到就返回 ``None``（调用方按「未知」处理），绝不猜。
    """
    raw = (os.environ.get(PGDATA_ENV) or "").strip()
    if raw:
        return Path(raw)
    text = _show_data_directory_sync()
    return Path(text) if text else None


async def pgdata_dir_async(db: Any | None = None) -> Path | None:
    """异步版本：优先复用调用方已打开的连接池，省掉每次备份的额外建连。"""
    raw = (os.environ.get(PGDATA_ENV) or "").strip()
    if raw:
        return Path(raw)
    if db is None:
        return pgdata_dir()
    try:
        value = await db.fetch_value("SHOW data_directory")
    except Exception as exc:  # noqa: BLE001 - 探不到只降级为「未知」
        log.info("查询 PGDATA 失败，按未知处理：%s", exc)
        return None
    text = str(value or "").strip()
    return Path(text) if text else None


def _show_data_directory_sync() -> str | None:
    """同步问 PG 要 data_directory；任何失败（无 DSN、连不上、无权限）都返回 None。"""
    try:
        from dfc import config

        dsn = config.require_dsn()
    except Exception as exc:  # noqa: BLE001 - 配置缺失同样只意味着「未知」
        log.info("取 DSN 失败，PGDATA 按未知处理：%s", exc)
        return None
    try:
        import psycopg

        with psycopg.connect(dsn, connect_timeout=5) as conn:
            with conn.cursor() as cur:
                cur.execute("SHOW data_directory")
                row = cur.fetchone()
    except Exception as exc:  # noqa: BLE001 - 探不到就放过，不把部署卡死
        log.info("查询 data_directory 失败，PGDATA 按未知处理：%s", exc)
        return None
    if not row:
        return None
    text = str(row[0]).strip()
    return text or None


# --------------------------------------------------------------------------- #
# 判定与拒绝/放行
# --------------------------------------------------------------------------- #
def _bypass_allowed(allow_same_volume: bool | None) -> bool:
    if allow_same_volume is not None:
        return bool(allow_same_volume)
    raw = os.environ.get(ALLOW_SAME_VOLUME_ENV)
    return bool(raw) and raw.strip().lower() in _TRUTHY


def _evaluate(root: Path, data_dir: Path | None, allowed: bool) -> dict[str, Any]:
    if data_dir is None:
        log.warning(
            "无法确定 PGDATA，跳过「catalog 不能与 PGDATA 同卷」检查：catalog=%s"
            "（设 %s 可让检查变成可判定的）",
            root,
            PGDATA_ENV,
        )
        return {
            "checked": False,
            "reason": "pgdata_unknown",
            "catalog_root": str(root),
            "pgdata": None,
            "same_volume": None,
            "bypassed": allowed,
        }
    same = same_volume(root, data_dir)
    report: dict[str, Any] = {
        "checked": True,
        "reason": "same_volume" if same else "cross_volume",
        "catalog_root": str(root),
        "pgdata": str(data_dir),
        "same_volume": same,
        "bypassed": False,
    }
    if not same:
        return report
    if allowed:
        report["bypassed"] = True
        log.warning(
            "已显式放行「catalog 与 PGDATA 同卷」（%s=1）：catalog=%s pgdata=%s。"
            "盘满/盘坏会同时带走主库与恢复路径，只应在 catalog 另有异地副本时使用。",
            ALLOW_SAME_VOLUME_ENV,
            root,
            data_dir,
        )
        return report
    log.error(
        "拒绝 backup catalog 与 PGDATA 同卷：catalog=%s pgdata=%s（如确需同卷，"
        "请用 %s=1 显式放行并保证 catalog 另有异地副本）",
        root,
        data_dir,
        ALLOW_SAME_VOLUME_ENV,
    )
    raise BackupPathError(
        "备份 catalog/对象根不能与数据库数据目录位于同一块磁盘（卷）上：一次盘满或"
        "盘坏会同时带走主库与唯一恢复路径。请把 catalog 与对象根迁到独立卷；"
        f"确需同卷时用 {ALLOW_SAME_VOLUME_ENV}=1 显式放行（需另有异地副本）。",
        data={
            "catalog_root": str(root),
            "pgdata": str(data_dir),
            "bypass_env": ALLOW_SAME_VOLUME_ENV,
        },
    )


def catalog_volume_check(
    catalog_root: Path | str | None,
    pgdata: Path | str | None = None,
    allow_same_volume: bool | None = None,
) -> dict[str, Any]:
    """检查并返回可审计的结果；同卷且未旁路时抛 `BackupPathError`。

    `catalog_root` 为 None/空串表示「未配置 catalog」，不做检查也不报错（沿用
    `open_catalog(None) -> None` 的旧行为）。
    """
    if catalog_root is None:
        return {"checked": False, "reason": "unconfigured", "same_volume": None, "bypassed": False}
    raw_root = str(catalog_root).strip()
    if not raw_root:
        return {"checked": False, "reason": "unconfigured", "same_volume": None, "bypassed": False}
    root = Path(raw_root)
    allowed = _bypass_allowed(allow_same_volume)
    if pgdata is None or not str(pgdata).strip():
        data_dir = pgdata_dir()
    else:
        data_dir = Path(str(pgdata).strip())
    return _evaluate(root, data_dir, allowed)


async def catalog_volume_check_async(
    catalog_root: Path | str | None,
    *,
    db: Any | None = None,
    pgdata: Path | str | None = None,
    allow_same_volume: bool | None = None,
) -> dict[str, Any]:
    """`catalog_volume_check` 的异步版本：PGDATA 优先用调用方的连接池去问。"""
    if catalog_root is None or not str(catalog_root).strip():
        return {"checked": False, "reason": "unconfigured", "same_volume": None, "bypassed": False}
    root = Path(str(catalog_root).strip())
    allowed = _bypass_allowed(allow_same_volume)
    if pgdata is None or not str(pgdata).strip():
        data_dir = await pgdata_dir_async(db)
    else:
        data_dir = Path(str(pgdata).strip())
    return _evaluate(root, data_dir, allowed)


def ensure_catalog_not_on_pgdata(
    catalog_root: Path | str | None,
    pgdata: Path | str | None = None,
    allow_same_volume: bool | None = None,
) -> None:
    """同卷即拒：不满足「catalog 与 PGDATA 分卷」就抛 `BackupPathError`。

    `pgdata` 缺省时按 `pgdata_dir()` 解析（环境优先，其次问 PG）；解析不到只记
    warning 放行。`allow_same_volume` 缺省读 `DFC_BACKUP_ALLOW_SAME_VOLUME`。
    """
    catalog_volume_check(catalog_root, pgdata=pgdata, allow_same_volume=allow_same_volume)
