"""PG 连接串的 TLS 策略（台账 §3.6 第 28 条：跨主机 TLS 与 `verify-full` 未启用）。

设计依据 `docs/design/部署与运维.md`：

- `:194`「跨主机 PG 使用服务端 TLS，客户端 `verify-full` 及受信 CA/名称；证书路径、
  私钥 ACL、到期和轮换纳入清单；不新增客户端证书/mTLS 目标」；
- `:193` 远程连接「采用已核服务端身份的 TLS 与 SCRAM，禁止公网全放行或 trust」。

规则（fail closed，绝不静默降级）：

- 是否要求由 `DFC_PG_REQUIRE_TLS` 决定，缺省与 `DFC_ENV` 同口径：未声明按 production
  即要求（`:387`），显式 dev/test 才默认放行本机无 TLS 实例。
- 要求时，`sslmode` 缺失、`allow`、`prefer`、`require`、`verify-ca` 一律升级为
  `verify-full`：前两者可能明文，后两者不校验服务端主机名。
- 要求时遇到显式 `sslmode=disable` **直接拒启**。`disable` 是运维主动关闭 TLS 的声明，
  静默改写会把一份危险配置藏在「看起来启动成功」后面；豁免只能显式写
  `DFC_PG_REQUIRE_TLS=0` 并承担后果。
- 升级到 `verify-full` 必须有显式受信根证书：DSN 的 `sslrootcert` 或
  `DFC_PG_SSLROOTCERT`。两者都缺失时拒绝启动，不让 libpq 去猜系统默认
  `~/.postgresql/root.crt`（无法证明「受信 CA」经过登记）。
- 已经显式写 `sslmode=verify-full` 的连接串保持原样（用系统根证书也是合法部署），
  但若给了 `sslrootcert`，它必须是存在的普通文件；`DFC_PG_SSLROOTCERT` 存在时会补进
  连接串并一并校验。
- 同时支持 URL（`postgresql://...`）与 keyword（`host=... sslmode=...`）两种形式；
  解析/重建统一用 `psycopg.conninfo`，避免自己拼串时把口令里的 `@`/`:` 弄坏。
"""

from __future__ import annotations

import os
from pathlib import Path

import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from dfc import config

#: 弱/不安全模式：缺失表示 libpq 默认 `prefer`（可能明文）
_WEAK_MODES = frozenset({"", "allow", "prefer", "require", "verify-ca"})


def _bad_config(detail: str) -> config.ConfigError:
    """带稳定错误码的配置错误：文案不回显 DSN / 口令原值。"""

    return config.ConfigError(f"common.bad_config: {detail}")


def _parse_conninfo(dsn: str) -> dict[str, str]:
    if not dsn or not dsn.strip():
        raise _bad_config(
            "PG 连接串为空（DFC_DB_DSN 必填，形如 postgresql://user:***@host:5432/dfc）"
        )
    try:
        return conninfo_to_dict(dsn)
    except (psycopg.Error, ValueError):
        # 不带原始异常文本：libpq/psycopg 的部分报错会回显连接串片段（可能含口令），
        # 这里只说明形状要求。
        raise _bad_config(
            "PG 连接串无法解析：只接受 postgresql:// URL 或 key=value 形式"
        ) from None


def _resolve_required(required: bool | None) -> bool:
    """显式参数优先；否则按调用时环境求值（与 config.PG_REQUIRE_TLS 同一口径）。"""

    if required is not None:
        if not isinstance(required, bool):
            raise _bad_config("enforce_tls(required=) 只接受 bool 或 None")
        return required
    return config.pg_require_tls()


def _env_rootcert() -> str:
    """当前环境的 `DFC_PG_SSLROOTCERT`；未设置时回退到启动期快照。"""

    raw = os.environ.get(config.PG_SSLROOTCERT_ENV)
    if raw is None:
        return config.PG_SSLROOTCERT
    return raw.strip()


def _check_rootcert(path: str) -> str:
    """根证书必须是存在的普通文件；返回原样路径（libpq 自行解析相对路径）。"""

    candidate = Path(path).expanduser()
    if not candidate.is_file():
        raise _bad_config(
            f"sslrootcert 指向的文件不存在或不是普通文件：{candidate}"
            "（verify-full 需要可读的受信 CA PEM）"
        )
    return path


def enforce_tls(
    dsn: str,
    *,
    required: bool | None = None,
    sslrootcert: str | None = None,
) -> str:
    """按策略规范化 PG 连接串；不满足即抛 `config.ConfigError`（启动失败）。

    参数
    ----
    dsn:
        `postgresql://...` URL 或 libpq keyword 串。
    required:
        是否要求 TLS；`None` = 按 `DFC_PG_REQUIRE_TLS` / `DFC_ENV` 求值。
    sslrootcert:
        显式根证书路径，优先级高于连接串与 `DFC_PG_SSLROOTCERT`（供调用方注入）。

    返回
    ----
    规范化后的连接串。不需要改动时原样返回，避免无谓改写导致日志/对比噪声。
    """

    params = _parse_conninfo(dsn)
    need_tls = _resolve_required(required)
    mode = (params.get("sslmode") or "").strip().lower()

    ca = (sslrootcert or "").strip() or (params.get("sslrootcert") or "").strip()
    if not ca:
        ca = _env_rootcert()

    if mode == "verify-full":
        # 已显式要求校验主机名：只补环境提供的 CA，不改模式、不改其它参数。
        if ca and params.get("sslrootcert") != ca:
            params["sslrootcert"] = _check_rootcert(ca)
            return make_conninfo(**params)
        if params.get("sslrootcert"):
            _check_rootcert(params["sslrootcert"])
        return dsn

    if not need_tls:
        # 豁免场景也只校验「显式写了就必须有效」，不主动补 TLS。
        explicit = (params.get("sslrootcert") or "").strip()
        if explicit:
            _check_rootcert(explicit)
        return dsn

    if mode == "disable":
        raise _bad_config(
            "PG 连接串显式 sslmode=disable，但当前要求 TLS（DFC_PG_REQUIRE_TLS/"
            "DFC_ENV=production）；请改为 sslmode=verify-full 并提供 sslrootcert，"
            "或在仅本机/测试环境显式设置 DFC_PG_REQUIRE_TLS=0"
        )

    if not ca:
        raise _bad_config(
            f"sslmode={mode or '未设置'} 需要升级到 verify-full，但缺少受信根证书："
            f"请在 DSN 带 sslrootcert=... 或设置 {config.PG_SSLROOTCERT_ENV}"
            "（verify-full 需要 sslrootcert）"
        )

    params["sslmode"] = "verify-full"
    params["sslrootcert"] = _check_rootcert(ca)
    try:
        return make_conninfo(**params)
    except (psycopg.Error, ValueError):
        raise _bad_config("按 verify-full 规范化 PG 连接串失败（参数值非法）") from None
