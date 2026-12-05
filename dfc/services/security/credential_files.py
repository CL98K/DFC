"""journal 私钥的独立凭据载体：读取、拒收与来源判定。

设计原文依据
------------
* `docs/design/部署与运维.md:495`（§6.2）：删除记录要提交到「独立故障域、**独立凭据/信任
  配置**的受控 append-only journal 服务」，并在同一段强调 detached 签名「不随业务 PG 备份
  或 API 回执泄露」。私钥若只能从与业务库同源、同进程环境的 `DFC_JOURNAL_KEY` 取值，
  「独立凭据」这一条就无法落实——同一次 env 泄漏或同一次镜像备分会同时带走业务密钥与
  签名私钥。本模块给私钥一条**独立路径的凭据文件**。
* `docs/design/部署与运维.md:370`（§4）：Linux「配置/密钥 0600」，Windows「等价 ACL」，
  且「密钥不随 data 整体备份」。因此载体必须是仓库/数据目录之外的普通文件，权限宽了要拒。
* `docs/design/部署与运维.md:213`、`:215`（§3.1.2）：secret 由「受限环境文件/凭据文件或
  受控注入」提供，不落命令历史、普通目录响应或日志；这类载体「必须显式验证目录、逐文件
  归属/ACL、无链接逃逸和来源修订，Windows 须指定受限绝对目录」——对应本模块的
  「绝对路径 + 非符号链接 + 权限位/ACL 检查 + 大小上限 + 只读打开」。
* `docs/design/部署与运维.md:222`：「限制分发/轮换」。本模块只做**读取与拒收**，不做分发；
  私钥轮换（新旧版本并存、旧版本仅验签）不在本轮范围，见报告未覆盖项。

为什么不 import `dfc.config`
---------------------------
`dfc/config.py` 要在导入期校验 `DFC_JOURNAL_KEY_FILE`，若本模块反向 import 配置层就是导入
环。所以这里**只读环境变量**（默认 `os.environ`，可注入映射便于测试），密钥文本只交给
调用方，绝不写入日志、异常消息、`repr`。

失败语义
--------
所有拒收都抛 `CredentialFileError`，消息里只出现**路径、权限位、原因**，绝不出现密钥内容；
调用方把它翻译成 `ConfigError`（启动即拒，对应错误码 `common.bad_config`）或
`JournalUnavailable`（运行期 503 `common.not_ready`）。
"""

from __future__ import annotations

import os
import stat
import warnings
from dataclasses import dataclass
from typing import Mapping

__all__ = [
    "INLINE_KEY_ENV",
    "KEY_FILE_ENV",
    "MAX_CREDENTIAL_BYTES",
    "CredentialFileError",
    "JournalKeySource",
    "journal_key_source",
    "read_credential_file",
]

#: 独立凭据文件的路径（绝对路径，仓库与数据目录之外）。
KEY_FILE_ENV = "DFC_JOURNAL_KEY_FILE"
#: 旧的内联载体，保留兼容但按废弃路径处理（见 `journal_key_source`）。
INLINE_KEY_ENV = "DFC_JOURNAL_KEY"
#: 凭据文件大小上限：Ed25519 种子 base64 为 44 字节、hex 为 64 字节；4 KiB 已足够宽容，
#: 超出说明指错了文件（例如指到整份 .env 或私钥 PEM 套件），按配置错误拒收。
MAX_CREDENTIAL_BYTES = 4096


class CredentialFileError(RuntimeError):
    """凭据文件不可用：缺失、非普通文件、链接逃逸、权限过宽、内容不可解析。

    消息必须可安全写日志：只含路径与原因，不含文件内容。
    """


@dataclass(frozen=True)
class JournalKeySource:
    """一次解析出的私钥来源；`source` 会作为 `key_source` 落进删除记录旁证与日志。"""

    key_text: str
    source: str  # "file" | "inline"
    path: str = ""

    @property
    def label(self) -> str:
        return "凭据文件" if self.source == "file" else "内联环境变量"


def journal_key_source(env: Mapping[str, str] | None = None) -> JournalKeySource | None:
    """按 §6.2 的优先级解析私钥来源：凭据文件 > 内联环境变量 > 未配置。

    返回 `None` 表示两个载体都没配置（调用方负责变成「不可用」而不是「用错密钥」）。
    """
    values = os.environ if env is None else env
    path = (values.get(KEY_FILE_ENV) or "").strip()
    inline = (values.get(INLINE_KEY_ENV) or "").strip()
    if path:
        if inline:
            # 同机配置了两份私钥时必须有确定答案：文件是独立凭据，优先；内联只留告警，
            # 避免「改了文件却不生效」这种更危险的静默。
            warnings.warn(
                f"同时配置了 {KEY_FILE_ENV} 与 {INLINE_KEY_ENV}：以凭据文件为准，"
                f"请移除内联私钥（设计 §3.1.2 要求 secret 走凭据文件/受控注入）",
                DeprecationWarning,
                stacklevel=2,
            )
        return JournalKeySource(read_credential_file(path), "file", path)
    if inline:
        warnings.warn(
            f"{INLINE_KEY_ENV} 内联私钥已废弃：环境变量会随进程环境、镜像与命令历史外泄，"
            f"请改用 {KEY_FILE_ENV} 指向 0600（Windows 等价 ACL）的独立凭据文件（设计 §6.2）",
            DeprecationWarning,
            stacklevel=2,
        )
        return JournalKeySource(inline, "inline")
    return None


def read_credential_file(path: str, *, max_bytes: int = MAX_CREDENTIAL_BYTES) -> str:
    """只读读取一份关联凭据文件，按 §4/§3.1.2 校验后返回去掉首尾空白的文本。

    校验顺序（任一不满足即 `CredentialFileError`，不做「先读再说」）：
    绝对路径 → 非符号链接且为普通文件 → Linux `0600`（组/其他位全零）/ Windows ACL 无非
    授权可写 → 大小不超过 `max_bytes` → UTF-8 可解码且非空。
    """
    label = path or "<空路径>"
    if not path:
        raise CredentialFileError(f"{KEY_FILE_ENV} 为空：必须给出凭据文件的绝对路径")
    if not os.path.isabs(path):
        # §3.1.2 要求 Windows「指定受限绝对目录」：相对路径的解析结果取决于 cwd，
        # 换个工作目录就会读到另一个文件，凭据来源随之不可审计。
        raise CredentialFileError(f"凭据文件必须是绝对路径（{KEY_FILE_ENV}={label}）")
    try:
        info = os.lstat(path)
    except FileNotFoundError as exc:
        raise CredentialFileError(f"凭据文件缺失：{label}") from exc
    except PermissionError as exc:
        raise CredentialFileError(f"凭据文件不可访问（权限不足）：{label}") from exc
    except OSError as exc:
        raise CredentialFileError(f"凭据文件不可访问（{exc.strerror or exc}）：{label}") from exc
    if stat.S_ISLNK(info.st_mode):
        raise CredentialFileError(f"凭据文件是符号链接，拒绝跟随（链接逃逸）：{label}")
    if not stat.S_ISREG(info.st_mode):
        raise CredentialFileError(f"凭据文件不是普通文件：{label}")
    _check_posix_mode(path, info, label)
    _check_windows_acl(path, label)
    if info.st_size > max_bytes:
        raise CredentialFileError(
            f"凭据文件过大（{info.st_size} 字节 > {max_bytes}）：{label}，疑似指错文件"
        )

    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        raise CredentialFileError(f"凭据文件打不开（{exc.strerror or exc}）：{label}") from exc
    try:
        # lstat 与 open 之间仍可能换文件，用打开后的句柄再确认一次。
        opened = os.fstat(fd)
        if not stat.S_ISREG(opened.st_mode) or (opened.st_dev, opened.st_ino) != (
            info.st_dev,
            info.st_ino,
        ):
            raise CredentialFileError(f"凭据文件在检查与打开之间被替换：{label}")
        chunks: list[bytes] = []
        remaining = max_bytes + 1
        while remaining > 0:
            chunk = os.read(fd, remaining)
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
    finally:
        os.close(fd)

    raw = b"".join(chunks)
    if len(raw) > max_bytes:
        raise CredentialFileError(f"凭据文件过大（> {max_bytes} 字节）：{label}")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise CredentialFileError(f"凭据文件不是 UTF-8 文本：{label}") from exc
    text = text.strip()
    if not text:
        raise CredentialFileError(f"凭据文件为空：{label}")
    return text


def _check_posix_mode(path: str, info: os.stat_result, label: str) -> None:
    """§4：Linux 密钥 `0600`。组/其他位有任何权限即拒（含只读：凭据不对外可见）。"""
    if os.name != "posix":
        return
    mode = stat.S_IMODE(info.st_mode)
    if mode & 0o077:
        raise CredentialFileError(
            f"凭据文件权限过宽（{mode:04o}，要求 0600）：{label}；"
            f"请 chmod 600 后重启，组/其他用户可读的私钥不算独立凭据"
        )


def _check_windows_acl(path: str, label: str) -> None:
    """§4「Windows 等价 ACL」：只允许属主/本进程身份/SYSTEM/Administrators 写。

    ctypes 判定不可用（非 NTFS、受限令牌、API 缺失）时退回只读检查并告警——设计没有给
    「无法判定就拒启」的口径，硬拒会让合法部署起不来，所以按已声明残余风险处理。
    """
    if os.name != "nt":
        return
    try:
        broad = _windows_broad_writer(path)
    except _AclUnavailable as exc:
        warnings.warn(
            f"Windows ACL 未能校验（{exc}），仅完成只读检查：{label}；"
            f"部署方须自行确认该文件非 Everyone/Authenticated Users 可写",
            RuntimeWarning,
            stacklevel=2,
        )
        return
    if broad:
        raise CredentialFileError(
            f"凭据文件 ACL 过宽：{broad} 拥有写权限（{label}）；"
            f"请用 icacls 只保留属主/服务身份/SYSTEM/Administrators 的完全控制"
        )


class _AclUnavailable(RuntimeError):
    """本机无法完成 ACL 判定（区分于「判定通过」）。"""


#: ACCESS_ALLOWED_ACE_TYPE
_ACE_ALLOWED = 0x00
#: INHERIT_ONLY_ACE：只向下继承、不作用于本对象
_ACE_INHERIT_ONLY = 0x08
#: 写类掩码：写入数据/追加/写属性/删除/改 DACL/改属主/通用写/通用全权
_WRITE_MASK = (
    0x00000002  # FILE_WRITE_DATA / FILE_ADD_FILE
    | 0x00000004  # FILE_APPEND_DATA / FILE_ADD_SUBDIRECTORY
    | 0x00000010  # FILE_WRITE_EA
    | 0x00000100  # FILE_WRITE_ATTRIBUTES
    | 0x00010000  # DELETE
    | 0x00040000  # WRITE_DAC
    | 0x00080000  # WRITE_OWNER
    | 0x10000000  # GENERIC_ALL
    | 0x40000000  # GENERIC_WRITE
)
#: 默认可写的内置身份：SYSTEM、BUILTIN\Administrators、CREATOR OWNER、OWNER RIGHTS
_WELL_KNOWN_WRITERS = frozenset({"S-1-5-18", "S-1-5-32-544", "S-1-3-0", "S-1-3-4"})


def _windows_broad_writer(path: str) -> str | None:
    """返回「非授权身份可写」的说明；全部可写 ACE 都属于授权身份时返回 `None`。

    判定不可行时抛 `_AclUnavailable`（调用方退回只读检查），绝不把「查不出来」当「没问题」
    写进返回值。
    """
    import ctypes
    from ctypes import wintypes

    class _Acl(ctypes.Structure):
        _fields_ = [
            ("AclRevision", ctypes.c_ubyte),
            ("Sbz1", ctypes.c_ubyte),
            ("AclSize", ctypes.c_ushort),
            ("AceCount", ctypes.c_ushort),
            ("Sbz2", ctypes.c_ushort),
        ]

    class _AceHeader(ctypes.Structure):
        _fields_ = [
            ("AceType", ctypes.c_ubyte),
            ("AceFlags", ctypes.c_ubyte),
            ("AceSize", ctypes.c_ushort),
        ]

    class _AllowedAce(ctypes.Structure):
        _fields_ = [
            ("Header", _AceHeader),
            ("Mask", ctypes.c_uint32),
            ("SidStart", ctypes.c_uint32),
        ]

    class _TokenUserEntry(ctypes.Structure):
        _fields_ = [("Sid", ctypes.c_void_p), ("Attributes", ctypes.c_uint32)]

    advapi32 = ctypes.WinDLL("advapi32", use_last_error=True)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    # 64 位下句柄/指针必须显式声明，否则 ctypes 默认按 32 位 int 截断。
    kernel32.GetCurrentProcess.restype = wintypes.HANDLE
    kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel32.LocalFree.argtypes = [ctypes.c_void_p]
    kernel32.LocalFree.restype = ctypes.c_void_p
    advapi32.ConvertSidToStringSidW.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(wintypes.LPWSTR),
    ]
    advapi32.ConvertSidToStringSidW.restype = wintypes.BOOL
    advapi32.OpenProcessToken.argtypes = [
        wintypes.HANDLE,
        wintypes.DWORD,
        ctypes.POINTER(wintypes.HANDLE),
    ]
    advapi32.GetTokenInformation.argtypes = [
        wintypes.HANDLE,
        ctypes.c_int,
        ctypes.c_void_p,
        wintypes.DWORD,
        ctypes.POINTER(wintypes.DWORD),
    ]
    advapi32.GetNamedSecurityInfoW.argtypes = [
        wintypes.LPWSTR,
        ctypes.c_int,
        wintypes.DWORD,
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(ctypes.c_void_p),
    ]
    advapi32.GetNamedSecurityInfoW.restype = wintypes.DWORD

    def _sid_to_string(sid: int | None) -> str:
        if not sid:
            raise _AclUnavailable("SID 为空")
        text = wintypes.LPWSTR()
        ok = advapi32.ConvertSidToStringSidW(
            ctypes.c_void_p(sid), ctypes.byref(text)
        )
        if not ok:
            raise _AclUnavailable(
                f"ConvertSidToStringSidW 失败，WinError={ctypes.get_last_error()}"
            )
        try:
            return text.value or ""
        finally:
            kernel32.LocalFree(ctypes.cast(text, ctypes.c_void_p))

    def _process_user_sid() -> str | None:
        token = wintypes.HANDLE()
        if not advapi32.OpenProcessToken(
            kernel32.GetCurrentProcess(), 0x0008, ctypes.byref(token)  # TOKEN_QUERY
        ):
            return None
        try:
            needed = wintypes.DWORD()
            advapi32.GetTokenInformation(token, 1, None, 0, ctypes.byref(needed))
            if not needed.value:
                return None
            buffer = ctypes.create_string_buffer(needed.value)
            if not advapi32.GetTokenInformation(
                token, 1, buffer, needed.value, ctypes.byref(needed)  # TokenUser
            ):
                return None
            entry = ctypes.cast(buffer, ctypes.POINTER(_TokenUserEntry)).contents
            return _sid_to_string(entry.Sid)
        finally:
            kernel32.CloseHandle(token)

    owner = ctypes.c_void_p()
    dacl = ctypes.c_void_p()
    descriptor = ctypes.c_void_p()
    # DACL_SECURITY_INFORMATION | OWNER_SECURITY_INFORMATION
    rc = advapi32.GetNamedSecurityInfoW(
        ctypes.c_wchar_p(path),
        1,  # SE_FILE_OBJECT
        0x00000004 | 0x00000001,
        ctypes.byref(owner),
        None,
        ctypes.byref(dacl),
        None,
        ctypes.byref(descriptor),
    )
    if rc != 0:
        raise _AclUnavailable(f"GetNamedSecurityInfoW 失败，WinError={rc}")
    try:
        allowed = set(_WELL_KNOWN_WRITERS)
        if owner.value:
            allowed.add(_sid_to_string(owner.value))
        process_sid = _process_user_sid()
        if process_sid:
            allowed.add(process_sid)
        if not dacl.value:
            # NULL DACL = 所有人全权控制。
            return "DACL 为空（等同 Everyone 完全控制）"
        acl = ctypes.cast(dacl, ctypes.POINTER(_Acl)).contents
        base = ctypes.cast(dacl, ctypes.c_void_p).value
        if base is None:
            raise _AclUnavailable("DACL 指针无法定位")
        offset = ctypes.sizeof(_Acl)
        sid_offset = _AllowedAce.SidStart.offset
        for _ in range(acl.AceCount):
            header = ctypes.cast(base + offset, ctypes.POINTER(_AceHeader)).contents
            ace_size = int(header.AceSize)
            if ace_size < ctypes.sizeof(_AllowedAce):
                raise _AclUnavailable(f"ACE 长度异常：{ace_size}")
            if header.AceType == _ACE_ALLOWED and not (header.AceFlags & _ACE_INHERIT_ONLY):
                ace = ctypes.cast(base + offset, ctypes.POINTER(_AllowedAce)).contents
                mask = int(ace.Mask)
                if mask & _WRITE_MASK:
                    sid = _sid_to_string(base + offset + sid_offset)
                    if sid not in allowed:
                        return f"{sid}（ACE 掩码 0x{mask:08x}）"
            offset += ace_size
        return None
    finally:
        if descriptor.value:
            kernel32.LocalFree(descriptor)
