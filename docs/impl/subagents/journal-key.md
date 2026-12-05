# journal 私钥独立凭据载体（task-133）

对象：DFC journal 签名私钥（Ed25519）的**载体**——从「只能由进程环境变量提供」改为「优先独立凭据文件，
内联环境变量降级为废弃兼容」。本轮只做载体与校验，不动签名/验签语义、不动 `dfc/store/schema/delta.sql`。

## 1. 设计要什么

设计原文（`docs/design/部署与运维.md`，行号已逐一核对）：

| 设计位置 | 原文要点 |
| --- | --- |
| :495（§6.2） | 「提交到独立故障域、**独立凭据/信任配置**的受控 append-only journal 服务」；「签名为 detached…签名私钥**不随业务 PG 备份或 API 回执泄露**」 |
| :370（§4） | 「Linux 非 root，配置/密钥 `0600`、数据 `0700`、日志 `0750`；Windows 等价 ACL，**密钥不随 data 整体备份**」 |
| :213（§3.1.2） | 「secret 由**受限环境文件/凭据文件**或受控注入提供，不放命令历史、普通目录响应或日志」 |
| :215（§3.1.2） | 角色 env 文件「必须显式验证目录、逐文件归属/ACL、**无链接逃逸**和来源修订，Windows 须指定**受限绝对目录**」 |
| :222（§3.1.2） | 「限制分发/轮换」 |

> 口径勘误：任务描述写「§6.2/§7 凭据管理」，但 `docs/design/部署与运维.md` 的 §7（:519 起）实际是
> 「观测与待验证」，没有凭据管理一节；凭据的强制口径在 §3.1.2（:213/:215/:222）、§4（:370）、§6.2（:495）。
> 本实现以这三处为依据，docstring 里按真实行号引用。

差距（实现前）：私钥只能来自 `config.JOURNAL_KEY`（进程环境，:186），与业务库同源同进程环境，
一旦「业务 PG 备份/回执」或进程环境被整体导出即泄露，且无法对密钥文件单独施加 `0600`/ACL。

## 2. 本轮交付

| 设计要什么 | 本轮交付 | 差距怎么算 |
| --- | --- | --- |
| 独立凭据载体 | 新增 `DFC_JOURNAL_KEY_FILE`（绝对路径），文件内容 = 32 字节 Ed25519 种子（base64 或 hex），可带换行 | 载体就位；**不含**密钥分发/托管系统（设计「受控注入」不在本轮） |
| 优先级与兼容 | 文件优先；两者同配 → `DeprecationWarning` + 以文件为准；仅内联 → 废弃告警；文件不可用 → 报错且**不回落**内联 | 旧部署可继续跑（内联仍可 `_decode_key`），但会被持续告警 |
| Linux 密钥 `0600` | `os.name == "posix"` 时 `stat.S_IMODE & 0o077` 非零即拒（消息含真实权限位与"要求 0600"） | 与 §4 一致 |
| Windows 等价 ACL | 纯 ctypes 读 DACL：ACE 为 `ACCESS_ALLOWED` 且含写位、且 SID 不属于 {owner, 进程用户, SYSTEM, Administrators, CREATOR OWNER, OWNER RIGHTS} 即判过宽并拒；空 DACL 视为 Everyone 全权 | 正向 + 负向各一条实测用例；**非**完整 ACL 评审（见 §5） |
| 无链接逃逸 | `lstat` 拒符号链接；`open(O_NOFOLLOW)` 后 `fstat` 复核 `(st_dev, st_ino)` 与 `S_ISREG` | 与 :215 一致 |
| 限制访问面 | 大小上限 4096 字节；UTF-8 严格解码；错误消息只含路径/权限位/原因，**不含密钥文本** | 与 :213「不放日志」一致 |
| 启动期 fail closed | `import dfc.config` 时：配了 `DFC_JOURNAL_DIR` 但两种载体都无 → `ConfigError`；配了文件但校验不过 → `ConfigError` | 与既有 `preflight` 启动门禁同一条退出路径（退出码 2）。**偏差**：task 描述写「拒启（`common.bad_config`）」，实际未用该错误码——`common.bad_config` 的既有文案是「备份目录配置不被接受」（`dfc/common/errors.py:54`），套到 journal 私钥上会误导；启动期无请求上下文，仓库既有范式就是 `ConfigError`（`preflight.StartupGateError` 亦继承它） |
| 运行期 fail closed | 文件被删/变更 → `CredentialFileError` → `JournalUnavailable` → HTTP 503「删除日志尚未确认」 | 沿用 `dfc/web/handlers/ext/workspaces.py:174` 既有映射 |
| 来源可审计 | `JournalService.key_source ∈ {"file","inline","explicit"}`，进入 `_service_signature` 参与缓存失效 | 「explicit」= 离线取证显式传密钥，不经过文件权限校验（docstring 已注明） |
| 轮换（:222） | 未做 | 多版本并存、旧版本仅验签、双写过渡均未实现，见 §5 |

改动文件：

| 文件 | 行数 | 性质 |
| --- | --- | --- |
| `dfc/services/security/__init__.py` | 4 | 新包（仅 docstring，仿 `dfc/services/auth/__init__.py`，不 import 任何模块以免导入环） |
| `dfc/services/security/credential_files.py` | 396 | 新增：凭据文件读取、权限/ACL 校验、来源解析 |
| `dfc/config.py` | 514 | 加 `JOURNAL_KEY_FILE`、`validate_journal_key_file()`、改启动门禁、废弃 `JOURNAL_KEY` 标注 |
| `dfc/services/workspace/journal_service.py` | 656 | `_decode_key` 措辞、`key_source` 字段、`service()` 走载体解析、`service_at()` 标 explicit |
| `tests/unit/test_credential_files.py` | 306 | 新增 28 个测试函数（parametrize 展开后 34 个用例 = 本机 26 通过 + 8 个 POSIX 专属跳过，另有 Windows ACL 2 个用例实跑通过） |
| `docs/impl/subagents/journal-key.md` | 本文件 | 交付报告 |

## 3. 关键函数与行号

`dfc/services/security/credential_files.py`
- :51 `KEY_FILE_ENV = "DFC_JOURNAL_KEY_FILE"`；:53 `INLINE_KEY_ENV = "DFC_JOURNAL_KEY"`；:56 `MAX_CREDENTIAL_BYTES = 4096`
- :59 `class CredentialFileError(RuntimeError)`
- :67 `@dataclass(frozen=True) class JournalKeySource(key_text, source, path="", label)`
- :79 `def journal_key_source(env: Mapping[str, str] | None = None) -> JournalKeySource | None`
- :109 `def read_credential_file(path: str, *, max_bytes: int = MAX_CREDENTIAL_BYTES) -> str`
- :179 `def _check_posix_mode(path, info, label) -> None`
- :191 `def _check_windows_acl(path, label) -> None`
- :216 `class _AclUnavailable(RuntimeError)`（"ACL 查不出来"与"ACL 过宽"必须分开，否则退化路径会被当成违规）
- :225 `_WRITE_MASK = (0x2|0x4|0x10|0x100|0x10000|0x40000|0x80000|0x10000000|0x40000000)`
- :237 `_WELL_KNOWN_WRITERS = frozenset({"S-1-5-18","S-1-5-32-544","S-1-3-0","S-1-3-4"})`
- :240 `def _windows_broad_writer(path) -> str | None`；:311 `_sid_to_string`；:327 `_process_user_sid`

`dfc/config.py`
- :180 `JOURNAL_KEY_FILE = _env("DFC_JOURNAL_KEY_FILE")`；:186 `JOURNAL_KEY = _env("DFC_JOURNAL_KEY")`（标注废弃）
- :480 `def validate_journal_key_file(path: str | None = None) -> None`（`CredentialFileError` → `ConfigError`）
- :502 启动门禁 `if JOURNAL_DIR and not (JOURNAL_KEY or JOURNAL_KEY_FILE):`；:504 消息
- :508 `if JOURNAL_KEY_FILE:` → :511 同配告警 → :514 `validate_journal_key_file()`

`dfc/services/workspace/journal_service.py`
- :44 `from dfc.services.security import credential_files`
- :93 `def _decode_key(raw: str) -> Ed25519PrivateKey`（只管解码，权限/链接判断不在此重复实现）
- :135 `def __init__(self, root, private_key, key_version, key_source: str = "inline")`；:145 `self.key_source`
- :579 `def service() -> JournalService`；:594 载体解析；:600 `CredentialFileError → JournalUnavailable`；:603 无载体；:609 缓存签名；:614-616 构造
- :622 `def service_at(root, key_text, key_version)`；:637 `key_source="explicit"`

## 4. 验证（真实输出，本地 python 3.13.3 / Windows，`PYTHONIOENCODING=utf-8`）

```
$ python -m pytest tests/unit/test_credential_files.py tests/unit/test_config_env.py -o addopts="" -q
93 passed, 8 skipped in 1.76s

$ python -m pytest tests/unit/test_credential_files.py tests/unit/test_config_env.py \
    tests/unit/test_journal_persistence_readback.py tests/unit/test_audit_fault_domain.py -o addopts="" -q
111 passed, 8 skipped in 2.35s

$ python -m pytest tests/unit/test_failure_boundaries.py -o addopts="" -q
31 passed in 1.66s

$ python -m pytest tests/unit/test_node_preflight.py tests/unit/test_node_preflight_executor_probe.py -o addopts="" -q
142 passed in 2.09s
```

8 个 skip 全部是 POSIX 权限位/符号链接用例（`@pytest.mark.skipif(os.name == "nt", …)`），Windows 上按设计跳过；
**Windows ACL 的两个用例在本机真跑并通过**（`icacls /grant *S-1-1-0:(W)` 后必须拒；默认临时文件必须放行且不得出现 ACL 退化告警）。

启动期端到端探针（真实 `import dfc.config`，子进程）：

| 场景 | 结果 |
| --- | --- |
| `DFC_JOURNAL_DIR` + `DFC_JOURNAL_KEY_FILE`(0600) | rc0，`CONFIG OK flag= True` |
| 同上前提但文件不存在 | rc1，`dfc.config.ConfigError: DFC_JOURNAL_KEY_FILE 不被接受：凭据文件缺失：…\nope.key` |
| 只配 `DFC_JOURNAL_DIR` | rc1，`配置了 DFC_JOURNAL_DIR 就必须提供 DFC_JOURNAL_KEY_FILE（推荐…）或 DFC_JOURNAL_KEY（…已废弃）…` |
| 两种载体同配 | rc0 + `WARNING:dfc.config:同时配置了 DFC_JOURNAL_KEY_FILE 与 DFC_JOURNAL_KEY：以凭据文件为准…`，且 `source= file`、公钥与文件内种子一致、与内联种子**不一致** |

## 5. 未覆盖 / 残余风险

1. **Windows ACL 未做全量验证**。真跑只有 2 条用例：一条要求拒（Everyone 写），一条要求放行（默认临时文件）；
   继承 ACE 的组合、Owner Rights 变体、非英文 locale 下的 `icacls` 输出、以及 `_AclUnavailable` 退化告警路径都未测。
   `dfc/services/security/credential_files.py:191` 的 ACL 判定是「保守近似」，不是完整 ACL 评审；无 Windows CI runner 回归。
2. **POSIX 分支本轮未在 Linux 上运行**（8 个用例在本机被 skip），Linux `0600` 断言只有代码审读，没有真实 Linux 执行证据。
3. **`DFC_JOURNAL_KEY_FILE` 未接入 CLI**：`dfc/cli/audit.py:162-167`（`export`/`verify` 的密钥门禁）与 :286-292 仍直读
   `config.JOURNAL_KEY`，只配凭据文件的部署执行 `python -m dfc.cli.audit …` 会误报
   「未配置 DFC_JOURNAL_KEY：…」。这属于 CLI 子代理的写范围，本轮未改，需在其后收敛到 `credential_files.journal_key_source()`。
4. **preflight 未登记新环境变量**：`dfc/cli/preflight.py:79` 的 `BUSINESS_SECRETS` 仍只有 `DFC_JOURNAL_KEY`。
5. **测试夹具未同步**：`tests/support.py:317 journal_settings()` 只保存/恢复 `config.JOURNAL_DIR/JOURNAL_KEY/JOURNAL_KEY_VERSION`，
   不恢复 `config.JOURNAL_KEY_FILE`；本轮新用例用 `monkeypatch.setattr(config, "JOURNAL_KEY_FILE", …)` 自行隔离，未改该夹具。
6. **轮换（设计 :222）未实现**：无「多 key_version 并存 + 旧版本仅验签 + 双写过渡」，当前 `key_version` 仍是单一字符串。
7. **非目标项未做**：密钥生成/分发工具、文件所有权（`chown`）校验（只校验权限位/ACL，不校验 uid/gid 是否 root 或专用账号）、
   删除 `DFC_JOURNAL_DIR` 时对凭据文件的联动检查。

## 6. 结论

私钥载体已从「只能由环境变量提供」改为「独立凭据文件优先、内联废弃」，启动期与运行期都 fail closed，
Linux `0600` 与 Windows ACL 检查落地，来源在 `key_source` 中可审计；相关单测全绿。
未覆盖：Windows ACL 只做了单点正负验证、Linux 分支未真跑、CLI 与 preflight 尚未切换、密钥轮换未做。
