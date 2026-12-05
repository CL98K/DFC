# task-128：retention 审批「双人签名开关」实施报告

- 任务来源：台账 §3.4 第 19 条 / `task-128`（子代理 `dual-sign`）。
- 一句话：给 retention 审批加**可选**双人签名——开关打开时，审批必须带第二把不同公钥的独立 Ed25519 签名才允许落盘与执行；默认关闭，单签名行为与 CLI 用法完全不变。
- 未触发：真备份/恢复、真删除、真实环境 PG 写入（只写测试库 `dfc_test_t128`）、`git`。

## 1. 设计口径：为什么做成「可选开关、默认关闭」

`docs/design/部署与运维.md:505-520`（§6.3）对 retention 删除的硬要求只有三条：

> SUPER 签发 → 独立备份运维主体执行 → 另一独立人复核；签发者、执行者、复核证据可追溯。

原文没有要求 PKI、双私钥或双人签名；全设计文档检索「双人/双签/cosign」只命中 model 双人复核、reconciliation 双人批准、灰度双人确认等**其它域**。因此：

- 基线保持单签名 + `signer_fingerprint`（task-115 已交付），四眼由「签发 / 执行 / 复核」三个不同主体保证；
- 双人签名作为加固开关 `DFC_RETENTION_DUAL_SIGNATURE=1`（或 `--require-dual-signature` / `approve(require_dual_signature=True)`），默认关闭；
- 不收紧默认行为，避免把既有审批文件、既有外部签发流程、既有运维脚本一刀切断。

依据同时写进 `dfc/services/system/backup_retention.py:13-19`（模块 docstring）与 `approve` docstring（`:483-493`），避免后来者把开关误读成设计硬要求。

## 2. 行为矩阵（实测口径）

| 开关 | 审批内容 | approve | execute 前 `verify_approval` |
| --- | --- | --- | --- |
| 关（默认） | 单签名 | 通过，无 `cosigner_*` 字段 | 通过（只验主签名/指纹） |
| 关（默认） | 只有 `cosigner_*` 参数 | `RetentionError`：双人签名开关未开启 | — |
| 关（默认） | 曾双签（文件里有两把） | — | 通过（**已记录的双人证据不因关开关而失效**，两把都要验） |
| 开 | 缺 `cosigner_signature` | `ApiError(auth.forbidden)`：缺第二签名，不落盘、不写台账 | — |
| 开 | 两把同指纹（同一公钥签两次） | `ApiError`：要求两把不同公钥 | — |
| 开 | 两把不同公钥、两把都合法 | 通过：文件 + PG 台账 + 审计都带会签字段 | 通过 |
| 开 | 两把不同但第二签名验不过 | `ApiError`：第二签名校验失败，不落盘 | — |
| 开 | 只有单人签名的旧审批 | — | `ApiError`：只有单人签名，拒绝执行（对象一个不删） |

关键约束：第二签名**只接受外部签名**，`approve` 不会替会签人生成签名（否则同一操作者签两次，双人签名名存实亡）。会签方需要覆盖的字段由 `_approval_signing_payload` 定义：审批正文去掉 `signature` / `cosigner_signature` / `approval_hash` / `approval_path` 后的规范 JSON（JCS）。两把签名覆盖**同一份 payload**，其中已包含 `cosigner_key_version` 与 `cosigner_fingerprint`。

## 3. 改动文件（行号为当前文件）

| 文件 | 位置 | 内容 |
| --- | --- | --- |
| `dfc/services/system/backup_retention.py`（1278 行） | `:13-19` | 模块 docstring 新增「双人签名（可选开关）」依据段 |
| | `:86` / `:90` | `DUAL_SIGNATURE_ENV="DFC_RETENTION_DUAL_SIGNATURE"`、`COSIGNER_KEY_VERSION="approval-2"` |
| | `:365` | `_dual_signature_enabled(explicit=None)`：显式参数 > 环境变量；只认 `1/true/yes/on` |
| | `:373` | `_approval_signing_payload`：排除两把签名 + hash + path（单签审批的载荷字节不变） |
| | `:390` | `_decode_signature(...)`：统一 base64 校验与报错（单签报错文案保持逐字不变） |
| | `:400` | `_record_approval_pg`：INSERT/ON CONFLICT 增加三列（单签写 NULL） |
| | `:457` | `approve(..., cosigner_signature=None, cosigner_key_version=COSIGNER_KEY_VERSION, require_dual_signature=None, ...)`：开关判定、缺签/同钥/错签拒绝、两把签名统一在落盘前验完 |
| | `:622` | `verify_approval`：主签名逻辑不变；有 `cosigner_*` 必验，开关开而无会签证据则拒 |
| `dfc/cli/backup.py`（2297 行） | `:1651-1674` | `RETENTION_HELP`：approve 用法加会签参数 + 5 行说明 |
| | `:1704-1715` | `--require-dual-signature`、`--cosigner-signature`、`--cosigner-signature-file`、`--cosigner-key-version`（默认 `approval-2`） |
| | `:1792-1806` | `retention_main` approve 分支透传三参数；`--signature` 路径未改 |
| `dfc/store/schema/delta.sql`（2052 行） | `:1936-2021` | 第 18 节：三列（`:1958-1960`）+ 三约束（`:1968-1976`）+ 已有库 `ADD COLUMN IF NOT EXISTS` / `DROP…ADD CONSTRAINT`（`:1979-2001`）+ 列注释（`:2021`） |
| `tests/integration/test_retention_signature.py`（742 行） | `:369-742` | 第 4 节 8 个双签用例 + 第 5 节 2 个 CLI 回归用例 |
| `tests/unit/test_backup_retention_dual_signature.py`（117 行，新建） | 全文 | 纯函数单测：开关解析、载荷排除两把签名、旧审批载荷字节不变 |

delta.sql 的三个约束：

```sql
ck_backup_retention_approval_cosigner_fingerprint  -- NULL 或 ^[0-9a-f]{64}$
ck_backup_retention_approval_cosigner_pair         -- (fingerprint IS NULL) = (signature IS NULL)
ck_backup_retention_approval_cosigner_distinct     -- NULL 或 <> signer_fingerprint
```

文件仍是权威：执行前 `load_approval` 校验 `approval_hash`（覆盖会签字段），`verify_approval` 复核两把签名与两把指纹；PG 只是台账，`_record_approval_pg` 失败时的既有语义不变（审批文件已落盘，执行前仍会复核签名）。

## 4. 测试与真实输出

环境：`PYTHONIOENCODING=utf-8 DFC_TEST_DB=dfc_test_t128 DFC_PGPW=111111`，本地 `python`（3.13.1，未用 venv）。

```
$ python -m pytest tests/unit/test_backup_retention_dual_signature.py \
      tests/integration/test_retention_signature.py -o addopts="" -q
36 passed in 8.53s
```

其中 `tests/integration/test_retention_signature.py` 前 8 个 task-115 用例**未改断言、原样通过**（本文件只改了模块 docstring 与 import 列表）。

retention 全领域回归（含 `test_backup_retention.py`、`test_retention.py`、`test_retention_concurrency.py`、`test_retention_two_process.py`，只跑 retention 相关，不跑全量集成）：

```
$ python -m pytest tests/unit/test_backup_retention_dual_signature.py \
      tests/integration/test_backup_retention.py tests/integration/test_retention.py \
      tests/integration/test_retention_concurrency.py tests/integration/test_retention_signature.py \
      tests/integration/test_retention_two_process.py -o addopts="" -q
73 passed in 57.23s
```

CLI 冒烟（help 渲染 + 新参数存在，单签参数未动）：

```
$ python -m dfc.cli.backup retention approve --help
usage: dfc-backup retention-approve [-h] --approver APPROVER [--dsn DSN] [--note NOTE]
       [--signature SIGNATURE] [--signature-file SIGNATURE_FILE] [--key-version KEY_VERSION]
       [--approved-at APPROVED_AT] [--require-dual-signature]
       [--cosigner-signature COSIGNER_SIGNATURE]
       [--cosigner-signature-file COSIGNER_SIGNATURE_FILE]
       [--cosigner-key-version COSIGNER_KEY_VERSION]
```

AST 自检（四个 .py，落盘后最终态）：`ast ok 4`。

四情形对应用例：

| 情形 | 用例 |
| --- | --- |
| 开关开 + 缺第二签名 → 拒（且不落盘） | `test_dual_signature_enabled_rejects_missing_cosigner`（`:428`，环境变量与显式参数两路） |
| 两把同指纹 → 拒 | `test_dual_signature_rejects_same_key_twice`（`:456`） |
| 两把不同且都合法 → 过（文件 + 审计 + PG 三列核对） | `test_dual_signature_accepts_two_distinct_keys_and_records_pg`（`:484`）、`test_dual_signature_approval_executes_with_both_signatures`（`:632`） |
| 开关关 → 原行为（无会签字段、可执行、删干净） | `test_dual_signature_switch_off_keeps_single_signature_behavior`（`:563`）、CLI `:661` |
| 额外：开关开时旧单签审批执行被拒、且对象不删 | `test_dual_signature_env_on_rejects_legacy_single_approval_at_execute`（`:597`） |
| 额外：第二签名错的拒绝 | `test_dual_signature_rejects_bad_cosigner_signature`（`:539`） |

## 5. 未覆盖 / 风险

1. **会签公钥的导入流程未做工具化**：`approve` 只从 `catalog keys/<cosigner_key_version>.pub` 读会签公钥（缺失时报「第二签发公钥不可用」），仓库现有 catalog 机制没有「导入第三方 .pub」的 CLI。运维必须先按既有约定把会签公钥放进 catalog，否则开关打开后所有审批都会被拒。这是流程缺口，不是代码缺口，建议在差异文档 D-05 收口时补一句运维步骤。
2. **开关是进程级环境变量**：签发端与执行端各读各的 env。若只在签发端打开，执行端不会强制要求双签，但**文件里已记录的双人证据仍会被复核**（两把都要验）；若只在执行端打开，旧单签审批会被拒（用例已覆盖）。这是有意的「按进程加固」，不是身份绑定。
3. **尚未覆盖 DAO/控制面 API**：本次只改 CLI 与 service 层；若其它入口（未来的控制面 API、model 层任务）直接调 `approve`，需要显式传 `require_dual_signature=True` 才能享受双签，默认仍单签。现状无此类调用点（`grep verify_approval` 只命中 service、CLI 与测试）。
4. **旧库未执行 delta 时**：新代码向旧表 INSERT 三列会失败，报既有 `common.unavailable`（审批文件已落盘，执行前仍会复核签名）。升级顺序必须是「先应用 delta.sql，再换二进制」；本轮已在测试库 `dfc_test_t128` 验证过全新建库路径。
5. **未做**：真实双人操作演练（两个 OS 主体、两把离线私钥）、`docs/impl/文档与实现差异.md` 收口、台账第 19 条状态更新——超出本卡范围。

## 6. 回滚

单文件级回滚即可：还原 `dfc/services/system/backup_retention.py`、`dfc/cli/backup.py`、`dfc/store/schema/delta.sql` 与两个测试文件。delta 的三列可空，回滚后历史行不受影响；已写入的 `cosigner_*` 字段只会被旧 `verify_approval` 忽略（旧代码不校验它们，等于降级为单签复核）。
