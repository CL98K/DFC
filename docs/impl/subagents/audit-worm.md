# 审计 / 删除日志「独立故障域」最小实现报告

- 任务：`docs/impl/文档与实现差异.md:47`、`:102`（D-05 §6.2 残余项）——为 `journal`/`audit` 提供**只读校验入口**与**独立目录的取证副本**，并证明主库不可用时仅凭导出文件也能给结论。
- 本文只写**已落盘、已实测**的产物；未做/未验证的项在第 5 节逐条列出。
- 约束遵守：未用 git、未建 venv、未改 `docs/design/**`、未改 `docs/impl/文档与实现差异.md`、未对生产库写入、未跑全量集成。

## 1. 先把「设计要什么」与「本实现给了什么」分开

| 来源 | 设计的最低要求 | 本轮交付 | 差距怎么算 |
| --- | --- | --- | --- |
| `docs/design/部署与运维.md:495`（§6.2） | 提交到**独立故障域、独立凭据/信任配置**的受控 append-only journal **服务**；记录含 JCS 规范字节、`record_hash`、`previous_record_hash`、`key_version` 与 detached Ed25519 签名 | 记录/签名格式已由既有 `dfc/services/workspace/journal_service.py` 满足；本轮新增把**记录 + 链头**只追加复制到一个独立目录（`records.log` / `heads.log` / `keys/` / `source.json`），并在导出侧再验一遍链 | **不是**独立服务：同机同盘、无独立凭据/网络隔离。`docs/design/部署与运维.md:503` 明确「不把同机 records.log 当 D-05 独立日志」，因此本实现**只能**当取证副本与离线校验路径，不能宣布 §6.2 闭合 |
| `docs/design/部署与运维.md:495` | 验证公钥按受控 `key_version` 解析，**保留历史信任版本与轮换证据** | 导出时把每个出现过的 `key_version` 的公钥**只写一次**到 `keys/<version>.pub`（已存在且内容不同即拒绝）；校验时先试当前内存公钥，再回落到留档公钥 | 轮换**证据链**（谁在何时用哪版签名、审批记录）仍未落地；私钥仍与 `DFC_SECRET_KEY` 同机同 env |
| `docs/design/部署与运维.md:499/501` | `GET`/校验是纯读、不追加、不自愈 head；异内容/断链/游标回退即隔离 | `verify_export`/`verify_journal` 只读：不 append、不用 `_reliable_head` 回填 `head.json`、不搬隔离区；发现不一致只报 `problems` 与退出码 6 | 隔离动作仍由既有 `journal_service` 的 `quarantine/` 负责；本 CLI 只给结论，不自动隔离（避免校验动作本身改证据） |
| `docs/impl/文档与实现差异.md:47` | 「journal 目录与业务 PG 同机同盘，不是独立故障域」需证据 | 新增 `dfc.cli.audit verify --head`：重算链 + 与 PG `dfc_workspace_deletion_outbox` / `dfc_workspace_tombstone` 的 CAS 列比对；PG 不可用返回 3 且仍输出链结论 | 真实「拔掉主库」演练（停 PG 实例/断网）未做，只用不可达 DSN 与注入式假 DB 工厂证明代码路径 |
| `docs/impl/文档与实现差异.md:102` | 「配置的 JSONL journal + 回读 + PG CAS」之外需要独立故障域 append-only 服务取证 | 导出副本 + 留档公钥 + 只追加链头账，使副本可在**另一台机器**上独立验签与验链 | 同上：独立服务、独立凭据、跨进程并发压测仍未做 |

一句话结论：**本实现把「主库不可用时能不能给审计结论」这件事变成了可复现的命令，但没有、也不应该被读成「独立故障域已确认」**。

## 2. 改动文件（真实路径）

| 文件 | 行数 | 内容 |
| --- | --- | --- |
| `dfc/services/audit_fault_domain.py`（新增） | 776 | 导出副本（WORM 只追加）+ 只读校验 + PG CAS 比对 |
| `dfc/cli/audit.py`（新增） | 366 | `export` / `verify --head/--records/--offline` 两个子命令 |
| `dfc/services/workspace/journal_service.py`（改 3 处） | 571 → 607 | `records()`、`recorded_head()`、`service_at()` |
| `dfc/config.py`（改 1 处） | `:188` | `JOURNAL_EXPORT_DIR = _env("DFC_JOURNAL_EXPORT_DIR")` |
| `tests/unit/test_audit_fault_domain.py`（新增） | 266 | 5 个用例，覆盖四条验收 |

### 2.1 `dfc/services/audit_fault_domain.py` 的关键函数

- `:76` `EvidenceError`；`:80` `EvidenceMissing`（缺文件，**不等于**空链）；`:84` `EvidenceIntegrityError`；`:88` `ExportUnavailable`（目录不可用/被占用/绑定冲突）。
- `:96` `ChainEvidence`（`root`、`source`、`record_count`、`head_sequence`、`head_record_hash`、`head_entries`、`last_exported_at`、`problems`、`warnings`、`records_data`；`ok` = 无 `problems`）。
- `:133` `_read_lines`：文件不存在直接 `EvidenceMissing("…缺失：{path}")`——删掉文件**必须报错**，不能被读成「0 条、链完好」。
- `:166` `_KeyResolver`：当前版本用内存公钥，历史版本读 `keys/<version>.pub`（32 字节 base64），缺失即 `EvidenceIntegrityError`（副本必须自带信任根）。
- `:198` `_verify_one`：`record_hash == JCS(record 去掉 record_hash/signature)`，再验 Ed25519 覆盖 `JCS(record 去掉 signature)`；任一不符记录具体 `event_id`。
- `:235` `_verify_chain`：`sequence` 必须为 `1..n` 连续、`previous_record_hash` 首尾相接。
- `:254` `_check_heads`：链头账 `sequence` 不回退、不超前记录数、每行 hash 必须等于对应记录、末行必须是当前链尾。
- `:298` `verify_export`：纯读校验导出目录（记录 + 链头 + 签名），返回 `ChainEvidence`。
- `:333` `verify_journal`：直接校验日志源目录（走 `JournalService.records()` / `recorded_head()`），`head.json` 与链尾不一致只记 `warnings`（该文件是可 `os.replace` 的元数据，不是证据）。
- `:377` `_write_once`：`O_CREAT|O_EXCL` 写一次；内容相同算「已存在」，不同即 `EvidenceIntegrityError("…WORM 目录不允许覆盖…")`。
- `:409` `_append_line`：`O_APPEND` + 单次 `write` + `fsync` + 逐字节回读比对。
- `:443` `_export_lock`：`O_EXCL` 锁；900s 视为陈旧锁后重试一次，否则 `ExportUnavailable`。
- `:489` `mirror`：拒绝「导出目录 == 日志目录」；`source.json` 首次写死 `source_dir` 后不允许改绑；导出链先自校验，**坏了就拒绝在其后追加**（防替攻击者补链）；拒绝源回退（`len(existing) > len(records)`）；逐条比对共享前缀 `record_hash`（防换链/重写历史）；只追加缺的记录；最后**恰好多一行** `heads.log`。
- `:657` `fetch_cas_rows`：只读 `dfc_workspace_deletion_outbox`（`journal_ref/journal_hash/journal_sequence`）与 `dfc_workspace_tombstone`（`recovery_journal_*`，其 `journal_sequence` 为 `None`）。
- `:686` `compare_cas`：`--head` 口径比对「PG 已确认最大 `journal_sequence` ≤ 证据链头」与链头 hash；`--records` 口径逐事件比 `journal_ref` 末段、`journal_hash`、`journal_sequence`、事件存在性。

### 2.2 `dfc/cli/audit.py`

- `:45` `EXIT_EVIDENCE = 6`：证据完整性失败与「配置错 2 / 主库不可达 3」分开，脚本可据此决定是否升级为事故。
- `:337` `main(argv=None, *, db_factory=None)`：`db_factory` 是测试注入点，用于在不制造真实故障的前提下模拟主库不可用。
- 退出码约定（模块 docstring）：`0` 通过；`2` 配置缺失；`3` 主库不可达（**仍打印导出链结论**）；`6` 证据完整性失败。
- `verify` 的 `--offline` 强制只读文件；不加则尝试连 PG，连不上时的结论原文是「主库不可用：仅凭本地/导出文件，链自校验通过；未与 PG CAS 行比对。取证可用，但不得宣称独立故障域已确认」。

### 2.3 为什么落在 `dfc/services/audit_fault_domain.py` 而不是 `dfc/services/system/`

仓库里 `journal_service`、`deletion_outbox` 在 `dfc/services/workspace/`，`dfc_audit` 在 `dfc/services/auth/audit.py`；本模块同时消费两者与 `dfc_workspace_tombstone`，是跨域的取证工具，不属于 `system`（backup/retention）也不属于 `workspace` 业务流，因此单独成模块、只依赖两个既有服务与 `store/pg`，避免与并行改动的 `system/**` 撞车。

## 3. 实测（原始命令与输出）

环境：Windows + MSYS bash，本地 `python`（3.13.3），`PYTHONIOENCODING=utf-8`，`DFC_TEST_DB=dfc_test_t118`，`DFC_PGPW=111111`。

### 3.1 单测

```bash
python -m pytest tests/unit/test_audit_fault_domain.py -v
```

```
collected 5 items
tests\unit\test_audit_fault_domain.py .....                              [100%]
============================== 5 passed in 7.09s ==============================
```

回归（既有日志读写与配置用例，确认 `journal_service`/`config` 的改法没有破坏原行为）：

```bash
python -m pytest tests/unit/test_journal_persistence_readback.py tests/unit/test_config_env.py -q
```

```
........................................................................ [ 90%]
........                                                                 [100%]
```

### 3.2 手工端到端（真实 CLI，非 mock）

造一个 2 条删除记录的日志目录（走 `JournalService.append`），再导出、再校验：

```bash
DFC_JOURNAL_DIR=.../journal DFC_JOURNAL_KEY=1111…1111 DFC_JOURNAL_KEY_VERSION=k1 \
  python -m dfc.cli.audit export --export-dir .../worm
```

```
{"event": "audit_export", "export_dir": "...\\worm", "appended": 2, "records": 2, "head_sequence": 2,
 "head_record_hash": "3cbac112…38200", "exported_at": "2026-12-05 17:12:33"}
{"event": "audit_export_conclusion", "ok": true,
 "conclusion": "已把记录与链头追加到独立目录（只追加、不覆盖）；这是取证副本，不是设计 §6.2 的独立追加服务", …}
exit=0
```

导出目录内容：`records.log`（2 行）、`heads.log`（1 行）、`keys/k1.pub`、`source.json`。

只凭文件给结论（不连主库）：

```bash
python -m dfc.cli.audit verify --head --offline --export-dir .../worm
```

```
{"event": "audit_verify_chain", "source": "export", "record_count": 2, "head_sequence": 2,
 "head_record_hash": "3cbac112…38200", "head_entries": 1, "problems": [], "ok": true, "offline": true}
{"event": "audit_verify_conclusion", "ok": true, "pg_checked": false, "head_sequence": 2,
 "conclusion": "仅凭本地/导出文件：链自校验通过（游标连续、前序 hash 相连、逐条验签）；未与 PG CAS 行比对（--offline）…"}
exit=0
```

主库连不上（真实不可达 DSN，2s 超时）：

```bash
python -m dfc.cli.audit verify --head --export-dir .../worm \
  --dsn "postgresql://dfc:x@127.0.0.1:1/dfc" --timeout 2
```

```
{"event": "audit_verify_pg_unavailable", "error": "PoolTimeout: pool initialization incomplete after 2.0 sec", …}
{"event": "audit_verify_conclusion", "ok": true, "pg_checked": false, "head_sequence": 2,
 "conclusion": "主库不可用：仅凭本地/导出文件，链自校验通过；未与 PG CAS 行比对。取证可用，但不得宣称独立故障域已确认"}
exit=3
```

（stderr 里有 psycopg 连接池关停噪声 `couldn't stop task 'dfc-audit-verify-worker-0' within 5.0 seconds`，不影响退出码与结论。）

篡改副本里一条记录的 `requested_by`（重算 canonical 字节后写回）：

```bash
python -m dfc.cli.audit verify --head --offline --export-dir .../worm-bad
```

```
{"event": "audit_verify_chain", "problems": ["记录 evt-2 的 record_hash 与内容不符（被篡改或落盘损坏）"], "ok": false}
{"event": "audit_verify_conclusion", "ok": false, "conclusion": "证据链完整性失败：不能作为审计依据，先隔离并人工对账", …}
exit=6
```

## 4. 测试覆盖与验收对应

| 验收 | 用例 |
| --- | --- |
| 链完好、只追加、可重复导出 | `test_export_is_worm_and_chain_verifies`（2 条记录 / 1 行链头 / `keys/k1.pub` / `source.json`；再导出后记录仍 2 行、链头 2 行；`--offline` 退出 0） |
| 篡改一条被检出 | `test_tampered_record_is_detected_and_writes_refused`（改写第 2 条 → `record_hash` 不符；且 `mirror()` 拒绝在其后追加；CLI 退出 6） |
| 缺文件报错 | `test_missing_evidence_files_are_errors`（删 `heads.log` → 消息含「链头」；删 `records.log` → 消息含「records.log」；均退出 6） |
| 主库不可用走导出路径 | `test_pg_unavailable_concludes_from_export_only`（注入 `psycopg.OperationalError` → 退出 3、`pg_checked=false`、`head_sequence=2`；再 `--offline` → 退出 0） |
| CAS 比对判定 | `test_compare_cas_detects_gap_and_event_mismatch`（PG 游标超前 → 覆盖缺口；ref/hash/seq 不一致 → 三条问题；一致 → 空） |

## 5. 未覆盖与风险（必须与结论一起读）

1. **仍不是独立故障域**：导出目录同机同盘、无独立凭据/独立主机，`docs/design/部署与运维.md:503` 的判断不变。要闭合 D-05 §6.2 需要真正的 append-only 服务与调度器（dispatcher 短租约领取 outbox 后提交），本任务范围外。
2. **真实主库宕机未演练**：只验证了「连不上」的代码路径（真实不可达 DSN + 假 DB 工厂）。停 PG 实例、连接被中间层超时、半开连接等场景未跑。
3. **WORM 是「不覆盖」不是「不可删」**：普通身份仍可 `rm`/改文件；真正 WORM 需要文件系统/对象存储的保留策略。导出目录的权限分离与审计（谁读/谁删）未实现。
4. **链头账没有相互验签**：`heads.log` 每行只含 `sequence/record_hash/exported_at/source_dir`，没有对链头做签名；能防覆盖与回退，但不能防「整份目录被替换成另一条合法链」。缓解是 `source.json` 绑定 `source_dir` 与 `keys/` 留档，但强攻击者仍可整体替换。
5. **`--records` 的深比对受限于 PG 墓碑行**：墓碑表只存 `recovery_journal_ref/hash`，没有 sequence，因此墓碑侧只能比 `ref`/`hash`，比不了游标；`journal_sequence` 只在 outbox 侧有。
6. **并发导出**：有 `O_EXCL` 锁与 900s 陈旧锁，但没压测多进程同时 `export`；日志源侧的多实例并发写入是 `docs/impl/文档与实现差异.md:47` 已有的未闭合项，本实现不改变它。
7. **lint 未验证**：环境无 `ruff`（`No module named ruff`），新文件只做了 `compileall` 通过 + 测试通过，未跑仓库 lint/format 门禁。
8. **delta.sql 未改**：本轮不需要新列（只读消费既有 `journal_*` / `recovery_journal_*`）；若将来要把「导出副本已含到此游标」持久化到 PG，需要新增列/表，届时单独提。
