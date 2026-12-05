# 月度演练脚本与证据模板

> 任务：`task-138`——对应差异台账 `docs/impl/文档与实现差异.md:128`（§3.5 第 26 条）「每月完整演练未自动化，逐次人工授权」，证据行点名 `dfc/cli/backup.py:795-830` 的 `run_drill` 只建隔离库。
> 执行人：子代理 `drill`；工作目录 `C:\Users\black\Desktop\WorkerSpace\DFC`。
> 边界遵守：只改 `dfc/services/system/drill.py`（新增）、`dfc/cli/backup.py`（仅 drill 路径）、`deploy/evidence/drill-template.md`（新增）、`tests/unit/test_drill_plan.py`（新增）与本报告；**未碰** `dfc/config.py`、`dfc/alerts.py`、`dfc/services/system/wal_continuity.py`、`docs/design/**` 与差异台账；未跑全量集成；未执行任何 git 命令；未用 venv。
> 与 `task-137` 的并发：`dfc/cli/backup.py` 同时被 137 改（WAL 证据、`verify_restore_wal` 闸门）。137 的闸门已在原 `run_drill` 里，本次**保留**它并搬进 `_LiveDrillRunner._step_create_db` 的第一步（不连续则连隔离库都不建），未删除 137 的任何代码。

## 0. 一句话结论

`dfc-backup drill` 现在是**真编排**而非「建个隔离库试试」：六步（建库 → 还原 → 迁移 → 冒烟 → 埋点 → 清理）由 `dfc/services/system/drill.py` 统一编排，`dfc/cli/backup.py:1477 run_drill` 退化为「建执行器 + 写台账 + 发事件」的薄壳，旧调用方（`--drill` 服务循环、集成测试）签名与行为不变；CLI 侧新增三档授权：`--dry-run`（只出计划，不连库）/ `--plan`（月度人工清单，不连库）/ `--authorized`（真执行，逐次授权），不给 `--authorized` 一律拒绝（退出码 2），并把「授权执行」的证据落到 `deploy/evidence/drill-<yyyymmdd-HHMMSS>.json`，模板见 `deploy/evidence/drill-template.md`。

**本机真机演练已执行并留证**（本机 dev PG 上的测试库，不是独立故障域）：`verified_ok=true`、9 张核心表行数一致、`dfc_role_module 51 行 = 3 个角色 × 17`、`rto_seconds=11`、隔离库已 DROP，证据 `deploy/evidence/drill-20261205-200525.json`。**§5 的 WAL 迁出方案未在真机执行**，只是操作步骤草稿。

## 1. 交付物与验证状态

| # | 交付物 | 位置 | 状态 |
| --- | --- | --- | --- |
| 1 | 演练编排层（计划/六步/授权/证据） | `dfc/services/system/drill.py`（552 行，新增） | 已实现，真机通过 |
| 2 | CLI 委托 + 三档授权 + 证据落盘 | `dfc/cli/backup.py:1270`、`:1477`、`:2344-2545` | 已实现，真机通过 |
| 3 | 证据模板 | `deploy/evidence/drill-template.md`（新增） | 已写 |
| 4 | 单测 | `tests/unit/test_drill_plan.py`（新增，20 例） | 36 passed（含既有 `test_backup_drill.py`） |
| 5 | 本报告 | `docs/impl/subagents/drill.md` | 本文件 |

## 2. 设计与取舍

| 决定 | 取舍理由 |
| --- | --- |
| 编排层放 `dfc/services/system/drill.py`，CLI 只做适配 | 台账、事件、连接池都在 CLI 层，而「步骤顺序 / 失败中止 / 清理必跑 / 证据格式」是可被测的纯逻辑；放服务层才能不连库单测 |
| 步骤集合固定为六步、`cleanup` 强制存在 | 演练最容易出的错是「失败后留下 `_drill_` 垃圾库」；`build_plan` 缺 `cleanup` 直接 `ValueError`，`execute` 在失败中止后仍执行 cleanup |
| `authorized=False` 与 `--dry-run` 共用一条渲染路径 | 「未授权只出计划」必须是**同一条**代码路径，否则计划视图会和真执行漂移；`execute` 未授权时根本不调 runner、不写文件 |
| `run_drill`（Python 函数）默认执行，CLI 默认拒绝 | 集成测试 `tests/integration/test_backup.py:532` 直接调 `run_drill(...)` 且断言 `verified_ok is True`；把授权门槛放在 CLI 层（人不加 `--authorized` 就退出 2），既保住测试契约，又满足「逐次人工授权」 |
| 授权传播两条通道 | CLI `--authorized` 显式传 `authorized=True`；服务层另认 `DFC_DRILL_AUTHORIZED=1`，便于计划任务/容器里表达授权，两者语义一致但 CLI 优先 |
| 证据 JSON 由 `execute` 自己写，`evidence_path` 先写后落盘 | 证据文件里若 `evidence_path` 为 null，事后无法从文件反查它落在哪；已修为「先填自身路径再原子落盘」 |
| 台账仍走 `ledger.record_drill` + `backup_drill` 事件 | 旧路径的审计字段（`run_id/planned_at/started_at/finished_at/verified_ok/verification_detail/restored_tables/rpo_seconds/rto_seconds/approved_by`）一个不少，`detail()` 复刻旧成功文案以保住既有断言 |
| 错误码沿用旧闭集 | `artifact_missing` / `drill_restore_failed` / `drill_verify_failed` / `drill_migrate_failed` 与原实现一致，运维脚本与文档不必改 |

## 3. 代码改动

### 3.1 `dfc/services/system/drill.py`（新增，552 行）

| 位置 | 内容 |
| --- | --- |
| `:51` `AUTHORIZED_ENV = "DFC_DRILL_AUTHORIZED"` | 环境授权开关（只认 `1/true/yes/on/y/t`） |
| `:53` `EVIDENCE_DIR_ENV = "DFC_DRILL_EVIDENCE_DIR"` | 证据目录覆盖，默认 `config.BASE_DIR/deploy/evidence` |
| `:56` `PROTECTS` | 结论里必须原样出现的覆盖范围：`postgresql-only（不含对象存储/异地副本/连续 WAL/密钥本体）` |
| `:61` `STEP_ORDER` / `:70` `CLEANUP_STEP` / `:91` `STEP_CATALOG: dict[str, DrillStep]` | 六步名字、标题、动作、证据提示；`step(name)` 取定义，未知名字抛 `ValueError` |
| `:143` `class DrillPlan` | `drill_db/source_db/artifact/staging/operator/endpoint/app_version/created_at/steps`，`to_dict()` 带 `protects` |
| `:173` `default_drill_db(source_db, *, now=None)` | `<db>_drill_<yyyymmddHHMMSS>`，UTC 14 位，与旧实现同格式（旧名字的库能被识别） |
| `:191` `build_plan(..., steps=None)` | 缺 `cleanup` 抛 `ValueError("计划必须包含 cleanup 步骤：演练不允许留下隔离库")`；未知步骤名同样拒绝 |
| `:234` `authorized_from_env` / `:240` `describe_error` / `:469` `describe_failure` | 授权真值表；异常→`code: detail`；报告→首个失败步骤的错误原文（无失败则 `aborted_at`，再否则空串） |
| `:249` `default_evidence_dir()` | 环境变量优先，否则 `config.BASE_DIR/deploy/evidence` |
| `:272` `class FunctionRunner` | 测试/嵌入用的 handler 执行器，记录 `self.calls`，缺 handler 抛 `KeyError`（不静默跳过） |
| `:332` `async execute(plan, runner, *, authorized=None, evidence_dir=None, write_evidence=True, now=None, clock=time.monotonic)` | 未授权 → `ok=None/executed=False/dry_run=True` 的计划视图；授权 → 逐步执行、失败中止、cleanup 必跑、写证据 JSON、返回含 `steps/aborted_at/duration_s/evidence_path/conclusion` 的报告 |
| `:482` `render_report_markdown(report)` | 计划视图与执行报告共用的人读渲染（表格化六步 + 结论 + 覆盖范围） |

### 3.2 `dfc/cli/backup.py`

| 位置 | 内容 |
| --- | --- |
| `:1270` `class _LiveDrillRunner` | 六步的真实执行器：`_step_create_db`（产物存在性 → `verify_restore_wal`（137 的闸门）→ 源库 schema 摘要/行数 → 建库）、`_step_restore`（`pg_restore --no-password -d <隔离库>`，rc≠0 或 stderr 含 `error:` 即失败）、`_step_migrate`（`asyncio.to_thread(db_schema.apply_schema, ...)`）、`_step_smoke`（逐表行数 + schema 摘要比对，差异进 `BackupFailure("drill_verify_failed", ...)`）、`_step_metrics`（`dfc_role_module` 行数 = 角色数 × 17 + `dfc_node` 密文可解性抽查，不落明文）、`_step_cleanup`（`DROP DATABASE`，未建库则如实记 `dropped=false`）；`detail(report)` 复刻旧成功文案 |
| `:1477` `async def run_drill(db, *, run, staging, pq_bin, dsn, owner, approved_by=None, write_evidence=True)` | 薄壳：`dsn_fields` → `default_drill_db` → 建 runner → `build_plan` → `execute(authorized=True)` → `runner.detail / describe_failure` → `ledger.record_drill` → `_emit("backup_drill", ...)` → 返回台账行。签名只**新增**一个带默认值的关键字参数，旧调用不变 |
| `:2344` `_drill_parser()` | 保留 `--plan/--catalog-dir/--target-db/--operator/--restore-root/--source-db/--last-drill-at/--out/--json`，**新增** `--dry-run`、`--authorized`、`--drill-db`、`--artifact`、`--staging-dir`、`--run-id`、`--pq-bin` 与 `common.add_dsn_args`（`--dsn`/`--log-level`） |
| `:2388` `DRILL_AUTH_HINT` / `:2394` `_drill_offline_source` / `:2406` `_drill_plan_only` / `:2439` `_drill_execute` / `:2513` `drill_main` | 三档派发：`--plan` 走原 `backup_schedule.drill_plan`（不连库）；`--dry-run` 只出计划（`dump` 解析 DSN，不建池）；无 `--authorized` → stderr 打授权提示、退出码 `common.EXIT_CONFIG`（=2，与旧「不加参数就退出 2」一致）；`--authorized` → `resolve_dsn` + `resolve_pq_bin` + `open_database(role=LEASE_ROLE)`，`--run-id` 从 `ledger.list_runs(limit=200, state="succeeded")` 里找，否则 `ledger.latest_success(handle)`，`finally` 关池，返回 `EXIT_OK`/`EXIT_VERIFY_FAILED`(6) |

CLI 的 `--drill` 服务循环（`_serve`）调用点未改：仍是 `await run_drill(..., approved_by=args.approved_by)`，因此计划任务里勾了 `--drill` 的部署行为与之前一致（含证据落盘）。

## 4. 验证

### 4.1 本机真机演练（已执行）

前置：本机 `D:/LenovoSoftstore/pgsql/bin` 的 PG，测试库 `dfc_test_t138`（`apply_schema` → `initialized`）。本机无 TLS 根证书，按 `dfc/store/dsn_policy.py` 的豁免开关 `DFC_PG_REQUIRE_TLS=0` 联调；**生产必须 `sslmode=verify-full` + `sslrootcert`**。

```bash
# 1) 先造一次成功备份（不带 --drill）
DFC_PG_REQUIRE_TLS=0 python -m dfc.cli.backup --once --json \
  --dsn postgresql://postgres:111111@127.0.0.1:5432/dfc_test_t138 --staging-dir data/backup/t138
# 2) 授权演练
DFC_PG_REQUIRE_TLS=0 python -m dfc.cli.backup drill --authorized \
  --dsn postgresql://postgres:111111@127.0.0.1:5432/dfc_test_t138 \
  --staging-dir data/backup/t138 --operator tester
```

实测（原样摘录，交付证据取 20:05:25 那次）：

| 观测 | 值 |
| --- | --- |
| 退出码 | `0` |
| 事件 | `backup_drill drill_id=drl_2062c25c1d0b run_id=bkp_bd27b54d1fac verified_ok=true restored_tables=9 rto_seconds=11` |
| 台账 `verification_detail` | `隔离库 dfc_test_t138_drill_20261205120525 恢复成功：9 张核心表行数与源库一致，schema 摘要 dbeb55bf84d5 与期望一致，dfc_role_module 51 行 = 3 个角色 × 17，dfc_node 无带密文的节点，密文可解性未抽查；未覆盖对象存储/异地副本；密钥本身不在备份里（只记指纹），恢复时需 operator 提供同一把 DFC_SECRET_KEY；WAL 证据未校验（no_evidence）：记录里没有 WAL 证据（旧备份记录），跳过连续性校验，恢复点只到 dump 时刻` |
| 证据文件 | `deploy/evidence/drill-20261205-200525.json`（`evidence_path` 指向自身） |
| 报告字段 | `ok=true executed=true authorized=true dry_run=false`、`duration_s=11.269`、`rto_seconds=11`、`rpo_seconds=907`（最近一次成功备份的年龄）、六步全 `ok` |
| 步骤耗时 | create_db 1.336 / restore 3.027 / migrate 0.309 / smoke 0.337 / metrics 0.192 / cleanup 6.067（清理 6 秒是因为 `DROP DATABASE` 前先 `pg_terminate_backend` 等连接退出） |
| 步骤证据要点 | create_db：`artifact_bytes=521484`、`expected_checksum=dbeb55bf84d5…`、`wal={ok:true,skipped:true,reason:"no_evidence"}`；restore：`pg_restore_rc=0`、`stderr=""`；migrate：`schema_state=ready`（happy path 零 DDL）；smoke：`row_diffs=[]`、`schema_checksum` 与期望一致、`schema_version=1`；metrics：`grants=51 roles=3 expected_grants=51`、`keyring.configured=false`、`cipher={ok:null,checked:false}`；cleanup：`dropped=true` |
| 隔离库清理 | `dfc_test_t138_drill_20261205120525` 已 DROP（证据里 `dropped=true`，事后 `\l` 无残留） |

同一环境上还跑过两次：`drill-20261205-194620.json`（修 `evidence_path` 之前，字段为 null）与 `drill-20261205-194950.json`（pytest 集成用例 `test_real_pg_dump_and_restore_drill` 触发，staging 在 pytest 临时目录、WAL 证据 `skipped=false` 且区间 `14/466631E8 → 14/477DFA50`）。后者说明**测试也会往 `deploy/evidence/` 落证据**：这是有意的（证据跟着每次真演练走），代价是证据目录会混入测试产物，评审时按 `source_db` / `artifact` 区分。


未授权与离线路径（均已执行）：

| 命令 | 结果 |
| --- | --- |
| `drill --dry-run --source-db dfc_demo --operator ops-a` | 退出 0；Markdown 计划，六步 `planned`，结论「未授权（authorized=false / DFC_DRILL_AUTHORIZED 未置真）：仅输出计划，未连接数据库、未执行任何步骤。」 |
| `drill`（无参数） | 退出 2；stderr `DRILL_AUTH_HINT` |
| `drill --plan --json`（未配 catalog） | 退出 0；`{"ok": false, "error": "未配置备份 catalog：请给 --catalog-dir 或设置 DFC_BACKUP_CATALOG_DIR"}`（既有语义） |

### 4.2 测试

| 命令 | 结果 |
| --- | --- |
| `python -m pytest tests/unit/test_drill_plan.py tests/unit/test_backup_drill.py -q` | 36 passed |
| `python -m pytest tests/unit -q`（整包回归，含他人并发改动） | 退出码 `0`：3921 个用例中 3880 passed / 41 skipped，进度标记无 `F`/`E` |
| `DFC_PG_REQUIRE_TLS=0 DFC_PGPW=111111 DFC_TEST_DB=dfc_test_t138 python -m pytest tests/integration/test_backup.py -q -x`（命中 `test_real_pg_dump_and_restore_drill`） | 1 passed —— 证明 `run_drill` 签名兼容、默认执行、`verified_ok/restored_tables/approved_by/"恢复成功"/隔离库已 DROP` 全部满足 |

新单测覆盖：六步顺序与 `to_dict()["protects"]`、`default_drill_db` 时间戳、缺 `cleanup` 抛错、`authorized_from_env` 真值表、未授权不调 runner 且不写文件、授权 happy path 写证据且文件内 `evidence_path` 等于自身路径、失败中止后续但 cleanup 仍执行（`calls == ["create_db", "restore", "cleanup"]`、`aborted_at == "restore"`、失败行 `error == "RuntimeError: pg_restore 挂了"`、被跳过行 `error == "已在 restore 中止"`，且这两个字段都落进证据 JSON）、`write_evidence=False` 不落盘、`describe_failure` 取首个失败步骤、`render_report_markdown` 含六步与 `postgresql-only`、`_drill_parser` 接受 `--dry-run/--authorized`、`drill_main([])` 返回 `EXIT_CONFIG`、`drill --dry-run` 不触库（monkeypatch `common.open_database` 抛错）仍能出计划、缺 `--source-db` 返回 `EXIT_CONFIG`。

### 4.3 未执行（诚实声明）

- **未在真机执行的部分**：独立故障域/异地实例上的演练、生产库演练、Windows 计划任务的月度自动触发、SQL Server 与对象存储的保护对象（本仓库当前 `PROTECTS` 只有 PG）、30 天滚动窗口与 RPO≤900s 的整体达标验证。
- **演练本身不是「验收通过」**：它证明「备份产物能还原到一个能用的库、行数与结构一致、权限目录完整、清理干净」，不证明 §6.4 的门禁链（fence 旧主 / PITR + 独立 journal head / 重放 tombstone / 逐 execution 对账 / 接流量）成立。
- 本机演练用的是 `DFC_PG_REQUIRE_TLS=0`，与生产 TLS 要求不同，不能替代生产演练。

## 5. §3.5 第 25 条：WAL 迁出与归档可核对（操作步骤草稿）

> **未在真机执行。** 以下是按台账证据（`D:/pgwal` 与 PG 同盘、`archive_command` 普通 `copy /Y`、`archive_timeout=300`；nodes K4：≈1.3 段/分 ≈31 GB/天，D: 余量 4.7 天）拟的步骤，供运维在演练窗口执行并回填证据。命令按 Windows + `D:/LenovoSoftstore/pgsql` 写，路径按现场替换。

| 步 | 动作 | 判定（做到什么算成功） | 回滚 |
| --- | --- | --- | --- |
| 0 | 记录基线：`du -sh D:/pgwal`、`SELECT * FROM pg_replication_slots;`（无 `active=false` 且 retain 大量 WAL 的槽）、`SHOW max_wal_size;`、`SHOW archive_mode; SHOW archive_command; SHOW archive_timeout;`、`SELECT archived_count, failed_count, last_archived_wal, last_archived_time FROM pg_stat_archiver;` | 四项配置与 archiver 计数入 `deploy/evidence/wal-migration-<date>.md` | — |
| 1 | 选独立物理盘（非 PG 数据盘，如 `E:`）建 `E:/pgarchive/wal`、`E:/pgarchive/pgwal`；ACL 只给 PG 服务账号 + 备份运维主体（`icacls` 记录到证据），**不要**给 `Everyone` | `icacls` 输出留档；两目录不同卷于 PGDATA | 删空目录 |
| 2 | 停库（`pg_ctl stop -m fast`），把 `D:/pgwal` 整体改名保留（`move D:/pgwal D:/pgwal.bak-<date>`），把 `E:/pgarchive/pgwal` 用目录联接挂回：`mklink /J D:/pgwal E:/pgarchive/pgwal`（或 `initdb -X` 重建方案） | 目录联接指向新盘且原内容已复制；`pg_controldata` 的 checkpoint LSN/timeline 与停机前一致 | `rmdir D:/pgwal`（删联接，不删目标）→ `move D:/pgwal.bak-<date> D:/pgwal` → 启动 |
| 3 | 起库，`SELECT pg_current_wal_lsn(), pg_walfile_name(pg_current_wal_lsn());` 与步 0 的 LSN 递增关系核对 | 新 WAL 段落在 `E:/pgarchive/pgwal`（`dir` 可见新 `0000…` 文件） | 回到步 2 回滚 |
| 4 | 改 `archive_command` 为**可判定成功**的写法（`copy /Y` 失败时返回码不可靠、且不幂等），例如 `powershell -NoProfile -Command "Copy-Item -LiteralPath '%p' -Destination 'E:/pgarchive/wal/%f' -Force; exit $LASTEXITCODE"`；保留旧段不动 | `ALTER SYSTEM SET archive_command = '...'` + `SELECT pg_reload_conf();`（`archive_command`/`archive_timeout` 可 reload，`archive_mode` 变更需重启） | `ALTER SYSTEM RESET archive_command; SELECT pg_reload_conf();` |
| 5 | 触发并核对归档：`SELECT pg_switch_wal();` 后连续 3 次 `SELECT archived_count, failed_count, last_archived_wal, last_archived_time, last_failed_wal, last_failed_time FROM pg_stat_archiver;` | `archived_count` 递增、`failed_count` 不增、`last_archived_wal` 为新段、目标目录出现同名文件 | 回步 4 回滚命令 |
| 6 | 失败注入（可选但建议）：临时把归档目录改名，`pg_switch_wal()`，确认 `failed_count` 增加且 PG 保留 WAL 不丢（`pg_wal` 增长），再恢复目录重试成功 | `failed_count` 先增后停、`last_archived_wal` 补上缺失段 | 恢复目录名 |
| 7 | 容量与告警：`DFC_PG_ARCHIVE_DIR=E:/pgarchive/wal`，接入 `ops.pg_archive_status(db, target_dir=...)`（返回 `quality=fresh|unknown` + `settings` + `archiver`）与 `host_budget` 域（`host_budget_exceeded` / `host_budget_hard_exceeded` / `host_budget_unobserved`） | 按日增 ≈31 GB、盘余量 4.7 天折算：**警告线取剩余 3 天（≈93 GB）**、**硬告警线取剩余 1.5 天（≈46 GB）**；`pg_archive_status` 采到 `quality=fresh` | 撤环境变量/阈值 |
| 8 | 连续性校验：用 `dfc/services/system/wal_continuity.py` 的 `evidence_from_manifest` / `verify_interval` 对迁移前后的段区间做核对，结论写进证据 | 无断段、timeline 未变（`verify_restore_wal` 不抛 `wal_discontinuous`） | — |
| 9 | 收尾：删 `D:/pgwal.bak-<date>`（确认新盘已跑满 24h 且归档正常后）、把步 0–8 的配置快照/计数/ACL/余量写进 `deploy/evidence/wal-migration-<date>.md` | 证据文件齐全；下一次月度演练的 create_db 步骤 `wal` 证据不再是 `skipped: no_evidence` | 保留备份目录直到确认 |

**必须写进结论的边界**：WAL 迁到同机另一块盘只解决「PG 数据盘写满」，**不等于异地副本**；整机/机房故障仍无恢复路径。要达成 `PROTECTS` 里的「异地副本」需要另做对象存储/异地同步，本任务不做。

## 6. 遗留与风险

| 项 | 说明 |
| --- | --- |
| 手动 drill 不争租约 | `--authorized` 直接开池执行，未走 `LEASE_ROLE` 的租约表；与正在跑的 `--drill` 服务并发时可能同时建两个隔离库（库名带秒级时间戳，撞名概率极低但非零）。约定：月度演练在维护窗口、停 `--drill` 服务后执行 |
| 证据文件会累积 | 每次授权执行都落一个 `drill-*.json`（约 6.5 KB）；月度演练一年 12 个可忽略，但若把 `--drill` 配成 900s 间隔会堆文件——计划任务里 `--drill` 不应带短间隔 |
| `--plan` 依赖 catalog | 未配 `DFC_BACKUP_CATALOG_DIR` 时 `--plan` 只报「未配置 catalog」（既有语义），不退化成本地扫描 |
| RTO 是下界 | `rto_seconds` 只测「隔离库恢复这一段」，不含产物取回、人工决策、业务切换 |
| 137 的 WAL 闸门只在有证据时生效 | 旧备份记录没有 `wal` 字段时 `skipped: no_evidence` 放行（已在本机证据里如实记录），不是校验通过；本机 `--once` 造的备份就不带 WAL 证据，只有服务循环收的备份才有 |
| 集成测试也会落证据 | `test_real_pg_dump_and_restore_drill` 直接调 `run_drill`（不传 `write_evidence`），因此每跑一次集成就在 `deploy/evidence/` 多一个 `drill-*.json`；按 `source_db`/`artifact` 区分测试产物与真演练 |

## 7. 复现

```bash
# 单测
PYTHONIOENCODING=utf-8 python -m pytest tests/unit/test_drill_plan.py tests/unit/test_backup_drill.py -q
# 真机演练（本机测试库）
DFC_PG_REQUIRE_TLS=0 python -m dfc.cli.backup drill --authorized \
  --dsn postgresql://postgres:111111@127.0.0.1:5432/dfc_test_t138 \
  --staging-dir data/backup/t138 --operator tester
# 只看计划
python -m dfc.cli.backup drill --dry-run --source-db dfc_demo
```

> 集成用例 `test_real_pg_dump_and_restore_drill` 的 fixture 会 `apply_schema(rebuild=True)` 重建测试库，因此手工演练写的台账行会被下一次集成测试清掉；证据 JSON 与 `deploy/evidence/` 里的文件不受影响。
