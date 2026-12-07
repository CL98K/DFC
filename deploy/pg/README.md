# PostgreSQL 连续WAL归档

本目录归档程序只解决单段WAL落盘与回读取证，不构成完整恢复集或通过记录。base backup、连续WAL/history、对象、密钥、catalog、独立journal、retention与故障域要求见[部署与运维](../../docs/design/部署与运维.md)。当前脚本与演练报告是实现材料，本轮未复跑。

## 监控专用最小权限身份（`dfc_monitor`）

`dfc_monitor_role.sql` 用于创建/收敛监控进程的专用登录身份，可重复执行（每次先 `REVOKE` 再按最小集合 `GRANT`）：

- 只允许 `CONNECT` 当前库、`USAGE` `public`；
- 只对 `dfc_dependency_status`、`dfc_component_status` 两张观测表有 `SELECT/INSERT/UPDATE`（`ON CONFLICT DO UPDATE ... RETURNING` 所需的最小集合）；
- 两张表各自的 `*_revision_seq` 仅授 `USAGE`；
- 无 `SUPERUSER`/`CREATEDB`/`CREATEROLE`/`REPLICATION`/`BYPASSRLS`，业务表无任何权限。

口令通过 `DFC_MONITOR_DB_PASSWORD` 或 psql `-v monitor_password=...` 传入，脚本本身不保存口令；monitor 的 DSN 放 `dfc-monitor.env`，不要用 `--dsn` 命令行。表重建（迁移）后需重跑本脚本恢复授权。

### 独立口令与 env 文件权限（生产口径）

`dfc_monitor` 必须使用**独立随机口令**，不得复用 `postgres` 超级用户口令。生成与落盘步骤（示例，口令不写入仓库、不写入命令历史以外的任何文件）：

```powershell
# 1) 生成 URL 安全口令（只含 [A-Za-z0-9_-]，可直接放进 DSN）
python -c "import secrets; print(secrets.token_urlsafe(32))"

# 2) 用该口令创建/收敛角色（脚本会 ALTER ROLE ... PASSWORD）
$env:DFC_MONITOR_DB_PASSWORD = '<上一步生成的口令>'
psql -h 127.0.0.1 -U postgres -d dfc -v ON_ERROR_STOP=1 -f deploy/pg/dfc_monitor_role.sql

# 3) 写入系统目录的 monitor env（仓库内只保留 .env 模板）
DFC_DB_DSN=postgresql://dfc_monitor:<同一口令>@127.0.0.1:5432/dfc
```

- **Linux**：`/etc/dfc/dfc-monitor.env` 属主 `root:dfc`、权限 `0640`；服务账号只读。`install -o root -g dfc -m 0640 ...`。
- **Windows**：`C:\ProgramData\dfc\etc\dfc-monitor.env` 只授权服务账号与 `SYSTEM`/`Administrators`，移除继承的普通用户读权限（例如 `icacls <file> /inheritance:r /grant:r "SYSTEM:(R)" "Administrators:(R)" "<服务账号>:(R)"`）。
- 轮换口令：重新执行第 2、3 步并重启 monitor；旧口令在 `ALTER ROLE` 后立即失效。`--dsn` 只用于兼容，口令会出现在进程参数中，生产不得使用。
- 本机 2026-12-03 的部署由 a24-startup 以独立随机口令执行（脚本不保存口令）；之后重跑脚本会改写角色口令，必须同步更新 `dfc-monitor.env` 并重启 monitor，否则监控会因认证失败停报。

## 程序与配置边界

程序接收源WAL绝对路径、WAL文件名及目标目录；目录可由第三参数或DFC_PG_ARCHIVE_DIR提供，无目标拒绝。预期成功语义为同名同内容幂等、同名异内容失败、不覆盖发布、完整持久化后从目标回读核SHA-256及长度；目标FS/OS能力和真实故障测试仍须验证，不凭脚本存在称达标。

配置由DBA受控管理，不能由DFC页面、普通启动或readiness GET写PG参数、reload/restart或恢复。EXACT25不增归档键。目标目录必须独立故障域，同机另一盘不等价。包装器和Python由PG OS账户受控执行，不包含秘密或任意用户输入。

archive_mode的变更需要受控重启；archive_command/archive_timeout通常可reload，须按冻结PG版本查询context及pending_restart，reload成功不证明全部生效。command/library互斥、失败重试、积压/磁盘预算、无覆盖与持久回读均须另测。

## 只读取证

以下仅供授权DBA本地观察，示例本轮未执行；原始command及目录不直接作为页面安全DTO返回。

```sql
SHOW archive_mode;
SHOW archive_command;
SHOW archive_timeout;
SELECT name, context, pending_restart FROM pg_settings
WHERE name IN ('archive_mode', 'archive_command', 'archive_timeout');
SELECT last_archived_wal, last_archived_time, archived_count, failed_count,
       last_failed_wal, last_failed_time FROM pg_stat_archiver;
```

主动执行pg_switch_wal会写入并切段，不是只读探针；仅另行授权的隔离/运维窗口可测试，本轮未运行。须核切段、排队、传输、回读全预算及失败积压，单看archived_count增长不证明完整恢复链。

## 安全页面与恢复证明

页面只允许授权、非敏感、白名单只读观察；现有pg_archive实现不自动批准原始archive_command、target_dir或命令正则脱敏策略，不导出任意路径。PG配置仍由DBA部署源控制。

archive_timeout只是切段条件，不是RPO保证；低业务量也可能增加完整WAL段存储预算。生产基线为 **PostgreSQL 19**（用户 2026-12-07 确认实际部署即 19.0）；17.12 兼容性已按 `deploy/evidence/task27-pg17-compat.txt` 在 WSL 隔离实例验证，不再作为生产门槛。不同版本/平台的报告不能互相代替，手工回填pg_wal不证明restore_command自动取回合格。完整链、独立故障域、TLS验证及端到端RPO/RTO仍按[差异文档](../../docs/impl/文档与实现差异.md)保留缺口，不自动清理归档实物。

## Windows / PG19 的 restore_command 可用写法（2026-12-03 实测）

- 反斜杠路径会被 PG 调 cmd 时吞掉（`D:\dfc` 变成 `D:dfc`，`\r` 被当转义），报 `'D:dfc...' is not recognized...`；**必须正斜杠或双反斜杠**，整串单引号，路径不含空格。
- 推荐链：`restore_command = '<批处理> %f %p'`，批处理只记调用并转交 `deploy/pg/restore_wal.py %f %p <归档目录>`（python 入口不依赖 cmd 内建语法）。
- 演练副本可设 `fsync=off` 跳过「syncing data directory」全量扫描（637,280 文件约 18 min）；**生产不得关**。
- 完整演练证据见 `deploy/evidence/task39-restore-drill-20261203.txt`（PITR 到 22:42:02、promote、98 表，未手工回填）。
