# 实机验收记录（realm，2026-12-05 21:05–21:30）

对应 `deploy/evidence/real-machine-checklist.md`。本轮授权范围：本机 Windows + 本仓库 dev 环境；
不碰 5432 服务实例、不改 `%ProgramData%\DFC\config.toml`、不 kill 其他并行测试进程、不断网。
执行方式：自建 **5434 隔离实例**（initdb 新建，PG 19.0，`D:/dfc-evidence/pg/data`），验收结束整体删除。

## 结论一览

| # | 台账 | 结论 | 证据 |
| --- | --- | --- | --- |
| 1 | 17 审计独立故障域 | **通过**：只读导出目录 → exit 2（EXIT_CONFIG）且原因明确；离线验链在只读目录仍 exit 0 | `task01-audit-fault-domain.txt` |
| 2 | 25 WAL 迁出与保留窗 | **通过**：archive_mode=on，`pg_stat_archiver` archived=1 failed=0，WAL 段落到独立目录 | `task02-wal-archive.txt` |
| 3 | 27 PG 基线 | **通过（版本前提不符）**：建库→门禁→备份/恢复三阶段全绿；但本机是 PG 19.0，清单要 17.x | `task03-pg-baseline.txt` |
| 4 | 29 basebackup + 时间线 | **通过**：源与恢复实例 TimeLineID=1、sysid 7715806863197852576、检查点一致 | `task04-basebackup-timeline.txt` |
| 5 | 30 WSL 172.21.208.1:5432 | **支持（保留拓扑）**：WSL 内经 172.21.208.1 SCRAM 认证成功；服务端看到的对端是 127.0.0.1 | `task05-wsl-topology.txt` |
| 6 | 34 生产旧键历史图 | 未执行：无 `dfc.cli.doctor`，无生产库 | `task06-12-not-run.txt` |
| 7 | 35 WinRM/WinSW | 未执行：无 DFC 节点 install.ps1，无 `dfc node list` | 同上 |
| 8 | 36 八类故障 | 未执行：无 `scripts/fault_inject.py` | 同上 |
| 9 | 37 失联时序 | 未执行：授权边界排除断网 | 同上 |
| 10 | 38 隔离 worker | 未执行：worker 无 `--isolation`，无 `dfc flow` | 同上 |
| 11 | 41 a24 四项 | 未执行（分项判定）：report TLS **不支持**（无配置键）、NATS 受管身份**未执行**（无 WinSW 制品）、64MiB/14d **通过（离线部分：常量齐全 + 50 项单测绿）**、控制服务退出**未执行**（需运行服务） | `task11-a24-four-items.txt` |
| 12 | 39 真实分源采集 | 未执行：无 `dfc node logs`，本轮未起真实节点 | `task06-12-not-run.txt` |

## 本轮发现（影响实现的）

1. **深校验在纯净库上必失败**：`schema.verify_schema(dsn, deep=True)` →
   `列 NOT NULL 不符：dfc_maintenance_window.id 期望 False 实际 True`，diff_count=1。
   根因 `dfc/store/schema/delta.sql:2065` `id text PRIMARY KEY`（PK 隐含 NOT NULL）与 manifest 投影口径不一致。
   启动门禁用浅校验（通过），所以不阻塞启动；但 deep 校验对任何新建库都不可用 —— 建议
   manifest 投影把主键列按 NOT NULL 处理，或在 delta.sql 显式写 `NOT NULL`。
2. **清单命令与 CLI 布局不符**（#6/#7/#10/#12）：`dfc doctor`、`dfc node`、`dfc flow`、
   `--isolation` 在 `dfc/cli/` 里都找不到（实际模块：`node_agent`、`worker --plan`、`reporter`）。
   这是清单偏差，不是实现失败；建议重写这几行命令后再排一轮。
3. **隔离实例必须 `DFC_ENV=dev`**：不带时备份/CLI 因 `dsn_policy` 强制 TLS 直接拒启
   （`sslmode=未设置 需要升级到 verify-full`）。属预期行为，但会让「照着 README 起隔离库」的人卡住。
4. **WSL 侧无 psql**，清单里的 `psql "host=172.21.208.1 ..."` 无法字面执行；本轮用 stdlib 写的
   最小 PG 客户端（SCRAM-SHA-256 + 任意 SQL）复现，脚本 `D:/dfc-evidence/wsl_pg_check.py` 可复跑。
5. **台账 41（a24）里有两项是「未实现」而不是「未验证」**：`dfc/config.py` 没有 report TLS 配置键；
   `deploy/nats/install.ps1:7` 明说「不注册服务」，`deploy/winsw/` 只有 `node-service.xml`，没有 NATS 受管服务。
   另两项不同：64 MiB/14d 保留窗有完整实现（`dfc/services/system/service_log.py:112 SOURCE_QUOTA_BYTES`、
   `:114 GLOBAL_QUOTA_BYTES`、`:118 RETENTION_SECONDS = 14*24*3600`，50 项单测绿），只是缺实机造量；
   控制服务退出需运行服务。建议台账按此分档改写。

## 未覆盖（限制）

- PG 17.x 基线（本机只有 19.0）；`deploy/pg/README.md:65` 明说两者不能互替。
- WAL 保留窗策略、PITR、异机恢复；归档命令只用 `copy` 到本地目录，未接对象存储。
- 备份产物不含密钥环（`DFC_SECRET_KEY` 未设置，drill 里 `keyring.configured=false`），
  即「恢复后需 operator 提供同一把密钥」这一条本轮没有实测。
- #6–#12 十项里只做了 #1–#5；其余按上表原因未执行。

## 清理

- 5434 实例：`pg_ctl stop -m fast`，并删除 `D:/dfc-evidence/pg`（含 dfc 与 dfc_drill_* 库）→ 端口 5434 无监听。
- 5435 恢复实例：已 `pg_ctl stop -m fast`，`D:/dfc-evidence/restore` 删除。
- 审计目录只读 ACL：`icacls ... /remove:d black` 已恢复（deny 计数 0）。
- 未注册任何计划任务；未改 `%ProgramData%\DFC\config.toml`；未在 5432 上建库/建表。
