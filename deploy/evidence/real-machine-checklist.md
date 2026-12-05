# 需实机执行的验收清单（授权后逐项跑）

> 生成：2026-12-05。对应 `docs/impl/文档与实现差异.md` §3 中无法在隔离/测试库完成的条目。每项跑完把命令与输出片段追加到本文件末尾的「执行记录」，并落独立证据文件 `deploy/evidence/taskN-*.txt`。

## 授权边界

- 只在本机 Windows + 本仓库 dev 环境执行；不触碰生产库、不改 `%ProgramData%\DFC\config.toml`、不留驻计划任务（跑完删除或恢复原状）。
- 会临时：注册/删除一个 Windows 计划任务、起一个隔离 PG 库并 DROP、kill 若干 DFC 子进程、短时中断本机 DFC 服务（≤2 分钟）。
- 任何一项失败即停该项、记录原始输出，不重试猜测。

## 清单

| # | 台账条目 | 做什么 | 命令/步骤 | 判定 |
| --- | --- | --- | --- | --- |
| 1 | 17 审计独立故障域部署 | 把审计目录指到独立卷/路径并验证不可写即停 | `dfc audit verify --dir <独立路径>`；再 chmod 只读后重跑 | 只读时非零退出 + 明确错误码 |
| 2 | 25 WAL 迁出与保留窗 | `archive_mode=on`、独立归档目录、`pg_stat_archiver` 计数 | `psql -c "ALTER SYSTEM SET archive_mode=on"` + `select * from pg_stat_archiver` | archived_count 递增、failed=0 |
| 3 | 27 PG 17.x 基线 | 起 PG 17 隔离实例，建库→门禁→恢复 | `initdb`/`pg_ctl` 于临时目录，`dfc db init` + `dfc backup restore` | 三阶段全绿 |
| 4 | 29 basebackup + 时间线 | `pg_basebackup` + `pg_controldata` 时间线 | `pg_basebackup -D <dir> -Ft -z`；`pg_controldata <dir>` | 恢复后时间线一致 |
| 5 | 30 WSL 172.21.208.1:5432 | 复测连通与认证方式 | `psql "host=172.21.208.1 port=5432 ..."` | 连上则保留拓扑，否则记录为不支持 |
| 6 | 34 生产旧键历史图 | 旧键诊断查询，历史图应零命中 | `dfc doctor legacy-keys --dsn <prod>`（只读） | 零命中 |
| 7 | 35 WinRM/WinSW | 真机 install/uninstall 节点 | `install.ps1 -Mode install`；`dfc node list` | supported/available 翻真 |
| 8 | 36 八类故障 | 按 `scripts/fault_inject.py` 逐类注入 | `python scripts/fault_inject.py --scenario <八类>` | 每类一份证据，恢复后健康 |
| 9 | 37 失联时序 | 断网/恢复，断言 `node.offline` 只一次 | `netsh interface set interface ... disabled` 后恢复 | 事件一次、原因码正确 |
| 10 | 38 隔离 worker 派工 | 隔离身份起 worker，跑一次 stage 派工 | `dfc worker --isolation` + `dfc flow run <id>` | 隔离生效、越权拒绝路径出现 |
| 11 | 41 a24 四项 | report TLS、NATS 进程身份、64MiB/14d 保留、控制服务退出 | 逐项按 `deploy/a24-startup.md` | 四项各一份证据 |
| 12 | 39 真实分源采集 | 真 worker 产生 runtime-log，核对分源 | `dfc node logs --source node:<id>:<component>` | 分源正确 |

## 执行记录

2026-12-05 21:05–21:30，realm。隔离实例：initdb 新建 PG 19.0 @5434（`D:/dfc-evidence/pg/data`），
不碰 5432、不改 `%ProgramData%\DFC\config.toml`、不断网、不 kill 他人测试进程。执行完实例与临时库整体删除。

| 时间 | 条目 | 命令 | 结果 | 证据 |
| --- | --- | --- | --- | --- |
| 21:05–21:09 | #1 审计独立故障域 | `python -m dfc.cli.audit export/verify --export-dir D:/dfc-evidence/audit/worm --offline` + `icacls /deny (WD,AD)` | 可写：exit 0（appended=2 records=2）；只读：export **exit 2**（`WORM 目录不可写 [Errno 13]`），`verify --offline` 仍 exit 0 | `task01-audit-fault-domain.txt` |
| 21:10–21:14 | #3 PG 基线（建库→门禁→恢复） | `initdb` + `pg_ctl -o "-p 5434"` + `schema.apply_schema` + `verify_schema` + `python -m dfc.cli.backup --once --drill` | 三阶段全绿：apply=`initialized`（manifest dbeb55bf84d5）、浅校验 ok、备份 succeeded（108 表）、drill `verified_ok=true` rto=2s。**版本不符**：本机 PG 19.0，清单要 17.x。另发现 `verify_schema(deep=True)` 在纯净库必报 `dfc_maintenance_window.id NOT NULL` 不一致 | `task03-pg-baseline.txt` |
| 21:14–21:17 | #4 basebackup + 时间线 | `pg_basebackup -Ft -z -X stream`；`pg_controldata`；解包后 5435 起恢复实例 | 时间线一致：源/恢复均 TimeLineID=1，sysid 7715806863197852576，检查点 0/04000080 | `task04-basebackup-timeline.txt` |
| 21:17–21:18 | #2 WAL 迁出 | `ALTER SYSTEM SET archive_mode/archive_command/archive_timeout` + 重启 + `pg_switch_wal()` | `archived=1 failed=0`，WAL 段落到 `D:/dfc-evidence/archive/`（收尾再归档第 2 段） | `task02-wal-archive.txt` |
| 21:18–21:24 | #5 WSL 172.21.208.1:5432 | WSL 内无 psql → `python3 wsl_pg_check.py 172.21.208.1 5432`（SCRAM-SHA-256） | **支持**：认证成功并 `select 1`=1；服务端看到对端 127.0.0.1（NAT hairpin）；WSL 内 127.0.0.1:5432 被拒 | `task05-wsl-topology.txt` |
| 21:25–21:35 | #11 a24 四项；#6/#7/#8/#9/#10/#12 | 只读核查 + `pytest tests/unit/test_service_log_{spool,capacity_alert}.py` | 实体均**未执行**。a24 分项：report TLS **不支持**（`dfc/config.py` 无该配置键）、NATS 受管身份无 WinSW 制品、64MiB/14d **离线通过**（`service_log.py:112/114/118` + 50 项单测绿）、控制服务退出需运行服务。#6–#12：`dfc.cli` 无 doctor/node/flow 模块、worker 无 `--isolation`、无 `scripts/fault_inject.py`、断网超授权 | `task11-a24-four-items.txt`、`task06-12-not-run.txt` |

清理：`pg_ctl stop` → 删除 `D:/dfc-evidence/{pg,basebackup,restore,backup-staging}`、审计只读 ACL `icacls /remove:d black`（deny=0）；5434/5435 无残留监听；未建计划任务。
完整记录与限制见 `docs/impl/subagents/real-machine.md`。
