# Windows 备份/保留周期执行（任务定义生成 + 注册窗口）

`docs/design/部署与运维.md` §6.1:483 要求 Windows 侧的周期备份**只**由 Windows 任务计划程序驱动：
独立受限 OS 主体、固定入口（发行包、hash 可核验）、禁并行重入、秘密不进 argv/任务 XML/日志/台账、
绝不自动附带 `--drill`。本目录不提供注册脚本——本文件只说明如何**生成**定义，以及在授权窗口里**由人**
注册和核对。

本仓库当前状态：定义生成器、守护、保留提醒、演练清单均已实现并有测试；**任务未在本机注册**，
`schtasks /Create` 那一步从没跑过。

## 1. 生成任务定义（不注册）

```bat
py -3 -m dfc.cli.backup schedule --print ^
  --repo C:\dfc\dist ^
  --env-file C:\ProgramData\dfc\etc\dfc-backup.env ^
  --receipt-dir C:\ProgramData\dfc\backup\receipts
```

- `--print` 打印到 stdout（两份：`dfc-backup-backup`、`dfc-backup-retention`），不写盘、不注册。
- `--out <目录|文件.xml>` 落盘；`--out` 指向 `.xml` 时只能生成一份（用 `--task backup` 选一份）。
- 常用覆盖：`--user DFC\dfc-backup`、`--logon-type Password|S4U|InteractiveToken|ServiceAccount`、
  `--backup-at 02:00`、`--retention-at 04:00`（UTC，按 §6.1:472 排程表）、`--python <固定解释器绝对路径>`。
- 生成器会拒绝这些输入：`--drill`（演练逐次授权）、PATH 解析出来的 python、`dfc-monitor.env` 之类的
  外来 env 文件、`SYSTEM`/本地别名身份、argv 里出现 `DFC_DB_DSN`/`PGPASSWORD`/`DFC_SECRET_KEY` 等、
  不是发行包根目录的 `--repo`。

## 2. 定义里固化了什么

| 项 | 值 | 依据 |
| --- | --- | --- |
| `<Command>` | 固定解释器绝对路径 | §6.1:483 固定入口 |
| `<Arguments>` | `<repo>\deploy\servicectl\windows\run_with_env.py <env 文件> --module dfc.cli.backup -- guardian --task <task> --receipt-dir <回执目录>` | 秘密只从受保护 env 文件读，argv 里没有秘密 |
| `<WorkingDirectory>` | 发行包根 | 保证 `--module` 解析到冻结代码 |
| `<UserId>` / `<LogonType>` / `<RunLevel>` | `DFC\dfc-backup` / `Password` / `LeastPrivilege` | 独立受限主体，不继承 monitor |
| `<Repetition><Interval>` | `PT1M`（每分钟触发，守护自己判 due） | 见第 3 节 |
| `<MultipleInstancesPolicy>` | `IgnoreNew` | 禁并行重入 |
| `<ExecutionTimeLimit>` | `PT30M`（与 `TOOL_TIMEOUT_SECONDS=1800` 同量级，工具调用超时同样按失败收口） | 防挂死 |
| `--drill` | 定义里**没有**，生成器也拒绝 | §6.1:485 |

XML 里没有 `<Password>` 节点：口令由注册时 `schtasks /RU /RP` 提供，不落盘到定义文件。

## 3. 每分钟触发 + 守护判 due 的分工

任务计划只负责「每分钟叫醒一次」，判定与执行在 `dfc backup guardian` 里：

- 到点时刻（UTC）由 `--backup-at`/`--retention-at` 决定；守护算出最近一个 due 点（`backup:daily:<UTC>`）。
- 同一 due 点只跑一次：回执目录里 `claim` 用 `O_CREAT|O_EXCL` 独占创建 `<due>.json`，
  晚了/重入都只会读到已有回执，不会重跑。
- 迟到超过 `--max-lateness-minutes`（默认 180）记 `missed` 并 `exit 4`，**不补跑**。
- 回执里 `state=running` 且进程已死 → `abandoned_unknown`，`exit 6`，**绝不重放**（效果未知）。
- 真下钻时 `pg_dump` 的 `run_key` 就是 due key，`dfc_backup_run` 上的唯一索引
  (`uq_backup_run_key`) 是第二道闸。

## 4. 注册（**需授权窗口，本轮未执行**）

以下命令从未在本机运行过，照抄前先在窗口内核对身份、路径与 ACL：

```bat
schtasks /Create /TN "DFC\dfc-backup-backup" /XML C:\dfc\tasks\dfc-backup-backup.xml /RU DFC\dfc-backup /RP *
schtasks /Create /TN "DFC\dfc-backup-retention" /XML C:\dfc\tasks\dfc-backup-retention.xml /RU DFC\dfc-backup /RP *
schtasks /Query /TN "DFC\dfc-backup-backup" /V /FO LIST
rem 首次运行请人盯着：schtasks /Run /TN "DFC\dfc-backup-backup"
```

注册前必须确认：`dfc-backup.env` 的 ACL 只给该主体读；env 里有 `DFC_DB_DSN`、`DFC_SECRET_KEY`、
catalog 目录、`PQ` 客户端路径；发行包 hash 与发布记录一致；回执目录可写且与 monitor 隔离。

## 5. 运行期看哪里

| 证据 | 位置 |
| --- | --- |
| 本次是否执行、退出码 | 回执 `<回执目录>\<task>_daily_<UTC>.json` |
| 进程日志 | 任务计划「上次运行结果」+ 守护 stderr（`log.info("guardian task=… decision=… exit=…")`） |
| 备份台账 | PG `dfc_backup_run`（`run_key`=due key，`triggered_by`=实例标识） |
| 保留提醒 | `<回执目录>\retention\<日期>-<plan_id>.json`（`executed=false`、`deletes=0`） |

## 6. 退出码

| 码 | 含义 | 任务计划表现 |
| --- | --- | --- |
| 0 | 成功 / 同 due 已完成 / 无候选 | 正常 |
| 1 | 未预期异常 | 需人看 |
| 2 | 配置错误（缺 env、catalog 未配置、缺 runner） | 需人修配置 |
| 3 | 上一轮仍在跑（busy），本轮跳过 | 正常 |
| 4 | 迟到超过容忍窗口，记 missed | 需人确认是否人工补一次 |
| 5 | 备份/保留守护失败 | 告警 |
| 6 | 回执停在 running 但进程已死（效果未知） | 必须人工核对，禁止重放 |

## 7. 保留核验与月度演练

- `dfc-backup-retention` 每天 04:00（UTC）产出 dry-run 计划：候选/阻断/共享引用计数写进提醒文件，
  **需要 SUPER 签发 + 人工 `retention-execute`**，守护自身不删任何对象。
- 月度完整演练用 `py -3 -m dfc.cli.backup drill --plan --catalog-dir <catalog> --target-db <隔离库>
  --operator <人名> --out <目录>` 取证回产物 R1–R8、人工决策 D1–D10、业务切换 B/M/A 清单；
  它只产出清单（`executed=false`），真正的 `--drill` 与业务切换按 §6.4 逐次授权。
