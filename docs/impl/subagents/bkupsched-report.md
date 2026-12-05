# D2 / 备份·保留「定时调度」代码实施报告

- 任务：闭合 `docs/impl/文档与实现差异.md` §9.43、D-05（§6.1 catalog 残余）、D-05§6.3/§6.4 的**定时调度**代码部分。
- 范围外（需授权窗口）：真注册计划任务、真备份/恢复、retention 真删除、月度完整演练执行、差异文档收口。
- 本轮未触发的动作：`schtasks` 调用、任何 PG 写入（除测试库）、任何删除对象文件。

## 1. 条款 → 现状 → 证据

| 条款 | 要求 | 本轮交付 | 证据（可复现） |
| --- | --- | --- | --- |
| `docs/design/部署与运维.md:472` | 每日 02:00 UTC 基础备份、04:00 UTC 核 ≥30d 窗口、每月 1 日完整实演 | 任务定义生成器支持两套触发器（backup 02:00 / retention 04:00），实演**故意不生成** | `python -m dfc.cli.backup schedule --print` 输出两份 XML，`StartBoundary` 分别 `T02:00:00Z` / `T04:00:00Z` |
| `docs/design/部署与运维.md:483` | 只用 Windows 任务计划程序；独立受限 OS 主体；固定入口 + hash 核验；禁并行重入；错过记未执行并只做一次有界对账 | XML 里 `Principal` 固定 `DFC\dfc-backup` + `Password` 登录 + `LeastPrivilege`；`Command` 为绝对 `python.exe`；`MultipleInstancesPolicy=IgnoreNew`；守护按 due 点幂等 + `max_lateness_minutes` 记 `missed` 不补跑 | `tests/unit/test_backup_schedule_unit.py::test_task_xml_carries_every_required_field`、`::test_late_due_point_is_recorded_missed_not_replayed` |
| `docs/design/部署与运维.md:485` | 备份只用独立受限环境的完整 keyring；秘密不进 argv / XML / 日志；**绝不自动附带 `--drill`** | 拒绝 `dfc-monitor.env` 等其它角色 env；`FORBIDDEN_ARGV_TOKENS` 拦 `PGPASSWORD/DFC_DB_DSN/DFC_SECRET_KEY…`；`extra_args` 出现 `--drill` 直接拒；任务 XML 里只有 env 文件**路径** | 同上 `::test_spec_rejects_unsafe_definitions`（5 例，含 `--drill`、`PGPASSWORD`、`SYSTEM`） |
| `docs/impl/文档与实现差异.md:37-43` D-05/§6.1 | ≥30d 滚动窗口的**定时** dry-run/审批调度未做 | `dfc backup guardian --task retention` 按 due 点算 `retention.plan()`（只算不删），写提醒 JSON；`approved` 只表示「已有 SUPER 签发、待人工 execute」 | `tests/unit/…::test_retention_guardian_only_reminds_never_deletes`、`tests/integration/test_backup_schedule.py::test_retention_guardian_reminds_then_sees_approval` |
| `docs/impl/文档与实现差异.md:45-47` D-05/§6.3、§6.4 | 定时 dry-run/审批提醒未做；每月完整演练未自动化 | `dfc backup drill --plan` 产出取回产物（R1–R8）/人工决策（D1–D10）/业务切换（B/M/A 段）/阻断条件/下一步，Markdown + JSON，`executed=false` | `tests/unit/…::test_drill_plan_lists_retrieval_decisions_and_cutover` |
| `docs/impl/文档与实现差异.md:2089-2100` §9.43 | Windows 无周期单元 → 900s 后 `backup_stale` 复发 | 提供「计划定义 + 每分钟触发 + 守护幂等」的代码；注册留给授权窗口 | `deploy/servicectl/windows/backup-schedule.md` |

> 需更正委托口径：`docs/design/部署与运维.md:55-77` 的 **§2.1.1 是「节点故障与开机恢复合同」**，不是备份段；备份排程的权威条款在 **§6.1（470-490 行）**。

## 2. 改动文件（真实路径，`ls -la` 原始输出）

```
-rwxrwxrwx 1 black black  62597 Dec  5 14:43 dfc/services/system/backup_schedule.py
-rwxrwxrwx 1 black black  73680 Dec  5 14:12 dfc/cli/backup.py
-rwxrwxrwx 1 black black  20016 Dec  5 14:44 tests/unit/test_backup_schedule_unit.py
-rwxrwxrwx 1 black black  26044 Dec  5 14:29 tests/integration/test_backup_schedule.py
-rwxrwxrwx 1 black black   5983 Dec  5 14:31 deploy/servicectl/windows/backup-schedule.md
```

**为什么服务层用 `dfc/services/system/backup_schedule.py` 而不是 `dfc/cli/backup_schedule.py`**：仓库约定 CLI 只做参数解析与分派（`dfc/cli/*.py`），业务逻辑在 `dfc/services/system/`（`backup.py`、`backup_catalog.py`、`backup_retention.py` 都在此）。三个新子命令因此挂在既有 `dfc/cli/backup.py` 的 `main()` 分派上：

```
1376:def _schedule_parser() -> argparse.ArgumentParser:
1412:def schedule_main(argv: Sequence[str]) -> int:
1462:def _guardian_parser() -> argparse.ArgumentParser:
1494:def _scheduled_runner(ns: argparse.Namespace):
1528:def guardian_main(argv: Sequence[str]) -> int:
1585:def _drill_parser() -> argparse.ArgumentParser:
1602:def drill_main(argv: Sequence[str]) -> int:
```

模块关键函数（`grep -n`）：

```
346:def build_spec(
438:def write_task_files(
511:class DuePoint:
531:def due_point(
603:def claim(
669:def _pid_alive(pid: Any) -> bool:
787:async def run_backup_guardian(
962:async def run_retention_guardian(
1218:def drill_plan(
1350:def render_drill_plan(plan: Mapping[str, Any]) -> str:
```

## 3. 命令用法

```bash
# 只产出计划定义，不注册（默认不落盘，必须显式给 --print 或 --out）
python -m dfc.cli.backup schedule --print
python -m dfc.cli.backup schedule --out deploy/servicectl/windows/tasks/

# 每分钟由计划任务调用；守护自己判定今天这个 due 点是否已做过
python -m dfc.cli.backup guardian --task backup --receipt-dir data/backup/receipts
python -m dfc.cli.backup guardian --task retention --receipt-dir data/backup/receipts \
    --catalog-dir data/backup/catalog --window-days 30

# 只看判定不落回执、不连库
python -m dfc.cli.backup guardian --task backup --receipt-dir … --dry-run

# 月度完整演练的清单（不执行）
python -m dfc.cli.backup drill --plan --catalog-dir data/backup/catalog --out drill.md
```

退出码：`0` 成功/幂等跳过/无候选，`1` 意外，`2` 配置错误，`3` 正在执行（busy），`4` 错过未补跑（missed），`5` 执行失败，`6` 效果未知（unknown，绝不盲目重放）。

时区口径：**UTC 存储、本地触发**。XML 的 `StartBoundary` 带 `Z`（UTC 存储），Windows 任务计划程序按主机本地墙钟触发对应时刻；`spec.summary()["start_local"]` 给出本地换算供部署方核对；`due_point()` 的 key 也用 UTC 时刻，因此**本地 aware / UTC aware / naive 输入算出同一个 due key**（`::test_timezone_is_stored_utc_and_triggered_locally`）。

## 4. 测试数字（独占测试库 `dfc_test_bkupsched`）

命令：

```bash
PYTHONIOENCODING=utf-8 DFC_PGPW=111111 DFC_TEST_DB=dfc_test_bkupsched \
  python -m pytest tests/unit/test_backup_schedule_unit.py \
    tests/integration/test_backup_schedule.py \
    tests/integration/test_backup_catalog.py \
    tests/integration/test_backup_retention.py -q
```

结果：**`67 passed in 18.94s`**，逐文件：

| 文件 | 数量 | 用途 |
| --- | --- | --- |
| `tests/unit/test_backup_schedule_unit.py` | 18 passed | XML 字段/时区/安全拒绝/幂等/到期筛选/approve 门禁/plan 内容（纯单测，不连库） |
| `tests/integration/test_backup_schedule.py` | 20 passed | 同上 + CLI 退出码 + 真 catalog/对象文件 |
| `tests/integration/test_backup_catalog.py` | 11 passed | 既有，无回归 |
| `tests/integration/test_backup_retention.py` | 18 passed | 既有，无回归 |

> 单测文件名为 `test_backup_schedule_unit.py`：pytest 在无 `__init__.py` 的目录下要求测试模块 basename 唯一，与 `tests/integration/test_backup_schedule.py` 重名会 `import file mismatch` 而中断收集。

安全断言举例（均实测生效）：

- 任务 XML 无 `<Password>` 节点、无 `schtasks`、无 `--drill`、`DFC_DB_DSN`/`PGPASSWORD` 不进 argv。
- `user="SYSTEM"` → 「不得用本地别名或 SYSTEM 跑备份」；`env_file=dfc-monitor.env` → 「受限备份环境」；`python=Path("python")` → 「PATH 解析的 python」。
- 幂等：同一 due key 三次 `claim` 只有第一次 `True`；两次 `run_backup_guardian` 后 runner 只被调用一次，第二次 `decision="duplicate_done"`。
- 失败可见：runner 抛异常或返回 `state != succeeded` → `EXIT_FAILED=5` 且回执 `state=failed`、`error/error_code` 落盘。
- 进程存活判定用 `GetExitCodeProcess == 259`（STILL_ACTIVE），不是 `OpenProcess` 是否成功——后者会把刚退出的进程判成活着，导致永远 busy。

CLI 冒烟（真机，未触真备份）：

```
schedule裸调用（无 --print/--out） = 2
drill 裸调用（无 --plan）          = 2
guardian --task backup 缺 DSN      = 2
guardian --task retention 无 catalog（非 dry-run） = 5
guardian --dry-run                 = 0（不落回执、不连库）
```

## 5. 需授权窗口才能做的项（本轮未做，标注未验证）

1. `schtasks /Create /XML` 真注册两条任务（`\DFC\dfc-backup-backup`、`\DFC\dfc-backup-retention`）——生成器产出的 XML **未在本机真正注册验证过**。
2. 建 `DFC\dfc-backup` 受限 OS 身份与 `C:\ProgramData\dfc\etc\dfc-backup.env`（完整 keyring + PG 最小权限），并做一次受监督的 `schtasks /Run` 观察回执/日志/`dfc_backup_run`。
3. 真备份/恢复：本轮的 `run_key=due.key` 幂等只到回执层，**没有跑真 `pg_dump`**；PG 侧 `uq_backup_run_key` 作为第二道闸未在真备份下验证（未跑全量集成测试）。
4. retention 真删除：`execute()` 一行未改，仍需 SUPER 签发 + 人工 approve；守护只写提醒。
5. 月度完整演练：`--plan` 只产出清单，执行按 §6.4 逐次授权。
6. `docs/impl/文档与实现差异.md` 的 §9.43 / D-05 收口（该文件本轮禁改）。

## 6. 未执行/风险

- 未跑全量集成测试（明令禁止）；只跑了 4 个备份相关文件。
- 未安装/未使用 `ruff`（本机 `python -m ruff` 不存在），无 lint 门禁可跑。
- 回执与提醒写在文件系统（`--receipt-dir`），若部署目录权限被普通用户可写，幂等闸可被绕过；部署时应放在受限备份身份专属目录。
