# retention 双进程互斥与「持锁进程断链」隔离报告

> 任务：`task-129`——用**真双进程 + 真 PG advisory lock** 补足 retention 跨进程互斥证据，并验证持锁进程异常退出后锁随连接断开释放、后续进程有界等待后可完成。
> 执行人：子代理 `retention-conc`；工作目录 `C:\Users\black\Desktop\WorkerSpace\DFC`。
> 边界遵守：只新增 `tests/integration/test_retention_two_process.py` 与本报告；**未改实现、未改既有测试、未加 skip/xfail、未放宽任何断言、未 mock 锁、未跑全量集成、未执行任何 git 命令、未改 `docs/design/**` 与差异台账**。测试库固定 `dfc_test_t129`。
> 附注：本任务只写上述两个文件；落盘时观察到 `tests/integration/test_retention_signature.py` 的 mtime 被其它并发任务更新（18:59），与本任务无关。

## 0. 一句话结论

新增 `tests/integration/test_retention_two_process.py`（2 条用例，共 553 行）真连 PG `dfc_test_t129`，起真实 `python` 子进程调 `backup_retention.execute(...)`，锁走 `pg_try_advisory_lock`（无 mock）：

- 用例 1：两个子进程同刻处理同一 plan，**恰一个成功**（rc=0、删掉 40 个对象、`summary={"deleted":1,"unknown":0}`），**另一个 rc=3** 且 `err="common.version_conflict"`，错误消息明确是「PG advisory lock 已被占用」并把 holders 指回赢家的 backend pid；执行记录恰 1 份、`dfc_backup_retention_approval` 台账按 plan 恰 1 行、`retention.execute`/`retention.review` 审计各 1 条。
- 用例 2：进程 A 持锁后 `terminate()`（Windows 退出码 1、stderr 空），进程 B **1 次抢锁尝试、52–78ms** 即拿到锁并完成执行，未出现永久卡死。
- 连续 6 次真跑**全绿**：`2 passed in 6.55s / 7.19s / 6.67s / 6.68s / 6.11s / 5.91s`（单文件最慢 7.19s，远低于 120s 预算）。
- 实现层面发现一处**并发写审计的缺口**（锁在写执行记录/两条审计之前已释放，`audit.log` 追加无跨进程互斥）：见 §4.1，已给 `file:line` 与最小修法，**未改实现**。

## 1. 环境与复跑方式

```bash
cd /c/Users/black/Desktop/WorkerSpace/DFC
export DFC_TEST_DB=dfc_test_t129 DFC_PGPW=111111 PYTHONIOENCODING=utf-8 PYTHONPATH=.
python -m pytest tests/integration/test_retention_two_process.py -o addopts="" -q -p no:cacheprovider
```

本机 `python 3.13.3`（未用 venv），psycopg 连 `127.0.0.1:5432`；`migrated_dsn` 夹具（`tests/conftest.py:126`）负责建库/应用 schema，DSN 自带 `DFC_PGPW`、库名 `dfc_test_t129`。想直接看子进程证据时加 `DFC_RETENTION_TRACE=1 -s`（见 `_trace`，`tests/integration/test_retention_two_process.py:332`），默认安静且不影响断言。

## 2. 做法（复用既有夹具，不复制实现）

- **造数**：`tests/integration/test_retention_two_process.py:208` 的 `_Rig` 照 `tests/integration/test_retention_concurrency.py:40-84` 的 `Rig`：`catalog=backup_catalog.Catalog(root)`、`objects/` 放 40 个 `old-XXX.bin` 入**同一代**并 `catalog.release(...)`（`days_old=40`，窗口外）、`head.bin` 另起一代 `catalog.promote(...)`；`plan(catalog)` 断言 `deletable_objects == 40`，再 `approve(..., approver="alice", superuser=True, dsn=<PG>)` 把审批登记进 PG 台账（`dfc/services/system/backup_retention.py:457`，登记在 `:408`）。40 个对象是为了把删除段拉长，让两个进程真正在锁上相遇，而不是靠调度巧合。
- **真子进程**：父测试把 `CHILD_SOURCE`（`tests/integration/test_retention_two_process.py:55`）写成 `tmp_path` 下的临时脚本，再用 `subprocess.Popen([sys.executable, script, job.json])` 起独立解释器（`_spawn`，`:253`）。子进程支持三种模式：
  - `execute`：先写 `ready` 文件，等父进程 `touch barrier` 后调 `execute(...)` 处理同一 plan；
  - `hold`：调 `_acquire_pg_advisory_lock(dsn, actor=...)`（`dfc/services/system/backup_retention.py:800`）拿到跨进程锁后写 marker（含 `backend_pid`）并 sleep；
  - `wait_and_execute`：在 30s 内以 50ms 间隔重试抢锁（记录 `attempts`/`waited_ms`），拿到后立刻释放，再走与 `execute` 模式相同的服务调用。
- **同步/超时**：`ready` 文件屏障保证两进程同时进入 `execute`（`:404` 用例内 `:428-433`）；每个子进程都有硬超时——`communicate(timeout=60)`（`CHILD_TIMEOUT_S`，`:48`）、等 marker 20s、等锁 30s（`LOCK_WAIT_S`，`:49`），`finally` 里 `_kill` 兜底，不会因一条用例失败留下僵尸进程。
- **共享断言**：`_assert_single_execution`（`:356`）断言执行记录恰 1 份 `rtx_*.json`、其 `lock.kind=="pg_advisory"`/`lock.scope=="cluster"`/`lock.key==str(ADVISORY_LOCK_KEY)`/`backend_pid` 为 int（`ADVISORY_LOCK_KEY` = `dfc/services/system/backup_retention.py:94`，十进制 4919693719631056433）、40 个对象全部 `action=="deleted"`、40 个旧文件消失且 HEAD 留存、审计 `retention.execute`/`retention.review` 各 1 条（`audit.log` 是 `{seq,at,prev,hash,record}` 封套，`_read_audit`，`:344` 解包 `record`）、PG 台账按 `plan_id`/`approval_id` 各 1 行；`_assert_lock_free`（`:393`）在用例末尾用新连接再抢一次锁并释放，证明锁没有泄漏。

## 3. 真实 pytest 输出与子进程证据

### 3.1 pytest（连跑 4 次，未改断言）

```text
# 第 1 次（无声跑）
..                                                                       [100%]
2 passed in 6.55s

# 第 2 次（带 DFC_RETENTION_TRACE=1 -s 取证）
2 passed in 7.19s

# 第 3/4/5 次（稳定性连跑）
RUN1 exit=0 elapsed=12s :: 2 passed in 6.67s
RUN2 exit=0 elapsed=13s :: 2 passed in 6.68s
RUN3 exit=0 elapsed=12s :: 2 passed in 6.11s

# 最终验收跑
..                                                                       [100%]
2 passed in 5.91s
```

### 3.2 用例 1：双进程同刻 execute（trace 原文，`:404`）

```text
[retention-two-process] 用例1 rc: proc-a=0 proc-b=3；
  proc-a={'ok': True, 'execution_id': 'rtx_ad5b2ef68b2b', 'plan_id': 'rtp_e43c66b3627f',
          'lock': {'kind': 'pg_advisory', 'scope': 'cluster',
                   'key': '4919693719631056433', 'backend_pid': 77288},
          'summary': {'deleted': 1, 'unknown': 0}} stderr=''；
  proc-b={'ok': False, 'kind': 'ApiError', 'err': 'common.version_conflict',
          'message': 'catalog 正被其它进程/主机使用（PG advisory lock 已被占用），拒绝并发删除',
          'data': {'lock': {'kind': 'pg_advisory', 'scope': 'cluster',
                            'key': '4919693719631056433', 'actor': 'proc-b-exec',
                            'holders': [{'pid': 77288, 'application_name': '', 'state': 'idle',
                                         'query_start': '2026-12-05 18:57:46'}]}}} stderr=''
```

要点：赢家 `backend_pid=77288` 与输家 `holders[0].pid=77288` 对得上——拒绝**确实来自 advisory lock 被占**，不是「执行前 CAS 失败」那条更早的分支（两条都报 `common.version_conflict`，但消息不同）；两个子进程 stderr 都为空，失败路径干净返回，没有把 traceback 漏给调用方。断言侧：`sorted([rc_a, rc_b]) == [0, 3]`、`len(winners)==1`、`len(losers)==1`、`loser.kind=="ApiError"`、`loser.err=="common.version_conflict"`、`winner.execution_id == body["execution_id"]`（`:448-463`）。

### 3.3 用例 2：持锁进程 terminate 后锁随连接释放（trace 原文，`:469`）

```text
[retention-two-process] 用例2 持锁进程 A terminate 后 rc=1；stderr=''
[retention-two-process] 用例2 进程 B rc=0 attempts=1 waited_ms=78 stderr=''
```

要点：A 是 Windows 上被 `TerminateProcess` 杀掉的（`holder.returncode` 为 1、stderr 空），其 PG 连接随进程消失，session 级 advisory lock 因此释放；B 只用 **1 次**尝试、**52–78ms**（4 次运行区间）就在 30s 预算内拿到锁并完成整批删除。父进程在 `terminate()` 前还额外验证过两件事：A 持锁期间父进程新连接抢锁**必须立刻** `common.version_conflict`（`:497-499`），且此时 40 个旧对象**一个都没少**（`:501-502`）——即 A 只持锁、没进删除段。断言侧：B `rc==0`、`attempts>=1`、`waited_ms < 30000`、`report["execution_id"] == body["execution_id"]`、`_assert_single_execution` 全过、末尾锁空闲。

### 3.4 调试过程中暴露的测试自身问题（如实记录）

首轮真跑连红 3 次，全部是**测试代码**的问题，不是实现问题，修完没有放宽断言：

1. `wait_and_execute` 模式漏写 `ready` 文件 → 用例 2 报「进程 B 在 waiter-ready 出现前退出（rc=0）」；修法：把 `ready_file` 写入移到子进程入口统一执行（`test_retention_two_process.py:103-104`）。
2. 子进程 `execute(...)` 没透传 `object_root` → `_resolve_path`（`dfc/services/system/backup_retention.py:902-912`）判定对象在 catalog/object_root 之外，`summary` 变成 `{"deleted":0,"unknown":1}`；修法：job 里带 `object_root` 并在子进程透传（既有 `test_retention_concurrency.py:142-150` 同样传法）。
3. `audit.log` 是 `{seq,at,prev,hash,record}` 封套，直接取 `record["action"]` 会 `KeyError: 'action'`；修法：`_read_audit` 解包 `record`（`:344-354`）。

## 4. 实现观察（只报告，未改实现）

### 4.1 锁释放早于执行记录/审计落盘，审计追加无跨进程互斥

- 位置：`dfc/services/system/backup_retention.py:1064` `_release_lock(lock)`；随后才是执行记录 body（`:1066-1085`）、`retention.execute` 审计（`:1086-1096`）、`retention.review` 审计（`:1097-1104`）。
- 机制：`_audit`（`dfc/services/system/backup_retention.py:180-201`）是「读最后一行取 `seq`/`prev` → 算 `hash` → 以 `"a"` 追加」。两个不同 plan 的进程若在 A 释放锁后同时写审计，会各自读到同一个尾行、各自写 `seq=N+1`，产生**重复 seq / 分叉的 prev 链**；下一次追加时 `_audit` 的「尾部损坏」守卫（`:191-192`）或链校验就会报错，审计从证据变成故障点。
- 影响面：删除本身仍由锁串行化（用例 1 证明「只删一次」成立），受损的是**执行记录与审计链的严格线性**；单 plan 单赢家的路径（本任务两条用例）不触发。
- 最小修法（二选一，均未实施）：
  1. 把 `_release_lock(lock)` 从 `finally` 挪到两条 `_audit` 之后，用 `try/finally` 包住「写 execution.json + 两条 audit」段，保证异常时仍释放；
  2. 保留现在的短持锁，但让 `_audit` 追加也进同一把跨进程锁：在 `_audit` 里 `SELECT pg_advisory_xact_lock(%s)`（同 `ADVISORY_LOCK_KEY`，需把 dsn 传进来）或用 `O_APPEND` 之外再加本地文件锁。
  推荐 1：改动最小，且把「执行结果 + 两条审计」作为整体纳入互斥。

### 4.2 CLI 路径的 `exc.code` 缺陷已不存在

早前 `dfc/cli/backup.py` 的 retention 命令在 `except ApiError` 分支读 `exc.code`，而 `dfc/common/errors.py:362-373` 的 `ApiError` 只有 `.err/.http_status/.message/.data`，真走到这条分支会 `AttributeError`。当前 revision（`dfc/cli/backup.py` sha256 `1cb0e19c…`）已改为读 `exc.err`（`dfc/cli/backup.py:1872-1883`，注释也写明了原因）；`dfc/cli/backup.py:2258` 的 `exc.code` 属于 `BackupFailure`（该类确有 `code`），不是 bug。**结论：无需报告实现缺陷，但 CLI 级双进程路径仍未测（见 §5.3）。**

### 4.3 锁的释放语义（非缺陷，运维风险）

`pg_try_advisory_lock` 是 **session 级**锁：连接断开（进程退出、连接被 RST）即释放——用例 2 正是这条证据。但若机器宕机/网络分区而 TCP 仍被视为 ESTABLISHED（无 RST），PG 后端会保持 idle 会话，锁可能挂到 `tcp_keepalives_*` 生效为止（默认小时级）。属部署参数治理，不是本模块代码缺陷；建议运维侧显式设短 keepalive 并对 `pg_locks` 中 `locktype='advisory'` 的长时间 idle 会话告警。

## 5. 未覆盖风险

1. **只测同库同实例两进程**。advisory lock 的互斥域是「同一个 database 内同一 key」，跨 database 不互斥；而 catalog 是本地目录，跨主机共享 catalog 时还得依赖共享文件系统，本测试没覆盖「跨机共享目录 + 各自连本机 PG」的组合。
2. **删除段中途被 kill（half-deleted）未测**。对象删到一半进程被杀：锁会释放，下一进程的 CAS/锁内复核会因 fingerprint 变化报 `common.version_conflict`，但 catalog state 未更新、对象已缺失的恢复路径（`retention_unknown` 的处置）没有用例；用例 2 的 A 是「持锁但未进删除段」。
3. **CLI 入口未做双进程测试**。本文件走服务函数 `execute`；CLI 的 `retention execute`（不给 `--dsn` 会退回本机 `O_EXCL`、scope=host）没有覆盖，属于另一条路径。
4. **PG 后端回收只验证了「锁可再取」**，没断言被杀进程对应的 backend 在 `pg_stat_activity` 里何时消失（PG 自己清理，时间不确定）。
5. **§4.1 的审计并发缺口未被任何断言防护**：即使按最小修法 1 修了实现，本文件也测不出「两条审计与执行记录严格线性」，需要另加「两 plan 并发执行」的用例才能锁住该不变量。
6. 未跑全量集成、未跑 `test_retention_concurrency.py`/`test_retention_signature.py` 回归（任务明确禁止跑全量；既有文件未改动，风险由实现侧的并发改动决定，不在本文件证据范围）。

## 6. 交付清单

| 文件 | 状态 | 说明 |
| --- | --- | --- |
| `tests/integration/test_retention_two_process.py` | 新增（553 行，sha256 `30c01c14…`） | 2 条用例，真 PG + 真双进程；无 skip/xfail/mock；子进程全部带超时 |
| `docs/impl/subagents/retention-two-process.md` | 新增（本文件） | 做法、真实输出、file:line、未覆盖风险 |

实现文件 `dfc/services/system/backup_retention.py`（sha256 `c7422af9…`）与本报告对照时可能已被其他任务并发修改，改动前请以当时 revision 重读行号；本报告所有 `file:line` 取自 `c7422af9` 版本。
