# 备份 WAL/LSN 证据与连续性校验

> 任务：`task-137`——备份记录里补 WAL/LSN 证据（`pg_current_wal_lsn()`、`pg_control_checkpoint()`），并在恢复路径前做连续性校验，拒时抛 `BackupFailure("wal_discontinuous", ...)`。
> 执行人：子代理 `wal-lsn`；工作目录 `C:\Users\black\Desktop\WorkerSpace\DFC`。
> 边界遵守：只改 `dfc/cli/backup.py`、`dfc/services/system/wal_continuity.py`（新增）、`tests/unit/test_wal_continuity.py`（新增）、`tests/integration/test_backup_wal_evidence.py`（新增）与本报告；**未碰** `delta.sql`、`dfc/services/system/backup_catalog.py`、`docs/design/**` 与差异台账；未跑全量集成；未执行任何 git 命令；未用 venv。
> 与 `task-138` 的并发：`dfc/cli/backup.py` 同时被 drill 子代理重构（`run_drill` → `dfc/services/system/drill.py` 编排 + `_LiveDrillRunner` 六步）。本卡的回读闸门被**保留**并搬进 `_LiveDrillRunner._step_create_db` 的第一步；本卡在 `_LiveDrillRunner.__init__` 加的 `self.wal_gate` 与 `detail()` 的三态文案落在重构后的类里。

## 0. 一句话结论

备份成功后会把「当前 WAL 位置 + checkpoint 位置 + timeline + 是否在恢复中」写进 catalog manifest 的 `extra.wal`（随签名 manifest 一起被 `manifest_hash` 覆盖，不可事后篡改），并作为运行时键 `row["wal"]` 返回；恢复路径（演练 `run_drill`）在**建隔离库之前**先跑 `verify_restore_wal`，证据不连续直接 `wal_discontinuous`，连库都不建。**真 WAL 归档/跨机回读未做，仅记录与校验元数据**：没有 `archive_mode`/`archive_command` 配置，没有 `pg_wal` 段文件搬运、没有跨机回读、没有按 LSN 的 PITR；证据能证明「备份对应哪个 WAL 位置」，不能证明「那个位置之后的 WAL 段还在」。

## 1. 交付物与验证状态

| # | 交付物 | 位置 | 状态 |
| --- | --- | --- | --- |
| 1 | WAL 证据模块（LSN 编解码 + 区间校验 + manifest 取证据） | `dfc/services/system/wal_continuity.py`（228 行，新增） | 已实现，单测通过 |
| 2 | 采集（只读、不阻塞备份）+ 恢复闸门 | `dfc/cli/backup.py:518`、`:565` | 已实现，真库通过 |
| 3 | 证据落 manifest | `dfc/cli/backup.py:933`、`:950`、`:1017` | 已实现，真库通过 |
| 4 | 恢复前校验 | `dfc/cli/backup.py:1320`（`_LiveDrillRunner._step_create_db`），文案 `:1464` | 已实现，真库通过 |
| 5 | 单测 | `tests/unit/test_wal_continuity.py`（362 行，59 例） | 59 passed |
| 6 | 集成 | `tests/integration/test_backup_wal_evidence.py`（214 行，4 例） | 4 passed（真库 `dfc_test_t137` + 真 pg_dump/pg_restore） |
| 7 | 本报告 | `docs/impl/subagents/wal-lsn.md` | 本文件 |

验证命令与结果（本机，本地 python，`PYTHONIOENCODING=utf-8`）：

```bash
cd /c/Users/black/Desktop/WorkerSpace/DFC
export DFC_PGPW=111111 DFC_TEST_DB=dfc_test_t137 PYTHONIOENCODING=utf-8
python -m pytest tests/unit/test_wal_continuity.py -q                 # 59 passed
python -m pytest tests/integration/test_backup_wal_evidence.py -q     # 4 passed
python -m pytest tests/unit --tb=no -q                                # exit 0
python -m pytest tests/integration/test_backup.py tests/integration/test_backup_catalog.py \
  tests/integration/test_backup_retention.py tests/integration/test_backup_schedule.py \
  tests/integration/test_backup_wal_evidence.py --tb=short -q         # exit 0，无 FAILED
```

- 真机采集到的证据示例：`{"start_lsn": "0/1A2B3C48", "checkpoint_lsn": "0/1A2B3C00", "timeline": 1, "in_recovery": false, "collected_at": "2026-12-05T19:41:07Z", "error": null}`；演练通过闸门时 `restored_tables=9`、`dfc_role_module 51 行 = 3 个角色 × 17`。
- 一处 flaky（与本改动无关，如实记录）：`tests/unit/test_alert_targets.py::test_real_pg_probes_use_real_facts` 首轮报 `UnicodeDecodeError: 'gbk' codec can't decode byte 0xae in position 37`（subprocess 读线程解 psql 中文输出），复跑即过；该测试只 import `dfc.cli.monitor`/`alert_targets`，不经过备份路径。

## 2. 设计与取舍

| 决定 | 取舍理由 |
| --- | --- |
| 证据放 `create_generation(entries, extra={"wal": ...})`，不加 catalog 新字段 | `extra` 本来就在 `_manifest_body` 里参与签名，改不了；新增字段要动 `backup_catalog.py` 的 manifest 格式与 `verify_generation` 白名单，风险大于收益。旧 manifest 无 `extra` 时读取路径天然返回 `None` ⇒ 向后兼容不需要额外代码 |
| 证据缺失 = 跳过校验，不是拒绝 | 旧备份（本卡之前的）没有 `wal`，若一缺就拒，所有历史备份都无法演练/恢复；区分「跳过（`skipped=True` + `reason`）」与「不连续（抛）」让运维能从 detail 看出「这次恢复只到 dump 时刻」 |
| 采集失败不阻断备份（写 `error` 继续） | 备份本体是 pg_dump，LSN 只是证据；`pg_control_checkpoint()` 需要 `pg_read_all_settings`/超级用户权限，普通备份账号常见拿不到——为此让备份失败是本末倒置。失败信息落 `error`，闸门侧按 `collection_failed` 跳过并在 detail 里明示 |
| 两条 SQL 各自 try/except，失败互不牵连 | `pg_current_wal_lsn()` 普通账号可读、`pg_control_checkpoint()` 常被拒；分开收错能保住 `start_lsn` 这一半证据 |
| 区间方向按 PG 语义 `checkpoint_lsn <= start_lsn` | 任务卡写的是「start<=checkpoint」，与 PostgreSQL 语义相反：`start_lsn` 是采集那一刻的当前 WAL 位置，checkpoint 发生在其**之前**，故 `checkpoint_lsn <= start_lsn`。按卡实现会把所有正常备份判为不连续。`start == checkpoint`（checkpoint 恰在采集瞬间）不拒，只标 `interval_empty=True` |
| 闸门接在 `_step_create_db` 第一步 | 仓库里**没有 `restore` 命令**（`dfc/cli/` 无 `restore.py`），唯一真实把 dump 灌进库的路径是演练 `run_drill`；闸门放在建隔离库之前，拒绝时连垃圾库都不留（集成测试用 `pg_database` 计数证明计数为 0） |
| 闸门读 `run.get("wal")` 而非重新查库 | `run_drill` 的 `run` 参数就是 `run_backup` 的返回行（`dfc/cli/backup.py:1557` 的 `--drill` 循环），WAL 证据是运行时键，同进程内直接可读；也避免演练时再连一次源库（源库可能已不可用——这正是要演练的场景） |
| `verify_interval` 单独成模块，不塞进 `backup.py` | LSN 编解码、区间不等式、跳过语义都是纯函数，可脱库单测；`backup.py` 已经 2600 行 |
| 集成测试的 drill 只验闸门，不重复验演练全流程 | `task-138` 已覆盖演练编排；本卡只钉「不连续 → 拒且不建库」「连续 → 放行」两条 |

## 3. 代码改动

### 3.1 `dfc/services/system/wal_continuity.py`（新增，228 行）

| 位置 | 内容 |
| --- | --- |
| `:24-45` 模块说明 | 明确边界：只做元数据采集/落盘/校验，**不做**真 WAL 归档（`archive_mode`/`archive_command`/`pg_wal` 段搬运）、**不做**跨机回读、**不做**按 LSN 的 PITR |
| `:30` `LSN_BITS = 32`、`:31` `LSN_MASK`、`:32` `LSN_MAX = (1 << 64) - 1`、`:33` `REQUIRED_KEYS = ("start_lsn", "checkpoint_lsn")` | LSN 是 64 位值，文本形式 `高位/低位`，两段各 32 位十六进制 |
| `:49` `class WalDiscontinuity(ValueError)` | 带 `.reason`（`reversed_interval`/`timeline_changed`/`malformed_evidence`/`invalid_lsn` 等机器可读码）与 `.detail` |
| `:65` `lsn_to_int(value: Any) -> int` | 只认 `str`/`int`，拒 `bool`；`"X/Y"` 两段逐字符核 `0123456789abcdefABCDEF`（不能用 `int(s, 16)`，它接受 `0x1` 与 `1_0`）、各段不得超 32 位、不得为负 |
| `:95` `int_to_lsn(number: int) -> str` | `f"{n >> 32:X}/{n & LSN_MASK:X}"`；拒负值与越界 |
| `:107` `evidence_from_manifest(manifest: Any) -> Mapping[str, Any] | None` | 取 `manifest["extra"]["wal"]`；形状坏（manifest 非 Mapping / extra 非 Mapping / wal 非 Mapping）返回 `None` ⇒ 旧记录等同无证据 |
| `:122` `_skip(reason, detail) -> dict` | 跳过结论的构造器，保证键集稳定 |
| `:136` `verify_interval(record, *, expected_timeline=None) -> dict` | 返回 `{ok, skipped, reason, detail, start_lsn, checkpoint_lsn, timeline, wal_bytes, interval_empty}`。判定顺序：`None` → skip `no_evidence`；非 Mapping → 抛 `malformed_evidence`；`record["error"]` → skip `collection_failed`；缺 `REQUIRED_KEYS` 任一 → skip `incomplete`；LSN 解析失败 → 抛 `invalid_lsn`；`checkpoint > start` → 抛 `reversed_interval`；`expected_timeline` 与记录不一致 → 抛 `timeline_changed`；其余 `ok=True`，`start == checkpoint` 时附 `interval_empty=True` |

### 3.2 `dfc/cli/backup.py`

| 位置 | 内容 |
| --- | --- |
| `:87` | `from dfc.services.system import wal_continuity` |
| `:504-578` | 新增分节 `# WAL / LSN 证据：采集（只读）、随 manifest 落盘、恢复前连续性校验` |
| `:509`/`:512` | `WAL_POSITION_SQL = "SELECT pg_current_wal_lsn()::text AS lsn, pg_is_in_recovery() AS in_recovery"`；`WAL_CHECKPOINT_SQL = "SELECT checkpoint_lsn::text AS checkpoint_lsn, timeline_id::int AS timeline FROM pg_control_checkpoint()"` |
| `:518` `async def collect_wal_evidence(handle, *, now=None) -> dict` | 两条只读 SQL 各走 `try/except Exception`，错误进 `errors: dict[str, str]`（键 `position`/`checkpoint`）→ 汇总成 `error` 字符串；`fetch_one` 返回 dict 或 None 都要容忍；返回 `{start_lsn, checkpoint_lsn, timeline, in_recovery, collected_at: timeutil.fmt(now), error}`，**任何情况下不抛** |
| `:565` `def verify_restore_wal(record, *, expected_timeline=None) -> dict` | 调 `wal_continuity.verify_interval`；捕获 `WalDiscontinuity` → `raise BackupFailure("wal_discontinuous", f"WAL 证据不连续（{exc.reason}）：{exc.detail}")` |
| `:933` | `wal_evidence = await collect_wal_evidence(db)`（在 `duration_ms` 之后、catalog 分支之前；只读、无事务） |
| `:950` | `extra: dict[str, Any] = {"wal": wal_evidence}`；protection 分支由赋值改为 `extra.update({...})`，两者共存 |
| `:1017` | `row["wal"] = wal_evidence`（**不**往 `row["catalog"]` 加键：`tests/integration/test_backup_catalog.py` 钉死了那 8 个键） |
| `:1305`、`:1320`、`:1334` | `_LiveDrillRunner.__init__` 存 `self.wal_gate`；`_step_create_db` 第一步 `wal_gate = verify_restore_wal(self.run.get("wal"))`（不连续则本步抛 `BackupFailure`，建库语句根本没执行）；步骤结果里带 `"wal": wal_gate` |
| `:1464` 起 | `detail()` 追加 WAL 三态文案：已校验（带 `start_lsn`）/ 未校验（带跳过原因，并明示「恢复点只到 dump 时刻」）/ 本次演练未带 WAL 证据 |

### 3.3 测试

| 文件 | 覆盖 |
| --- | --- |
| `tests/unit/test_wal_continuity.py`（59 例） | LSN 往返 6 组；`lsn_to_int` 拒 17 组（`0x1/1`、`1/100000000`、`True`、`b"1/2"`、`1.5`、空串、三段等）；`int_to_lsn` 拒 6 组；`verify_interval` 的 ok/`interval_empty`/`reversed_interval`/`timeline_changed`/`invalid_lsn`/`malformed_evidence`；`None`/缺字段/`error` 三种 skip；`evidence_from_manifest` 6 种形状；假 handle 的采集成功 / checkpoint 权限不足（保住 `start_lsn` 且 `error` 提到 checkpoint）/ 两条全失败 / row 为 None / row 缺键；`verify_restore_wal` 抛 `BackupFailure` 且 `code == "wal_discontinuous"`；`backup_catalog.open_catalog` 真建代 + `create_generation(extra={"wal": ...})` 后回读 manifest 断言 `extra.wal` 一致且 `verify_generation` 可用，旧代（无 `extra`）取证据得 `None` |
| `tests/integration/test_backup_wal_evidence.py`（4 例） | ①真库 `run_backup` 后 `row["wal"]` 键集与 `LSN_RE = ^[0-9A-F]+/[0-9A-F]+$` 匹配、manifest 文件 `extra["wal"] == row["wal"]`、`verify_interval` 通过；②未配置 catalog 时 `row["wal"]` 仍在、`row["catalog"] is None`；③篡改 `start_lsn="0/1"`、`checkpoint_lsn="0/9"` 后 `run_drill` 得 `verified_ok=False`、detail 以 `wal_discontinuous: ` 开头且含 `reversed_interval`、`restored_tables is None`、`pg_database` 里 `_drill_%` 计数为 0（未建隔离库）；④证据完好时 drills 通过闸门，detail 含「WAL 证据已校验」与 `start_lsn` |

## 4. 与任务卡的三处偏差（如实说明）

1. **「`dfc/cli/backup.py` 的 restore 命令」不存在**。全仓库无 restore 命令（`dfc/cli/` 15 个模块里没有 `restore.py`，`dfc/services/system/` 也没有 restore 模块）；唯一真实把 dump 灌进库的路径是演练 `run_drill`。故校验闸门接在 `run_drill` 建隔离库之前，并做成可复用的 `verify_restore_wal(record)`，将来的 restore 命令直接调它即可。
2. **区间方向**：卡里写 `start <= checkpoint`，与 PG 语义相反（checkpoint 在采集之前），按卡实现会把正常备份全判为不连续。实现取 `checkpoint_lsn <= start_lsn`，相等只标记 `interval_empty`。
3. **单测里的「run_backup 替身」**：`run_backup` 内部必跑真 `pg_dump`/`pg_restore --list`，用替身替掉 db 也得替 pg 子进程，测到的是替身而非本卡逻辑。改为：单测直接用 `create_generation(extra={"wal": ...})` 断言证据进 manifest、用假 handle 断言采集契约；「`row["wal"]` → manifest」这一条放到集成测试用真库断言（更强：直接比 `manifest.extra.wal == row["wal"]`）。

## 5. 未做 / 风险

- **真 WAL 归档未做**：没有 `archive_mode=on`、`archive_command`/`archive_library`、`pg_wal` 段文件收集、归档完整性（`pg_verifybackup`）、跨机回读、按 LSN 的 PITR。当前证据只能回答「这份 dump 对应哪个 WAL 位置、哪个 timeline」。
- **连续性只覆盖区间内部一致性**：`checkpoint_lsn <= start_lsn` + timeline 一致；不校验「`start_lsn` 之后到灾难前的 WAL 是否齐全」（无归档就无从校验）。
- **`pg_control_checkpoint()` 权限**：普通备份账号常被拒，此时记录只有 `start_lsn`、`error` 写明缺 checkpoint；闸门按 `incomplete` 跳过——这是设计选择，但意味着「低权限账号的备份永远无法被校验」，需要权限侧（`pg_read_all_settings`）或改用 `pg_control_system()` 才能补上。
- **timeline 交叉校验目前只用记录自身的 timeline**：`verify_interval` 支持 `expected_timeline`，但 `verify_restore_wal` 没传（恢复目标库的 timeline 要在建库后才知道，早于建库的闸门拿不到）。真 PITR 时应在恢复后补一次 timeline 比对。
- **并发文件**：`dfc/cli/backup.py` 与 `task-138` 共享，drill 重构后本卡的 4 例集成测试已复跑通过；若 drill 侧再改 `_LiveDrillRunner`，需重跑 `tests/integration/test_backup_wal_evidence.py`。
