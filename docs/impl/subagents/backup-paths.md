# backup catalog / 对象根「不能与 PGDATA 同卷」守卫 + 显式旁路报告

> 任务：`task-130`——把「catalog 与对象根必须与 PGDATA 分卷」从口头约定变成**可判定的配置守卫**，并给一条**默认关闭、留痕**的显式旁路；只做判定与接入，不做任何真迁移。
> 执行人：子代理 `backup-paths`；工作目录 `C:\Users\black\Desktop\WorkerSpace\DFC`。
> 边界遵守：只改 `dfc/services/system/backup_paths.py`（新增）、`dfc/cli/backup.py`、`dfc/common/errors.py`、`tests/unit/test_errors.py`、`tests/unit/test_backup_paths.py`（新增）与本报告；**未碰** `dfc/services/system/backup_retention.py`（task-128 在改）、`dfc/services/model/**`、`dfc/store/migrations/**`、`tests/integration/test_runtime_*.py`、`docs/design/**` 与差异台账；未跑全量集成；未执行任何 git 命令；未用 venv。

## 0. 一句话结论

`catalog`（与对象根）和 `PGDATA` 同卷时，`dfc-backup` 在**登记台账/删除任何东西之前**就以闭集错误 `common.bad_config`（HTTP 500 语义的配置错误）拒绝，CLI 退出码 `2`（该 CLI 的配置错误约定 `common.EXIT_CONFIG`）；`DFC_BACKUP_ALLOW_SAME_VOLUME=1`（或调用方传 `allow_same_volume=True`）可显式放行，但每次都会 `log.warning`，并把 `bypassed=True` 连同 `catalog_root`/`pgdata` 写进 `backup_ready` 事件与 `retention execute` 的 JSON 输出，事后可审计。`PGDATA` 探不到（远端库、无权限、连不上）时**告警放行**，不把正常部署卡死。

## 1. 判定口径与取舍（为什么这么判）

| 情形 | 行为 | 理由 |
| --- | --- | --- |
| 能算出同卷 + 未旁路 | 拒绝（`BackupPathError` ⊂ `ApiError`，err=`common.bad_config`） | 一次盘满/盘坏同时带走主库与唯一恢复路径，正是 PITR 要防的那类故障；靠「运维记得分盘」不成立 |
| 能算出跨卷 | 放行，`reason="cross_volume"` | 正常部署 |
| 同卷 + 显式旁路 | 放行，`bypassed=True` + `log.warning` | 确有「catalog 另有异地副本」的部署需要一条明路，但必须留痕 |
| `PGDATA` 未知 | 告警放行，`reason="pgdata_unknown"`、`checked=False` | 拒绝优先于放过，但「探不到」不等于「同卷」；远端 PG 的部署不该因为守卫不可用而全线停摆。设 `DFC_PGDATA` 可让它变成可判定 |
| catalog 未配置（`None`/空串） | 不检查、不告警 | 沿用 `open_catalog(None) -> None` 的既有语义 |

两个平台分支（`dfc/services/system/backup_paths.py:59` `same_volume`）：

- **Windows**：按 `os.path.splitdrive` 的盘符比较，大小写不敏感（`C:` vs `c:` 视为同卷，UNC 的 `\\host\share` 也走这一段）。
- **POSIX**：按 `os.stat().st_dev` 比较；`stat` 失败（跨平台路径、无权限、路径不存在）时退回 `os.path.commonpath` 前缀判断，并且**倾向判成同卷**——探测失败不该变成静默放行。
- 分支选择用「`splitdrive` 是否给出 drive」决定，而不是 `os.name`/`sys.platform`，所以两条分支在一台 Windows 开发机上都能被单测直接驱动。

## 2. 代码改动（文件:行号）

### 2.1 新模块 `dfc/services/system/backup_paths.py`（258 行）

| 位置 | 内容 |
| --- | --- |
| `:33` `PGDATA_ENV = "DFC_PGDATA"` | PGDATA 显式配置，设了就不必每次问 PG |
| `:36` `ALLOW_SAME_VOLUME_ENV = "DFC_BACKUP_ALLOW_SAME_VOLUME"` | 旁路开关（默认关闭） |
| `:39` `BAD_CONFIG_ERR = "common.bad_config"` | 闭集错误码 |
| `:45` `class BackupPathError(ApiError)` | 继承 `ApiError` 以落在闭集码上，CLI 按类型映射配置错误退出码 |
| `:59` `same_volume(a: Path, b: Path) -> bool` | 盘符 / `st_dev` / 前缀回退三级判定 |
| `:86` `pgdata_dir() -> Path | None` | 环境 → `SHOW data_directory` → `None`，绝不猜 |
| `:98` `pgdata_dir_async(db=None)` | 优先复用调用方连接池（`db.fetch_value("SHOW data_directory")`），失败降级为「未知」 |
| `:114` `_show_data_directory_sync()` | 懒加载 `config.require_dsn()` + `psycopg.connect(connect_timeout=5)`，任何异常返回 `None` |
| `:142` `_bypass_allowed(allow_same_volume)` | 显式参数优先，否则读环境（只认 `1/true/yes/on/y/t`） |
| `:149` `_evaluate(root, data_dir, allowed)` | 唯一判定点：未知→warning，同卷+旁路→warning+`bypassed`，同卷未旁路→`log.error` 后抛错 |
| `:205` `catalog_volume_check(...) -> dict` | 可审计结果（`checked/reason/catalog_root/pgdata/same_volume/bypassed`） |
| `:229` `catalog_volume_check_async(...)` | async 版，供服务进程复用连接池 |
| `:248` `ensure_catalog_not_on_pgdata(...) -> None` | 任务要求的「同卷即拒」入口，薄封装 |

错误消息刻意不带本机绝对路径（路径只进日志），满足 `tests/unit/test_errors.py` 的「对外 message 不得泄露实现细节」约定。

### 2.2 错误码登记（闭集，两处必须同步）

- `dfc/common/errors.py:54`：新增 `"common.bad_config": (500, "备份目录配置不被接受，请检查部署配置或联系管理员")`，紧跟 `"config.invalid"`。**没有复用 `config.invalid`**：那条的语义是「服务配置整体不可用」，这里是「这一个动作的配置不被接受」，混用会让排障指向错误方向。
- `tests/unit/test_errors.py:321`：加入 `EXTRA_REGISTERED_ERRS`（带注释说明契约 §3.2 表只列端点级错误、这条是实现细化码，待设计方回填）。不加这里 `test_err_spec_matches_contract_exactly` 必红。

### 2.3 `dfc/cli/backup.py` 接入

| 位置 | 改动 |
| --- | --- |
| `:77` `from dfc.common.errors import ApiError`、`:84` `from dfc.services.system import backup_paths` | 新增导入 |
| `:781-783`（`async def run_backup`） | 在 docstring 后、`dsn_fields(dsn)` 与 `ledger.record_run` **之前**取 `catalog_root = getattr(catalog, "root", catalog)` 并 `await backup_paths.catalog_volume_check_async(catalog_root, db=db)`。放在最前是为了不留悬着的 `running` 行、也不让 readiness 误以为「正在备份」。兼容两代调用方（传 `Path` 或已打开的 `Catalog`） |
| `:1513-1516`（`_serve`，紧跟 `try:`） | 起服务时先判一次，配置不成立就不进入备份循环；结果存 `volume_guard` |
| `:1539`（`_emit("backup_ready", ...)`） | 新增 `volume_guard=volume_guard` 字段：`bypassed=True` 在服务事件流里有痕迹 |
| `:1772` `volume_guard: dict | None = None`（`retention_main` 里） | 供最终 JSON 输出；只有 `retention-execute` 会填 |
| `:1812-1834`（`retention execute` 分支） | 先算 `object_root`，再对 catalog 与 object_root **各判一次**；任一 `bypassed` 就额外 `log.warning` 一段含完整 `volume_guard` 的记录（删除是不可逆动作，旁路必须能在执行日志里查到） |
| `:1869` | `except (retention.RetentionError, backup_catalog.CatalogError, backup_paths.BackupPathError)` → stderr JSON + `EXIT_CONFIG` |
| `:1872` | 顺手修了一个既存 bug：`except ApiError as exc:` 里读 `exc.code`（`ApiError` 没有这个属性）→ 真走到这条分支就是 `NameError`。改为输出 `{"ok": false, "err", "message"}` 并 `return common.EXIT_CONFIG` |
| `:1884-1886` | 成功输出从 `{"ok", "result"}` 变为 `{"ok", "result", "volume_guard"}`（纯增量；`tests/integration/test_backup_retention.py:461` 只断言 `ok`/`result.summary.candidates`，已复核不受影响） |
| `:2100`（`guardian_main`） | 新增 `except backup_paths.BackupPathError` → JSON + `EXIT_CONFIG`：到点备份（`_scheduled_runner` → `run_backup`）同样受守卫约束，配置不成立按配置错误退出、不重试不打栈 |
| `:2289`（`main()` 的 `extra_handlers`） | 新增 `(backup_paths.BackupPathError, common.EXIT_CONFIG)`：让 `_serve` 里的守卫失败也走退出码 2，而不是落到 `common.launch` 的通用 1 |

`dfc/app.py` **未改**：全仓 grep 确认它在启动时不初始化 catalog（只有无关的 `backup_gate_mode`），没有可接入点，故此处记为「不适用」而不是漏做。

`dfc/services/system/backup_catalog.py` **未改**（卡里允许改）：`open_catalog()` 是库层入口，单测与工具链都在用它建临时 catalog；把守卫塞进库层会让 `tests/unit/test_dcg_catalog.py` 这类纯文件操作也被绑定到 PG 上，且遮蔽「这是 CLI 的部署前置检查」这层语义。守卫放在 **CLI 入口**（`run_backup` / `_serve` / `retention execute` / `guardian_main`），也正好对应「拒绝启动、拒绝相关命令」的验收口径。

## 3. 单测 `tests/unit/test_backup_paths.py`（新增，19 条）

| 用例（行号） | 断言要点 |
| --- | --- |
| `:44` 同卷未旁路 → 拒绝 | `err == "common.bad_config"`、`http_status == 500`、message 非空且**不含** catalog/PGDATA 绝对路径、有 `ERROR` 日志 |
| `:67` 跨卷放行 | `checked=True`、`same_volume=False`、`bypassed=False`、`reason="cross_volume"` |
| `:79` 环境旁路 | `bypassed=True` 且有 `WARNING` 日志 |
| `:94` 显式参数旁路 | 不设环境也放行 |
| `:106` 显式 `False` 压过环境 `=1` | 仍拒绝（给自动化/演练留的收紧口） |
| `:119` 环境只认真值 | `=0` 仍拒绝 |
| `:129` PGDATA 未知 | `checked=False`、`reason="pgdata_unknown"`、有 `WARNING`、不抛 |
| `:144` catalog 未配置 | `{"checked": False, "reason": "unconfigured", ...}`，`None`/`""` 同语义 |
| `:156` 显式 `pgdata` 参数优先于环境 | 报告里回显显式路径 |
| `:169` async 版走连接池 | `_FakeDb.fetch_value("SHOW data_directory")` 返回 PGDATA 后同卷 → 拒绝 |
| `:190` **Windows 盘符分支** | monkeypatch `os.path.splitdrive`：`C:` vs `C:`/`c:` → 同卷；`C:` vs `D:`、`//host/a` vs `//host2/a` → 不同卷 |
| `:201` **POSIX `st_dev` 分支** | monkeypatch `splitdrive` 为空 + `Path.stat`：`st_dev` 相同 → 同卷，不同 → 不同卷（只替换测试关心的路径，其余 `Path.stat` 原样放行，避免污染 pytest 自身） |
| `:219` `stat` 失败回退 `commonpath` | `/data/pg` vs `/data/backup` → 判同卷（拒绝优先）；`/data/pg` vs `/opt/backup` → 不同卷 |
| `:240`/`:247`/`:256` `pgdata_dir()` | 环境去空白、退到 `SHOW data_directory`、都拿不到 → `None` |
| `:263` `pgdata_dir_async` 降级 | 连接池抛错 → `None`；`db=None` 也 → `None` |
| `:279` **`run_backup` 守卫先于台账** | 传 `dsn=""`（若守卫不在最前，`dsn_fields("")` 会先炸出别的异常）仍抛 `BackupPathError` |
| `:312` **`retention execute` 退出码** | `cli.main([... "retention","execute","PLAN-MISSING" ...])` 同卷未旁路 → `2`，stderr 含 `common.bad_config` 且**不含** `PLAN-MISSING`（证明没走到读 plan） |

## 4. 真实验证输出

环境：`python 3.13.3`（未用 venv），`PYTHONIOENCODING=utf-8`，`DFC_TEST_DB=dfc_test_t130`、`DFC_PGPW=111111`；`-o addopts=""` 是为了让 pytest 打印汇总行（仓库默认 `addopts="-q"`）。

```text
$ python -m pytest tests/unit/test_backup_paths.py -o addopts=""
tests\unit\test_backup_paths.py ...................                      [100%]
============================= 19 passed in 5.56s ==============================

$ python -m pytest tests/unit/test_errors.py tests/unit/test_backup_units.py \
    tests/unit/test_backup_drill.py tests/unit/test_backup_schedule_unit.py \
    tests/unit/test_backup_protection_unit.py tests/unit/test_backup_retention_dual_signature.py \
    tests/unit/test_dcg_catalog.py -o addopts=""
============================ 132 passed in 20.63s =============================

$ python -m pytest tests/integration/test_backup_retention.py -k cli -o addopts=""
tests\integration\test_backup_retention.py ..                            [100%]
====================== 2 passed, 16 deselected in 0.93s =======================
```

## 5. 端到端证据（真 `cli.main`，未 mock 判定）

一次性脚本（`PYTHONPATH=.`，`DFC_PGDATA` 指到 catalog 自身目录，`open_catalog` 建真 catalog）：

```text
# 未旁路
$ PYTHONIOENCODING=utf-8 DFC_TEST_DB=dfc_test_t130 DFC_PGPW=111111 python /tmp/t130_e2e.py
EXIT 2
[stderr] 拒绝 backup catalog 与 PGDATA 同卷：catalog=...\catalog pgdata=...\catalog（如确需同卷，请用 DFC_BACKUP_ALLOW_SAME_VOLUME=1 显式放行并保证 catalog 另有异地副本）
[stderr] {"ok": false, "error": "common.bad_config: 备份 catalog/对象根不能与数据库数据目录位于同一块磁盘（卷）上：…"}

# 旁路 DFC_BACKUP_ALLOW_SAME_VOLUME=1
EXIT 2
[stderr] 已显式放行「catalog 与 PGDATA 同卷」（DFC_BACKUP_ALLOW_SAME_VOLUME=1）：catalog=... pgdata=...
[stderr] retention execute 走了同卷旁路，需要在执行记录里能查到：{"catalog": {..., "bypassed": true}, "object_root": {"checked": false, "reason": "unconfigured", ...}}
[stderr] {"ok": false, "error": "非法 plan_id：'PLAN-X'"}
```

两次都是退出码 2（前者是配置错误，后者是同一个 CLI 的 plan 不存在），但失败原因不同：未旁路时**根本没走到读 plan**，旁路时越过了守卫、在执行前被 `RetentionError` 拦住——正是期望的先后顺序。

## 6. 未覆盖风险 / 需要下游知情

1. **`_serve` 的守卫没有单测**：起服务要真 DSN + PG，本卡不跑集成。已通过 `main()` 的 `extra_handlers` 保证异常 → 退出码 2 的路径存在，但「服务启动时同卷 → 立刻退 2」只做了代码审查与端到端 CLI 等价路径验证。
2. **`run_backup` 的守卫只用单测覆盖到「拒绝」分支**：没跑过一次真的 `pg_basebackup`（本卡明确不做真备份/迁移）。放行分支的正确性依赖 `_evaluate` 的其它用例。
3. **POSIX 分支只在 Windows 上靠 monkeypatch 驱动**，没有真 Linux 跑过；`st_dev` 与 `commonpath` 的真实文件系统行为（尤其 btrfs 子卷、bind mount 的同 `st_dev` 场景）未验证。
4. **`commonpath` 回退是「保守判同卷」**：探测失败（例如 catalog 父目录不可 `stat`）可能把跨卷误判成同卷而拒绝部署——这是有意的 fail-closed 取舍，但排障时会表现为「明明分盘却报同卷」，届时需设 `DFC_PGDATA` 或检查权限。
5. **Windows 上的假阳性来源**：同盘符但用挂载点/junction 把目录指到另一块卷时，本守卫按盘符判成同卷（拒绝）；UNC 上不同 share 视为不同卷、同一 share 内视为同卷（share 背后可能跨卷）。两种都是「宁可拒绝」，但都需要运维用旁路或改盘符布局。
6. **`PGDATA` 未知时放行**：远端 PG（`SHOW data_directory` 返回服务器路径，与本机卷无对应关系）、无 `pg_control` 读取权限、连不上（5s 超时）都会走到这条。这类部署的守卫实际上是「不生效」，只能靠 `DFC_PGDATA` 显式配置或部署层检查兜住——建议后续在设计文档里把「远端 PG 部署必须设 `DFC_PGDATA`」写成硬要求（本卡不改设计文档）。
7. **每次 CLI 检查可能多一次 5s 连接尝试**（未设 `DFC_PGDATA` 且 PG 不可达时）。`_serve`/`run_backup` 复用连接池，不受影响；`retention execute` 走同步 `psycopg.connect`，最坏多 5s。
8. **契约 §3.2 表未回填** `common.bad_config`：按边界未改 `docs/design/**`，只在 `EXTRA_REGISTERED_ERRS` 里留了注释；设计方回填契约表时应连同这条注释一起收敛。
9. **`retention plan`/`approve` 不做卷检查**（有意）：只守「删除」这个不可逆动作，避免把只读的 dry-run 也拦掉；因此 `plan` 的 JSON 里 `volume_guard` 为 `null`。
