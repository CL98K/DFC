# task-134：维护意图门禁 + 连续两次就绪 实施报告

- 任务来源：台账 `docs/impl/文档与实现差异.md` §3.8 第 43/44 条 / `task-134`（子代理 `alerts-semantics`）。
- 一句话：把「控制服务退出算不算故障」和「控制服务算不算恢复」从**退出码 + 进程存活**改成**维护意图 + 连续两次服务就绪**——`exit 0` / `SIGTERM` 单独不再豁免，缺意图的可信退出仍按非预期退出报 critical；恢复必须连续两次就绪证据，单次只记 `starting`。
- 未触发：真实 `kill -TERM`/维护窗口端到端演练、生产库执行 DDL、全量集成测试、`git`。

## 1. 设计口径（原文，逐条落地）

`docs/design/可观测性.md:229`：

> api/sched/resource/node 进程——可信 OS supervisor 证明非预期退出/启动失败立即 fault/critical；
> **只有与该目标/进程代次匹配、退出前已冻结且仍有效的维护意图才证明预期停止；exit 0、收到 SIGTERM 或走 shutdown 代码路径本身都不足以豁免，缺该意图的可信退出仍按非预期退出报警**；
> 恢复须**新进程身份核实且连续 2 次服务就绪证据**通过，不能仅凭 PID/端口/启动命令成功。

`docs/design/部署与运维.md:255`：

> 维护窗口**最长 900 秒、不自动延长**，超时重新授权；**不改写原始观测/告警段，不确认或清除真实故障**；异常退出、续租失败、依赖/身份/备份故障、非目标角色故障及任何未知状态仍实时告警；窗口到期仍未恢复也须告警。

四类落地判据：

> 注：卡面写的 `docs/design/可观测性设计.md` 在仓库里不存在，实际文件是 `docs/design/可观测性.md`（§6.3 在 `:229` 附近），本报告按实际路径引用。

| # | 判据 | 实现位置 |
| --- | --- | --- |
| 1 | 可信退出 = `exit 0` 或 `SIGTERM`（`-15`） | `dfc/services/system/alerts.py:317 clean_exit_code` |
| 2 | 可信退出 **且** 命中有效窗口 = 预期停止 | `alerts.py:327 expected_stop_authorized` + `monitor.py:1735 _record_exit` |
| 3 | 窗口：最长 900 秒、不自动延长、可撤销、按组件 | `dfc/services/system/maintenance.py` + `dfc_maintenance_window` 表 CHECK |
| 4 | 恢复：连续 2 次就绪（同一份心跳不算两次） | `monitor.py:964 _HealthStreak` + `:1472 _note_control_readiness` |

判据 4 的落点是**控制服务（api/sched/resource/node）的恢复收口**：`_evaluate_node_components` 走的节点组件链在库侧已有 `positive_streak` 连续两次门限（`dfc/store/schema/delta.sql` 的 `dfc_component_*` 段、`dfc/services/monitor/components.py::plan_component_alert`），缺的正是这里——原先「进程活着跑满 `stable_seconds` 就写 healthy」，把「没退出」当成了「服务好了」。

## 2. 行为矩阵（实测口径）

| 场景 | 平台告警 | supervision 动作 |
| --- | --- | --- |
| `exit 1` / `kill -9`，无窗口 | `control_service_abnormal_exit`/`abnormal_exit`（critical） | 退避重启 |
| `exit 0`，无窗口 | `control_service_abnormal_exit`（critical）——**这是本次收紧的语义** | 退避重启 |
| `-15`(SIGTERM)，无窗口 | `control_service_abnormal_exit` | 退避重启 |
| `exit 0`，命中的窗口 | 不写 | `action=stop`，事件带 `maintenance_window_id` |
| `-15`，命中的窗口 | 不写 | `action=stop`，事件带 `maintenance_window_id` |
| `kill -9`，命中窗口 | **仍报 critical**（窗口豁免不了被 kill/崩溃） | 退避重启 |
| 门禁查询抛异常 | **fail-closed**：仍报 critical + `_platform_errors += 1` | 退避重启 |
| 无门禁（无 DSN/未注入） | 无（本进程也没有告警出口） | 保留旧口径：`exit 0` = 正常停止不重启 |

`SIGTERM` 在 Python 里是负返回值（`-15`），`clean_exit_code` 用 `{sig.value for sig in EXPECTED_STOP_SIGNALS}` 判，`signal.SIGTERM` 是 `Signals` 枚举，`.value == 15`。

## 3. 改动文件

| 文件 | 位置 | 内容 |
| --- | --- | --- |
| `dfc/services/system/maintenance.py`（新，218 行） | `:1-33` | 模块 docstring：四条语义 + 为什么窗口不是静音开关 |
| | `:35`/`:39-40`/`:55` | `MAX_WINDOW_SECONDS = 900`、`SCOPE_CONTROL_SERVICE/SCOPE_USER_ALL`、`ACTIVE_WINDOW_SQL` |
| | `:69` | `@dataclass(slots=True) class MaintenanceWindow`（id/scope/component/owner_instance/owner_epoch/operation_ref/reason/actor_id/starts_at/ends_at/cancelled_at/created_at + `from_row` + `is_global`/`lifetime_seconds`） |
| | `:117` | `validate_window(window)`：scope 闭集、`user_all`→component 必须空、`control_service`→四角色、tz-aware、`ends_at > starts_at`、`≤ 900s`、reason/actor_id 非空 |
| | `:151` | `window_covers(window, *, component, now)`：撤销/过期/角色不符都不命中；`component=None` 只认全局窗口 |
| | `:175` | `async active_window(db, component, now)`：`await db.fetch_one(...)`（`dfc.store.pg.Database` 的异步风格） |
| | `:191` | `active_window_sync(dsn, component, now, *, connect_timeout, statement_timeout_ms)`：monitor CLI 用的同步版，同一条 SQL |
| `dfc/store/schema/delta.sql` | `:2052-2118`（新 §20，插在 §19 之后、`COMMIT;` 之前） | `CREATE TABLE IF NOT EXISTS public.dfc_maintenance_window` + 6 条 CHECK（`ck_maintenance_window_scope/component/order/length/reason/actor`）+ 9 条中文 `COMMENT` + `ix_maintenance_window_component` 部分索引 |
| `dfc/services/system/alerts.py` | `:314`/`:317`/`:327` | `EXPECTED_STOP_SIGNALS`、`clean_exit_code`、`expected_stop_authorized`（**只追加**，未改 task-132 的任何行） |
| `dfc/cli/monitor.py` | `:249`/`:253`/`:256` | `READY_STREAK = 2`、`READY_SAMPLE_SECONDS = 15.0`、`READY_EVIDENCE_MAX_AGE_SECONDS = 180.0` |
| | `:259`/`:267` | `CONTROL_COMPONENTS`（角色→`dfc-*` 组件名）、`_CONTROL_STATUS_SQL` |
| | `:964` | `class _HealthStreak`（`streak/reset/observe`，`observe` 返回 `healthy/starting/not_ready/skipped`） |
| | `:1065-1066`/`:1122-1132` | `Supervisor.__init__` 新增 `maintenance_gate` / `ready_probe` 注入位；未注入且 `_platform_dsn` 非空时装默认实现 |
| | `:1350` | `_control_recovered`（不变，仍「每角色只收口一次」） |
| | `:1365` | `_default_maintenance_gate(role)`：`maintenance.active_window_sync`；`owner_instance` 与当前 `state.instance`（`role@host:pid`）不符时记 `monitor_maintenance_mismatch` 且不命中 |
| | `:1392` | `_maintenance_window(role)`：门禁异常 fail-closed |
| | `:1415` | `_default_ready_probe(role)`：查 `dfc_component_status`，要求 `instance_id` 一致 + `liveness=alive` + `readiness=ready` + `quality=valid` + 证据龄 ≤180s |
| | `:1453` | `_ready_evidence(role)`：探针缺失返回 `None`（保留旧口径），异常返回 `False` |
| | `:1472` | `_note_control_readiness(role, *, now)`：单次就绪只记 `monitor_control_starting`，连续 2 次才 `_control_recovered` |
| | `:1719-1731` | `check(role)`：把 `self._control_recovered(role)` 换成 `self._note_control_readiness(role, now=self._clock())` |
| | `:1735-1800` | `_record_exit`：退出时重置 streak/就绪态；预期停止改由「可信退出 + 命中窗口」判定；`action=stop` 与退避两条路径的字段都带 `maintenance_window_id` |
| `tests/unit/test_maintenance_window.py`（新） | 全文 | 窗口命中/边界/撤销/全局 vs 角色、`validate_window` 8 组拒绝 + 3 组上限边界、`_FakeDb` 断言 SQL 与参数、`clean_exit_code`/`expected_stop_authorized` 参数化、6 条 Supervisor 级门禁用例（含 fail-closed、window 豁免不了 `-9`、崩溃码不查门禁） |
| `tests/unit/test_health_streak.py`（新） | 全文 | `_HealthStreak` 单测（单次 starting、两次 healthy、间隔不足 skipped、not_ready 归零、按目标隔离、`reset`）+ Supervisor 级 6 条（单次不收口、第二次收口且只收一次、not_ready 永不收口、无探针保留旧行为、探针异常不收口、退出清零、四角色同一判据） |

## 4. 并发处理（与 task-128 / task-132）

- **`dfc/cli/monitor.py` 本代理独占**，无冲突。
- **`dfc/store/schema/delta.sql`（与 task-128 共享）**：先 `grep -n "§19\|row_schema jsonb"` 定位，确认 `ALTER TABLE ... ADD COLUMN IF NOT EXISTS row_schema jsonb` 在 §19（`:2036`）且 task-128 的 retention 双签名三列已落盘在 §19 之前的 `:2020-2022`（`cosigner_fingerprint/cosigner_signature/cosigner_key_version`，DDL 段 `f8dedf0`）。本卡的 §20 表 **插在 §19 的 `COMMENT ON COLUMN ... row_schema` 之后、原 `COMMIT;` 之前**（`:2052-2118`），**没有追加到文件末尾**，双方互不覆盖。
- **`dfc/services/system/alerts.py`（与 task-132 共享）**：动前只读，发现 task-132 **已落盘**（`PLATFORM_TARGET_PROBE_RULES`、`platform_target_probe`、`dfc/services/system/alert_targets.py` 的 `probe_*`、monitor 里的 `self._alert_target_probes`），因此采用最小侵入：只在 `platform_target_probe()` 之后、`SEVERITY_FALLBACK` 注释之前**追加两个纯函数 + 一行 `import signal`**，未重写任何判定段，也未触碰五类目标探测。
- 回归验证时发现 `tests/unit/test_monitor.py::test_zero_exit_is_a_normal_stop_and_is_not_restarted` 因新语义变红（它有 `max_failures` 但**没有 DSN、没注入门禁**）。处理方式不是放宽语义，而是把「无门禁」显式建模为「保留旧口径」（`monitor.py:1755-1763`）：没有 DSN 时既读不到意图、也没有平台告警出口，此时把 `exit 0` 当正常停止；生产路径 `main()` 有 DSN 就装默认门禁，仍走收紧后的判定。该既有用例现在原样通过。

## 5. 验证（真实命令与数字）

```
PYTHONIOENCODING=utf-8 DFC_TEST_DB=dfc_test_t134 DFC_PGPW=111111 \
  python -m pytest tests/unit/test_maintenance_window.py tests/unit/test_health_streak.py -q
→ 50 passed
```

```
PYTHONIOENCODING=utf-8 ... python -m pytest tests/unit/test_monitor.py -q
→ 14 passed            # 含 test_zero_exit_is_a_normal_stop_and_is_not_restarted
```

```
PYTHONIOENCODING=utf-8 ... python -m pytest tests/unit -q -p no:randomly
→ 见 §5.1 全量单元结果
```

落盘前 `ast.parse` 自检：`monitor.py` / `maintenance.py` / `alerts.py` / 两个测试文件全部 `ok`。

未执行：`tests/integration/test_platform_health_alerts.py`（该文件不在本卡写范围，且其 `_recording_supervisor` 无 DSN，正是 §4 里「无门禁保留旧口径」路径；按卡面「不跑全量集成」未跑）。生产库 DDL 未执行。真实 `kill -TERM` + 窗口命中演练未做。

三个文件合并跑的一次：`tests/unit/test_maintenance_window.py` + `test_health_streak.py` + `test_monitor.py` → 64 dots 全过（50 新 + 14 既有）。

### 5.1 全量单元套件结果

```
PYTHONIOENCODING=utf-8 DFC_TEST_DB=dfc_test_t134 DFC_PGPW=111111 \
  python -m pytest tests/unit -q -p no:randomly --tb=no --junit-xml=/tmp/u134.xml
→ EXIT=0；junit 汇总 tests=3717, failures=0, errors=0, skipped=11
```

（首轮跑该套件时曾有 3 条红：`test_monitor.py::test_zero_exit_is_a_normal_stop_and_is_not_restarted` 是真实语义冲突，已按 §4 末段用「无门禁保留旧口径」修掉；`test_platform_health_four_targets.py` 两条在单独重跑时即通过，判定为 task-132 并发落盘期间的瞬时中间态，未改其任何代码。）

## 6. 未覆盖风险

1. **`dfc_maintenance_window` 表未在任何库执行**（只写了 DDL）。表不存在时 `active_window_sync` 抛 `UndefinedTable`，被 `_maintenance_window` fail-closed 吞成「按非预期退出报警」——安全但会持续噪声，且窗口永远不命中。部署顺序必须是「先跑 §20 DDL，再上线本版本 monitor」。
2. **`exit 0` 且无 DSN 时仍是旧口径**（不报、不重启）。这是为不破坏既有用例且不在无告警出口时制造重启循环的取舍；若生产环境漏配 DSN，这条判定会静默退回旧语义。
3. **代次匹配用 `owner_instance`（`role@host:pid`），没有独立 epoch 计数器**。`owner_epoch` 列只做变更关联写入，不参与判定；PID 复用（极端快速重启 + 同 PID）理论上能骗过代次比对。
4. **真实维护窗口未演练**：没跑过「登记窗口 → `kill -TERM` → 不写告警 → 窗口过期后再 `kill -TERM` → 立即告警」的端到端，也没验证事件里 `maintenance_window_id` 在真实日志/表里的可见性。
5. **窗口登记入口不在本卡范围**：只有 DDL + 读侧（`active_window`/`active_window_sync`），没有写 `dfc_maintenance_window` 的 API/CLI，也没有和变更单（`operation_ref`）登记流程打通；运维目前只能手写 INSERT。
6. **就绪证据依赖 `dfc_component_status` 的 freshness（≤180 秒）**。组件自报停摆超过 180 秒时，即使服务其实就绪也不会收口（fail-closed，方向安全但可能让 critical 挂更久）。
7. **恢复只覆盖 supervisor 自管进程**：`_note_control_readiness` 在 `check(role)` 里，`no_supervise` 路径不会走到它，外部托管进程的恢复仍靠别处。

## 7. 回滚考虑

- 代码层面：`_record_exit` 的两处判定与 `check()` 的收口调用是唯一行为开关，回滚只需还原这两段（`monitor.py:1719-1800`）与三个常量；`maintenance.py`、`alerts.py` 的新增函数是纯附加，留着不影响旧行为。
- 数据层面：§20 只新增一张表和一条索引，回滚 `DROP TABLE public.dfc_maintenance_window` 即可，不触碰既有表。
