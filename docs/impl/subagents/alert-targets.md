# 五类平台告警目标真实探测（task-132）

日期：2026-12-05；范围：`dfc/services/system/alert_targets.py`（新）、`dfc/cli/monitor.py`、`dfc/services/system/alerts.py`、`tests/unit/test_alert_targets.py`。
未改：`docs/design/可观测性.md`、差异台账、`dfc/store/schema/*.sql`、`dfc/runtime`、`dfc/services/model`、`dfc/services/operator`。

## 1. 结论

五类目标（identity / backup_chain / broker / host_budget / sampler）现在都有独立、可注入、可单测的探测函数。统一契约：

```python
{"status": "healthy" | "degraded" | "unknown",
 "reason_code": <闭集常量>,
 "observed_at": <ISO8601 UTC>,
 "evidence": {...}}
```

「数据源缺失 / 不可读 / 空 / 缺行 / 字段类型不对」一律 `unknown` 且必带 `reason_code`，**不会**落到 `healthy`。`unknown` 不允许配 `reason_code="healthy"`，`healthy` 也不允许配其它原因（`validate_result` 强校验，越界抛 `TargetProbeError`）。

## 2. 五类探测语义（`dfc/services/system/alert_targets.py`）

| 目标 | 事实源 | healthy | degraded | unknown（原因） |
| --- | --- | --- | --- | --- |
| identity `:305` | `dfc_node_identity` 聚合行（`read_identity_facts`） | 行存在且 `active_identities > 0` | `active_identities == 0` → `identity_revoked_all` | 无 reader `source_not_configured`；reader 抛异常 `source_unreadable`；`None` `source_unavailable`；无该节点行 `identity_not_registered`；字段缺失/非 int/负数/布尔 `source_malformed` |
| backup_chain `:367` | `read_backup_facts`（`dfc_backup_run`/`dfc_backup_drill`） | `state=ok` 且 `age_seconds <= 900` | `state=stale` 或 age 超 RPO → `backup_rpo_exceeded`（等于 900 仍 healthy，901 才降级） | `state=missing` → `backup_no_success`；坏 `state` / 负年龄 → `source_malformed`；事实源缺失 → `source_*` |
| broker `:489` | 受信 broker 预算事实（当前无写入者） | 有预算/计量且 `used < quota` | `used >= quota` → `broker_budget_exceeded`；`write_rejected` → `broker_write_rejected` | 无事实 `broker_no_trusted_source`；`quota<=0`/单位空 `broker_metering_missing`；reader 异常 `source_unreadable` |
| host_budget `:561` | `dfc_node.quota/running/sampled_at` | `0 < running < quota` 且计量齐全 | `running == quota` → `host_budget_at_capacity`；`running > quota` → `host_budget_exceeded` | 未登记节点/资源不匹配 `host_budget_not_registered`；缺 `sampled_at`、`quota<=0`、负数/非 int/浮点 `host_budget_metering_missing` 或 `source_malformed` |
| sampler `:635` | 通道最后可信成功时刻 + 连续失败数 | `since` 距今 `<= 180s` 且 `failures < 3` | —（现状只用 unknown 表达失鲜/失败，保留既有 `SamplerChannelGate` 的 180s/3 次阈值） | `> 180s` → `sampler_stale`；`failures >= 3` → `sampler_failures`；无 anchor 也 `sampler_stale`；reader 异常 `source_unreadable` |

边界取「等于阈值仍在窗口内」：`180s`、`2` 次失败、`900s`、`running == quota` 都不算越界（最后一条按设计 §6.3「满载不能直接 critical」判为 degraded 证据，落库仍由既有硬预算闸门决定）。

`probe_snapshot()` `:739` 聚合五类：无 facts → `source=unknown/source_not_configured`，backup/broker 明确 `unknown`，identity/host_budget 因按节点枚举而为空（空列表不等于健康）；reader 异常 → `source=unknown/source_unreadable`，且 backup/broker 同为 `source_unreadable`；成功 → `source=healthy` 且逐目标给出结论。采样输出含 `"source"` 与 `"targets"` 两组。

## 3. 接线

- `dfc/cli/monitor.py:151` 引入四个探测函数；`Supervisor.__init__:1188` 新增 `_alert_target_probes` 快照。
- identity 评估 `:2105`：先探测；`unknown` 只推进 `_judge_unknown(measured=False)` 并 `continue`（修掉旧 `int(fact.get("active_identities") or 0)` 把缺失字段折成 0 → 误报 fault 的问题）；`degraded`/`healthy` 仍走原 `ConsecutiveRuleGate`。
- backup 评估 `:2149`、host 评估 `:2197` 同样「unknown → judge_unknown，degraded/healthy → 原闸门」，落库规则、目标 id、证据修订号、soft/hard 预算闸门与恢复阈值全部保持原样。
- `reports` 的 `alert_targets` 键 `:2506`（未采样时回落到未配置形状），`_evaluate_platform_targets` 的惰性/无 reader/异常/成功四条路径都写快照 `:2301-2341`；异常仍计入 `_platform_errors` 并发 `monitor_platform_facts_error`。
- `dfc/services/system/alerts.py:288` 新增 `PLATFORM_TARGET_PROBE_RULES`（kind → 该 kind 已登记规则；broker 为空）与 `platform_target_probe(kind)` `:302`，函数内惰性 import 探测模块，不新增 `PLATFORM_TARGET_KINDS`、不改 REST 契约。
- broker 只进采样快照，不写库：`delta.sql` 的写者规则白名单没有 broker 规则，`tests/unit/test_platform_health_four_targets.py` 又要求 SQL 规则集合 == `PLATFORM_RULES`，在 schema 不可改的前提下加规则会同时红测试和被库函数拒绝。

## 4. 测试

`tests/unit/test_alert_targets.py` 共 34 条：

- 闭集/形状：`TARGET_KINDS`、`REASON_CODES`、`KNOWN_REASON_CODES` 自洽且非公共原因不跨类复用；`validate_result` 拒绝篡改、`probe_for` 拒绝未知 kind。
- 每类 happy path；缺源三态（无 reader / reader 抛异常 / 返回 None）；空/缺行/类型错误 → `unknown`；阈值边界（RPO 899/900/901、sampler 180/181s、失败 2/3 次、running 满载/越界）。
- monitor 集成：全故障事实的落库顺序、快照与 `report()["alert_targets"]`、缺字段不抛不落库、reader 异常标 `source_unreadable` 且 `_platform_errors == 1`。
- 契约一致性：探测 kind 与 `PLATFORM_TARGET_PROBE_RULES` 键一致；除 broker 外规则都真实存在于 `PLATFORM_RULES` 且 `target_kind` 匹配。
- 真库：`test_real_pg_probes_use_real_facts(migrated_dsn)`，真实 `read_platform_facts` → 缺备份 `unknown/backup_no_success`、`quota=4/running=5` → `degraded/host_budget_exceeded(over_by=1)`、无身份行 → `unknown/identity_not_registered`。

实测（`PYTHONIOENCODING=utf-8`，本地 python 3.13，psycopg 3.3.9）：

```bash
DFC_TEST_DB=dfc_test_t132 DFC_PGPW=111111 python -m pytest tests/unit/test_alert_targets.py -q
# 34 passed（含真库 1 条，未 skip）

python -m pytest tests/unit/test_alert_targets.py tests/unit/test_platform_health_four_targets.py \
  tests/unit/test_node_component_alerts.py tests/unit/test_service_log_capacity_alert.py \
  tests/unit/test_nodata_alert.py tests/unit/test_source_alerts_observe.py \
  tests/unit/test_node_platform.py tests/unit/test_monitor.py -q
# 226 passed
```

三份改动文件与测试文件均通过 `ast.parse`。

## 5. 未覆盖风险

1. **broker 预算告警无法持久化**：探测已就绪，但没有登记 `broker_*` 规则（`delta.sql` 白名单 + 规则集合一致性测试双重约束），因此 broker 越界只能出现在 `report()` 快照里，不会产生 `dfc_alert`。需要设计/schema 裁决后补规则与写者。
2. **backup_chain 闭包未完整实现**：设计要求的「连续 WAL、对象/载荷/配置/密钥、独立故障域副本回读、可用恢复点、30d 滚动窗口、每月演练」目前只用 `state/age/retention_age/drill_verified_ok` 作证据透出，后三项不改变判定；不能用最老 full 年龄推定窗口的约束已在文档标注。
3. **identity 只能证明「当前凭据被撤销」**：权威状态无 `expires_at`，`active=0` 会判 degraded 而非 critical；「未登记当前凭据」仍靠事实里无行（unknown），无法区分从未登记与查询漏行。
4. **既有软预算闸门不可达**（与本次改动无关）：`running >= quota` 的硬闸门先 emit，`running > quota` 的软闸门不会落库；本次未改该行为，只在测试注释中说明。
5. **共享文件并发**：`dfc/cli/monitor.py`、`dfc/services/system/alerts.py` 同时被维护窗口特性改动；本报告行号以落盘时为准，若并行代理继续改写需重跑本节两条命令。
6. sampler 的 `degraded` 不落库：采样器失鲜/失败沿用既有 `sampler_unobserved`（warning）与 `SamplerChannelGate` 的 emit/resolve 语义，探测只进快照。
