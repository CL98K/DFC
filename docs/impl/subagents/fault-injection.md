# §3.7 36/37/38 故障注入与隔离取证：实现报告

日期：2026-12-05
任务：task-149（`docs/impl/文档与实现差异.md` §3.7 第 36/37/38 条的可离线部分）
结论：脚本、证据模板与单元测试已完成；**未在真机执行任何故障注入**，真机证据仍为空模板（结论 `UNRUN`）。

## 1. 交付物

| 路径 | 作用 |
| --- | --- |
| `deploy/scripts/fault_inject.py` | 十类故障场景的注入/观测/断言/恢复实验台，默认 dry-run |
| `deploy/scripts/node_offline_timing.py` | 断网窗口注入 + `node.offline` 条数/原因/时序/恢复判定 |
| `deploy/scripts/node_isolation_probe.py` | readiness 中 `worker_isolation` 的证据边界探针，`unknown` 一律 FAIL |
| `deploy/evidence/task36-*.txt`（10 个） | 每类场景一页证据模板，字段：时间/版本/环境/命令/观测/结论/未通过项 |
| `deploy/evidence/task37-node-offline.txt` | 真实失联时序证据模板 |
| `deploy/evidence/task38-node-isolation.txt` | 隔离/监管证据模板 |
| `tests/unit/test_fault_inject_scripts.py` | 73 项行为测试：参数校验、dry-run 零副作用、模板字段、判定逻辑 |

未改动 `dfc/**`、`delta.sql`、`docs/design/**` 与差异台账。

## 2. 十类场景（`fault_inject.py`）

| key | 注入 | 恢复 | 核心断言 |
| --- | --- | --- | --- |
| `kill-single` | `taskkill /PID` / `kill -9` 单个组件 | 服务/launcher 启动 | 新 boot_id；短停摆不产生 `node.offline`；事件不重复 |
| `kill-all` | 同时停 worker + report + NATS | 全部启动 | 无半启动树、无双实例、readiness 回到 200 |
| `launcher-fault` | 用不存在的安装目录启动 launcher | 修正目录后启动 | launcher 非零退出且可归因；无新进程/新服务 |
| `host-reboot` | `shutdown /r` / `reboot`（`--phase before` 记录） | 开机自启 | `--phase post` 校验新 boot_id、自启、心跳 |
| `network-partition` | 防火墙阻断到 API/DB/NATS 的出站 TCP | 删除同名规则 | 对端不可达；`node.offline` 时序正确；重连不重复注册 |
| `pg-fault` | 停 PG 服务 | 启动 PG | readiness 503 而非 500/挂起；恢复后自动重连 |
| `crash-loop` | 连续 KILL（`--loops` 1..20） | 停止注入后单次启动 | 重启节流生效；事件不按每轮重复 |
| `disabled-boot` | 禁用 boot 任务/服务（`--phase before`） | 重新启用并启动 | 开机不自动起；不得误标 online |
| `concurrent-recover` | 两个不同 `operation_id` 并发 POST `recover` | — | 恰好一个 2xx、另一个 409 `node.operation_conflict` |
| `ack-loss` | 复用 `tests/integration/test_jetstream_ack_loss.py`（`DFC_NATS_DRILL=1`） | — | 同 `msg_id` 重投、去重窗口内恰好一次；不重放业务 |

平台命令：Windows 用 `sc.exe`、`taskkill`、`shutdown`、`netsh advfirewall`、`schtasks`；Linux 用 `systemctl`、`kill -9`、`iptables -I/-D OUTPUT`（精确删除，不 flush）。流程按 `inject → observe → verify → recover` 分段，`--phase recover` 单独执行恢复；重启类场景另有 `--phase post`。

## 3. 安全边界

- 默认 dry-run：只打印命令，不构造 `SubprocessRunner`、不发 HTTP、不 sleep；单测用替身 runner 与 `subprocess.run` 断言零调用。
- 真正执行必须 `--execute --confirm` 同时给出；只给 `--confirm` 视为参数错误（避免误触）。
- `--env prod` 还必须 `--allow-production`，否则退出码 3。
- Bearer token 只从环境变量（默认 `DFC_TOKEN`）读取，不进 argv、不写证据；HTTP 场景缺 token 直接拒绝。
- 命令以 argv 列表、`shell=False` 执行，无字符串拼接注入面。
- 证据骨架由 dry-run 生成时结论固定 `UNRUN`，脚本不会自动写 `PASS`。

退出码：`0` 成功 / `1` 断言失败 / `2` 参数错误 / `3` 安全拒绝。

## 4. 第 37 条：`node.offline` 判定

`node_offline_timing.py` 的 `evaluate_alerts()` 是纯函数，离线可测；`--alerts-json` 可对已抓取的 `/api/v1/ops/alerts?scope=platform` 响应直接判定。

判据：

1. 目标节点恰好一条 `node.offline` 且 `data.state=lost`；同段重复落告警判 FAIL。
2. `reason` 必须等于协调器冻结文本 `距最后有效节点心跳满 180 秒，超时扫描判失联`（`dfc/services/node/coordinator.py:63`）。
3. 告警快照 `timeout_seconds=180`。
4. `发现时刻 − last_heartbeat_at ∈ [179,191]s`（180s 阈值 + 10s 扫描窗 + 1s 容差）；缺时间戳判证据不完整。
5. 恢复必须 `heartbeat_recovered`；`monitoring_ended` 或仍 active 判 FAIL（对应用户「逻辑删除不是恢复」的语义）。

注入侧：`netsh` / `iptables` 规则名与端口变量化，`finally` 必定尝试删除规则；删除失败会打印需手工清理的严重告警。脚本要求 `--duration ≥ timeout + window + 1`，默认 240s，避免观察不到失联判定。

## 5. 第 38 条：隔离/监管探针

`node_isolation_probe.py` 把控制面证据边界写死：

- PASS：readiness 可达、`ready=true`、`roles.node.status=active`、`dependencies.worker_isolation` 为对象且 `state ∈ {ok, isolated, verified}`，`state=ok` 时 `detail` 非空。
- FAIL：`unknown` / `error` / `failed` / `not_isolated` / 闭集外状态；缺依赖、未 ready、node 角色非 active。

现实现 `dfc/services/node/identity.py:2462-2464` 固定返回 `state=unknown`，detail 为「worker 运行在 NODE 主机、由节点 OS/servicectl 监管，控制面不观测其进程」，因此**当前必然 FAIL**。失败输出明确写出：`readiness 200` 与 `roles.active` 都不是隔离证明，需补 NODE 侧 OS/服务证据（worker 服务停用、进程不存在、端口不可达）。`roles` 不含 worker 是设计如此（`identity.py:2405-2409`），脚本不判其缺失。

## 6. 验证记录

已实际执行（工作目录 `C:\Users\black\Desktop\WorkerSpace\DFC`）：

```bash
PYTHONIOENCODING=utf-8 python -m pytest tests/unit/test_fault_inject_scripts.py -q
# 73 项，全部通过，退出码 0

PYTHONIOENCODING=utf-8 python deploy/scripts/fault_inject.py --scenario launcher-fault --node-id n1 --platform windows
PYTHONIOENCODING=utf-8 python deploy/scripts/node_offline_timing.py --node-id n1 --peer-host 10.0.0.5
PYTHONIOENCODING=utf-8 python deploy/scripts/node_isolation_probe.py --print-criteria
# 三个脚本 dry-run/判据输出正常，无子进程、无网络
```

`ast.parse` 自检 4 个文件（3 个脚本 + 1 个测试）通过。

未验证项：

- **真机故障注入全部未执行**：所有 `deploy/evidence/task36-*.txt`、`task37-*`、`task38-*` 仍为模板，结论 `UNRUN`。
- **PowerShell 语法检查未执行**：本机无 `pwsh`（`pwsh` 不存在），仅有 Windows PowerShell 5.1；脚本已改用 Python 实现，不产出 `.ps1`。
- 未跑全量集成测试、未执行 `git` 操作、未触碰生产代码与设计文档。

## 7. 与 §3.7 的对应与剩余缺口

| 条目 | 本次覆盖 | 仍需真机/实现侧完成 |
| --- | --- | --- |
| 36 故障矩阵 | 十类场景脚本 + 证据模板 + 参数/安全/零副作用测试 | 每类在目标环境跑一遍并把模板填成 PASS/FAIL；NATS 丢 ACK 需 broker 演练环境 |
| 37 失联时序 | 断网注入 + `node.offline` 条数/原因/时序/恢复判定 | 一条真实 240s 断网证据；确认 `ops/alerts` 返回字段与脚本兼容 |
| 38 隔离/监管 | readiness 探针与 FAIL 文案、NODE 侧证据清单 | `worker_isolation` 仍为 `unknown`；需实现侧给出非 unknown 的观测或明确调度拒绝策略 |

阻塞/风险：第 38 条不是脚本能修复的问题——控制面没有 worker 进程观测，探针按要求把 `unknown` 判失败而不是洗成通过；补齐需要 node 侧 OS/servicectl 证据或改 `identity.py` 的观测来源（超出本任务写范围）。

## 8. 回滚

全部为新增文件，删除以下路径即回滚，不影响运行时：

```
deploy/scripts/fault_inject.py
deploy/scripts/node_offline_timing.py
deploy/scripts/node_isolation_probe.py
deploy/evidence/task36-*.txt
deploy/evidence/task37-node-offline.txt
deploy/evidence/task38-node-isolation.txt
tests/unit/test_fault_inject_scripts.py
```
