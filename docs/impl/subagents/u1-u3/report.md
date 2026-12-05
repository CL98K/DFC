# U1/U3 真 NATS + 真 PG 证据（task-154）

> 范围：`docs/impl/文档与实现差异.md` §4.1 的 U1（执行期资源更新端到端）与 U3（DELETE 固定卸载 / worker 不自卸载）。
> 环境：Windows 10 + 本地 Python 3.13、PostgreSQL `dfc_test_u1u3`、WSL2 Ubuntu-20.04 内的真 `nats-server v2.12.14`（JetStream）。
> 日期：2025-12-05。

## 结论

| 项 | 结论 | 证据 |
| --- | --- | --- |
| U1 更新链端到端 | **成立**。受理→tick(preparing)→收据→tick(ready) 全程真 HTTP + 真 PG；`ready` 前不切换 active 集，`ready` 后按步切换到目标集；新版本在没跑过的步骤上物化为新版本并经真 broker 传输 | `tests/integration/test_u1_update_real_bus.py::test_update_becomes_visible_on_execution_side_over_real_bus` **PASSED** |
| U1 旧版本在跑 | **成立**。已在跑的 s1 这次尝试的清单不被改写（仍是 v1、仍是原集），只有下一次尝试才看到 v2；`initial_resource_set_id` 保持不变 | 同上（第 9 段断言） |
| U1 推进边界 | **成立**。`applied` 归 worker 首采用、`ready` 由 tick 提交、`finished` 归执行收尾；用例在收据齐备前断言更新停在 `preparing` | 同上（第 6/7/10 段） |
| U3 固定卸载唯一 | **成立**。只有 `STEP_ORDER["uninstall"]` 含 `remove_programs`（且位于 `verify_exit` 之前）；`stop` 顺序不含；动作闭集 = `("install","stop","uninstall")` | `tests/integration/test_u3_fixed_uninstall_only.py::test_only_uninstall_order_removes_programs` **PASSED** |
| U3 worker 不自卸载 | **成立**。`dfc/runtime/worker/` 全部源码的 AST 里没有 `servicectl` 引用、也没有含 `uninstall` 的字符串常量（注释提及不算） | `::test_worker_runtime_never_uninstalls_itself` **PASSED** |
| U3 只有固定指令才终止 | **成立**。真子进程占住 `<root>/run/worker.lock` 后无指令存活 ≥2s；`servicectl.stop_component` 返回 `stopped`，进程退出、锁释放、程序文件仍在（stop ≠ 卸载）；无锁时 `stop_component` 报 `not_running` 不乱杀 | `::test_managed_component_lives_until_fixed_stop_command`、`::test_stop_without_command_leaves_component_running` **PASSED** |

两个文件合计 **5 passed**（有真 broker）/ **1 skipped + 4 passed**（无 broker 时 U1 明确 skip，不伪造数据面证据）。

## 真实命令

```bash
# 1) 真 broker（WSL2，配置文件方式：2.12.14 的 CLI 没有 --max_payload/--max_file_store）
#    /tmp/dfc-u1u3-nats.conf:
#      port: 4223
#      http_port: 8223
#      max_payload: 9000000
#      jetstream { store_dir: "/tmp/dfc-u1u3-js"  max_file_store: 32212254720  max_memory_store: 1073741824 }
nohup /home/xcl/dfc-xhost/nats/nats-server-v2.12.14-linux-amd64/nats-server -c /tmp/dfc-u1u3-nats.conf \
  > /tmp/dfc-u1u3-nats.log 2>&1 &

# 2) 用例（Windows 侧；WSL→Windows 只有 4222 被 wslrelay 转发，故用 WSL eth0 地址）
cd /c/Users/black/Desktop/WorkerSpace/DFC
DFC_TEST_DB=dfc_test_u1u3 DFC_PGPW=111111 \
DFC_NATS_URL=nats://172.21.214.16:4223 PYTHONIOENCODING=utf-8 \
python -m pytest tests/integration/test_u1_update_real_bus.py tests/integration/test_u3_fixed_uninstall_only.py \
  -o addopts="" -v -p no:cacheprovider
```

执行结果：`5 passed in 6.87s`。

### 运行记录（broker 实例）

| 项 | 值 |
| --- | --- |
| 版本 | `nats-server v2.12.14`（`/home/xcl/dfc-xhost/nats/nats-server-v2.12.14-linux-amd64/nats-server`，WSL2 Ubuntu-20.04） |
| 进程 PID | **17146**（`nohup … -c /tmp/dfc-u1u3-nats.conf`） |
| 监听 | `0.0.0.0:4223`（client）、`:8223`（监控），`/jsz` 报 `max_storage: 32212254720` |
| 日志 | `/tmp/dfc-u1u3-nats.log`：`Listening for client connections on 0.0.0.0:4223` / `Server is ready` |
| 结束 | `kill 17146` → PID 消失、4223/8223 释放；`rm -rf /tmp/dfc-u1u3-js /tmp/dfc-u1u3-nats.conf /tmp/dfc-u1u3-nats.log`（store 收尾前仅 20K，说明 `bus.cleanup` 生效） |

> 注意：`nats-server 2.12.14` 的 CLI **没有** `--max_payload` / `--max_file_store` 开关（`flag provided but not defined`），
> 必须用配置文件写 `max_payload: 9000000` 与 `jetstream { max_file_store: 32212254720 }`；
> 且本机 **Windows → WSL 只有 4222 被 wslrelay 转发**，4223 只能从 Windows 用 WSL eth0 地址（`172.21.214.16`）访问，
> 用 `127.0.0.1:4223` 会连接被拒。

U1 用例内部按生产路径调用：`POST /api/v1/executions/{id}/resource-updates` → `dfc/cli/scheduler.py::_tick`
（`dfc/cli/scheduler.py:394-398`，唯一生产推进入口）→ `resource_update.record_prepared_receipt`
→ `tick` 再次提交 `ready`；数据面用真 `NatsBus`（`provision/publish/consume/cleanup`）把
`codec.encode` 的块发布再消费回来逐字节比对，并在结束时 `bus.cleanup(execution_id)` 释放流配额。

### 写用例时踩到的两个真实约束（对后续用例有用）

1. **更新请求要带作用域版本**：`POST /executions/{id}/resource-updates` 每步的
   `expected_scope_revision` 必须等于 `dfc_execution_resource_scope.revision` 当前值，整体
   `expected_revision` 取各步最大值；否则 409 `resource_update.version_conflict`
   （"资源作用域已改变（步骤 s1 当前 2）"，判据在 `dfc/services/exec/resource_update.py:645-658`）。
2. **受理要求步骤不是 pending**：`409 resource_update.state_conflict`（"当前不能受理资源更新（步骤 s2 当前 pending）"），
   用例里要先把该步置为运行态（`_mark_step_running`）。
3. 目标集**按步**建：同一次更新里 s1、s2 拿到的 `target_resource_set_id` 不同，
   断言要按步比对；`initial_resource_set_id` 是受理时快照的「原状态」，与 `ready` 后的 active 集不同。

## 既有套件的 5 个红用例（与 broker 无关，均为**用例口径落后**，未改动实现）

跑法同上（去掉 `DFC_NATS_URL` 复跑同样红），范围：`test_l4_prepared_pipeline.py`
`test_resource_update_tick_e2e.py` `test_resource_materialize_exec.py`
`test_resource_update_advance.py` `test_resource_update_flow.py` → **26 passed / 5 failed**。

| # | 用例:行号 | 现象 | 归因（代码位置） | 判定 |
| --- | --- | --- | --- | --- |
| 1 | `tests/integration/test_l4_prepared_pipeline.py:405` | `event_id` 期望值与实际值不同 | `dfc/runtime/worker/prepared_report.py:176-183` 现在按 `prepared_event_id(..., preparation_id=getattr(staged,"preparation_id",""), generation=...)` 派生，而用例 `:404` 调用时没传这两项（`stage_target_set` 会从 active 准备授权里带出，见 `dfc/runtime/resources/execution_inputs.py:1204`/`:1292-1295`） | 用例过期：补参数即可 |
| 2 | `tests/integration/test_l4_prepared_pipeline.py:591` | 改 `epoch=2` 后投旧 epoch 载荷，期望 `409 lease.fenced`，实际 200 且收据被折叠 | 载荷带 `preparation_id` 时服务端走**授权域判权**，不要求持 runtime lease（`dfc/runtime/resources/execution_inputs.py:1142` 注释 + `dfc/services/exec/resource_update.py:1425-1468` 的候选校验） | 用例过期：fencing 断言需改成授权域口径 |
| 3 | `tests/integration/test_resource_update_advance.py:432` | `finalize_execution(..., status="stopped")` 返回 `failed` | A08 证据闸：无 `stop_evidence` 且边界内 step 未终态时 `gate_stop_status` 把 stopped 降为 failed（`dfc/runtime/worker/finalize.py:220` 日志原文"停止证据不足：边界内 step 未全部终态（排空未完成）"） | 用例过期：应断言 `failed` 或补停止证据 |
| 4 | `tests/integration/test_resource_update_flow.py:611` | 同 3 | 同 3 | 用例过期 |
| 5 | `tests/integration/test_resource_materialize_exec.py:196` | `ApiError: common.internal_error: 执行期资源输入清单与本步骤的绑定证据不一致（请重新开始这次执行）：清单缺少冻结集的清单摘要` | 用例种子把 `dfc_execution_resource_set.manifest_sha256` 写成占位 `"m-set_exec_mat"`（`tests/integration/test_resource_materialize_exec.py:150-152`），而 `dfc/runtime/step/resource_input.py:172` 的 `_check_evidence` 要求它是 64 位小写十六进制；生产取的是真摘要 `COALESCE(manifest_sha256,'')`（`dfc/runtime/resources/execution_inputs.py:638`） | 用例过期：种子写真实 sha256 |

这 5 条不影响本期 U1/U3 结论（两条新用例不经过这些路径），但会让"U1 端到端已验证"的旁证看起来是红的，建议另开卡统一修。

## 未覆盖项 / 边界

- **子进程读输入的最后一跳**：新用例在父进程侧用 `open_step_inputs` + `iter_rows` 打开清单（子进程同一个读入口），但没有真起 step 子进程；真子进程整链已有 `tests/integration/test_runtime_worker.py` 覆盖。
- **真 `dfc-servicectl` 二进制**：U3 用 Python 侧真实现（`dfc/cli/servicectl.py`）判活与停止；Windows 安装包里的 `dfc-servicectl.exe`、Linux 的 `/opt/dfc/bin/dfc-servicectl` 未在本机就位，`remove_programs` 的真删程序动作未执行（只做了顺序/闭集与"stop 不删程序"的证据）。
- **Windows `os.kill` 为 `TerminateProcess`**（强制结束，不是优雅退出），与 README 口径一致；本用例只断言"进程退出"，不承诺优雅。
- 未跑全量集成，未做 git 操作，未改 `delta.sql`/`config.py`/`alerts.py`/台账。

## 环境改动与清理

- 起了临时 `nats-server`（`-p 4223`、`-m 8223`，store `/tmp/dfc-u1u3-js`），用例结束已停止进程并删除配置与 store 目录（WSL 内 `/tmp/dfc-u1u3-nats.conf`、`/tmp/dfc-u1u3-js`、`/tmp/dfc-u1u3-nats.log`）。
- PG 测试库 `dfc_test_u1u3` **保留**（本次新建，可复用；如需回收：`dropdb -h 127.0.0.1 -U postgres dfc_test_u1u3`）。
- 每个执行流用完都调了 `bus.cleanup(execution_id)`，30 GiB 流配额未残留。
