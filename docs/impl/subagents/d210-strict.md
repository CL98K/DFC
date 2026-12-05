# D-210 物化路径严格化（task-125）

结论：生产路径上的假物化替身（store 层 monkeypatch 回落）已删除，`_materialize_offloaded` 只剩「受控执行器真卸载 → 读版本 → 校验 → 物化」一条路；卸载通道不可用时 fail-closed 为 503 `resource.offload_unavailable`，不再同步直调；物化失败按「行缺失 / 越权 / 载荷损坏」拆成 404 / 403 / 500 三个闭集码，毒清单 `reason` 带 `materialize:*` 稳定令牌。单测与错误码表全绿；集成面有 5 条失败，归因是并发的 `dfc/runtime/step/resource_input.py` 证据检查与旧 fixture 不一致（本任务禁令内的文件，未改），下面给证据。

## 1. 设计口径原文

**「真 offload」的形态 = 同进程受控线程/执行器，不是子进程，也不是临时文件协调。**

- `docs/design/接口契约.md:1729`：「全部候选对完整材料及所需实际索引核 hash/size/codec/规范顺序，staging 验证后按不可变身份原子只读安装，旧 mmap/pins 不动；**同步拉取、校验与索引安装卸载到受控线程/执行器，不阻塞 async 循环**。」
- `docs/design/数织云DFC架构设计.md:4692`：「**async 调用同步 urllib 必须 to_thread 或等价卸载，不能阻塞事件循环**。材料以不可变版本命名，完整 staging 验证后原子安装；旧 reader/mmap/pin 保留到释放，不覆盖活跃映射、不令 reader 读取 preparing 集。」
- `docs/design/测试与验收.md:367`（W-RU-PREPARE-BOUNDARY）：「准备事件返回202 `{accepted,event_revision,received_at}` 三字段回执；**同步报告卸载线程不阻 async loop**；不可变安装/旧 mmap/pin 并发保护 | UNRUN」。
- 实现侧既有形态印证：`tests/unit/test_stage_offload.py:432` 断言 `execution_inputs._IO_EXECUTOR._thread_name_prefix == "dfc-res-io"`、`_max_workers == 2`，即本仓的「等价卸载」就是 `ThreadPoolExecutor` 受控线程池；没有子进程或临时文件协议的痕迹。

**缺卸载通道时应 fail-closed。** 差异台账把这一点写成最小实现口径（`docs/impl/文档与实现差异.md:79-84`）：

> 3. 【代码缺口】D-210 假物化替身回落分支仍在生产路径（旧台账 :49-50）。
>    - 证据：`dfc/runtime/resources/execution_inputs.py:196` `_materialize_offloaded`、`:96-99` monkeypatch 通道（nodes Y1）。
>    - 最小实现：删除 monkeypatch 通道，`_materialize_offloaded` 只走真 offload 实现，缺失即 fail-closed。
> 4. 【代码缺口】D-210 错误文案硬编码同一句，无法区分失败原因（旧台账 :49-50）。
>    - 证据：`execution_inputs.py:151` `_materialize_sync`、`:166`（nodes Y2）。
>    - 最小实现：按失败类型拆错误码与文案（缺失/越权/载荷损坏），并在响应里带可判定的 `reason`。

错误码必须是闭集：`tests/unit/test_errors.py:310` 的 `ALLOWED_STATUS = {400,401,403,404,405,409,413,415,422,428,429,500,503}`，所以「卸载不可用」取 503、「越权」取 403、「载荷损坏」取 500，均不越界。

## 2. 改法（含 file:line）

### 2.1 删除假物化替身通道

- 删掉模块级 `_ORIGINAL_MATERIALIZE_VERSION = resource_store.materialize_version` 以及 `_materialize_offloaded` 里 `if resource_store.materialize_version is not _ORIGINAL_MATERIALIZE_VERSION: await resource_store.materialize_version(...)` 整段回落。现在 `dfc/runtime/resources/execution_inputs.py:293-331` 的 `_materialize_offloaded` 只有一条路径：`get_version(with_payload=True)` → 鉴权/缺行判定 → `_run_io(_materialize_sync, ...)`。
- 反证用例 `tests/unit/test_execution_inputs_strict.py:323 test_store_level_double_is_not_recognised_any_more`：断言 `not hasattr(execution_inputs, "_ORIGINAL_MATERIALIZE_VERSION")`，并把 `resource_store.materialize_version` 换成抛 `AssertionError` 的炸弹，证明生产路径不会再认 store 层替身。

### 2.2 卸载不可用 fail-closed（503）

- `dfc/runtime/resources/execution_inputs.py:150-176` `_run_io`：没有运行中的事件循环 → `resource.offload_unavailable`（「没有运行中的事件循环」）；`_executor_usable()` 判 `_IO_EXECUTOR._shutdown` → 503（「受控执行器已关闭」）；**只在提交阶段**捕获 `RuntimeError`（`run_in_executor` 内部 `executor.submit()` 拒绝接活），`await` 阶段的异常原样上抛，避免把被调函数的 `RuntimeError` 误判成卸载不可用。
- `:136-147` `_offload_unavailable(detail)`；`:123-133` `MaterializeFailure(ApiError)` 携带 `reason` 令牌；`:104-113` 令牌与错误码常量。
- `tests/unit/test_execution_inputs_strict.py:277 test_offload_unavailable_fails_closed_without_touching_materialize`：把 `ei._IO_EXECUTOR` 换成已 shutdown 的 `ThreadPoolExecutor`，断言 503、`data["reason"] == "materialize:offload_unavailable"`，且 store/materialize 全程没被碰（`touched == []`）；`:309 test_run_io_rejects_shutdown_executor` 单独覆盖 `_run_io` 的拒活分支。

### 2.3 三档失败拆分（行缺失 / 越权 / 载荷损坏）

| 档位 | 错误码（HTTP） | 触发 | 令牌 |
| --- | --- | --- | --- |
| 行缺失 | `resource.version_not_found`（404，既有码） | `get_version(...) is None` | `materialize:version_missing` |
| 越权 | `resource.materialize_forbidden`（403，新登记） | `ApiError("auth.forbidden")`；或库层 `sqlstate == "42501"` / 异常类名 `InsufficientPrivilege` | `materialize:forbidden` |
| 载荷损坏 | `resource.materialize_corrupt`（500，新登记） | `verify_payload_bytes` 抛 `ResourceError`，按 `kind` 再分文案；`materialize()` 抛 `ValueError`（解码）/`OSError`（落盘） | `materialize:payload_corrupt:{kind}`、`…:decode`、`…:artifact_io` |
| 卸载不可用 | `resource.offload_unavailable`（503，新登记） | 无运行 loop / 执行器 shutdown / 提交被拒 | `materialize:offload_unavailable` |

- `dfc/runtime/resources/execution_inputs.py:217-277` `_materialize_sync`：`except resource_store.ResourceError as exc:` 取 `exc.kind` 查 `_CORRUPT_MESSAGES`（`:116-121`），三种 kind 文案不同（缺载荷 / 指纹不符 / 字节数不符）；`materialize()` 的 `OSError`、`ValueError` 分别包成 `:artifact_io`、`:decode`；`finally: handle.close()` 保留。
- `:281-290` `_forbidden` / `_is_permission_denied`；`:293-331` `_materialize_offloaded` 把 `get_version` 的 `auth.forbidden` 与库层越权都翻成 403，`None` 翻成 404。
- `dfc/common/errors.py:287-289` 新增三条并带注释「待设计回填 §3.2 表 / 对应差异文档 §3.1 第 3/4 条」：
  `resource.materialize_forbidden`(403)、`resource.materialize_corrupt`(500)、`resource.offload_unavailable`(503)。
- `tests/unit/test_errors.py:315-317` 把三码加进 `EXTRA_REGISTERED_ERRS`（附「待设计回填」注释），`test_err_spec_matches_contract_exactly` 与状态/文案健全性检查保持原断言不变。

### 2.4 可判定的 reason（毒清单 → 子进程文案）

- `dfc/runtime/resources/execution_inputs.py:675-684` `_reason_of`：`人读文案（令牌）`，仍是 `[:200]`。令牌来自 `MaterializeFailure.reason`；`dfc/runtime/step/resource_input.py:290` 会把这段 reason 原样拼进「执行期资源输入没有准备好：…」，所以子进程错误文案同时可人读、可用 `materialize:*` 稳定判定。
- `tests/unit/test_execution_inputs_strict.py:352 test_poison_manifest_reason_carries_forbidden_token`：`ensure_lease_inputs` 失败后落盘的毒清单 `ok is False`，`reason` 同时含「无法准备输入」与 `materialize:forbidden`。
- `tests/integration/test_l4_prepared_pipeline.py:466-483`：该用例原来 patch `resource_store.materialize_version`（正是被删的替身通道），改为 patch `materialize_module.materialize` 返回带 `close()` 的同步句柄，断言（`err == "resource.refresh_failed"`、receipt 只写一次）原样保留。

## 3. 真跑证据（本机 Windows + MSYS bash，本地 python 3.13）

环境：`export DFC_PGPW=111111 PYTHONIOENCODING=utf-8 PYTHONPATH=. DFC_TEST_DB=dfc_test_t125`，全部带 `-o addopts="" -q -p no:cacheprovider`。

| 命令 | 结果 |
| --- | --- |
| `python -m pytest tests/unit/test_execution_inputs_strict.py` | **13 passed in 1.11s**（11 个用例函数 + 2 处参数化） |
| `python -m pytest tests/unit -k "execution_inputs or materialize"` | **51 passed, 3444 deselected in 48.20s** |
| `python -m pytest tests/unit/test_errors.py` | **28 passed in 1.33s** |
| `python -m pytest tests/integration/test_dispatch_input_paths.py` | **9 passed in 32.34s** |
| `python -m pytest tests/integration/test_l4_prepared_pipeline.py tests/integration/test_resource_materialize_exec.py` | **8 passed, 3 failed in 41.19s**（失败见 §4，非本改动） |
| `python -m pytest tests/integration/test_resource_input_child_e2e.py` | **2 passed, 2 failed in 24.48s**（失败见 §4，非本改动） |

我改过的 `test_l4_prepared_pipeline.py::test_material_mismatch_fails_closed_on_receipt_only` 单跑**通过**。

## 4. 未覆盖风险与跨代理观察

1. **集成失败是并发改动的既有不一致，不是本次改动引入。** 5 条失败的报错都来自本任务禁令内的文件 `dfc/runtime/step/resource_input.py:163-172`：
   `raise _evidence_error("清单缺少冻结集的清单摘要")`（条件 `if (set_id or manifest_sha256) and not _SHA256.match(manifest_sha256)`）。而旧 fixture 的冻结集行把 `manifest_sha256` 写成 `"m-set_exec_mat"`（`tests/integration/test_resource_materialize_exec.py:152`）、`"m-set_child_e2e"`（`tests/integration/test_resource_input_child_e2e.py:244`），不是 64 位十六进制。
   证据链：`resource_input.py` mtime `2026-12-05 11:41`（早于本任务开工的 18:14），两个 fixture 文件 mtime 仍是 `2026-12-01`；失败列表命中 `test_prepared_event_records_receipt`、`test_old_epoch_is_fenced`（另有事件 id 派生/lease fencing 断言不符）、`test_register_lease_input_materializes_without_update`、`test_full_execution_with_frozen_inputs_succeeds`、`test_tampered_artifact_fails_the_step`。其中 `test_full_execution_with_frozen_inputs_succeeds` 的 `AssertionError: None` 是子进程以中文 stderr 失败后，fixture `_spawn_python` 用 `text=True`（默认 GBK）解码失败导致的二次症状，不是断言本身的业务语义。
   解决方向在 `dfc/runtime/step/` 与 fixture 的归属方：要么该证据检查接受历史非十六进制摘要并给出可判定错误，要么把 fixture 的 `manifest_sha256` 换成真实 64 位摘要；本任务按禁令不得改 `dfc/runtime/step/`，也不宜替其他子代理改集成 fixture，故保留并报告。
2. **新错误码尚未回填契约。** `resource.materialize_forbidden` / `materialize_corrupt` / `offload_unavailable` 目前只在 `dfc/common/errors.py` 与 `test_errors.py::EXTRA_REGISTERED_ERRS` 登记，`docs/design/接口契约.md` §3.2 错误码表没有它们（本任务禁止改 `docs/design/**`）。回填前，前端/调用方对新码的展示与重试策略是未定义状态。
3. **越权判定的旁路依赖。** `_is_permission_denied` 靠 `exc.sqlstate == "42501"` 或类名 `InsufficientPrivilege`；若未来引入非 psycopg 的 DB 驱动（或包装异常丢了 `sqlstate`），越权会退化成 500。单测用假异常覆盖了这两种形态，但没有真实 PG 权限用例（需要建受限角色，超出本任务范围）。
4. **reason 的 200 字符截断**：文案在前、令牌在后，若某天文案本身超过 200 字符，令牌会被截掉。当前所有文案都远短于上限，未加保护。
5. **未做子进程级卸载验证**：本任务只证明「卸载通道缺失 → 503 且不直调」，没有在真子进程里跑一次 offload 成功链路（`test_resource_input_child_e2e.py` 是相关链路，但它当前被 §4.1 的 peer 改动挡住）。

## 5. 边界确认

未改 `dfc/runtime/step/`、`dfc/runtime/connectors/`、`dfc/services/operator/`、`dfc/services/system/backup_retention.py`；未改 `docs/design/**` 与 `docs/impl/文档与实现差异.md`；未放宽/删除既有断言、未加 skip、未跑全量集成、未执行 git 写操作。改动文件：`dfc/runtime/resources/execution_inputs.py`、`dfc/common/errors.py`、`tests/unit/test_errors.py`、`tests/unit/test_execution_inputs_strict.py`（新建）、`tests/integration/test_l4_prepared_pipeline.py`（仅 patch 点）。
