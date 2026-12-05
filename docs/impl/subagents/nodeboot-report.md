# D-174 / D-234 节点自举与落盘通道实施报告

- 任务：闭合 `docs/impl/文档与实现差异.md:93`（D-174 Windows 净机自举残余）与 `:52`（D-234 Windows 目标机硬链接分支）中**代码可实现**的部分：Windows 单机自举注册描述（可审计、干跑、自检）+ 节点上传落盘通道判定与失败分类。
- 范围外（需授权窗口/真机）：真注册计划任务或服务、真机 Windows 目标 SFTP、真机监管崩溃重拉演练、`docs/design/**` 与差异文档收口、任何 `git` 操作。
- 本轮未触发的动作：`sc` / `schtasks` / `systemctl`（全部经 `forbid_platform_commands` 夹具拦截，见 §4）、真实 SFTP 网络连接、任何服务重启、生产库写入（仅测试库 `dfc_test_nodeboot1`）。

## 1. 条款 → 现状 → 证据

### A. D-174 Windows 服务自举（`dfc/cli/servicectl.py`）

| 设计条款 | 要求 | 本轮交付 | 证据（测试 id） |
| --- | --- | --- | --- |
| `docs/design/部署与运维.md:97` | install 内完成「固定入口落位」并给出可核验的注册描述；只写文件/unit/enabled 不等于安装成功 | `install_lifecycle_entries()`（`dfc/cli/servicectl.py:1967`）把随包固定入口 `start.cmd`/`stop.cmd`/`uninstall.cmd`（+ `dfc_node.ps1`）落位到 `<install_dir>/`；`cmd_install` 在 `:2438` 之后串联 `render_bootstrap_plan` → `validate_bootstrap_plan` → `write_bootstrap_description`，产物写 `<install_dir>/services/bootstrap.json`（两平台）与 `services/dfc-node-boot.xml`（Windows），并计入归属记录 `removable_programs` / `service_definitions`（卸载即删） | `test_servicectl_bootstrap.py::test_install_places_the_fixed_entries_and_describes_bootstrap[linux]`、`[windows]` |
| `docs/design/部署与运维.md:483`（§9.43 Windows 周期/开机执行归属） | 只用任务计划程序，不注册常驻 WinSW；固定入口；禁并行重入 | `render_boot_task_xml()`（`:1706`）：BootTrigger + `PT1M` 延迟、`MultipleInstancesPolicy=IgnoreNew`、`RestartOnFailure` `PT1M`/`Count=3`、`ExecutionTimeLimit=PT0S`、`StartWhenAvailable=true`、`DisallowStartIfOnBatteries=false`、`Principal=S-1-5-18` + `HighestAvailable`、唯一 `Exec` 动作 = `<install_dir>\start.cmd --install-dir "<install_dir>"`、WorkingDirectory = 安装目录 | `::test_boot_task_xml_declares_boot_trigger_with_throttled_restart`、`::test_boot_task_xml_refuses_duplicates_and_never_times_out`、`::test_boot_task_xml_action_is_the_fixed_entry_under_the_install_dir`、`::test_boot_task_xml_runs_as_system_with_highest_run_level` |
| 同上（Linux 侧同构，不得静默缺失） | systemd 为固定托管方式，重启策略取自已渲染的 unit | `_linux_restart_policy()`（`:1767`）从 unit 文本读 `Restart=`/`RestartSec=`；`render_bootstrap_plan()`（`:1781`）产出 `cp → daemon-reload → enable --now` 与 `is-enabled` 核验命令 | `::test_linux_plan_takes_restart_policy_from_the_units_it_rendered`、`::test_linux_plan_describes_enable_and_never_touches_winsw` |
| `docs/design/可观测性.md:186` | 已正确运行按**幂等**核验，不得重复拉起 | 注册描述自检拒绝 `Parallel` 并行（`bootstrap_problems`，`:1866`）；工具本身不拉起进程；运行期幂等与重复启动拒绝由随包入口保证（`dfc_node.ps1` 命名互斥 `Global\DFC-NODE-` + `WaitOne(0)`；`start_component` 对 `already_running` 走 verified no-op） | `::test_plan_self_check_passes_for_the_rendered_plan[linux]`、`[windows]`、`::test_self_check_refuses_plan_that_allows_duplicates`、`::test_install_does_not_register_or_start_anything` |
| 失败退出码语义（`dfc/cli/servicectl.py` 模块契约：0/2/3/4/5；`deploy/node-source/*/start.sh` 0/1/2；`start.cmd` 透传 `%ERRORLEVEL%`） | 用法错 2、失败 5，不吞错 | `bootstrap_problems` 非空 → `validate_bootstrap_plan`（`:1921`）抛 `Failure(EXIT_FAILED=5, "自举注册描述自检未通过，已在写入前中止：…")`；`--print` 只接受 install，其它动词 `UsageError`（2） | `::test_self_check_refuses_plan_without_restart_throttle`、`::test_self_check_refuses_plan_without_boot_trigger`、`::test_self_check_refuses_plan_that_allows_duplicates`、`::test_self_check_refuses_entry_outside_the_install_dir`、`::test_self_check_refuses_registration_pointing_outside_the_install_dir`、`::test_self_check_refuses_shell_chaining_in_registration_commands`（均 code 5）、`::test_install_print_is_refused_for_every_other_verb` |
| 干跑必须不动盘、不调 OS 命令 | 可审计的注册描述输出 | `_install_print()`（`:2536`）+ `parse_cli` 的 `--print`（`:3140`，`--json` 同类校验在 `:3164` 限 install）；输出含 `schtasks /create …`、`IgnoreNew`、入口清单，末行「干跑：未校验制品、未建目录、未写任何文件、未注册、未启动」 | `::test_install_print_writes_nothing_and_prints_the_registration`、`::test_install_print_is_accepted_before_or_after_the_verb` |

### B. D-234 节点落盘/传输分支（`dfc/services/node/upload.py`）

| 设计条款 | 要求 | 本轮交付 | 证据（测试 id） |
| --- | --- | --- | --- |
| `docs/design/接口契约.md:1942` | 提交只允许「经确认支持的原子 no-replace rename」或「**经验证同文件系统的原子 hardlink no-replace 后 unlink 自有临时名**」；目标端能力/同文件系统事实不能证明则**不提交**；禁止可覆盖 rename、先删再建 | 本机通道：`local_landing.place_local_file`（`os.link` → 失败按 errno 白名单回退「同目录 O_EXCL 复制 + 硬链接发布」，绝不可覆盖）；远端通道：`ln -T -- temp target` / `cmd /c mklink /H "target" "temp"`（`_commit_command`，`:410` 区段）；判定收敛在 `plan_landing()`（`:486`） | `test_node_landing_branch.py::test_plan_landing_sends_a_local_node_to_the_hardlink_channel`、`tests/integration/test_node_landing_channels.py::test_same_volume_landing_is_a_real_hardlink`、`::test_cross_volume_falls_back_to_copy_not_overwrite` |
| 同上「能力不可证则不提交」 | 不得静默发出与目标平台不匹配的落盘命令 | `plan_landing` 对 `os ∉ {linux, windows}`（含 `None`/空/`Windows NT`）抛 `common.not_ready`，`deliver_upload`（`:1409`）捕获后按 `failed` + `result_code` 落账、`keep_staging=False`（未写入任何字节，不记 unknown） | `::test_plan_landing_refuses_an_unprovable_target_os`（6 参数）、`::test_deliver_upload_marks_failed_when_the_channel_cannot_be_decided` |
| `docs/design/接口契约.md:1922-1934`（§9.13.3 错误码） | 目标已存在 → `node.upload_exists` 冲突；能力/预算不可用 → 503 `common.not_ready` | `classify_commit_failure()`（`:453`）把目标端 stderr 分三类：`exists` → `UploadExistsError`（409 冲突）；`unsupported` → `common.not_ready` 且文案显式声明「不提交、不退化成可覆盖 rename 或复制」；无法判定 → 原泛化「本次上传未生效」 | `::test_classify_commit_failure`（10 例）、`::test_commit_no_replace_reports_an_existing_target_as_a_conflict`、`::test_commit_no_replace_refuses_cross_device_without_copy_fallback` |
| `docs/design/数织云DFC架构设计.md:1547` | 经已验证 SFTP 写入独立预置上传根，不覆盖 | 远端通道在 `deliver_upload:1448` 之后走 `ensure_dir` → `realpath` 双端 → `_assert_contained` → 写临时名 → `commit_no_replace`；本机判定改为读 `plan.channel == CHANNEL_LOCAL_HARDLINK`（`:1448`），不再由 `node_row["os"]` 就地推导 | `tests/integration/test_node_landing_channels.py::test_deliver_refuses_when_the_target_cannot_hardlink`（真实文件系统 + 假连接，跨卷 stderr → 503、目标不存在、临时名被自身清理） |
| `docs/design/可观测性.md:190` | 上传记录稳定 upload_id、冻结路径、长度/hash、唯一提交意图与结果 | 失败/拒绝都经 `_finish` 写回 `state`/`result_code`，审计字段不变 | 同 `::test_deliver_upload_marks_failed_when_the_channel_cannot_be_decided`、`::test_deliver_refuses_when_the_target_cannot_hardlink` |
| 凭证门（`open_sftp_transport`） | 缺 host key 校验文件不接受首次自动信任 | 未改，回归覆盖 | `::test_sftp_transport_refuses_without_a_host_key_file`、`::test_sftp_transport_refuses_without_the_library` |

## 2. 改动文件（真实路径，`ls -la` 原始输出）

```
-rwxrwxrwx 1 black black     4186 Dec  5 15:13 deploy/servicectl/README.md
-rwxrwxrwx 1 black black   137607 Dec  5 15:16 dfc/cli/servicectl.py
-rwxrwxrwx 1 black black    70757 Dec  5 14:59 dfc/services/node/upload.py
-rwxrwxrwx 1 black black    11307 Dec  5 15:05 tests/integration/test_node_landing_channels.py
-rwxrwxrwx 1 black black    10236 Dec  5 15:01 tests/unit/test_node_landing_branch.py
-rwxrwxrwx 1 black black    20209 Dec  5 14:57 tests/unit/test_servicectl_bootstrap.py
```

新增文件三个测试 + 一节 README；`dfc/cli/servicectl.py`、`dfc/services/node/upload.py` 为增量改动（未删既有断言，未动 `docs/design/**` 与差异文档）。

## 3. 关键函数 `grep -n`

```
dfc/cli/servicectl.py:393:    print_only: bool = False
dfc/cli/servicectl.py:397:    *, root: str | None, artifact_dir: str | None, print_only: bool = False
dfc/cli/servicectl.py:1706:def render_boot_task_xml(root: str) -> str
dfc/cli/servicectl.py:1763:def _entry_path(root: str, name: str, os_name: str) -> str
dfc/cli/servicectl.py:1767:def _linux_restart_policy(root: str) -> dict[str, str]
dfc/cli/servicectl.py:1781:def render_bootstrap_plan(root: str, os_name: str) -> dict[str, Any]
dfc/cli/servicectl.py:1856:def _absolute_tokens(command: str) -> list[str]
dfc/cli/servicectl.py:1866:def bootstrap_problems(plan: dict[str, Any]) -> list[str]
dfc/cli/servicectl.py:1921:def validate_bootstrap_plan(plan: dict[str, Any]) -> None
dfc/cli/servicectl.py:1930:def format_bootstrap_plan(plan: dict[str, Any]) -> list[str]
dfc/cli/servicectl.py:1950:def write_bootstrap_description(root: Path, os_name: str, plan: dict[str, Any]) -> list[str]
dfc/cli/servicectl.py:1967:def install_lifecycle_entries(
dfc/cli/servicectl.py:2438:    if cfg.print_only:            # cmd_install 干跑分支
dfc/cli/servicectl.py:2536:def _install_print(cfg: Config) -> int
dfc/cli/servicectl.py:3140:            print_only = True     # parse_cli
dfc/cli/servicectl.py:3164:    if print_only and verb != "install":
dfc/services/node/upload.py:428:CHANNEL_LOCAL_HARDLINK = "local_hardlink"
dfc/services/node/upload.py:430:CHANNEL_SFTP_COMMIT = "sftp_commit"
dfc/services/node/upload.py:453:def classify_commit_failure(detail: str) -> str
dfc/services/node/upload.py:470:class LandingPlan:
dfc/services/node/upload.py:486:def plan_landing(node_row: Any) -> LandingPlan
dfc/services/node/upload.py:566:        verdict = classify_commit_failure(detail)
dfc/services/node/upload.py:1409:        plan = plan_landing(node_row)
dfc/services/node/upload.py:1448:    if plan.channel == CHANNEL_LOCAL_HARDLINK:
```

## 4. 测试证据（原始输出）

```
$ python -m pytest tests/unit/test_servicectl.py -o addopts="" -q
........................................................................ [ 67%]
...................................                                      [100%]
107 passed in 9.31s

$ python -m pytest tests/unit/test_servicectl_bootstrap.py -o addopts="" -q
...........................                                              [100%]
27 passed in 3.02s

$ python -m pytest tests/unit/test_node_landing_branch.py -o addopts="" -q
..........................                                               [100%]
26 passed in 2.28s

$ DFC_TEST_DB=dfc_test_nodeboot1 DFC_PGPW=111111 python -m pytest \
    tests/integration/test_node_landing_channels.py tests/integration/test_node_upload_api.py -o addopts="" -q
....................                                                     [100%]
20 passed in 60.95s (0:01:00)

$ DFC_TEST_DB=dfc_test_nodeboot1 DFC_PGPW=111111 python -m pytest tests/unit/test_servicectl.py \
    tests/unit/test_servicectl_bootstrap.py tests/unit/test_node_landing_branch.py \
    tests/integration/test_node_landing_channels.py tests/integration/test_windows_hardlink_upload.py \
    -o addopts="" -q
FAILED tests/integration/test_windows_hardlink_upload.py::test_api_local_node_lands_via_hardlink
FAILED tests/integration/test_windows_hardlink_upload.py::test_api_local_node_cross_volume_copies
FAILED tests/integration/test_windows_hardlink_upload.py::test_api_local_node_existing_target_not_overwritten
3 failed, 173 passed in 29.85s
```

**3 个失败为预存在失败，不是本轮改动引入**（`tests/integration/test_windows_hardlink_upload.py::test_api_local_node_lands_via_hardlink`、`::test_api_local_node_cross_volume_copies`、`::test_api_local_node_existing_target_not_overwritten`，报 `KeyError: 'upload_id'`，服务端日志 `POST /api/v1/nodes/…/uploads status=503 err=common.not_ready`）：

1. 失败点在 `create_upload`（`dfc/services/node/upload.py:946` 把 `UploadPolicyError` 转 `common.not_ready`），本报告未改该函数（改的是 `_commit_command` 附近与 `deliver_upload` 的通道判定）。
2. 独立复现（不经过任何被改函数）：`DFC_NODE_UPLOAD_MAX_STAGING_BYTES=65536` 时 `upload_budget()` 抛 `UploadPolicyError: … DFC_NODE_UPLOAD_MAX_STAGING_BYTES 必须在 1048576..268435456 之间（收到 65536），越界不能就近夹取…`。
3. 该测试的 `_configure(..., max_staging: int = 65536)` **低于设计下界**；同目录 `tests/integration/test_node_upload_api.py:204` 用 `max_staging: int = 1024 * 1024`（合法下界），属于该测试自身的旧取值漂移。

按「不得改无关文件 / 不得删既有断言」的要求，本报告未修改他人测试，交 LEAD 决定（建议：把 `max_staging` 提到 `1024 * 1024`，不涉及任何断言变更）。

## 5. 设计待澄清（不自行决定）

1. **WinSW 与任务计划程序双轨**：`docs/design/部署与运维.md:81` 要求 Windows 用「固定 WinSW/launcher」生命周期入口（验收前 `supported=false`），而 `:483`（§9.43）要求周期/开机执行只用任务计划程序、不注册常驻 WinSW。现实现两套并存：`services/dfc-{nats,worker,report}.xml`（WinSW，`startmode=Manual`，需人工 `install/start`）与本轮新增 `services/dfc-node-boot.xml`（任务计划程序开机自举 → 固定入口 `start.cmd`）。设计未写明二者择一还是并行，故未删除任何 WinSW 定义。
2. **随包缺固定入口时的语义**：`install_lifecycle_entries` 目前「记缺失并继续、install 仍返回 0」；`:97` 把「固定入口落位」列为安装成功条件。是否应改判 `EXIT_ARTIFACT(4)` 未定（现有 8 个 install 测试使用不含入口的合成制品目录，硬失败会改变既有合同）。
3. **install 是否应自动注册**：`:97` 要求 install 内完成「注册并持久启用」，而 `dfc-servicectl` 的既有契约（模块 docstring、`deploy/servicectl/README.md`）是「install 只写文件，未注册、未启动」。现按既有契约实现为「生成自检过的注册描述 + 打印注册命令，由运维在核验后执行」。
4. **`schtasks /xml` 编码**：任务定义落盘为 UTF-8（含 BOM 声明），并在 XML 注释与 README 提示「`schtasks /xml` 按系统代码页/UTF-16 读取，注册前需按目标机代码页转码」。是否由工具直接产出 UTF-16 未定。
5. **远端 Windows `mklink /H` 的实际 stderr 措辞**没有真机取样，`_COMMIT_UNSUPPORTED_TOKENS` 是按通用/文档措辞构建；真机若给出其它文案会落到「unknown」分支（仍拒绝，只是文案泛化）。
6. **目标 os 未登记时**一律 503 拒绝。设计中是否存在「可显式指定通道」的例外未写明，按「不能证明则不提交」从严处理。

## 6. 未验证项

- 未真实注册任何计划任务/系统服务，也未执行 `sc` / `schtasks` / `systemctl`（测试用 `forbid_platform_commands` 夹具强制拦截，任何调用都会 AssertionError）——无 Windows 目标机与授权窗口。
- `services/dfc-node-boot.xml` 未在真实任务计划程序里导入验证（`schtasks /create /xml` 的 schema/编码校验、`RestartOnFailure` 实际触发、开机延迟实测）。
- 监管进程崩溃后由 OS 重拉、`IgnoreNew` 下的重入拒绝均为静态描述与自检，未做真机演练。
- 远端 Windows 目标的 `mklink /H` 分支未在真机 SFTP 上触发（仅有单测：命令字面量与三类失败分类）。
- 跨卷集成用例依赖第二卷：本机已找到第二卷并实跑通过（`test_cross_volume_falls_back_to_copy_not_overwrite`、`::test_cross_volume_keeps_an_existing_target_untouched` 计在 7 passed 内），无第二卷的机器会 `skip`。
- `test_windows_hardlink_upload.py` 的 3 项 API 用例失败（预存在，见 §4），未修。
