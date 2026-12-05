# Windows 安装链：WinRM HTTPS 入口 + WinSW 生命周期入口（task-148）

日期：2026-12-05；范围：`dfc/services/node/winrm.py`（新）、`dfc/services/node/winsw.py`（新）、
`deploy/winsw/node-service.xml`（新）、`deploy/winsw/SHA256SUMS`（新）、`deploy/winsw/README.md`（新）、
`deploy/evidence/task35-winrm-winlock.md`（新，证据**模板**）、`dfc/services/node/bootstrap.py`（追加只读自检）、
`tests/unit/test_node_winrm.py`（新）。
未改：`dfc/config.py`、`dfc/services/node/executor.py`、`dfc/cli/servicectl.py`、`dfc/common/errors.py`、
`dfc/store/schema/*.sql`、`delta.sql`、`docs/design/*`、`docs/impl/文档与实现差异.md`、`docs/impl/acceptance-map.json`。
未执行：`git` 任何写操作、全量集成测试。

## 1. 结论

第 35 条的两块实现缺口现在都有代码和单测，但**`windows/amd64` 仍然 `supported=false` / `available=false`**，
本卡没有、也不该翻转 `UNCLOSED_PLATFORMS`：仓内没有可达的 Windows 节点，真机 install → stop → uninstall 一条都没跑过。
所以本卡的交付是「实现 + 可校验的形状 + 可填的证据模板 + 只读的翻转自检」，不是「验收通过」。

三件事现在有确定答案：

| 问题 | 答案 | 落点 |
| --- | --- | --- |
| Windows 目标凭什么被信任？ | 服务端证书指纹必须**预先登记**（`DFC_NODE_WINRM_PINNED_SHA256`），自签未登记一律拒；有企业 CA 时额外固定 CA 文件 | `dfc/services/node/winrm.py:150`、`:261` |
| 传输有别的选择吗？ | 没有。只 `https` + `5986` + `server_cert_validation="validate"` + `verify_hostname`，端口无配置开关 | `dfc/services/node/winrm.py:286`、`:320` |
| 生命周期怎么落地？ | 包内 WinSW 同名 exe 的固定 argv：`[<install_dir>\services\<id>.exe, install\|start\|status\|stop\|uninstall]`，动作闭集 | `dfc/services/node/winsw.py:249`、`dfc/services/node/winsw.py:74` |

## 2. WinRM 传输（`dfc/services/node/winrm.py`，531 行）

### 2.1 配置入口

全部经环境变量读，**不动 `dfc/config.py`**（该文件属他人车道，且这些值按节点/站点变化，不适合进全局配置对象）：

| 变量 | 常量 | 语义 | 缺省行为 |
| --- | --- | --- | --- |
| `DFC_NODE_WINRM_PINNED_SHA256` | `:67` | 逗号/分号/换行分隔的 64 位十六进制 SHA-256（允许冒号分组、大小写） | **缺失即拒**：`os.transport_unavailable` |
| `DFC_NODE_WINRM_CA_FILE` | `:70` | 可选 PEM，必须是存在的绝对路径 | 缺省不校验证书链（身份由指纹承担） |
| `DFC_NODE_WINRM_PORT` | `:73` | 只接受 5986 | 其它值 `os.transport_rejected` |
| `DFC_NODE_WINRM_TIMEOUT` | `:76` | 默认 180s，上限 600s | 越界/非数字 `os.transport_rejected` |

`load_trust()` `:150` 把这些收成不可变的 `Trust(pins, ca_file, port, timeout)` `:101`；
`trust_status()` `:211` 是**不抛错**的只读版本（给巡检/自检用），无配置时返回
`{"configured": False, "code", "reason"}`。

### 2.2 端点硬门槛

`build_endpoint(target, trust)` `:286` 产出 `{"url": "https://<addr>:5986/wsman", "scheme": "https", "port": 5986,
"server_cert_validation": "validate", "verify_hostname": True, "basic_allowed": False, "pinned_sha256": [...], "ca_trust_path": ...}`；
`assert_secure_endpoint(endpoint)` `:320` 是**执行前的第二道**：scheme 非 https、port 非 5986、`server_cert_validation` 非
`validate`、`verify_hostname` 为假、`basic_allowed` 为真、或 URL 没显式带 `:5986` 都会被拒（`os.transport_rejected`）。
URL 必须显式带端口这一条是补上的：`https://host/wsman` 会静默落到 443，那就不是 WinRM 了（单测 `test_assert_secure_endpoint_rejects_every_weakening` 钉住，`tests/unit/test_node_winrm.py:298`）。

### 2.3 指纹核验

- `fingerprint(der)` `:231`：SHA-256 小写十六进制；DER 为空 `os.transport_unverified`（「目标没有提供证书 DER」）。
- `verify_peer_certificate(der, trust)` `:261`：空 pins → `os.transport_unavailable`；指纹未登记 →
  `os.transport_unverified`（消息带指纹前 16 位与「确认目标后把新指纹写进 DFC_NODE_WINRM_PINNED_SHA256」）；命中 → 返回
  `{"fingerprint", "pin", "pinned": True, ...certificate_facts}`。
- `certificate_facts(der)` `:238`：用 cryptography 解析 subject/issuer/`self_signed`/`not_after`；解析失败不抛错，返回
  `{"parsed": False, "parse_error": ...}`（指纹核验不需要能解析，只有诊断需要）。
- `probe_peer_certificate(address, port, *, trust)` `:360`：**只握手、不发命令**，取 DER 后走同一核验函数。有 CA 时用
  `ssl.create_default_context(cafile=...)`（链 + 主机名），无 CA 时 `CERT_NONE` + 指纹（`_client_context` `:342` 返回
  `(ctx, chain_checked)`，结果里 `chain_checked` 如实反映走了哪条）。目标不可达或链被拒 → `os.transport_failed`。

设计取舍：为什么无 CA 时敢用 `CERT_NONE`？因为这条路径下**身份完全由指纹承担**，链校验的结论已经被「DER 的 SHA-256 是否等于登记值」
这一更强的等价条件替代（pin 本身防的就是 CA 体系被绕过的场景）。这条决定写进了 `_client_context` 的注释与
`tests/unit/test_node_winrm.py:238`（有 CA 时链校验生效）与 `:339`（无 CA 时 `chain_checked` 为 False、仍靠指纹放行）。

### 2.4 固定命令执行

`run_fixed(*, endpoint, username, password, program, arguments, timeout, pin_checked)` `:422` 的前置顺序是刻意的：
先 `assert_secure_endpoint` → 再 `_assert_fixed_argv` `:404`（程序名非空、参数必须是序列、任何参数含
`& | < > ^ " ' % ; \r \n \t \`` 直接 `os.command_rejected`，不拼接命令行）→ 再要求 `pin_checked["pinned"] is True`
（**没有核验结果就不发命令**，`os.transport_unverified`）→ 再要账号口令（`os.credential_missing`）→ 才 `import winrm`。
缺 pywinrm 时 `os.transport_unavailable`「…拒绝降级为 HTTP 或 Basic」。

`run_winsw(...)` `:504` 只是 `winsw.lifecycle_argv()` → `run_fixed()` 的薄包装，保证「控制面永远只发一种形状的命令」。

## 3. WinSW 生命周期入口（`dfc/services/node/winsw.py`，404 行）

- 固定标识：`SERVICE_IDS` `:60`（`nats→dfc-nats`、`worker→dfc-worker`、`report→dfc-report`）、
  `EXPECTED_EXECUTABLES` `:67`（`<install_dir>\bin\{nats-server,dfc-worker,dfc-report}.exe`）。
  注意不是 `<install_dir>\windows\bin`：`servicectl._svc_path`（`dfc/cli/servicectl.py:360`）里 `os_name` 只用来选分隔符、不进路径，
  和 `deploy/node-source/windows-amd64/dfc_node.ps1:144` 的真实布局一致。我最初按 `windows\bin` 写，被三份真实生成物直接拒掉，
  这是本卡唯一一处「凭印象写错、被交叉校验抓住」的地方。
- 动作闭集 `ACTIONS` `:74` = `install/start/status/stop/uninstall`（没有 restart，重启由控制面 stop+start 表达）。
- 顺序 `ORDERS` `:77`：装 nats→worker→report；停 worker→report→nats；卸 report→worker→nats（依赖 nats 的组件先停先卸）。
- 模板 `TEMPLATE_RELATIVE` `:85` = `deploy/winsw/node-service.xml`；`REQUIRED_TOKENS` `:90` 八个占位符缺一个就拒
  （渲染会静默丢字段）。
- `verify_template()` `:158`：文件缺失 / 摘要未登记 / 摘要不符 / 占位符缺失 → `os.target_unverified`，消息分别指出
  「模板缺失」「没有登记 SHA-256」「摘要不符（期望…实算…）」「缺少占位符 …」。
  摘要按**换行归一后的文本**算（`template_digest` `:129`），所以 Windows 与 Linux 检出算同一个值。
- `verify_service_xml(text, *, install_dir, component)` `:273`：注册前逐字段核对——`<id>` 必须是该组件的固定 id；
  `<executable>` 必须严格等于 `<install_dir>\bin\<exe>`；`<workingdirectory>`/`<logpath>` 必须落在 `<install_dir>` 内
  （`_inside` `:208`，含 `..` 段直接 False）；`<startmode>` 必须是 `Manual`（自启等于绕过 install 的显式核验）；
  `<stoptimeout>` 必须 `<数字>sec|min`；`<log mode>` 必须 ∈ 五种已知模式。
- 路径纪律：`_assert_clean_install_dir` `:217` 拒空/含元字符/含 `..`/非盘符绝对路径（`os.target_unverified`），
  并**把正斜杠归一成反斜杠后返回**，于是 argv 里永远只有一种写法（`test_install_dir_forward_slashes_are_normalized`）。
  这里没用 `pathlib`：POSIX 上 `Path(r"C:\a")` 会被当相对路径，判断会静默失真。
- `render(...)` `:348` 是参考模板的渲染器（`@@EXTRA@@` 行位放 `<arguments>`/`<startarguments>`/`<env>`，无额外行时整行删除），
  只在测试与人工核对时用；生产定义仍由 servicectl 渲染。

**交叉校验**是本卡最有价值的一条验证：`servicectl.render_service_definitions(r"C:\dfc-node", "windows")` 生成的三份真实定义，
全部通过 `winsw.verify_service_xml(...)`（`tests/unit/test_node_winrm.py:674 test_reference_template_agrees_with_servicectl_output`）。
也就是说这两个模块不是自说自话——参考模板与真实生成器对的是同一个契约。

## 4. 翻转条件只读自检（`dfc/services/node/bootstrap.py` 追加）

`UNCLOSED_PLATFORMS` `:135`、`plan()` `:201` **一行未改**：`plan()` 仍返回 `supported=false`、`available=false`、
`sha256/size_bytes` 为 `null`、`message` 仍是「该平台安装链未闭合（WinRM 未实现）」。追加的只有文件末尾一段：

- `WINDOWS_EVIDENCE_RELATIVE` `:295` = `deploy/evidence/task35-winrm-winlock.md`；
- `EVIDENCE_DONE_MARKER` `:299` = **`真机执行结论: done`**，判定是**整行精确比对**（`:340`）。用「包含」会误判：模板里本来就写着这句话作为填写说明。
- `windows_chain_status(*, environ, root)` `:302`：三项检查 `winrm_trust` / `winsw_template` / `winlock_evidence`，
  返回 `{"platform": "windows/amd64", "supported": False, "ready": bool, "blocked_by": [...], "checks": {...}, "flip_condition": ...}`。
  `supported` **恒为 False**——真机证据没产生之前，任何自动判定都只是纸面结论；翻转必须人工改常量并留证据。

## 5. 验证证据（本机实测）

环境：Windows 开发机，`PYTHONIOENCODING=utf-8`，系统 python（不用 venv），未连任何 Windows 目标。

```bash
$ python -m pytest tests/unit/test_node_winrm.py -q
........................................................................ [ 88%]
.........                                                                [100%]
# exit 0；junitxml 统计 tests=81 failures=0 errors=0 skipped=0（3.8s）

$ python -m pytest tests/unit/test_node_winrm.py tests/unit/test_node_bootstrap.py -q
# exit 0；tests=93 failures=0 errors=0 skipped=0（含既有 bootstrap 用例，证明 plan() 未回归）

$ python -c "from dfc.services.node import winsw; print(winsw.verify_template())"
{'path': '...\\deploy\\winsw\\node-service.xml',
 'sha256': 'cba0397c746f72f653b3eca6b18181f41e140e4b171ea8d7f40c4c7080782cf9',
 'expected': 'cba0397c746f72f653b3eca6b18181f41e140e4b171ea8d7f40c4c7080782cf9',
 'missing_tokens': []}

$ python -c "import json; from dfc.services.node import bootstrap; print(json.dumps(bootstrap.plan({'id':'n1','name':'win-1','os':'windows','arch':'amd64'}), ensure_ascii=False))"
{... "platform": {"os": "windows", "arch": "amd64", "supported": false, "reason": "Windows 的 WinRM HTTPS 传输与包内生命周期入口（WinSW）还没完成实现与验收，本平台暂不受理安装"},
 "source_bundle": {..., "sha256": null, "size_bytes": null, "available": false, "message": "该平台安装链未闭合（WinRM 未实现），当前不提供自举包"}, ...}

$ python -c "import json; from dfc.services.node import bootstrap; r=bootstrap.windows_chain_status(); print(r['ready'], r['blocked_by'])"
False ['winrm_trust: 没有登记 WinRM 服务端证书指纹（DFC_NODE_WINRM_PINNED_SHA256），Windows 节点不连接',
       'winlock_evidence: 还没有真机执行记录（install/stop/uninstall 未跑过）']
# checks.winsw_template.verified == True（模板摘要自洽），checks.winlock_evidence == {'exists': True, 'executed': False}
```

单测覆盖面（`tests/unit/test_node_winrm.py`，842 行，81 条，五组不变量）：信任锚解析与拒绝、端点与六道硬门槛、
证书指纹（含**本机回环 TLS 真实握手**：自签 P-256 服务端 + 登记/未登记两条路径；pywinrm 一律替身）、WinSW 定义契约
（参考模板三组件渲染 + servicectl 真实生成物交叉校验 + 8 种越界 mutation）、闸门（`plan()` 仍不支持 / 模板证据未完成时
`windows_chain_status` 必 blocked / 证据模板自己不许声称已执行）。

未作为证据的口径：`python -m pytest tests/unit -q` 在本机 exit 0，但输出末尾没有汇总行、且带既有的
`PytestUnhandledThreadExceptionWarning: Exception in thread Thread-98/112 (_readerthread)`（子进程 stdout 读线程，既有用例产生），
不作为本卡通过证据引用。

## 6. 真机未做项（一条都没做，别当成已验收）

| 项 | 状态 | 卡在哪 |
| --- | --- | --- |
| WinRM HTTPS 对真 Windows 目标握手 + 指纹核对 | 未执行 | 仓内无可达 Windows 节点 |
| WinSW 注册 `install`（nats→worker→report） | 未执行 | 同上；且**端到端路径仍未接通**（见 §7） |
| `status` / `stop` / `uninstall` 及顺序 | 未执行 | 同上 |
| 未登记指纹 / 未 probe / 5985 / `restart` 四个反例的真机行为 | 未执行 | 同上；单测只用替身证明分支 |
| `startmode=Automatic`（自启）是否有运维确需 | 未决策 | 现在一律 `Manual`，需要自启时人工改并留证据 |

真机步骤已写成**可照抄**的模板：`deploy/evidence/task35-winrm-winlock.md`（166 行，结论行占位
`真机执行结论: 未执行`；第 3 节给 PS7/PS5.1 与 `openssl` 双路径取指纹，第 4 节给可复制脚本与四条期望退出码、
第 5 节 8 行记录表全填「未执行」、第 6 节翻转条件）。文件里没有任何一行声称已执行。

## 7. 发现但**未修**的缺口（属其他车道 / 超出本卡范围）

1. **端到端没接通**：`dfc/services/node/winrm.py` / `winsw.py` 目前只被 `bootstrap.windows_chain_status()` 引用
   （`dfc/services/node/bootstrap.py:311`）。`executor.run_winrm`（`dfc/services/node/executor.py:1166`）仍走自己的
   pywinrm 调用，不消费 `probe_peer_certificate` 的核验结果；`operations.py` 里 `winrm` 只有传输名与端口
   （`dfc/services/node/operations.py:626`、`:977`）。把 Windows 安装流程接到这两个模块，属 executor 车道的改动。
2. **制品投送仍缺**：`dfc/services/node/executor.py:1924`「Windows 目标暂不支持制品投送（WinRM 没有文件上行通道）」、
   `:2013`「暂不支持投送 dfc-servicectl」。这条不解决，真机 install 仍然跑不起来——即使 WinRM 与 WinSW 入口都已就绪。
   这两个数字是本卡**没有**翻转 `supported=false` 的实质理由之一。
3. **servicectl 的 Windows start 仍是空壳**：`dfc/cli/servicectl.py:932`「Windows 上的 start 尚未实现：请用服务管理器（WinSW）启动受管程序」。
   新的 `lifecycle_argv` 提供了形状，但 CLI 没有接线。
4. 差异台账第 35 条（`docs/impl/文档与实现差异.md:150-152`）与 `docs/design/接口契约.md:1364` 的口径**未更新**：
   它们仍写「WinRM 未实现」。按本卡约束（不碰 docs/design 与差异台账），留给汇总方统一改口径。

## 8. 回滚

本卡全部是新增文件 + `bootstrap.py` 末尾的只读追加：

- 删 `dfc/services/node/winrm.py`、`dfc/services/node/winsw.py`、`deploy/winsw/`、`deploy/evidence/task35-winrm-winlock.md`、
  `tests/unit/test_node_winrm.py`；
- 删 `dfc/services/node/bootstrap.py` 中「Windows 安装链的翻转条件」注释块到文件末尾的 `windows_chain_status`（`:278-363` 为全部追加内容）。

`plan()`、`UNCLOSED_PLATFORMS`、`dfc/config.py`、executor/servicectl 均未被改动，回滚不影响任何现有响应形状。
