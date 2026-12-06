# task39 Windows 真机验证 Runbook（状态：UNRUN）

> 目的：把台账 §6.2 中三条 Windows 真机 UNRUN 变成可复核证据。
> 本文件只给步骤与判据；**未在任何真实 Windows 节点执行过**，因此台账状态仍为 UNRUN。
> 代码依据：`dfc/cli/servicectl.py:191`（`SERVICE_NAMES`）、`:1765`（`WINSW_SERVICE_DEPENDENCIES`）、`:1772`（`WINSW_RESTART_POLICY`）、`:1808`（`winsw_exe_path`）、`:1941`（`register_services`）、`:1966`（`rollback_services`）、`:1978`（`unregister_services`）。

## 0. 为什么本机无法完成

本会话运行在受控作业对象内：`AssignProcessToJobObject` 返回 `WinError 5`（拒绝访问），无法创建/加入新的作业对象来验证「逃逸与强杀」；注册 Windows 服务需要管理员会话且会改变宿主机状态，属于需用户明确授权的不可逆操作，故未执行。

## 1. 前置条件（全部满足才可开始）

| # | 条件 | 检查方式 |
|---|---|---|
| 1 | 管理员权限会话 | `([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)` 为 `True` |
| 2 | 安装根目录就位（默认 `C:\Program Files\DFC`，可用 `-Root` 覆盖） | 目录存在且含 `windows\services\` |
| 3 | 三个 WinSW 宿主可执行文件与同名 XML 落位 | `<Root>\windows\services\dfc-nats.exe|.xml`、`dfc-worker.exe|.xml`、`dfc-report.exe|.xml` |
| 4 | 组件 Python 可导入 `dfc` | `python -c "import dfc, sys; print(dfc.__file__)"` |
| 5 | 端口空闲：NATS `4222`、控制面 `8899`、worker/report 回连端口 | `Get-NetTCPConnection -LocalPort 4222,8899 -State Listen` 无结果 |
| 6 | 环境文件存在且含 `DFC_ENV`、`DFC_NODE_ID`、`DFC_PGPW` | 见 `dfc/cli/servicectl.py:770 component_environment` |
| 7 | 备份：已记录当前 `Get-Service dfc-*` 快照（应为空） | 输出存档到 `task39-*.txt` |

一键检查：`pwsh -File deploy/scripts/win-real-machine-preflight.ps1 -Root "C:\Program Files\DFC"`

## 2. 执行步骤与逐步判据

> 每步都把原始输出追加到 `deploy/evidence/task39-windows-real-machine.txt`（命令 + 退出码 + 输出），不要只写「通过」。

| 步 | 命令 | 通过判据 |
|---|---|---|
| 1 | `python -m dfc.cli.servicectl register --root "<Root>"` | 退出码 0；`Get-Service dfc-nats,dfc-worker,dfc-report` 三者 `Status=Running`；`(Get-Service dfc-worker).ServicesDependedOn` 含 `dfc-nats`；`sc.exe qc dfc-nats` 含 `AUTO_START` |
| 2 | `sc.exe qfailure dfc-nats`（依次 worker/report） | 与 `WINSW_RESTART_POLICY` 一致：失败动作 restart、10s→30s、`resetfailure 1h` |
| 3 | `python -m dfc.cli.servicectl status --root "<Root>"` | 三组件均 `running`，且 `GET http://127.0.0.1:8899/healthz` 为 200 |
| 4 | `Stop-Service dfc-worker; Get-Service dfc-worker` | `Status=Stopped`；`dfc-nats` 仍 Running（依赖方向正确） |
| 5 | `Start-Service dfc-worker` | 30s 内 `Running`；控制面 `readiness` 恢复 `schema.ok=true` |
| 6 | `python -m dfc.cli.servicectl unregister --root "<Root>"` | 退出码 0；`Get-Service dfc-*` 抛「找不到服务」；端口 4222/8899 不再监听 |
| 7 | 中途失败时 `python -m dfc.cli.servicectl rollback --root "<Root>"` | 已注册服务全部移除，无残留 `dfc-*` |

## 3. Job Object / cgroup 隔离（独立一轮，需非作业进程启动）

| 平台 | 步骤 | 通过判据 |
|---|---|---|
| Windows | 在独立 `cmd.exe`（非本会话作业内）运行 `python -m pytest tests/integration/test_node_isolation.py -o addopts= -q` | 子进程被放进新 Job；`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` 生效；父进程被杀后子进程在 5s 内消失 |
| Windows | `python deploy/scripts/node_isolation_probe.py --expect enforced` | 输出 `state=enforced`（当前本机为 `unknown`，即未服务化，见 task38） |
| Linux | `python -m pytest tests/integration/test_node_isolation.py -k cgroup` | cgroup v2 下 `memory.max`/`pids.max` 生效；超限被杀 |
| 两平台 | 强杀父进程后观察 | 无孤儿进程（`Get-Process python` / `ps -ef` 无残留） |

## 4. 证据归档要求

1. 单个 txt，命令按顺序、含退出码；不粘贴手写的「OK」。
2. 服务快照前后各一份（`Get-Service dfc-*`、`sc.exe qc`、`sc.exe qfailure`）。
3. 若某步失败：保留失败原文，写「未通过 + 现象 + 初判」，不要删步骤。
4. 完成后在台账 `docs/impl/文档与实现差异.md` §6.2 与 §5.3 的 16/21 行把 UNRUN 改为实际结论（通过/失败/受限）。
