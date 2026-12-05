# Windows 节点安装链真机证据（WinRM HTTPS + WinSW）— 模板

> 状态：**未在真机执行**（仓内没有可达的 Windows 目标，本文件是真机跑完后填写的模板）。
> 真机跑完三条生命周期命令后：把第 0 节的结论行改成整行
> `真机执行结论: done`，再按第 4 节填写记录表。
> `dfc/services/node/bootstrap.py` 的 `windows_chain_status()` 只认这一**整行**；
> 只有整行到位、且 WinRM 指纹已登记、WinSW 模板摘要已登记，`ready` 才会是 `true`。
> 但 `supported` 仍然恒为 `false`：翻转 `UNCLOSED_PLATFORMS` 是人工改常量的事，
> 见 `dfc/services/node/bootstrap.py:135`。

## 0. 结论行（填写说明，勿删）

```
真机执行结论: 未执行
```

改成 `真机执行结论: done` 之前，本文件里所有「状态」列必须是 `ok`；任何一项 `failed`
或 `未执行` 都不允许改成 done，也不允许翻转平台支持。

## 1. 这份证据决定什么

| 事实 | 现在的状态 | 证据位置 |
| --- | --- | --- |
| `windows/amd64` 在 `UNCLOSED_PLATFORMS` 里 → `supported=false` | 未翻转 | `dfc/services/node/bootstrap.py:135`、`plan()` `:242-243`、`:260-261` |
| 源码包存在但不受理安装 → `available=false` | 保持 | `dfc/services/node/bootstrap.py:242-246` |
| WinRM HTTPS 入口 + 指纹登记 | 已实现、单测绿、**未真机验证** | `dfc/services/node/winrm.py`、`tests/unit/test_node_winrm.py` |
| WinSW 固定生命周期入口 `install/start/status/stop/uninstall` | 已实现、单测绿、**未真机验证** | `dfc/services/node/winsw.py`、`deploy/winsw/node-service.xml` |
| 真机 install → stop → uninstall | **未执行** | 本文件 |

## 2. 前置条件（缺一条就别开始，写进第 4 节「未执行」）

1. Windows Server 2019/2022 x64，管理员 PowerShell；目标机已装 PowerShell 7（`pwsh`）
   或使用下面 PS 5.1 的替代写法。
2. WinRM **HTTPS** 监听器已启用，端口 5986，且绑定了一张服务端证书：
   ```powershell
   Get-WSManInstance -ResourceURI winrm/config/Listener -SelectorSet @{Address='*';Transport='HTTPS'} |
     Select-Object Address, Transport, Port, CertificateThumbprint
   ```
3. 控制面（装 DFC 的那台）能连目标的 5986，且装了 `pywinrm`：
   ```bash
   python -c "import winrm, sys; print(sys.version); print(winrm.__version__ if hasattr(winrm,'__version__') else 'installed')"
   ```
4. 节点源码包已就位且摘要对得上（`dfc-node-source-windows-amd64.tar.gz`）：
   ```bash
   python -c "from dfc.services.node import bootstrap as b; import json; print(json.dumps(b.plan({'id':'node_win_1','name':'win-1','os':'windows','arch':'amd64'}), ensure_ascii=False, indent=2))"
   ```
   期望：`source_bundle.available=false`、`source_bundle.message` 含「WinRM 未实现」、
   `platform.supported=false`。**这是现在的正确形态**，不是故障。

## 3. 取服务端证书指纹（两条独立路径，结果必须一致）

目标机（PS 7）：

```powershell
$l = Get-WSManInstance -ResourceURI winrm/config/Listener -SelectorSet @{Address='*';Transport='HTTPS'}
$x = Get-Item ("Cert:\LocalMachine\My\" + $l.CertificateThumbprint)
"thumbprint : $($x.Thumbprint)"
"sha256(der) : " + [Convert]::ToHexString($x.RawData).ToLower()
```

目标机（PS 5.1，无 `ToHexString`）：

```powershell
$x = Get-Item ("Cert:\LocalMachine\My\" + (Get-WSManInstance -ResourceURI winrm/config/Listener -SelectorSet @{Address='*';Transport='HTTPS'}).CertificateThumbprint)
"sha256(der) : " + ([BitConverter]::ToString($x.RawData) -replace '-','').ToLower()
```

控制面（不登录目标，只看握手拿到的证书；与上面必须相等）：

```bash
openssl s_client -connect <目标IP>:5986 -servername <目标IP> </dev/null 2>/dev/null \
  | openssl x509 -outform DER | openssl dgst -sha256
```

把结果登记进控制面环境（**只登记指纹，不登记口令**）：

```bash
export DFC_NODE_WINRM_PINNED_SHA256=<64位十六进制>
# 有企业 CA 时才需要，自签则不要设（自签只能靠指纹）
# export DFC_NODE_WINRM_CA_FILE=/abs/path/to/ca.pem
python -c "from dfc.services.node import winrm; print(winrm.load_trust())"
```

两条路径指纹不一致 → 说明 5986 上听的不是你以为的那张证书，**停止**，写进记录表。

## 4. 三条生命周期命令（真机执行时照抄；控制面执行）

把 `10.0.0.21`、`C:\dfc-node`、账号口令换成真机值；口令从控制面凭据库取，不要写进
本文件或命令行历史。

```bash
python - <<'PY'
import asyncio
from dfc.services.node import winrm, winsw

ADDRESS = "10.0.0.21"
INSTALL_DIR = r"C:\dfc-node"
USER, PASSWORD = "dfc-deploy", "***"   # 从凭据库取，勿落盘

async def main() -> None:
    trust = winrm.load_trust()
    endpoint = winrm.build_endpoint(
        {"transport": "winrm", "address": ADDRESS, "port": winrm.WINRM_PORT}, trust
    )
    probe = winrm.probe_peer_certificate(ADDRESS, winrm.WINRM_PORT, trust=trust)
    print("pinned", probe["fingerprint"], probe["tls_version"], "chain", probe["chain_checked"])
    for action in ("install", "status", "stop", "uninstall"):
        for component in winsw.ORDERS[action]:
            result = await winrm.run_winsw(
                endpoint=endpoint, username=USER, password=PASSWORD,
                component=component, action=action,
                install_dir=INSTALL_DIR, pin_checked=probe,
            )
            print(action, component, result.status, result.stdout.strip()[:200])

asyncio.run(main())
PY
```

期望（三条主命令都返回 `status 0`，`install` 后服务状态为 `Manual`/`Stopped` 起）：

| 顺序 | 动作 | 组件顺序 | 期望退出码 | 期望可见输出 |
| --- | --- | --- | --- | --- |
| 1 | `install` | nats → worker → report | 0 | 三条 `Installing service dfc-*` / `Service installed` |
| 2 | `status` | nats → worker → report | 0 | `dfc-*` 存在，`Manual` |
| 3 | `stop` | worker → report → nats | 0 | 每条 `Service stopped`（未启动时停也不应报错） |
| 4 | `uninstall` | report → worker → nats | 0 | `Service uninstalled`；`services\dfc-*.xml` 仍在，服务已消失 |

反例（必须被拒，各跑一次并记录错误码）：

| 场景 | 期望错误码 |
| --- | --- |
| 删掉 `DFC_NODE_WINRM_PINNED_SHA256` 再跑 | `os.transport_unavailable`（没有登记指纹，不连接） |
| 把指纹改成另一个 64 位十六进制 | `os.transport_unverified`（未登记，拒绝） |
| 只给 `probe=None` 直接 `run_winsw` | `os.transport_unverified`（没有核验结果，不发命令） |
| `DFC_NODE_WINRM_PORT=5985` | `os.transport_rejected`（只走 5986/https） |
| 动作写成 `restart` | `os.command_rejected`（动作闭集） |

## 5. 记录表（真机执行后填写）

状态只能填 `ok` / `failed` / `未执行`，失败项写原文错误码与消息。

| # | 步骤 | 状态 | 机器 / 时间(UTC) | 证据摘要（退出码、关键输出、指纹前 16 位） |
| --- | --- | --- | --- | --- |
| 0 | 证书指纹双路径一致 | 未执行 | | |
| 1 | `install`（nats → worker → report） | 未执行 | | |
| 2 | `status` | 未执行 | | |
| 3 | `stop`（worker → report → nats） | 未执行 | | |
| 4 | `uninstall`（report → worker → nats） | 未执行 | | |
| 5 | 未登记指纹被拒 | 未执行 | | |
| 6 | 未做 probe 直接执行被拒 | 未执行 | | |
| 7 | 5985 被拒 | 未执行 | | |

## 6. 跑完之后（翻转条件）

1. 本文件结论行改 `真机执行结论: done`，第 5 节全 `ok`；
2. `python -c "from dfc.services.node import bootstrap; s=bootstrap.windows_chain_status(); print(s['ready'], s['blocked_by'])"`
   期望 `True []`；
3. 人工提交改动：从 `dfc/services/node/bootstrap.py:135` 的 `UNCLOSED_PLATFORMS`
   移除 `("windows", "amd64")` 条目，并在同一次改动里更新
   `docs/impl/文档与实现差异.md` 第 35 条的状态；
4. 翻转后重新跑 `tests/unit/test_node_bootstrap.py`：`test_windows_amd64_is_unclosed`
   会失败，这是**预期**，需同步改成断言 `supported=true` 并附本文件路径。

注意：`available=true` 还需要 `deploy/node-source/windows-amd64/dfc-node-source-windows-amd64.tar.gz`
与 `SHA256SUMS` 同时就位；只翻 `supported` 不改包，会把「不受理」换成「受理但取不到包」。
