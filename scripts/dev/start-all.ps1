<#
.SYNOPSIS
    一键起 DFC dev 拓扑（api + scheduler + resource + worker），可停、可查状态。

.DESCRIPTION
    dev 拓扑按 `docs/design/部署与运维.md`（§3.1 控制面五逻辑角色）落地：

      | 逻辑角色 | 进程入口               | 组件名         | 端口 | 本脚本 |
      |----------|------------------------|----------------|------|--------|
      | api      | `-m dfc.app`           | dfc-api        | 8899 | 默认起 |
      | sched    | `-m dfc.cli.scheduler` | dfc-scheduler  |  -   | 默认起 |
      | resource | `-m dfc.cli.resource`  | dfc-resource   |  -   | 默认起 |
      | worker   | `-m dfc.cli.worker`    | （NODE 侧）    |  -   | 默认起，`-NoWorker` 关 |
      | node     | `-m dfc.cli.node_agent`| dfc-node       |  -   | **默认不起**，需 `-NodeId` |
      | monitor  | `-m dfc.cli.monitor`   | dfc-monitor    |  -   | `-Monitor` 起（`--no-supervise`，只探测+自报） |

    为什么不默认起 node/monitor：`dfc-node` 必须绑定一个**已登记 NODE 的节点身份**
    （`--node-id`/`DFC_NODE_ID`，缺了直接拒启：`dfc-node 缺少节点身份`），而 NODE 的
    登记走安装/lifecycle 合同（`GET /nodes/{id}/bootstrap` + 受支持 OS 监管），不是
    dev 起进程的事；本机 `dfc_node` 表为空。monitor 是「监管四控制角色 + 向页面报
    dfc-monitor 自身状态」的单实例 supervisor，dev 下由本脚本直接起角色进程即可，
    两套监管同时开会形成双监管（文档 §3.1.2 明确禁止），所以这里二选一。

    每个角色各自写自己的日志（`dfc/cli/common.py:setup_logging` →
    `logs/<service>.log`，单行 JSON）；本脚本只额外收集**控制台**输出到
    `logs/<service>.console.log`，绝不重定向到角色自己写的那个文件（同一文件
    双写会让轮转重开失败：`PermissionError: [Errno 13] ... dfc-api.log`）。
    控制面日志采集的代际状态各自独立（`DFC_SERVICE_LOG_STATE_DIR`），互不覆盖。

    临时文件统一落项目 `TEMP/`（`dfc/common/tempdir.py`）：脚本把自己和子进程的
    `TMP`/`TEMP`/`TMPDIR`/`DFC_TEMP_DIR` 都指到 `TEMP/`，不上系统临时目录。

.EXAMPLE
    powershell -NoProfile -ExecutionPolicy Bypass -File scripts\dev\start-all.ps1
    起 api(8899) + scheduler + resource + worker。

.EXAMPLE
    ... -File scripts\dev\start-all.ps1 -Status
    列出本脚本起的进程、端口、存活与最后一行日志。

.EXAMPLE
    ... -File scripts\dev\start-all.ps1 -Stop
    停止本脚本起的全部角色（PID 记在 TEMP/dfc-pids.json）。

.NOTES
    - 数据库 DSN 默认 `postgresql://postgres:111111@127.0.0.1:5432/dfc`（本机 dev 库）；
      **必须是 schema 与冻结 manifest 一致的库**，不一致角色会拒绝启动（不会自动重建）。
    - `DFC_SECRET_KEY` 只发给 `dfc-api`（keyring 门禁要求），其它角色不给：设计上
      「不需要某 secret 的角色不因此要求配置它」，多给只会让 preflight 报
      `非本角色必需的 secret` 告警。
#>
[CmdletBinding()]
param(
    [string]$Dsn = "postgresql://postgres:111111@127.0.0.1:5432/dfc",
    [string]$Python = "python",
    [string]$LogLevel = "INFO",
    [int]$Port = 8899,
    [string]$NodeId = "",
    # 管理员允许的安装根（`DFC_NODE_INSTALL_ROOTS_WINDOWS/LINUX`，JSON 数组）。
    # 不设这两项时 `POST /api/v1/nodes` 必报 `node.install_dir_invalid`
    # （「当前没有配置管理员允许的安装根目录」），节点永远登记不上、`dfc-node` 也就没有身份。
    [string[]]$InstallRootsWindows = @("C:\dfc-node"),
    [string[]]$InstallRootsLinux = @("/opt/dfc"),
    [switch]$NoWorker,
    # 追加 dfc-monitor 角色：`--no-supervise` 只探测依赖库并自报状态，不拉起/不重启
    # 任何控制，因此不会和本脚本形成双监管（部署与运维 §3.1.2 禁止双监管）。
    [switch]$Monitor,
    [switch]$Stop,
    [switch]$Status
)

$ErrorActionPreference = "Stop"

$Root = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$LogDir = Join-Path $Root "logs"
$TmpDir = Join-Path $Root "TEMP"
$PidFile = Join-Path $TmpDir "dfc-pids.json"

New-Item -ItemType Directory -Force -Path $LogDir, $TmpDir | Out-Null

function Get-RoleStateDir([string]$key) {
    # 控制面日志采集的代际/游标状态，按角色隔离；api 沿用历史目录名，避免把
    # 已经在跑的实例换到新代际里去。
    if ($key -eq "api") { return (Join-Path $LogDir "control-log-state-dfc") }
    return (Join-Path $LogDir "control-log-state-$key")
}

function Read-PidFile {
    if (-not (Test-Path $PidFile)) { return @() }
    try {
        $data = Get-Content -Raw -Encoding UTF8 $PidFile | ConvertFrom-Json
        # PS 5.1 的 ConvertFrom-Json 把 JSON 数组当成「单个对象」输出、不展开成管道项，
        # 直接 @() 会得到「数组套数组」，随后 $_.pid 取到的是数组、[int] 转换直接抛错。
        $flat = @()
        foreach ($item in $data) { $flat += $item }
        return $flat
    } catch { return @() }
}

function Test-Alive([int]$procId) {
    if (-not $procId) { return $false }
    return [bool](Get-Process -Id $procId -ErrorAction SilentlyContinue)
}

function Get-ListenPid([int]$port) {
    # 不用 Get-NetTCPConnection：它走 CIM/WMI，本机普通权限下会「拒绝访问」而静默返回空，
    # 于是「端口已被占用」被误判成「端口空闲」，脚本会去起第二个 api，然后 bind 冲突
    # 以 OSError [WinError 10048] 秒退（实测过）。netstat 不依赖 CIM。
    foreach ($line in (netstat -ano -p TCP)) {
        if ($line -match '^\s*TCP\s+\S+:(\d+)\s+\S+\s+LISTENING\s+(\d+)\s*$') {
            if ([int]$Matches[1] -eq $port) { return [int]$Matches[2] }
        }
    }
    return 0
}

# ---------------------------------------------------------------------------
# -Status / -Stop
# ---------------------------------------------------------------------------
if ($Status) {
    $rows = foreach ($entry in Read-PidFile) {
        $alive = Test-Alive ([int]$entry.pid)
        [pscustomobject]@{
            角色    = $entry.key
            组件    = $entry.component
            PID     = $entry.pid
            存活    = if ($alive) { "yes" } else { "no" }
            状态目录 = (Split-Path $entry.state_dir -Leaf)
            日志    = $entry.log
        }
    }
    if (-not $rows) { Write-Host "没有本脚本起的进程记录（$PidFile 不存在或为空）。" }
    else { $rows | Format-Table -AutoSize | Out-String | Write-Host }

    $apiPid = Get-ListenPid $Port
    if ($apiPid) {
        Write-Host ("端口 {0} 正在监听：PID {1}" -f $Port, $apiPid)
        try {
            $resp = Invoke-WebRequest -Uri "http://127.0.0.1:$Port/" -UseBasicParsing -TimeoutSec 10
            Write-Host ("GET / -> HTTP {0}，{1} 字节" -f [int]$resp.StatusCode, $resp.RawContentLength)
        } catch {
            Write-Host ("GET / 失败：{0}" -f $_.Exception.Message)
        }
    } else {
        Write-Host ("端口 {0} 没有监听（API 未起）。" -f $Port)
    }
    return
}

if ($Stop) {
    $entries = Read-PidFile
    if (-not $entries) {
        Write-Host "没有本脚本起的进程记录，无需停止。" -f Yellow
        return
    }
    # 先停业务角色（worker/scheduler/resource），最后停 api：Api 先停会让页面上
    # 的角色状态无从观察，排查时反而更难看清。
    foreach ($entry in ($entries | Sort-Object { $_.key -eq "api" })) {
        $procId = [int]$entry.pid
        if (Test-Alive $procId) {
            Stop-Process -Id $procId -Force -ErrorAction SilentlyContinue
            Write-Host ("已停止 {0}（PID {1}）" -f $entry.key, $procId)
        } else {
            Write-Host ("{0}（PID {1}）已不在运行" -f $entry.key, $procId)
        }
    }
    Remove-Item -Force $PidFile -ErrorAction SilentlyContinue
    return
}

# ---------------------------------------------------------------------------
# 公共环境：子进程全部继承
# ---------------------------------------------------------------------------
$env:DFC_ENV = "dev"
$env:DFC_DB_DSN = $Dsn
$env:DFC_BUS = "local"
$env:DFC_ALLOW_LOOPBACK_TARGETS = "127.0.0.1,localhost,::1"
# 安装目录策略（`dfc/services/node/install_policy.py:191 allowed_roots` 读这两个键）。
# 必须是 JSON 数组；空数组等于「不允许安装任何目录」，节点登记会被拒。
$env:DFC_NODE_INSTALL_ROOTS_WINDOWS = ConvertTo-Json -Compress -InputObject @($InstallRootsWindows)
$env:DFC_NODE_INSTALL_ROOTS_LINUX = ConvertTo-Json -Compress -InputObject @($InstallRootsLinux)
$env:PYTHONPATH = $Root
$env:PYTHONUNBUFFERED = "1"
$env:PYTHONIOENCODING = "utf-8"
$env:DFC_TEMP_DIR = $TmpDir
$env:TMP = $TmpDir
$env:TEMP = $TmpDir
$env:TMPDIR = $TmpDir

# dfc-node 启动门禁（`dfc/cli/preflight.py:check_upload_staging`）：上传暂存必须是
# **已存在的专用绝对目录**，缺 `DFC_NODE_UPLOAD_STAGING_DIR` 直接拒启；且不得是
# 「系统临时目录/dfc-upload」这个回落位置。dev 下用项目 TEMP 下的专用子目录，
# 预算取常量闭区间内的值（暂存 64 MiB ≥ 单文件 8 MiB）。
if ($NodeId) {
    $staging = Join-Path $TmpDir "node-upload-staging"
    New-Item -ItemType Directory -Force -Path $staging | Out-Null
    $env:DFC_NODE_UPLOAD_STAGING_DIR = $staging
    $env:DFC_NODE_UPLOAD_MAX_STAGING_BYTES = "67108864"
    $env:DFC_NODE_UPLOAD_MAX_BYTES = "8388608"
}

# keyring 门禁：api 必须有 32 字节 base64 主密钥；dev 的密钥放 TEMP/dfc-dev.env
# （已 gitignore），缺失时现场生成一次，绝不写死进脚本或提交。
$secret = $env:DFC_SECRET_KEY
$envFile = Join-Path $TmpDir "dfc-dev.env"
if (-not $secret -and (Test-Path $envFile)) {
    foreach ($line in Get-Content $envFile) {
        if ($line -match '^\s*DFC_SECRET_KEY\s*=\s*(.+)$') { $secret = $Matches[1].Trim() }
    }
}
if (-not $secret) {
    $bytes = New-Object byte[] 32
    [System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
    $secret = [Convert]::ToBase64String($bytes)
    Set-Content -Path $envFile -Value "DFC_SECRET_KEY=$secret" -Encoding UTF8
    Write-Host ("已生成 DFC_SECRET_KEY 并写入 {0}" -f $envFile)
}

# ---------------------------------------------------------------------------
# 角色表
# ---------------------------------------------------------------------------
$roles = @(
    @{ key = "api";       component = "dfc-api";       module = "dfc.app";             args = @("--port", "$Port", "--log-level", $LogLevel); needsSecret = $true },
    @{ key = "scheduler"; component = "dfc-scheduler"; module = "dfc.cli.scheduler";   args = @("--log-level", $LogLevel);                     needsSecret = $false },
    @{ key = "resource";  component = "dfc-resource";  module = "dfc.cli.resource";    args = @("--log-level", $LogLevel);                     needsSecret = $false }
)
if (-not $NoWorker) {
    $workerArgs = @("--log-level", $LogLevel)
    $roles += @{ key = "worker"; component = "dfc-worker"; module = "dfc.cli.worker"; args = $workerArgs; needsSecret = $false }
}
if ($NodeId) {
    $roles += @{ key = "node"; component = "dfc-node"; module = "dfc.cli.node_agent"; args = @("--node-id", $NodeId, "--log-level", $LogLevel); needsSecret = $false }
}
if ($Monitor) {
    # 只探测 + 自报，不监管：四个控制由本脚本直接拉起，monitor 再拉起就成双监管。
    # `dfc-monitor` 组件状态（scope=service, evidence_source=self）由这一进程写入。
    $roles += @{ key = "monitor"; component = "dfc-monitor"; module = "dfc.cli.monitor"; args = @("--no-supervise", "--interval", "5", "--log-level", $LogLevel); needsSecret = $false }
}

$previous = @(Read-PidFile)
$started = New-Object System.Collections.ArrayList

foreach ($role in $roles) {
    $key = $role.key
    $component = $role.component

    # 已经是本脚本起的同名角色且还活着，就不重复起（幂等）。
    $known = $previous | Where-Object { $_.key -eq $key } | Select-Object -First 1
    if ($known -and (Test-Alive ([int]$known.pid))) {
        Write-Host ("{0,-10} 已在运行（PID {1}），跳过" -f $key, $known.pid) -ForegroundColor Yellow
        [void]$started.Add([pscustomobject]@{
            key       = $known.key
            component = $known.component
            pid       = [int]$known.pid
            module    = $known.module
            state_dir = $known.state_dir
            log       = $known.log
            started_at = $known.started_at
            reused    = $true
        })
        continue
    }

    # api 已经在跑（例如先用了 start-dev.ps1）就不重复起：端口只有一个主人。
    if ($key -eq "api") {
        $listenPid = Get-ListenPid $Port
        if ($listenPid) {
            Write-Host ("端口 {0} 已被 PID {1} 占用，跳过 api 启动（视为已在运行）" -f $Port, $listenPid) -ForegroundColor Yellow
            [void]$started.Add([pscustomobject]@{
                key       = $key
                component = $component
                pid       = [int]$listenPid
                module    = $role.module
                state_dir = (Get-RoleStateDir $key)
                log       = (Join-Path $LogDir "$component.console.log")
                started_at = (Get-Date).ToString("s")
                reused    = $true
            })
            continue
        }
    }

    if ($role.needsSecret) { $env:DFC_SECRET_KEY = $secret } else { Remove-Item Env:DFC_SECRET_KEY -ErrorAction SilentlyContinue }
    $env:DFC_SERVICE_LOG_STATE_DIR = Get-RoleStateDir $key

    $console = Join-Path $LogDir "$component.console.log"
    $errFile = Join-Path $LogDir "$component.console.err.log"
    $argList = @("-m", $role.module) + $role.args

    $proc = Start-Process -FilePath $Python -ArgumentList $argList `
        -WorkingDirectory $Root -WindowStyle Hidden -PassThru `
        -RedirectStandardOutput $console -RedirectStandardError $errFile

    [void]$started.Add([pscustomobject]@{
        key       = $key
        component = $component
        pid       = $proc.Id
        module    = $role.module
        state_dir = $env:DFC_SERVICE_LOG_STATE_DIR
        log       = $console
        started_at = (Get-Date).ToString("s")
    })
    Write-Host ("已启动 {0,-10} {1,-14} PID {2}" -f $key, $component, $proc.Id)
}
Remove-Item Env:DFC_SECRET_KEY -ErrorAction SilentlyContinue

# ---------------------------------------------------------------------------
# 起来之后自检并校正记录：端口、HTTP、有没有角色秒退
# ---------------------------------------------------------------------------
Start-Sleep -Seconds 4
$apiListen = Get-ListenPid $Port

# api 的 pid 以「端口真正的监听者」为准：自己起的进程可能因为端口竞争秒退，
# 而记录里留一个死 pid 会让 -Status/-Stop 全部失真。
$apiRecord = $started | Where-Object { $_.key -eq "api" } | Select-Object -First 1
if ($apiListen -and $apiRecord -and ([int]$apiRecord.pid -ne $apiListen)) {
    if (-not (Test-Alive ([int]$apiRecord.pid))) {
        Write-Host ("api 记录 PID {0} 已退出，改成实际监听者 {1}" -f $apiRecord.pid, $apiListen) -ForegroundColor Yellow
        $apiRecord.pid = $apiListen
        $apiRecord.reused = $true
    }
}

if ($started.Count -eq 0) {
    Write-Host "没有启动任何角色（api 已在运行？）。" -ForegroundColor Yellow
} else {
    # 已存在的记录（例如 api 是手工起的）保留，只覆盖本次新起/复用的同名角色。
    $merged = @($previous | Where-Object { $k = $_.key; -not ($started | Where-Object { $_.key -eq $k }) }) + @($started)
    $merged | ConvertTo-Json -Depth 4 | Set-Content -Path $PidFile -Encoding UTF8
    Write-Host ("PID 记录：{0}" -f $PidFile)
}

Write-Host ""
Write-Host "=== 自检 ==="
foreach ($entry in $started) {
    if ($entry.reused) {
        Write-Host ("{0,-14} PID {1,-7} 复用已在运行的实例" -f $entry.component, $entry.pid)
        continue
    }
    Start-Sleep -Milliseconds 200
    $alive = Test-Alive ([int]$entry.pid)
    Write-Host ("{0,-14} PID {1,-7} {2}" -f $entry.component, $entry.pid, $(if ($alive) { "存活" } else { "已退出（看 $($entry.log)）" }))
}
if ($apiListen) {
    Write-Host ("端口 {0} 监听中：PID {1}" -f $Port, $apiListen)
    try {
        $resp = Invoke-WebRequest -Uri "http://127.0.0.1:$Port/" -UseBasicParsing -TimeoutSec 15
        Write-Host ("GET http://127.0.0.1:{0}/ -> HTTP {1}" -f $Port, [int]$resp.StatusCode) -ForegroundColor Green
    } catch {
        Write-Host ("GET / 失败：{0}" -f $_.Exception.Message) -ForegroundColor Red
    }
} else {
    Write-Host ("端口 {0} 无监听：api 未起来，看 $LogDir\dfc-api.console.log 与 $LogDir\dfc-api.log" -f $Port) -ForegroundColor Red
}
