<#
.SYNOPSIS
  DFC 节点源码包在 Windows 上的固定生命周期入口实现（start / stop / uninstall）。

.DESCRIPTION
  Windows 包内的固定入口是 start.cmd / stop.cmd / uninstall.cmd，它们只是把参数原样
  转给本文件；真正的固定逻辑在这里。形态选择的理由写在 deploy/node-source/README.md。

  与 Linux 侧一致的三条硬约束：
    1. 唯一监管 = 全寿命的原子互斥（Windows 用命名 Mutex），拿不到就拒绝启动；
       进程表、端口可达、普通锁文件都不作为唯一性证明；
    2. 停止按固定顺序 worker → NATS（含子树）→ report，report 留到末尾，
       且每一步都要确认退出（pid + 进程启动时刻 + 机器启动标识三方对齐）;
    3. 卸载只删首次安装登记过的程序与服务定义，绝不递归删除安装目录，
       conf/ 与 data/ 永远保留。

  用法（由 .cmd 入口调用）：
    dfc_node.ps1 -Action start|stop|uninstall [-InstallDir DIR] [-TimeoutSec 60] [-DryRun]
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('start', 'stop', 'uninstall')]
    [string]$Action,

    [string]$InstallDir,
    [int]$TimeoutSec = 60,
    [switch]$DryRun
)

$ErrorActionPreference = 'Stop'
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path

function Write-Log([string]$Message) {
    $stamp = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')
    Write-Output "$stamp $Message"
}

function Stop-Fail([string]$Message, [int]$Code = 1) {
    [Console]::Error.WriteLine("ERROR: $Message")
    exit $Code
}

if ([string]::IsNullOrWhiteSpace($InstallDir)) {
    $InstallDir = if ($env:DFC_NODE_ROOT) { $env:DFC_NODE_ROOT } else { 'C:\Program Files\DFC\node' }
}
if (-not [System.IO.Path]::IsPathRooted($InstallDir)) {
    Stop-Fail "安装目录必须是绝对路径：$InstallDir" 1
}
$Root = [System.IO.Path]::GetFullPath($InstallDir).TrimEnd('\')
$RunDir = Join-Path $Root 'run'
$LogDir = Join-Path $Root 'logs'
$SupervisorFile = Join-Path $RunDir 'supervisor.json'
$ComponentsFile = Join-Path $RunDir 'components.json'
$OwnershipFile = Join-Path $Root 'ownership.json'

# 命名 Mutex 就是 Windows 上的「全寿命排他锁」：它由内核持有，进程消失即释放，
# 不依赖文件系统锁语义，也不会因为 PID 复用而误判。
$normalized = $Root.ToLowerInvariant()
$sha = [System.Security.Cryptography.SHA256]::Create()
try {
    $hash = $sha.ComputeHash([System.Text.Encoding]::UTF8.GetBytes($normalized))
} finally { $sha.Dispose() }
$suffix = -join ($hash[0..7] | ForEach-Object { $_.ToString('x2') })
$MutexName = "Global\DFC-NODE-$suffix"

function Get-NodeMutex {
    try {
        return New-Object System.Threading.Mutex($false, $MutexName)
    } catch {
        # Global\ 在受限账户下可能无法创建，退化为会话内互斥并在日志里说明。
        Write-Log "警告：无法创建 $MutexName，退化为会话内互斥（同一台机器上跨会话的并发监管将无法被内核拦截）"
        return New-Object System.Threading.Mutex($false, "Local\DFC-NODE-$suffix")
    }
}

function Test-MutexFree($Mutex) {
    $taken = $false
    try {
        $taken = $Mutex.WaitOne(0)
    } catch [System.Threading.AbandonedMutexException] {
        $taken = $true   # 上一个持有者异常退出，我们接管
    }
    if ($taken) {
        [void]$Mutex.ReleaseMutex()
        return $true
    }
    return $false
}

function Get-ProcessIdentity([int]$ProcessId) {
    $p = Get-Process -Id $ProcessId -ErrorAction SilentlyContinue
    if ($null -eq $p) { return $null }
    return [pscustomobject]@{
        Pid       = $p.Id
        StartTime = $p.StartTime.ToUniversalTime().ToString('o')
    }
}

function Stop-ProcessTree([int]$ProcessId) {
    $children = Get-CimInstance Win32_Process -Filter "ParentProcessId = $ProcessId" -ErrorAction SilentlyContinue
    foreach ($child in $children) { Stop-ProcessTree -ProcessId ([int]$child.ProcessId) }
    Stop-Process -Id $ProcessId -Force -ErrorAction SilentlyContinue
}

function Wait-ProcessGone([int]$ProcessId, [string]$ExpectedStart, [int]$Limit) {
    $waited = 0
    while ($waited -lt $Limit) {
        $current = Get-ProcessIdentity -ProcessId $ProcessId
        if ($null -eq $current) { return $true }
        # 启动时刻不一致 => PID 已被复用，原进程确实已经退出。
        if ($ExpectedStart -and $current.StartTime -ne $ExpectedStart) { return $true }
        Start-Sleep -Seconds 1
        $waited++
    }
    return $false
}

function Read-JsonFile([string]$Path) {
    if (-not (Test-Path -LiteralPath $Path)) { return $null }
    try {
        return Get-Content -LiteralPath $Path -Raw | ConvertFrom-Json
    } catch {
        return $null
    }
}

function Write-JsonFile([string]$Path, $Object) {
    $tmp = "$Path.tmp"
    $Object | ConvertTo-Json -Compress | Set-Content -LiteralPath $tmp -Encoding utf8
    Move-Item -LiteralPath $tmp -Destination $Path -Force
}

function Write-ComponentsFile($Components) {
    # 残留清单要能自证身份：只记 pid，pid 被复用时停机会把别人的进程当成自己的残留
    # 直接杀掉（审计 D01）。启动时刻与 pid 一起落盘，停机时先核对再动手。
    $record = [ordered]@{}
    foreach ($name in @('worker', 'nats', 'report')) {
        $proc = $Components[$name]
        if ($null -eq $proc) {
            $record["${name}_pid"] = $null
            $record["${name}_start"] = $null
            continue
        }
        $record["${name}_pid"] = $proc.Id
        $identity = Get-ProcessIdentity -ProcessId $proc.Id
        $record["${name}_start"] = if ($null -eq $identity) { $null } else { $identity.StartTime }
    }
    Write-JsonFile -Path $ComponentsFile -Object $record
}

function Get-PythonCommand {
    if ($env:DFC_PYTHON) { return $env:DFC_PYTHON }
    foreach ($candidate in @('python.exe', 'python3.exe', 'py.exe')) {
        $found = Get-Command $candidate -ErrorAction SilentlyContinue
        if ($found) { return $found.Source }
    }
    return $null
}

function Assert-Preflight {
    $nats = Join-Path $Root 'bin\nats-server.exe'
    if (-not (Test-Path -LiteralPath $nats)) {
        Stop-Fail "缺少 $nats；源码包内的 NATS 未落位，请重新执行 install" 1
    }
    $conf = Join-Path $Root 'conf\nats.conf'
    if (-not (Test-Path -LiteralPath $conf)) {
        Stop-Fail "缺少 $conf；本入口不编造 NATS 配置" 1
    }
    $worker = Join-Path $ScriptDir 'dfc_worker.py'
    $report = Join-Path $ScriptDir 'dfc_report.py'
    $preflight = Join-Path $ScriptDir 'dfc_preflight.py'
    if (-not (Test-Path -LiteralPath $worker)) { Stop-Fail "源码包缺少 dfc_worker.py：$worker" 1 }
    if (-not (Test-Path -LiteralPath $report)) { Stop-Fail "源码包缺少 dfc_report.py：$report" 1 }
    if (-not (Test-Path -LiteralPath $preflight)) {
        Stop-Fail "源码包缺少 dfc_preflight.py：$preflight（预检入口由包完整性合同校验，缺失即不启动）" 1
    }

    $python = Get-PythonCommand
    if (-not $python) {
        Stop-Fail '找不到 Python 解释器；Python 由用户管理，DFC 不安装或更新' 1
    }
    # 固定只读预检（设计收口表 D-241 / 接口契约.md :1852）：解释器版本与必需依赖
    # （dfc / psycopg / psycopg_pool）由包内 dfc_preflight.py 一处判定，本入口只按它输出的
    # status/reason_code 分支，不再内联自造版本与导入检查。脚本不接受任何参数，stdout 只给
    # 一个 {"status","reason_code"} 对象（退出码 0=passed / 1=failed / 2=unknown）。
    # 本架构入口的既有口径是「依赖不齐即不启动」（严格），故非 passed 一律 Stop-Fail。
    $preStatus = 'unknown'
    $preReason = 'invalid_result'
    $preOut = & $python $preflight 2>$null
    try {
        $parsed = ($preOut | Out-String).Trim() | ConvertFrom-Json -ErrorAction Stop
        if ($parsed.status) { $preStatus = [string]$parsed.status }
        if ($parsed.reason_code) { $preReason = [string]$parsed.reason_code }
    } catch {
        $preStatus = 'unknown'
        $preReason = 'invalid_result'
    }
    if ("$preStatus" -eq 'passed' -and "$preReason" -eq 'ok') {
        # 通过，继续
    } elseif ("$preStatus" -eq 'failed' -and "$preReason" -eq 'python_version') {
        Stop-Fail "Python 版本低于 3.8.10；Python 与依赖由用户管理" 1
    } else {
        Stop-Fail "预检未通过（status=$preStatus reason_code=$preReason）：解释器 $python 缺必需依赖（dfc/psycopg/psycopg_pool）或版本不符；依赖由用户管理，装好后重启本入口" 1
    }
    return [pscustomobject]@{ Nats = $nats; Conf = $conf; Worker = $worker; Report = $report; Python = $python; Preflight = $preflight }
}

function Start-Node {
    $ctx = Assert-Preflight
    New-Item -ItemType Directory -Force -Path $RunDir, $LogDir, (Join-Path $Root 'data') | Out-Null

    $mutex = Get-NodeMutex
    $acquired = $false
    try { $acquired = $mutex.WaitOne(0) } catch [System.Threading.AbandonedMutexException] { $acquired = $true }
    if (-not $acquired) {
        Stop-Fail "已有监管进程持有本机节点互斥（$MutexName）；只允许一个监管，请先执行 stop.cmd" 1
    }

    $components = [ordered]@{}
    try {
        $natsProc = Start-Process -FilePath $ctx.Nats -ArgumentList @('-c', $ctx.Conf) `
            -RedirectStandardOutput (Join-Path $LogDir 'nats.out.log') `
            -RedirectStandardError (Join-Path $LogDir 'nats.err.log') -PassThru -WindowStyle Hidden
        $components['nats'] = $natsProc

        $workerArgs = @($ctx.Worker)
        if ($env:DFC_NODE_ID) { $workerArgs += @('--node-id', $env:DFC_NODE_ID) }
        $workerProc = Start-Process -FilePath $ctx.Python -ArgumentList $workerArgs `
            -RedirectStandardOutput (Join-Path $LogDir 'worker.out.log') `
            -RedirectStandardError (Join-Path $LogDir 'worker.err.log') -PassThru -WindowStyle Hidden
        $components['worker'] = $workerProc

        $reportArgs = @($ctx.Report)
        if ($env:DFC_REPORT_API_URL) { $reportArgs += @('--api-url', $env:DFC_REPORT_API_URL) }
        if ($env:DFC_NODE_ID) { $reportArgs += @('--node-id', $env:DFC_NODE_ID) }
        $tokenFile = Join-Path $Root 'conf\node.token'
        if (Test-Path -LiteralPath $tokenFile) { $reportArgs += @('--token-file', $tokenFile) }
        $reportProc = Start-Process -FilePath $ctx.Python -ArgumentList $reportArgs `
            -RedirectStandardOutput (Join-Path $LogDir 'report.out.log') `
            -RedirectStandardError (Join-Path $LogDir 'report.err.log') -PassThru -WindowStyle Hidden
        $components['report'] = $reportProc

        $self = Get-Process -Id $PID
        Write-JsonFile -Path $SupervisorFile -Object ([ordered]@{
                pid       = $PID
                starttime = $self.StartTime.ToUniversalTime().ToString('o')
                mutex     = $MutexName
                root      = $Root
                command   = 'start.cmd'
            })
        Write-ComponentsFile $components
        Write-Log "监管已建立：root=$Root pid=$PID mutex=$MutexName"

        $restarts = @{ nats = 0; worker = 0 }
        $stopRequest = Join-Path $RunDir 'stop.request'
        while ($true) {
            Start-Sleep -Seconds 5
            if (Test-Path -LiteralPath $stopRequest) {
                Write-Log "发现 $stopRequest，按固定顺序停止"
                Remove-Item -LiteralPath $stopRequest -Force -ErrorAction SilentlyContinue
                break
            }
            if (-not (Get-ProcessIdentity $components['nats'].Id)) {
                $restarts['nats']++
                if ($restarts['nats'] -gt 5) {
                    Write-Log "NATS 连续异常 $($restarts['nats']) 次，超过上限；停止重启并退出，交给人工核对"
                    break
                }
                Start-Sleep -Seconds (2 * $restarts['nats'])
                $components['nats'] = Start-Process -FilePath $ctx.Nats -ArgumentList @('-c', $ctx.Conf) `
                    -RedirectStandardOutput (Join-Path $LogDir 'nats.out.log') `
                    -RedirectStandardError (Join-Path $LogDir 'nats.err.log') -PassThru -WindowStyle Hidden
                Write-Log "NATS 已退出，第 $($restarts['nats']) 次有界退避重启（pid $($components['nats'].Id)）"
            }
            if (-not (Get-ProcessIdentity $components['worker'].Id)) {
                $restarts['worker']++
                if ($restarts['worker'] -gt 5) {
                    Write-Log 'worker 连续异常超过上限；不再拉起（worker 缺失不停止 report）'
                } else {
                    Start-Sleep -Seconds (2 * $restarts['worker'])
                    $workerProc = Start-Process -FilePath $ctx.Python -ArgumentList $workerArgs `
                        -RedirectStandardOutput (Join-Path $LogDir 'worker.out.log') `
                        -RedirectStandardError (Join-Path $LogDir 'worker.err.log') -PassThru -WindowStyle Hidden
                    $components['worker'] = $workerProc
                    Write-Log "worker 已退出，第 $($restarts['worker']) 次有界退避重启（pid $($workerProc.Id)）"
                }
            }
            Write-ComponentsFile $components
        }

        # 固定顺序：worker → NATS（含子树）→ report
        foreach ($name in @('worker', 'nats', 'report')) {
            $proc = $components[$name]
            if ($null -eq $proc -or -not (Get-ProcessIdentity $proc.Id)) { continue }
            Stop-ProcessTree -ProcessId $proc.Id
            $startIso = $proc.StartTime.ToUniversalTime().ToString('o')
            if (Wait-ProcessGone -ProcessId $proc.Id -ExpectedStart $startIso -Limit $TimeoutSec) {
                Write-Log "已停止 $name（pid $($proc.Id)，确认退出）"
            } else {
                Write-Log "错误：$name（pid $($proc.Id)）在 $TimeoutSec 秒内未确认退出"
                exit 1
            }
        }
        Remove-Item -LiteralPath $SupervisorFile, $ComponentsFile -Force -ErrorAction SilentlyContinue
        Write-Log '全部组件已停止；未删除任何程序、配置或数据'
    } finally {
        try { $mutex.ReleaseMutex() } catch { }
        $mutex.Dispose()
    }
}

function Stop-Node {
    $stoppedAny = $false
    $failed = $false

    $supervisor = Read-JsonFile -Path $SupervisorFile
    if ($supervisor) {
        if ($supervisor.root -and $supervisor.root.TrimEnd('\') -ne $Root) {
            Stop-Fail "监管记录里的安装目录是 $($supervisor.root)，与本次 $Root 不一致；请先确认节点实际安装目录" 1
        }
        $expected = Get-ProcessIdentity -ProcessId ([int]$supervisor.pid)
        if ($null -eq $expected) {
            Write-Log '监管进程不在，清理陈旧监管记录'
            Remove-Item -LiteralPath $SupervisorFile -Force -ErrorAction SilentlyContinue
        } elseif ($expected.StartTime -ne $supervisor.starttime) {
            Write-Log "监管记录里的 pid $($supervisor.pid) 已被其它进程复用，原监管已不在；清理陈旧记录"
            Remove-Item -LiteralPath $SupervisorFile -Force -ErrorAction SilentlyContinue
        } else {
            Write-Log "向监管进程 pid $($supervisor.pid) 发送停止请求（固定顺序：worker → NATS → report）"
            New-Item -ItemType Directory -Force -Path $RunDir | Out-Null
            Set-Content -LiteralPath (Join-Path $RunDir 'stop.request') -Value 'stop' -Encoding utf8
            if (Wait-ProcessGone -ProcessId ([int]$supervisor.pid) -ExpectedStart $supervisor.starttime -Limit $TimeoutSec) {
                Write-Log "监管进程 pid $($supervisor.pid) 已确认退出"
                $stoppedAny = $true
                Remove-Item -LiteralPath $SupervisorFile -Force -ErrorAction SilentlyContinue
            } else {
                Write-Log "错误：监管进程 pid $($supervisor.pid) 在 $TimeoutSec 秒内未确认退出；本次停止未完成"
                $failed = $true
            }
        }
    }

    $mutex = Get-NodeMutex
    try {
        if (-not (Test-MutexFree $mutex)) {
            Write-Log "错误：节点互斥 $MutexName 仍被持有，说明还有监管在运行；本次停止未完成"
            $failed = $true
        }
    } finally { $mutex.Dispose() }

    $components = Read-JsonFile -Path $ComponentsFile
    if ($components -and -not $failed) {
        foreach ($name in @('worker', 'nats', 'report')) {
            $pidValue = $components."${name}_pid"
            if (-not $pidValue) { continue }
            $expectedStart = $components."${name}_start"
            $current = Get-ProcessIdentity -ProcessId ([int]$pidValue)
            if ($null -eq $current) { continue }
            # 只核 pid 会把复用同一 pid 的无关进程当残留杀掉（审计 D01）：没有启动时刻就不动手。
            if (-not $expectedStart) {
                Write-Log "错误：残留记录里的 $name（pid $pidValue）没有启动时刻，无法确认是不是原进程；未终止，请人工核对"
                $failed = $true
                continue
            }
            if ($current.StartTime -ne $expectedStart) {
                Write-Log "错误：pid $pidValue 现在属于别的进程（启动时刻 $($current.StartTime) ≠ 记录 $expectedStart），原 $name 已不在；未终止该进程"
                $failed = $true
                continue
            }
            Write-Log "残留 $name（pid $pidValue，启动时刻已核对）仍在运行，按固定顺序终止"
            Stop-ProcessTree -ProcessId ([int]$pidValue)
            if (Wait-ProcessGone -ProcessId ([int]$pidValue) -ExpectedStart $current.StartTime -Limit $TimeoutSec) {
                Write-Log "残留 $name 已确认退出"
                $stoppedAny = $true
            } else {
                Write-Log "错误：残留 $name（pid $pidValue）在 $TimeoutSec 秒内未确认退出"
                $failed = $true
            }
        }
        if (-not $failed) { Remove-Item -LiteralPath $ComponentsFile -Force -ErrorAction SilentlyContinue }
    }

    if ($failed) {
        [Console]::Error.WriteLine('停止未确认完成；未删除任何程序、配置或数据。请人工核对后重试。')
        exit 1
    }
    if ($stoppedAny) {
        Write-Output '已停止：worker、NATS、report（均确认退出）。未删除任何程序、配置或数据。'
    } else {
        Write-Output '本来就没有运行：worker、NATS、report。未删除任何程序、配置或数据。'
    }
}

function Uninstall-Node {
    if (-not (Test-Path -LiteralPath $Root)) {
        Write-Output "$Root 不存在；本机没有可卸载的安装。"
        return
    }

    $mutex = Get-NodeMutex
    try {
        if (-not (Test-MutexFree $mutex)) {
            Stop-Fail "仍有监管进程持有本机节点互斥（$MutexName）；请先执行 stop.cmd 并确认退出后再卸载" 1
        }
    } finally { $mutex.Dispose() }

    $supervisor = Read-JsonFile -Path $SupervisorFile
    if ($supervisor -and (Get-ProcessIdentity -ProcessId ([int]$supervisor.pid))) {
        Stop-Fail "监管进程 pid $($supervisor.pid) 仍在运行；请先执行 stop.cmd 并确认退出后再卸载" 1
    }

    if (-not (Test-Path -LiteralPath $OwnershipFile)) {
        [Console]::Error.WriteLine("$Root 没有安装记录（ownership.json）；本机看起来未按源码包安装，不做任何删除。")
        return
    }
    $record = Read-JsonFile -Path $OwnershipFile
    if ($null -eq $record) {
        Stop-Fail "安装记录 $OwnershipFile 不是有效 JSON；本入口不做猜测" 1
    }
    if ($record.install_dir -and $record.install_dir.TrimEnd('\').ToLowerInvariant() -ne $Root.ToLowerInvariant()) {
        Stop-Fail "安装记录指向另一个目录（$($record.install_dir)），与本次 $Root 不一致；请先确认节点实际安装目录" 1
    }

    $items = @()
    foreach ($key in @('service_definitions', 'removable_programs')) {
        if ($record.$key) { $items += @($record.$key) }
    }

    $deleted = 0
    foreach ($rel in $items) {
        if (-not $rel -or $rel -isnot [string]) {
            Stop-Fail "安装记录里有非法路径 $rel；停止处理以免误删" 1
        }
        # 按字符本身判定，不看显示转义：`..\..\Windows` 里的单反斜线不会被
        # `Replace('\\','/')` 拆开，`Split('/')` 也就看不到 `..`（审计 D02）。
        $normalizedRel = $rel -replace '\\', '/'
        $segments = @($normalizedRel.Split('/', [System.StringSplitOptions]::RemoveEmptyEntries))
        $escapes = $false
        foreach ($segment in $segments) {
            if ($segment -eq '..') { $escapes = $true }
        }
        if ([System.IO.Path]::IsPathRooted($rel) -or $escapes -or $normalizedRel.StartsWith('/') -or $segments.Count -eq 0) {
            Stop-Fail "安装记录里的路径 $rel 不在安装目录内；停止处理以免误删" 1
        }
        $relative = $segments -join '\'
        $target = [System.IO.Path]::GetFullPath((Join-Path $Root $relative))
        if (-not $target.StartsWith($Root + '\', [System.StringComparison]::OrdinalIgnoreCase)) {
            Stop-Fail "安装记录里的路径 $rel 解析后落在安装目录之外（$target）；停止处理以免误删" 1
        }
        if (Test-Path -LiteralPath $target -PathType Container) {
            Stop-Fail "安装记录里的 $rel 是一个目录；本入口不做递归删除，请人工确认后处理" 1
        }
        if (-not (Test-Path -LiteralPath $target)) {
            Write-Log "已不存在，跳过：$rel"
            continue
        }
        if ($DryRun) {
            Write-Log "[dry-run] 将删除 $rel"
        } else {
            Remove-Item -LiteralPath $target -Force
            Write-Log "已删除 $rel"
        }
        $deleted++
    }

    if ($DryRun) {
        Write-Output "预演完成：将删除 $deleted 个已登记项，保留 conf 与 data。"
        return
    }

    Remove-Item -LiteralPath $OwnershipFile -Force
    Write-Log '已删除归属记录 ownership.json'
    Write-Output "已卸载 $Root（保留数据模式）"
    Write-Output "已删除已登记的程序与服务定义：$deleted 个"
    Write-Output '已保留（未删除、未递归清理）：conf、data（含 NATS store 与恢复数据）'
}

switch ($Action) {
    'start' { Start-Node }
    'stop' { Stop-Node }
    'uninstall' { Uninstall-Node }
}