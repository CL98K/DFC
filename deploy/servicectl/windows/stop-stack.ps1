# 停止整个控制面：先停已安装的 Windows 服务，再清掉控制台/残留进程。
# 不需要管理员（服务已安装时需要管理员才能 stop，失败会提示）。
# 退出码：0=端口已释放；1=仍有进程/端口未释放。
param(
    [string]$ProgramDataRoot = "C:\ProgramData\dfc"
)
$ErrorActionPreference = "Continue"
$binDir = Join-Path $ProgramDataRoot "servicectl\bin"

# >>> b5-d05-scope-helpers
# 只按「本安装」停进程（审计 D05）：命令行里带本安装标记（安装根 / 启动器路径）的进程，
# 连同它们的子进程树才是我们的；不按进程名全局匹配，同机另一个 checkout、另一份安装或
# 人工启动的 dfc 进程一条都不杀，只列出来交人工判断。函数集中在这里（无副作用），
# tests/unit/test_b5_stack_scripts.py 用同一份文本做可判定检查。
function Test-DfcCommandLine([string]$CommandLine) {
    if ([string]::IsNullOrWhiteSpace($CommandLine)) { return $false }
    return (($CommandLine -match "run_with_env\.py") -or ($CommandLine -match "-m dfc\.(app|cli\.)"))
}

function Get-DfcProcessTable {
    return @(Get-CimInstance Win32_Process | Where-Object { $_.CommandLine })
}

function Get-ScopedStackPids {
    param([string]$Marker, $Table)
    if ([string]::IsNullOrWhiteSpace($Marker)) { throw "Marker 为空：拒绝在无法归因的情况下停进程" }
    if ($null -eq $Table) { $Table = Get-DfcProcessTable }
    $escaped = [regex]::Escape($Marker)
    $children = @{}
    foreach ($p in $Table) {
        $parent = [int]$p.ParentProcessId
        if (-not $children.ContainsKey($parent)) { $children[$parent] = New-Object System.Collections.Generic.List[int] }
        $children[$parent].Add([int]$p.ProcessId)
    }
    $owned = New-Object System.Collections.Generic.List[int]
    $seen = @{}
    $queue = New-Object System.Collections.Queue
    foreach ($p in $Table) {
        if ((Test-DfcCommandLine $p.CommandLine) -and ($p.CommandLine -match $escaped)) {
            $procId = [int]$p.ProcessId
            if (-not $seen.ContainsKey($procId)) { $seen[$procId] = $true; $queue.Enqueue($procId) }
        }
    }
    while ($queue.Count -gt 0) {
        $procId = [int]$queue.Dequeue()
        $owned.Add($procId)
        if (-not $children.ContainsKey($procId)) { continue }
        foreach ($child in $children[$procId]) {
            if (-not $seen.ContainsKey($child)) { $seen[$child] = $true; $queue.Enqueue($child) }
        }
    }
    return $owned.ToArray()
}

function Get-ForeignStackPids {
    param($Table, [int[]]$Owned)
    if ($null -eq $Table) { $Table = Get-DfcProcessTable }
    if ($null -eq $Owned) { $Owned = @() }
    return @($Table | Where-Object {
        (Test-DfcCommandLine $_.CommandLine) -and ($Owned -notcontains [int]$_.ProcessId)
    })
}

function Get-KillOrder {
    param($Table, [int[]]$Pids)
    if ($null -eq $Pids) { return @() }
    # 先杀启动器进程（run_with_env.py / monitor 本身）：它按巡检间隔拉起子进程，
    # 先杀子进程会被它下一轮重启，形成双份托管。
    $launchers = @($Table | Where-Object {
        ($Pids -contains [int]$_.ProcessId) -and ($_.CommandLine -match "run_with_env\.py")
    } | ForEach-Object { [int]$_.ProcessId })
    $rest = @($Pids | Where-Object { $launchers -notcontains $_ })
    return @($launchers + $rest)
}
# <<< b5-d05-scope-helpers

foreach ($id in @("dfc-monitor", "dfc-worker", "dfc-node", "dfc-resource", "dfc-sched", "dfc-api", "dfc-nats")) {
    $svc = Get-Service -Name $id -ErrorAction SilentlyContinue
    $exe = Join-Path $binDir ("{0}.exe" -f $id)
    if ($svc -and (Test-Path $exe)) {
        & $exe stop 2>$null | Out-Null
        Write-Output ("stopped service {0}" -f $id)
    }
}
Start-Sleep -Seconds 2
$stackTable = Get-DfcProcessTable
$stackOwned = Get-ScopedStackPids -Marker $ProgramDataRoot -Table $stackTable
foreach ($procId in @(Get-KillOrder -Table $stackTable -Pids $stackOwned)) {
    try { Stop-Process -Id $procId -Force -ErrorAction Stop; Write-Output ("killed pid {0}" -f $procId) } catch {}
}
$stackForeign = @(Get-ForeignStackPids -Table $stackTable -Owned $stackOwned)
if ($stackForeign.Count -gt 0) {
    $desc = ($stackForeign | ForEach-Object { "pid {0}: {1}" -f $_.ProcessId, $_.CommandLine }) -join " | "
    Write-Warning ("未终止 {0} 个无法归因到本安装（{1}）的 dfc 进程，请人工确认: {2}" -f $stackForeign.Count, $ProgramDataRoot, $desc)
}
Start-Sleep -Seconds 2
$busy = @()
foreach ($port in @(4222, 8899)) {
    $c = Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue
    if ($c) { $busy += ("{0}(pid {1})" -f $port, (($c | Select-Object -First 1).OwningProcess)) }
}
if ($busy.Count -gt 0) { Write-Host ("FAIL: 端口仍被占用: " + ($busy -join ", ")) -ForegroundColor Red; exit 1 }
Write-Output "OK: 控制面已停止，4222/8899 已释放。"
