# Restart the DFC control plane in production shape: the monitor supervises the four
# controls (api/sched/resource/node) and spawns them as its children, one process per
# role. This script starts ONLY dfc-monitor (NATS must already be running); the four
# controls are not started here -- monitor reads dfc-monitor.env (DFC_MONITOR_ENV_DIR) and gives each child its
# own dfc-<role>.env (api/sched/resource/node). resource runs with --interval 60 from
# monitor's ROLE_ARGS, so a hard kill of the stack does not leave the 90 s role lease
# unrenewed. worker/report belong to NODE hosts and are managed there by
# dfc/cli/servicectl.py, not on this service host (docs/design/部署与运维.md:12/:14/:369).
#
# Secrets stay in %ProgramData%\dfc\etc\*.env; process argv carries only the env-file
# path, the module name and --interval (see run_with_env.py). Requires: NATS already running.
param(
    [string]$ProgramDataRoot = "C:\ProgramData\dfc",
    [string]$Repo = (Resolve-Path (Join-Path $PSScriptRoot "..\..\..")).Path,
    [string]$Python = "",
    # 角色 env 目录；默认 %ProgramData%\dfc\etc。用独立目录可在不改 ProgramData ACL 的前提下
    # 临时注入安装允许根/受保护目录/known_hosts/monitor 角色参数（见 docs/impl 差异文档 9.18.8）。
    [string]$EnvDir = "",
    # Role leases have a 90 s TTL and are not released when a process is killed hard.
    # After an unclean stop, pass -LeaseWaitSeconds 95 or the new instances exit with
    # LeaseHeldError (fail-fast is intentional: two schedulers must never overlap).
    [int]$LeaseWaitSeconds = 0
)
$ErrorActionPreference = "Stop"
if (-not $Python) { $Python = (Get-Command python).Source }
if (-not (Test-Path $Python)) { throw "python not found: $Python" }

$etc = if ($EnvDir) { $EnvDir } else { Join-Path $ProgramDataRoot "etc" }
$logDir = Join-Path $ProgramDataRoot "logs"
$launcher = Join-Path $Repo "deploy\servicectl\windows\run_with_env.py"
foreach ($p in @($etc, $logDir)) { New-Item -ItemType Directory -Force $p | Out-Null }
if (-not (Test-Path $launcher)) { throw "launcher missing: $launcher" }
if (-not (Test-Path (Join-Path $ProgramDataRoot "nats\nats.conf"))) { throw "nats.conf missing; run deploy/nats/provision.py first" }

function Read-EnvValue([string]$file, [string]$key) {
    foreach ($line in Get-Content -LiteralPath $file -Encoding UTF8) {
        $t = $line.Trim()
        if ($t.StartsWith("#") -or -not $t.Contains("=")) { continue }
        $k, $v = $t.Split("=", 2)
        if ($k.Trim() -eq $key) { return $v.Trim().Trim('"').Trim("'") }
    }
    return $null
}

# 旧版把 python 的 stdout/stderr 在控制台代码页（cp936）下重定向进日志，文件里是 GBK
# 字节；直接续写 UTF-8 会变成新旧混合编码，采集侧两种解码都读不干净。启动前先做一次
# 「旧编码检疫」：严格按 UTF-8 解码失败即改名留档，新日志从干净文件开始。
function Move-LegacyEncodedLog([string]$path) {
    if (-not (Test-Path -LiteralPath $path)) { return }
    $bytes = [System.IO.File]::ReadAllBytes($path)
    if ($bytes.Length -eq 0) { return }
    $strict = New-Object System.Text.UTF8Encoding($false, $true)
    try {
        [void]$strict.GetString($bytes)
    } catch [System.Text.DecoderFallbackException] {
        $backup = "{0}.legacy-gbk-{1}" -f $path, (Get-Date -Format "yyyyMMdd-HHmmss")
        Move-Item -LiteralPath $path -Destination $backup
        Write-Output ("legacy non-UTF-8 log archived: " + $backup)
    }
}

$nodeId = Read-EnvValue (Join-Path $etc "dfc-node.env") "DFC_NODE_ID"
if (-not $nodeId) { throw "DFC_NODE_ID missing in dfc-node.env" }

# 被 monitor 监管的四个控制：只校验 env 就绪，不在这里启动。
# resource 的 --interval 60 由 monitor 的 ROLE_ARGS 注入（dfc/cli/monitor.py），
# 脚本不再写第二份，避免两处口径漂移。
$controls = @(
    @{ Name = "api";      Env = "dfc-api.env";      Module = "dfc.app" },
    @{ Name = "sched";    Env = "dfc-sched.env";    Module = "dfc.cli.scheduler" },
    @{ Name = "resource"; Env = "dfc-resource.env"; Module = "dfc.cli.resource" },
    @{ Name = "node";     Env = "dfc-node.env";     Module = "dfc.cli.node_agent" }
)
# 唯一由本脚本直启的常驻进程：monitor 自己。
$monitor = @{ Name = "monitor"; Env = "dfc-monitor.env"; Module = "dfc.cli.monitor"; Args = @("--interval", "5") }

foreach ($r in ($controls + $monitor)) {
    $f = Join-Path $etc $r.Env
    if (-not (Test-Path $f)) { throw "role env missing: $f" }
}

# Stop anything from a previous run (only our launcher / monitor, never other python).
# 先杀 monitor：它按巡检间隔拉起四控制，先杀子进程会被它下一轮重启（双份托管）。
Get-CimInstance Win32_Process |
    Where-Object { $_.CommandLine -and $_.CommandLine -match "run_with_env\.py" } |
    ForEach-Object { try { Stop-Process -Id $_.ProcessId -Force -ErrorAction Stop } catch {} }
Start-Sleep -Seconds 2
Get-CimInstance Win32_Process |
    Where-Object { $_.CommandLine -and $_.CommandLine -match "-m dfc\.(app|cli\.)" } |
    ForEach-Object { try { Stop-Process -Id $_.ProcessId -Force -ErrorAction Stop } catch {} }
Start-Sleep -Seconds 2
if ($LeaseWaitSeconds -gt 0) {
    Write-Output ("waiting {0}s for role leases to expire" -f $LeaseWaitSeconds)
    Start-Sleep -Seconds $LeaseWaitSeconds
}

# 只直启 monitor；四控制由它按 dfc-<role>.env 拉起（生产口径：单份托管，见文件头）。
$envFile = Join-Path $etc $monitor.Env
$log = Join-Path $logDir ("{0}.log" -f $monitor.Name)
Move-LegacyEncodedLog $log
# chcp 65001 只治 cmd 自己的输出；python 侧的字节由 run_with_env.py 里 reconfigure
# 标准流 + PYTHONIOENCODING 保证，两道一起才能让捕获文件里的中文恒为 UTF-8。
$line = "cmd.exe /c chcp 65001 >nul && cd /d `"$Repo`" && `"$Python`" `"$launcher`" `"$envFile`" --module $($monitor.Module)"
if ($monitor.Args.Count -gt 0) { $line += " -- " + ($monitor.Args -join " ") }
$line += " >> `"$log`" 2>&1"
$res = Invoke-CimMethod -ClassName Win32_Process -MethodName Create -Arguments @{ CommandLine = $line; CurrentDirectory = $Repo }
if ($res.ReturnValue -ne 0) { throw ("start {0} failed: {1}" -f $monitor.Name, $res.ReturnValue) }
[pscustomobject]@{ role = $monitor.Name; pid = $res.ProcessId; log = $log } | Format-Table -AutoSize | Out-String | Write-Output

# 等四控制在 monitor 下就绪（api 起 tornado 需要几秒）；最多 60s，失败给出日志位置。
$healthz = $null
$deadline = (Get-Date).AddSeconds(60)
while ((Get-Date) -lt $deadline) {
    try { $healthz = Invoke-RestMethod -Uri "http://127.0.0.1:8899/healthz" -TimeoutSec 5; break } catch { Start-Sleep -Seconds 2 }
}
if ($null -eq $healthz) {
    Write-Warning "healthz not ready within 60s; see $log and the children's own logs"
    exit 1
}
Write-Output ("healthz: " + ($healthz | ConvertTo-Json -Compress))

# 取证：monitor 与四控制的父子关系（ProcessId/ParentProcessId/CommandLine）。
$tree = Get-CimInstance Win32_Process |
    Where-Object { $_.CommandLine -and ($_.CommandLine -match "run_with_env\.py" -or $_.CommandLine -match "-m dfc\.(app|cli\.)") } |
    Select-Object ProcessId, ParentProcessId, CommandLine
$tree | Format-Table -AutoSize | Out-String | Write-Output
