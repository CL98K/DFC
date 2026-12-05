# 停止整个控制面：先停已安装的 Windows 服务，再清掉控制台/残留进程。
# 不需要管理员（服务已安装时需要管理员才能 stop，失败会提示）。
# 退出码：0=端口已释放；1=仍有进程/端口未释放。
param(
    [string]$ProgramDataRoot = "C:\ProgramData\dfc"
)
$ErrorActionPreference = "Continue"
$binDir = Join-Path $ProgramDataRoot "servicectl\bin"
foreach ($id in @("dfc-monitor", "dfc-worker", "dfc-node", "dfc-resource", "dfc-sched", "dfc-api", "dfc-nats")) {
    $svc = Get-Service -Name $id -ErrorAction SilentlyContinue
    $exe = Join-Path $binDir ("{0}.exe" -f $id)
    if ($svc -and (Test-Path $exe)) {
        & $exe stop 2>$null | Out-Null
        Write-Output ("stopped service {0}" -f $id)
    }
}
Start-Sleep -Seconds 2
Get-CimInstance Win32_Process |
    Where-Object { $_.CommandLine -and ($_.CommandLine -match "run_with_env\.py" -or $_.CommandLine -match "-m dfc\.(app|cli\.)") } |
    ForEach-Object {
        try { Stop-Process -Id $_.ProcessId -Force -ErrorAction Stop; Write-Output ("killed pid {0}" -f $_.ProcessId) } catch {}
    }
Start-Sleep -Seconds 2
$busy = @()
foreach ($port in @(4222, 8899)) {
    $c = Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue
    if ($c) { $busy += ("{0}(pid {1})" -f $port, (($c | Select-Object -First 1).OwningProcess)) }
}
if ($busy.Count -gt 0) { Write-Host ("FAIL: 端口仍被占用: " + ($busy -join ", ")) -ForegroundColor Red; exit 1 }
Write-Output "OK: 控制面已停止，4222/8899 已释放。"
