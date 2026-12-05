# 停止并卸载 DFC Windows 服务（保留 env/日志/数据）。
# 需要管理员权限；非管理员直接退出 3。已停止/未安装的服务不算失败。
param(
    [string]$ProgramDataRoot = "C:\ProgramData\dfc"
)
$ErrorActionPreference = "Stop"
$principal = New-Object Security.Principal.WindowsPrincipal([Security.Principal.WindowsIdentity]::GetCurrent())
if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    Write-Host "FAIL: 需要管理员权限才能卸载服务。" -ForegroundColor Red
    exit 3
}
$binDir = Join-Path $ProgramDataRoot "servicectl\bin"
$ids = @("dfc-monitor", "dfc-worker", "dfc-node", "dfc-resource", "dfc-sched", "dfc-api", "dfc-nats")
$failed = @()
foreach ($id in $ids) {
    $exe = Join-Path $binDir ("{0}.exe" -f $id)
    $svc = Get-Service -Name $id -ErrorAction SilentlyContinue
    if (-not $svc) { Write-Output ("skip {0}: 未安装" -f $id); continue }
    if (Test-Path $exe) {
        & $exe stop 2>$null | Out-Null
        Start-Sleep -Seconds 1
        & $exe uninstall 2>$null | Out-Null
    } else {
        sc.exe stop $id | Out-Null
        Start-Sleep -Seconds 1
        sc.exe delete $id | Out-Null
    }
    $still = Get-Service -Name $id -ErrorAction SilentlyContinue
    if ($still) { $failed += $id; Write-Output ("FAIL {0}: 仍存在" -f $id) } else { Write-Output ("removed {0}" -f $id) }
}
if ($failed.Count -gt 0) { Write-Host ("FAIL: 未卸载干净: " + ($failed -join ",")) -ForegroundColor Red; exit 1 }
Write-Output "OK: 服务已卸载；env/日志/数据保留。"
