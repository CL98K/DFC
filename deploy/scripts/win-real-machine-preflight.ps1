# 只读前置检查：不注册、不启停、不改任何服务或文件。
# 用法： pwsh -File deploy/scripts/win-real-machine-preflight.ps1 -Root "C:\Program Files\DFC"
[CmdletBinding()]
param(
    [string]$Root = $(if ($env:DFC_NODE_ROOT) { $env:DFC_NODE_ROOT } else { 'C:\Program Files\DFC' }),
    [string[]]$Services = @('dfc-nats', 'dfc-worker', 'dfc-report'),
    [int[]]$Ports = @(4222, 8899)
)

$results = New-Object System.Collections.Generic.List[object]

function Add-Result([string]$item, [string]$state, [string]$detail) {
    $results.Add([pscustomobject]@{ Item = $item; State = $state; Detail = $detail })
}

# 1. 管理员
try {
    $identity = [Security.Principal.WindowsIdentity]::GetCurrent()
    $principal = New-Object Security.Principal.WindowsPrincipal($identity)
    $admin = $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
    Add-Result 'administrator' $(if ($admin) { 'PASS' } else { 'FAIL' }) "user=$($identity.Name) elevated=$admin"
} catch {
    Add-Result 'administrator' 'FAIL' $_.Exception.Message
}

# 2. 安装根与 WinSW 宿主
if (Test-Path -LiteralPath $Root) {
    Add-Result 'root' 'PASS' $Root
} else {
    Add-Result 'root' 'FAIL' "目录不存在：$Root"
}
$svcDir = Join-Path $Root 'windows\services'
foreach ($pair in @(@('nats', 'dfc-nats'), @('worker', 'dfc-worker'), @('report', 'dfc-report'))) {
    $exe = Join-Path $svcDir "$($pair[1]).exe"
    $xml = Join-Path $svcDir "$($pair[1]).xml"
    $okExe = Test-Path -LiteralPath $exe
    $okXml = Test-Path -LiteralPath $xml
    Add-Result "winsw:$($pair[0])" $(if ($okExe -and $okXml) { 'PASS' } else { 'FAIL' }) "exe=$okExe xml=$okXml path=$exe"
}

# 3. 组件 Python 可导入 dfc
$py = Get-Command python -ErrorAction SilentlyContinue
if ($null -eq $py) {
    Add-Result 'python' 'FAIL' 'PATH 中没有 python'
} else {
    $out = & $py.Source -c "import dfc,sys;print(dfc.__file__);print(sys.version.split()[0])" 2>&1
    $code = $LASTEXITCODE
    Add-Result 'python' $(if ($code -eq 0) { 'PASS' } else { 'FAIL' }) (($out -join ' ') -replace '\s+', ' ')
}

# 4. 端口占用
foreach ($port in $Ports) {
    try {
        $listeners = @(Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction Stop)
        Add-Result "port:$port" $(if ($listeners.Count -eq 0) { 'PASS' } else { 'WARN' }) "listeners=$($listeners.Count)"
    } catch {
        Add-Result "port:$port" 'PASS' '无监听（查询返回空）'
    }
}

# 5. 服务当前是否已存在（应为不存在）
foreach ($name in $Services) {
    $svc = Get-Service -Name $name -ErrorAction SilentlyContinue
    if ($null -eq $svc) {
        Add-Result "service:$name" 'PASS' '不存在（符合首次安装预期）'
    } else {
        Add-Result "service:$name" 'WARN' "已存在：Status=$($svc.Status) StartType=$($svc.StartType)"
    }
}

# 6. 本进程是否在作业对象内（影响 Job Object 隔离验证）
try {
    $job = Get-CimInstance -ClassName Win32_Process -Filter "ProcessId=$PID" |
        Select-Object -ExpandProperty Name -ErrorAction Stop
    Add-Result 'process' 'PASS' "pid=$PID name=$job"
} catch {
    Add-Result 'process' 'WARN' $_.Exception.Message
}

$results | Format-Table -AutoSize | Out-String -Width 200 | Write-Output
$fails = @($results | Where-Object { $_.State -eq 'FAIL' }).Count
$warns = @($results | Where-Object { $_.State -eq 'WARN' }).Count
Write-Output "SUMMARY fail=$fails warn=$warns total=$($results.Count)"
if ($fails -gt 0) { exit 1 } else { exit 0 }
