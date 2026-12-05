# 以 Windows 服务方式安装 DFC 控制面（WinSW 2.x）。
# 只注册 dfc-monitor + dfc-nats 两个服务：四个控制（api/sched/resource/node）由
# monitor 依 dfc-monitor.env + DFC_MONITOR_ENV_DIR 拉起，不再各自注册服务 ——
# 同一控制被 WinSW 的 restart 和 monitor 同时托管，一次崩溃会被重启两次、退避
# 算两套（docs/design/部署与运维.md:12/:14/:369）。worker/report 属于 NODE 主机，
# 由节点侧 dfc/cli/servicectl.py 管理，绝不在本服务主机注册（部署与运维.md:14/:367）。
#
# 前置（缺一即退出非 0）：
#   1) 管理员权限（本脚本自身检测；非管理员拒绝，绝不静默降级）
#   2) C:\ProgramData\dfc\etc\dfc-{api,sched,resource,node,monitor}.env 就绪
#   3) NATS 已由 deploy/nats/provision.py 渲染出 nats.conf 与证书
#   4) WinSW 可执行文件放在 -WinswPath（默认 C:\ProgramData\dfc\servicectl\winsw.exe）
#   5) 端口 4222/8899 未被控制台进程占用（先 stop-stack.ps1；可用 -SkipPortCheck 跳过）
#
# 用法（管理员 PowerShell）：
#   PowerShell -ExecutionPolicy Bypass -File install-services.ps1 -WinswPath C:\ProgramData\dfc\servicectl\winsw.exe
#   PowerShell -ExecutionPolicy Bypass -File install-services.ps1 -DryRun   # 只生成 XML，不注册
param(
    [string]$ProgramDataRoot = "C:\ProgramData\dfc",
    [string]$Repo = (Resolve-Path (Join-Path $PSScriptRoot "..\..\..")).Path,
    [string]$Python = "",
    [string]$WinswPath = "",
    [string]$NodeId = "",
    [switch]$DryRun,
    [switch]$SkipPortCheck
)
$ErrorActionPreference = "Stop"

function Fail([string]$msg) { Write-Host ("FAIL: " + $msg) -ForegroundColor Red; exit 1 }

$principal = New-Object Security.Principal.WindowsPrincipal([Security.Principal.WindowsIdentity]::GetCurrent())
$isAdmin = $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
if (-not $isAdmin -and -not $DryRun) {
    Write-Host "FAIL: 需要管理员权限。当前会话非管理员，拒绝注册服务。" -ForegroundColor Red
    Write-Host "      请用“以管理员身份运行”的 PowerShell 重跑；DryRun 可免管理员只生成 XML。"
    exit 3
}

if (-not $Python) { $Python = (Get-Command python -ErrorAction SilentlyContinue).Source }
if (-not $Python -or -not (Test-Path $Python)) { Fail "找不到 python.exe（用 -Python 指定绝对路径）" }
$launcher = Join-Path $Repo "deploy\servicectl\windows\run_with_env.py"
if (-not (Test-Path $launcher)) { Fail "缺少启动器: $launcher" }
if (-not (Test-Path (Join-Path $ProgramDataRoot "nats\nats.conf"))) { Fail "缺少 nats.conf，先运行 deploy/nats/provision.py" }
if (-not $WinswPath) { $WinswPath = Join-Path $ProgramDataRoot "servicectl\winsw.exe" }
if (-not $DryRun -and -not (Test-Path $WinswPath)) { Fail "缺少 WinSW: $WinswPath（下载 winsw.exe 后放到该路径或用 -WinswPath 指定）" }

$etc = Join-Path $ProgramDataRoot "etc"
$logDir = Join-Path $ProgramDataRoot "logs"
$binDir = Join-Path $ProgramDataRoot "servicectl\bin"
New-Item -ItemType Directory -Force $binDir, $logDir | Out-Null

function Read-EnvValue([string]$file, [string]$key) {
    foreach ($line in Get-Content -LiteralPath $file -Encoding UTF8) {
        $t = $line.Trim()
        if ($t.StartsWith("#") -or -not $t.Contains("=")) { continue }
        $k, $v = $t.Split("=", 2)
        if ($k.Trim() -eq $key) { return $v.Trim().Trim('"').Trim("'") }
    }
    return $null
}

$nodeEnv = Join-Path $etc "dfc-node.env"
if (Test-Path $nodeEnv) {
    $fromEnv = Read-EnvValue $nodeEnv "DFC_NODE_ID"
    if ($fromEnv) { $NodeId = $fromEnv }
}
if (-not $NodeId) { Fail "DFC_NODE_ID 缺失（在 dfc-node.env 设置或用 -NodeId 传入）" }

# 被 monitor 监管的四个控制：只用于校验各自的 env 就绪，不注册成服务。
# resource 的 --interval 60 由 monitor 侧 ROLE_ARGS 注入（见 dfc/cli/monitor.py），
# 这里不再重复声明，避免两处口径。
$controls = @(
    @{ Name = "api";      Env = "dfc-api.env";      Module = "dfc.app" },
    @{ Name = "sched";    Env = "dfc-sched.env";    Module = "dfc.cli.scheduler" },
    @{ Name = "resource"; Env = "dfc-resource.env"; Module = "dfc.cli.resource" },
    @{ Name = "node";     Env = "dfc-node.env";     Module = "dfc.cli.node_agent" }
)
# 真正注册的服务：monitor 是唯一常驻托管者，四控制是它的子进程。
$services = @(
    @{ Id = "dfc-monitor"; Env = "dfc-monitor.env"; Module = "dfc.cli.monitor"; Desc = "DFC monitor"; Args = @("--interval", "5") }
)

# 前置：五个角色 env 必须存在（monitor 会按角色读取四个控制的 secret；内容是
# 占位符还是真值由启动门禁判断，这里只查存在 + monitor 自己要有最小权限 DSN）
foreach ($r in ($controls + $services)) {
    $f = Join-Path $etc $r.Env
    if (-not (Test-Path $f)) { Fail "角色 env 缺失: $f" }
    if (-not (Read-EnvValue $f "DFC_DB_DSN")) { Fail "$f 缺少 DFC_DB_DSN" }
}

# 前置：端口未被控制台进程占用（服务化后应由服务监听）。
# DryRun 只生成 XML、不注册服务，端口占用不阻断（可用 -SkipPortCheck 显式跳过）。
if (-not $SkipPortCheck -and -not $DryRun) {
    foreach ($port in @(4222, 8899)) {
        $conn = Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue
        if ($conn) {
            $ownerPid = ($conn | Select-Object -First 1).OwningProcess
            $p = Get-Process -Id $ownerPid -ErrorAction SilentlyContinue
            Fail ("端口 {0} 已被占用（PID {1} {2}）。先运行 stop-stack.ps1，或确认该端口由已安装服务持有。" -f $port, $ownerPid, $p.ProcessName)
        }
    }
}

$template = Get-Content -LiteralPath (Join-Path $PSScriptRoot "dfc-service.xml.template") -Raw -Encoding UTF8
function New-ServiceXml([string]$id, [string]$name, [string]$desc, [string]$envFile, [string]$module, [string[]]$argsList) {
    $argLine = '"{0}" "{1}" --module {2}' -f $launcher, $envFile, $module
    if ($argsList -and $argsList.Count -gt 0) { $argLine += ' -- ' + ($argsList -join ' ') }
    $xml = $template
    $xml = $xml.Replace("@@ID@@", $id).Replace("@@NAME@@", $name).Replace("@@DESC@@", $desc)
    $xml = $xml.Replace("@@ENVFILE@@", $envFile).Replace("@@PYTHON@@", $Python)
    $xml = $xml.Replace("@@ARGS@@", $argLine).Replace("@@REPO@@", $Repo).Replace("@@LOGDIR@@", $logDir)
    $path = Join-Path $binDir ("{0}.xml" -f $id)
    Set-Content -LiteralPath $path -Value $xml -Encoding UTF8
    return $path
}

$generated = @()
foreach ($r in $services) {
    $envFile = Join-Path $etc $r.Env
    $generated += New-ServiceXml $r.Id $r.Id $r.Desc $envFile $r.Module $r.Args
}

# NATS 单独生成（exe = nats-server，不是 python 启动器）
$natsXml = @"
<service>
  <id>dfc-nats</id>
  <name>DFC NATS</name>
  <description>DFC NATS server (TLS + authorization), conf: $ProgramDataRoot\nats\nats.conf</description>
  <executable>$ProgramDataRoot\nats\nats-server.exe</executable>
  <arguments>-c "$ProgramDataRoot\nats\nats.conf"</arguments>
  <workingdirectory>$ProgramDataRoot\nats</workingdirectory>
  <logpath>$logDir</logpath>
  <logmode>roll-by-size</logmode>
  <sizeThreshold>10485760</sizeThreshold>
  <keepFiles>8</keepFiles>
  <onfailure action="restart" delay="5 sec"/>
  <onfailure action="restart" delay="15 sec"/>
  <stoptimeout>15 sec</stoptimeout>
  <startmode>Automatic</startmode>
</service>
"@
$natsPath = Join-Path $binDir "dfc-nats.xml"
Set-Content -LiteralPath $natsPath -Value $natsXml -Encoding UTF8
$generated += $natsPath

Write-Output ("生成 {0} 个服务配置 -> {1}" -f $generated.Count, $binDir)
$generated | ForEach-Object { Write-Output ("  " + $_) }
Write-Output "四控制（api/sched/resource/node）由 dfc-monitor 拉起，未生成独立服务配置；不要再用旧版脚本重复注册它们。"
if ($DryRun) {
    Write-Output "DRY-RUN：未注册任何服务（需要管理员权限并去掉 -DryRun）。"
    exit 0
}

foreach ($xmlPath in $generated) {
    $id = [IO.Path]::GetFileNameWithoutExtension($xmlPath)
    $exe = Join-Path $binDir ("{0}.exe" -f $id)
    Copy-Item -LiteralPath $WinswPath -Destination $exe -Force
    Write-Output ("install " + $id)
    & $exe install
    if ($LASTEXITCODE -ne 0) { Fail ("{0} install 失败（exit {1}）" -f $id, $LASTEXITCODE) }
    & $exe start
    if ($LASTEXITCODE -ne 0) { Fail ("{0} start 失败（exit {1}）" -f $id, $LASTEXITCODE) }
}
Start-Sleep -Seconds 5
$rows = foreach ($xmlPath in $generated) {
    $id = [IO.Path]::GetFileNameWithoutExtension($xmlPath)
    $svc = Get-Service -Name $id -ErrorAction SilentlyContinue
    [pscustomobject]@{ service = $id; status = if ($svc) { $svc.Status } else { "MISSING" } }
}
$rows | Format-Table -AutoSize | Out-String | Write-Output
$bad = @($rows | Where-Object { $_.status -ne "Running" })
if ($bad.Count -gt 0) { Fail ("以下服务未运行: " + (($bad | ForEach-Object { $_.service }) -join ",")) }
Write-Output "OK: 服务已安装并运行（开机自启，Automatic）。"
