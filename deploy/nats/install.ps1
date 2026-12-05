<#
.SYNOPSIS
  DFC NATS Server 安装脚本（Windows amd64 离线安装）。

.DESCRIPTION
  从本仓库 deploy\nats\dist\ 取 nats-server-v2.12.14-windows-amd64.zip → sha256 校验 → 解压出
  nats-server.exe 到安装目录 → 拷配置 → 自检版本。不联网、不注册服务（服务化用 WinSW，见 README）。
  幂等：重复执行只重写同版本 exe；已存在的 nats.conf 默认保留（-Force 覆盖）。

  注意：本文件必须保存为「UTF-8 带 BOM」。Windows PowerShell 5.1 读无 BOM 的 UTF-8 会按 ANSI 代码页
  解释中文注释而报语法错误（本次实测）。

.PARAMETER DistDir      制品目录，默认 <本脚本目录>\dist
.PARAMETER InstallDir   安装目录，默认 C:\ProgramData\dfc\nats
.PARAMETER SumsPath     官方 SHA256SUMS 路径，默认 <本脚本目录>\SHA256SUMS
.PARAMETER ConfSource   配置模板，默认 <本脚本目录>\conf\nats-windows.conf
.PARAMETER Force        覆盖已存在的 nats.conf
.PARAMETER DryRun       只打印计划（仍做只读校验：文件存在 + sha256）
.PARAMETER AllowUnprivileged
                        跳过管理员检查。仅用于把安装目录指向当前用户可写位置做验证；
                        默认安装目录 C:\ProgramData\dfc\nats 必须用管理员会话。

.EXAMPLE
  powershell -NoProfile -ExecutionPolicy Bypass -File deploy\nats\install.ps1 -DryRun
  powershell -NoProfile -ExecutionPolicy Bypass -File deploy\nats\install.ps1
#>
[CmdletBinding()]
param(
    [string]$DistDir    = '',
    [string]$InstallDir = '',
    [string]$SumsPath   = '',
    [string]$ConfSource = '',
    [switch]$Force,
    [switch]$DryRun,
    [switch]$AllowUnprivileged
)

$ErrorActionPreference = 'Stop'
$Version = '2.12.14'

# 路径默认值在脚本体内解析：加了 [CmdletBinding()] 后 $PSScriptRoot 在参数默认值里是空的（本次实测 PS 5.1）。
$ScriptDir = $PSScriptRoot
if ([string]::IsNullOrEmpty($ScriptDir)) { $ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Definition }
if ([string]::IsNullOrEmpty($DistDir))    { $DistDir    = Join-Path $ScriptDir 'dist' }
if ([string]::IsNullOrEmpty($InstallDir)) { $InstallDir = 'C:\ProgramData\dfc\nats' }
if ([string]::IsNullOrEmpty($SumsPath))   { $SumsPath   = Join-Path $ScriptDir 'SHA256SUMS' }
if ([string]::IsNullOrEmpty($ConfSource)) { $ConfSource = Join-Path $ScriptDir 'conf\nats-windows.conf' }

function Write-Step($t) { Write-Host ''; Write-Host "==> $t" }
function Die($msg) { Write-Host "ERROR: $msg" -ForegroundColor Red; exit 1 }

# ---------- 1. 架构判定 ----------
Write-Step '1/6 架构判定'
# 32 位 PowerShell 跑在 64 位系统上时 PROCESSOR_ARCHITECTURE 是 x86，真实架构在 PROCESSOR_ARCHITEW6432。
$archVar = $env:PROCESSOR_ARCHITECTURE
if ($env:PROCESSOR_ARCHITEW6432) { $archVar = $env:PROCESSOR_ARCHITEW6432 }
Write-Host "PROCESSOR_ARCHITECTURE=$env:PROCESSOR_ARCHITECTURE  PROCESSOR_ARCHITEW6432=$env:PROCESSOR_ARCHITEW6432"
switch ($archVar.ToUpperInvariant()) {
    'AMD64' { $arch = 'amd64' }
    'ARM64' { Die '本版未提供 windows/arm64 制品：nats-server 2.12.14 的 Windows 发布只有 amd64（windows-amd64.zip）。请在 amd64 主机安装，或改用 linux/arm64 制品跑在 ARM 设备上。' }
    default { Die "不支持的 Windows 架构：$archVar（本仓库只提供 windows/amd64 制品）" }
}
Write-Host "→ 目标平台 windows/$arch"

$asset = "nats-server-v$Version-windows-$arch.zip"
$assetPath = Join-Path $DistDir $asset

# ---------- 2. 制品与校验和 ----------
Write-Step '2/6 制品与 sha256 校验'
if (-not (Test-Path -LiteralPath $assetPath)) {
    Die "制品不存在：$assetPath（本脚本不联网，需先把制品放进 deploy\nats\dist\）"
}
Write-Host "制品：$assetPath（$((Get-Item -LiteralPath $assetPath).Length) 字节）"

$expect = $null
if (Test-Path -LiteralPath $SumsPath) {
    $pattern = "^\s*(?<h>[0-9a-fA-F]{64})\s+\*?" + [regex]::Escape($asset) + '$'
    $line = Select-String -LiteralPath $SumsPath -Pattern $pattern | Select-Object -First 1
    if ($line) { $expect = $line.Matches[0].Groups['h'].Value.ToLowerInvariant() }
}
if ($expect) {
    Write-Host "SHA256SUMS 中记录：$expect"
    $actual = (Get-FileHash -LiteralPath $assetPath -Algorithm SHA256).Hash.ToLowerInvariant()
    Write-Host "本地实测：        $actual"
    if ($actual -ne $expect) { Die "sha256 不匹配，制品损坏或被篡改：$assetPath" }
    Write-Host '校验结果：OK'
} else {
    Write-Warning "未在 $SumsPath 找到该制品的校验和条目，无法比对（继续，但请自行确认来源）"
}

if (-not (Test-Path -LiteralPath $ConfSource)) { Die "配置模板不存在：$ConfSource" }

# ---------- 3. 前置检查 ----------
Write-Step '3/6 前置检查（管理员权限 / 已有文件）'
$isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()
           ).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
Write-Host "当前会话是否管理员：$isAdmin"
if (-not $isAdmin -and -not $DryRun -and -not $AllowUnprivileged) {
    Die "需要管理员权限（要写 $InstallDir）。请用管理员 PowerShell 运行，或加 -DryRun 只看计划。"
}
$confDest = Join-Path $InstallDir 'nats.conf'
$exeDest  = Join-Path $InstallDir 'nats-server.exe'
$confExists = Test-Path -LiteralPath $confDest
$exeExists  = Test-Path -LiteralPath $exeDest
Write-Host "已有 exe  ${exeDest}：$exeExists"
Write-Host "已有配置 ${confDest}：$confExists"

if ($DryRun) {
    Write-Step '4/6 [DryRun] 将执行的动作（未写入任何文件）'
    Write-Host "解压 $asset → $InstallDir，并把 nats-server.exe 归位到 $exeDest"
    if ($confExists -and -not $Force) {
        Write-Host "配置 $confDest 已存在 → 保留（-Force 覆盖）"
    } else {
        Write-Host "拷贝配置 $ConfSource → $confDest（保留模板原始字节/编码）"
    }
    Write-Host "[人工] 前台验证：Start-Process `"$exeDest`" -ArgumentList '-c', `"$confDest`""
    Write-Host '[人工] 服务化：用 WinSW（deploy\nats\winsw\dfc-nats.xml），见 deploy\nats\README.md §2'
    Write-Host ''
    Write-Host 'DryRun 结束：只做了架构判定与 sha256 校验，未写任何文件。'
    exit 0
}

# ---------- 4. 解压 ----------
Write-Step "4/6 解压并安装 → $InstallDir"
New-Item -ItemType Directory -Path $InstallDir -Force | Out-Null
Expand-Archive -LiteralPath $assetPath -DestinationPath $InstallDir -Force
# 官方 zip 内层是 nats-server-v<ver>-windows-amd64\；把 exe 归位到安装目录根，
# 这样换版本时服务/WinSW 里的路径不用改。
$nested = Get-ChildItem -LiteralPath $InstallDir -Directory -Filter "nats-server-v$Version-windows-$arch" -ErrorAction SilentlyContinue |
          Select-Object -First 1
if ($nested) {
    foreach ($f in @('nats-server.exe', 'LICENSE', 'README.md')) {
        $src = Join-Path $nested.FullName $f
        if (Test-Path -LiteralPath $src) { Copy-Item -LiteralPath $src -Destination $InstallDir -Force }
    }
    Remove-Item -LiteralPath $nested.FullName -Recurse -Force
    Write-Host "已从内层目录 $($nested.Name)\ 归位 exe 并清理该目录"
}
if (-not (Test-Path -LiteralPath $exeDest)) { Die "解压后找不到 $exeDest（zip 结构异常）" }
Write-Host "已安装：$exeDest（$((Get-Item -LiteralPath $exeDest).Length) 字节）"

Write-Step '自检 nats-server.exe --version'
$verOut = (& $exeDest --version 2>&1 | Out-String).Trim()
Write-Host "输出：$verOut"
if ($verOut -notlike "*v$Version*") { Die "自检失败：期望 v$Version，实际输出「$verOut」" }

# ---------- 5. 配置 ----------
Write-Step '5/6 配置'
if ($confExists -and -not $Force) {
    Write-Host "保留已有配置：$confDest（改 server_name/store_dir 请直接编辑；确需重置加 -Force）"
} else {
    Copy-Item -LiteralPath $ConfSource -Destination $confDest -Force
    Write-Host "已安装配置：$confDest"
    Write-Host '请按机器情况改 server_name；集群见 deploy\nats\README.md §3'
}
& $exeDest -t -c $confDest
if ($LASTEXITCODE -ne 0) { Die '配置语法自检失败（见上面的 parse 错误；nats 配置里 Windows 路径必须写双反斜杠）' }
Write-Host '配置语法自检：通过'

# ---------- 6. 后续 ----------
Write-Step '6/6 完成（本脚本不注册服务）'
Write-Host "二进制：$exeDest"
Write-Host "配置：  $confDest"
Write-Host "数据：  $InstallDir（JetStream 在其下再建 jetstream\ 子目录）"
Write-Host ''
Write-Host '前台试跑（最简单，Ctrl+C 停止）：'
Write-Host "  Start-Process `"$exeDest`" -ArgumentList '-c', `"$confDest`""
Write-Host ''
Write-Host '装成 Windows 服务（用 WinSW，需先下载 WinSW-x64.exe）：'
Write-Host '  New-Item -ItemType Directory -Force C:\ProgramData\dfc\winsw'
Write-Host '  Copy-Item deploy\nats\winsw\dfc-nats.xml C:\ProgramData\dfc\winsw\dfc-nats.xml'
Write-Host '  Copy-Item <下载的>WinSW-x64.exe C:\ProgramData\dfc\winsw\dfc-nats.exe'
Write-Host '  C:\ProgramData\dfc\winsw\dfc-nats.exe install'
Write-Host '  C:\ProgramData\dfc\winsw\dfc-nats.exe start'
Write-Host '  C:\ProgramData\dfc\winsw\dfc-nats.exe status'
Write-Host ''
Write-Host '客户端侧还需设置（api/worker 进程环境）：DFC_BUS=nats、DFC_NATS_URL=nats://<主机>:4222'
# 本脚本装的是未启用 authorization/TLS 的开发模板；一旦按 secure 模板开了鉴权或 TLS，
# 客户端还必须给齐凭据，否则连接阶段直接 ConfigError（不会静默退回匿名）。
Write-Host '若 broker 启用 authorization 或 TLS，客户端另设五键（见 deploy\.env.example「消息总线」段）：'
Write-Host '  DFC_NATS_USER + DFC_NATS_PASSWORD（必须成对）或 DFC_NATS_TOKEN（与账号口令互斥）'
Write-Host '  DFC_NATS_TLS_CA=服务端 CA 证书文件路径（不设 = 系统信任库）'
Write-Host '  DFC_NATS_TLS_VERIFY=1（默认；0 只放宽校验，仍走 TLS 握手，不降级明文）'
# 登记边界：部署侧只登记了「客户端怎么连」，安全侧仍有未验项。
Write-Host '边界：五键已由现有配置与 tracker 确认，不代表 routes、轮换、8222 访问控制已验；详见 deploy\nats\README.md'
