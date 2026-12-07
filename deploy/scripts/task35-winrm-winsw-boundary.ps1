<#
.SYNOPSIS
    条目 35 的**非管理员边界探针**：WinRM 可用性、WinSW 制品在位、服务安装权限。

.DESCRIPTION
    只读为主，唯一有副作用的动作是：
      * `-AttemptQuickconfig`：执行 `winrm quickconfig -quiet`（非管理员预期被拒），
        用来记录「配置 WinRM 需要什么权限」的边界证据；不加这个开关不会执行。
      * `-AttemptServiceCreate`：尝试 `sc.exe create` 一个探针服务（非管理员预期
        Access denied）；若意外创建成功，脚本会立刻 `sc.exe delete` 并打印该结果。

    脚本不改任何配置、不写注册表、不启动服务；失败一律只记录不抛出，
    以便把「权限不够」本身作为证据保留。

.EXAMPLE
    powershell -NoProfile -ExecutionPolicy Bypass -File deploy\scripts\task35-winrm-winsw-boundary.ps1
    powershell -NoProfile -ExecutionPolicy Bypass -File deploy\scripts\task35-winrm-winsw-boundary.ps1 -AttemptQuickconfig -AttemptServiceCreate
#>
[CmdletBinding()]
param(
    [switch]$AttemptQuickconfig,
    [switch]$AttemptServiceCreate,
    [string]$Root = ""
)

$ErrorActionPreference = "Continue"

# 原生命令（winrm.exe / sc.exe）在本机按 OEM 代码页 936 输出中文；PowerShell 默认把
# 重定向句柄当 UTF-8 解码，管道里会变成 U+FFFD。统一把控制台编码钉在 936，
# 这样「脚本字面量 + 原生输出」落盘是同一种编码，读的时候按 GBK 解码即可。
try {
    [Console]::OutputEncoding = [System.Text.Encoding]::GetEncoding(936)
} catch {
    Write-Output ("WARN: 无法设置控制台编码 936: " + $_.Exception.Message)
}

if (-not $Root) {
    $Root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
}

function Section([string]$Title) {
    Write-Output ""
    Write-Output ("=== " + $Title + " ===")
}

function Try-Run([string]$Label, [scriptblock]$Block) {
    Write-Output ("--- " + $Label + " ---")
    $global:LASTEXITCODE = 0
    try {
        & $Block 2>&1 | Out-String -Stream | ForEach-Object { Write-Output ("  " + $_) }
    } catch {
        Write-Output ("  EXCEPTION: " + $_.Exception.GetType().Name + ": " + $_.Exception.Message)
    }
    Write-Output ("  exit_code=" + $LASTEXITCODE)
}

Section "0. 主机与身份"
Write-Output ("time_utc      : " + (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ"))
Write-Output ("time_local    : " + (Get-Date).ToString("yyyy-MM-dd HH:mm:ss"))
Write-Output ("computer      : " + $env:COMPUTERNAME)
Write-Output ("user          : " + [System.Security.Principal.WindowsIdentity]::GetCurrent().Name)
$principal = New-Object Security.Principal.WindowsPrincipal([Security.Principal.WindowsIdentity]::GetCurrent())
Write-Output ("is_admin      : " + $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator))
Write-Output ("ps_version    : " + $PSVersionTable.PSVersion.ToString())
Write-Output ("os            : " + (Get-CimInstance Win32_OperatingSystem).Caption)
Write-Output ("root          : " + $Root)

Section "1. WinRM 服务状态（只读）"
Try-Run "Get-Service WinRM" {
    Get-Service WinRM | Format-List Name, Status, StartType, DisplayName
}
Try-Run "Get-CimInstance Win32_Service -Filter Name='WinRM'" {
    Get-CimInstance Win32_Service -Filter "Name='WinRM'" | Format-List Name, State, StartMode, PathName
}

Section "2. WinRM 监听器（winrm enumerate，只读）"
Try-Run "winrm enumerate winrm/config/listener" {
    winrm enumerate winrm/config/listener
}
Try-Run "winrm get winrm/config/service/auth（只读）" {
    winrm get winrm/config/service/auth
}

Section "3. WS-Man 客户端连通性（Test-WSMan，只读）"
Try-Run "Test-WSMan -ComputerName localhost" {
    Test-WSMan -ComputerName localhost
}
Try-Run "Test-WSMan -ComputerName 127.0.0.1 -Port 5986 -UseSSL" {
    Test-WSMan -ComputerName 127.0.0.1 -Port 5986 -UseSSL
}
Try-Run "TCP 5985/5986 监听检查（Get-NetTCPConnection）" {
    Get-NetTCPConnection -State Listen -ErrorAction SilentlyContinue |
        Where-Object { $_.LocalPort -in 5985, 5986 } |
        Format-Table LocalAddress, LocalPort, OwningProcess -AutoSize
    Write-Output "(空表=无监听)"
}

if ($AttemptQuickconfig) {
    Section "4. winrm quickconfig -quiet（预期：非管理员被拒）"
    Try-Run "winrm quickconfig -quiet" {
        winrm quickconfig -quiet
    }
    Try-Run "winrm quickconfig 之后再查服务状态（确认没有被部分修改）" {
        Get-Service WinRM | Format-List Name, Status, StartType
    }
} else {
    Section "4. winrm quickconfig（跳过：未加 -AttemptQuickconfig）"
    Write-Output "  未执行：配置 WinRM 监听器会改系统状态，默认不跑。"
}

Section "5. WinSW 制品在位（只读）"
Try-Run "Get-Command winsw" {
    Get-Command winsw -ErrorAction SilentlyContinue | Format-List Name, Source, Version
    Write-Output "(空=不在 PATH)"
}
Try-Run "deploy\winsw 目录内容" {
    Get-ChildItem -LiteralPath (Join-Path $Root "deploy\winsw") -ErrorAction SilentlyContinue |
        Select-Object Name, Length, LastWriteTime | Format-Table -AutoSize
}
Try-Run "deploy\winsw\*.exe 是否存在" {
    $exe = Get-ChildItem -LiteralPath (Join-Path $Root "deploy\winsw") -Filter "*.exe" -ErrorAction SilentlyContinue
    if ($exe) { $exe | Select-Object FullName, Length | Format-List } else { Write-Output "(无 .exe)" }
}
Try-Run "C:\ 下 WinSW*.exe 搜索（深度 4）" {
    Get-ChildItem -Path "C:\" -Filter "WinSW*.exe" -Recurse -Depth 4 -ErrorAction SilentlyContinue |
        Select-Object -First 10 FullName, Length | Format-List
    Write-Output "(空=未找到)"
}
Try-Run "Get-Service dfc-*（WinSW 注册的服务）" {
    Get-Service -Name "dfc-*" -ErrorAction SilentlyContinue | Format-Table Name, Status, StartType -AutoSize
    Write-Output "(空表=无 dfc 服务)"
}

if ($AttemptServiceCreate) {
    Section "6. 服务安装权限边界（预期：非管理员 Access denied）"
    $probe = "dfc-probe-" + (Get-Random -Maximum 99999)
    Try-Run ("sc.exe create " + $probe + "（探针服务，binPath=cmd /c exit 0）") {
        sc.exe create $probe binPath= "cmd.exe /c exit 0" start= demand
    }
    Try-Run ("sc.exe query " + $probe + "（确认是否真的被创建）") {
        sc.exe query $probe
    }
    Try-Run ("sc.exe delete " + $probe + "（若被创建则清理；不存在时也会报错）") {
        sc.exe delete $probe
    }
    Try-Run "New-Service 探针（预期被拒）" {
        New-Service -Name ($probe + "-ns") -BinaryPathName "cmd.exe /c exit 0" -ErrorAction Stop
        Write-Output "UNEXPECTED: New-Service 成功，立即删除"
        sc.exe delete ($probe + "-ns")
    }
} else {
    Section "6. 服务安装权限（跳过：未加 -AttemptServiceCreate）"
    Write-Output "  未执行：创建服务会改系统状态，默认不跑。"
}

Section "7. 控制面侧 WinRM 依赖（pywinrm / cryptography）"
Try-Run "python -c import winrm" {
    & python -c "import winrm, cryptography; print('pywinrm', getattr(winrm, '__version__', 'unknown')); print('cryptography', cryptography.__version__)"
}

Section "8. 结论速览"
Write-Output "  WinRM 监听器      : 见第 2/3 节（有输出=可用，WSManFault=无监听）"
Write-Output "  WinSW 二进制      : 见第 5 节（无 .exe=制品缺失，只能验模板与 SHA256SUMS）"
Write-Output "  服务安装权限      : 见第 6 节（Access denied=需要管理员）"
Write-Output "  is_admin          : $($principal.IsInRole([System.Security.Principal.WindowsBuiltInRole]::Administrator))"
