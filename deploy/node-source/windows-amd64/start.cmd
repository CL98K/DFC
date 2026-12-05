@echo off
rem DFC 节点源码包在 Windows 上的固定生命周期入口：启动（start）。
rem
rem 形态（理由见 deploy/node-source/README.md §4）：
rem   入口名固定为 start.cmd / stop.cmd / uninstall.cmd，三者都把参数交给同目录的
rem   dfc_node.ps1，生命周期逻辑只有一份实现；不引入自带 exe，也不依赖 WinSW。
rem
rem 参数翻译：外部（固定 executor）按文档给的是 `--install-dir DIR` / `--timeout N` /
rem `--dry-run` 这种双横线写法，PowerShell 脚本参数则是 `-InstallDir` 等；
rem 本文件做逐字翻译，不认识的原样透传（由 dfc_node.ps1 报错）。
rem
rem 用法：
rem   start.cmd [--install-dir DIR]
setlocal
set "SCRIPT_DIR=%~dp0"
set "PSARGS="
:collect
if "%~1"=="" goto invoke
if /i "%~1"=="--install-dir" goto optdir
if /i "%~1"=="--root" goto optdir
if /i "%~1"=="--timeout" goto opttimeout
if /i "%~1"=="--dry-run" goto optdry
set "PSARGS=%PSARGS% %~1"
shift
goto collect

:optdir
shift
set "PSARGS=%PSARGS% -InstallDir "%~1""
shift
goto collect

:opttimeout
shift
set "PSARGS=%PSARGS% -TimeoutSec %~1"
shift
goto collect

:optdry
set "PSARGS=%PSARGS% -DryRun"
shift
goto collect

:invoke
powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File "%SCRIPT_DIR%dfc_node.ps1" -Action start %PSARGS%
exit /b %ERRORLEVEL%