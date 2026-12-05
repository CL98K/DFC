@echo off
rem DFC 节点源码包在 Windows 上的固定生命周期入口：停止（只停不删）。
rem 参数翻译与形态理由见 start.cmd 与 deploy/node-source/README.md §4。
rem
rem 用法：
rem   stop.cmd [--install-dir DIR] [--timeout SECONDS]
setlocal
set "SCRIPT_DIR=%~dp0"
set "PSARGS="
:collect
if "%~1"=="" goto invoke
if /i "%~1"=="--install-dir" goto optdir
if /i "%~1"=="--root" goto optdir
if /i "%~1"=="--timeout" goto opttimeout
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

:invoke
powershell.exe -NoProfile -NonInteractive -ExecutionPolicy Bypass -File "%SCRIPT_DIR%dfc_node.ps1" -Action stop %PSARGS%
exit /b %ERRORLEVEL%