@echo off
rem dfc-servicectl —— Windows 包装器：把固定命令转交给 dfc.cli.servicectl。
rem
rem 平台执行器只认这一条固定路径：
rem   C:\Program Files\DFC\dfc-servicectl.exe <verb>
rem 其中 <verb> 是 executor.STEP_VERB 的闭集（九条，本版已取消 upgrade）；动词之后
rem 可以再跟一个安装目录参数位（--install-dir DIR，与 --root 等价）。本脚本不解析、
rem 不改写任何参数，原样交给模块自己判断；模块对未知动词/多余参数一律退出码 2。
rem 原样转交给模块自己判断；模块对未知动词/多余参数一律退出码 2。
rem
rem 解释器选择：优先用环境变量 DFC_PYTHON 指定的解释器，否则用 PATH 里的 python。
rem 需要 dfc 包可被该解释器导入（pip 安装进该环境，或把仓库根目录放进 PYTHONPATH）。
rem
rem 本脚本不启动服务、不注册服务、不联网；它只是一层转交。
setlocal
if defined DFC_PYTHON (
    "%DFC_PYTHON%" -m dfc.cli.servicectl %*
) else (
    python -m dfc.cli.servicectl %*
)
exit /b %ERRORLEVEL%