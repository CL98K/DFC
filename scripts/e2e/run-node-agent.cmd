@echo off
rem DFC WSL E2E：测试栈 node agent（执行器）——绑定 WSL 节点 node_74c5fb7aa127。
rem 必须带 --execute-os-operations 与 --known-hosts，否则操作只会排队不被领取。
setlocal
cd /d C:\Users\black\Desktop\WorkerSpace\DFC
set "DFC_ENV=test"
set "DFC_DB_DSN=postgresql://postgres:111111@127.0.0.1:5432/dfc_test_wsl_nodes"
set "DFC_BUS=local"
set "DFC_SECRET_KEY=vfxgdOHKYxdYaTRfP4U4FKxDjIu9dmBRZcF745ODu1w="
set DFC_NODE_INSTALL_ROOTS_LINUX=["/home/xcl"]
set DFC_NODE_PROTECTED_PATHS={"node_74c5fb7aa127":["/home/xcl/dfc-protected"]}
set "DFC_NODE_UPLOAD_STAGING_DIR=C:\Users\black\Desktop\WorkerSpace\DFC\tmp-stage\node-upload"
set "DFC_NODE_UPLOAD_MAX_STAGING_BYTES=1073741824"
set "DFC_LOG_LEVEL=INFO"
set "PYTHONIOENCODING=utf-8"
".venv\Scripts\python.exe" -m dfc.cli.node_agent --node-id node_74c5fb7aa127 --execute-os-operations --known-hosts C:\tmp\dfc-etc\known_hosts >> C:\tmp\dfc-etc\node-agent.log 2>&1
endlocal
