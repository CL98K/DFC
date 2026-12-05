@echo off
rem DFC WSL E2E：独立测试栈 API（DFC_ENV=test，库 dfc_test_wsl，端口 7889）。
rem 用法：schtasks /run /tn DFC-WSL-TestAPI （脱离本会话的 Job 对象，避免被回收）
setlocal
cd /d C:\Users\black\Desktop\WorkerSpace\DFC
set "DFC_ENV=test"
set "DFC_DB_DSN=postgresql://postgres:111111@127.0.0.1:5432/dfc_test_wsl_nodes"
set "DFC_HOST=127.0.0.1"
set "DFC_PORT=7889"
set "DFC_BUS=local"
set "DFC_BOOTSTRAP_ACCOUNT=admin"
set "DFC_BOOTSTRAP_PASSWORD=Dfc#Test2026wsl"
set "DFC_SECRET_KEY=vfxgdOHKYxdYaTRfP4U4FKxDjIu9dmBRZcF745ODu1w="
set "DFC_ALLOW_LOOPBACK_TARGETS=127.0.0.1,::1,localhost"
set DFC_NODE_INSTALL_ROOTS_LINUX=["/home/xcl"]
set DFC_NODE_PROTECTED_PATHS={"node_74c5fb7aa127":["/home/xcl/dfc-protected"]}
set "DFC_KNOWN_HOSTS=C:\tmp\dfc-etc\known_hosts"
set "DFC_NODE_TERMINAL_SESSION_SECONDS=600"
set "DFC_NODE_TERMINAL_MAX_FRAMES=20000"
set "DFC_NODE_TERMINAL_MAX_FRAME_BYTES=65536"
set "DFC_NODE_TERMINAL_MAX_INFLIGHT_FRAMES=32"
set "DFC_NODE_TERMINAL_OUTPUT_CHUNK_BYTES=4096"
set "DFC_NODE_TERMINAL_MAX_SESSIONS_PER_NODE=2"
set "DFC_TLS_ENABLED=1"
set "DFC_TLS_CERTFILE=C:\tmp\dfc-etc\tls\server.crt"
set "DFC_TLS_KEYFILE=C:\tmp\dfc-etc\tls\server.key"
set "DFC_LOG_LEVEL=INFO"
set "PYTHONIOENCODING=utf-8"
".venv\Scripts\python.exe" -m dfc.app --port 7889 --log-level INFO >> C:\tmp\dfc-etc\test-api.log 2>&1
endlocal
