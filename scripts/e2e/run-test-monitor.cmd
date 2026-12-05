@echo off
cd /d "C:\Users\black\Desktop\WorkerSpace\DFC"
".venv\Scripts\python.exe" "deploy\servicectl\windows\run_with_env.py" "C:\Users\black\Desktop\WorkerSpace\DFC\tmp-e2e\test-monitor.env" --module dfc.cli.monitor -- --interval 5 --no-supervise --node-id node_74c5fb7aa127 >> "C:\Users\black\Desktop\WorkerSpace\DFC\tmp-e2e\test-monitor.log" 2>&1
