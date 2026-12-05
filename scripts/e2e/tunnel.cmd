@echo off
rem DFC WSL E2E：WSL → Windows 反向隧道（WSL 侧 127.0.0.1 端口转到 Windows 环回）。
rem   17889 -> 测试 API(7889)；15432 -> PostgreSQL(5432)；18899 -> 生产 API(8899)
C:\Windows\System32\OpenSSH\ssh.exe -N -i C:\tmp\dfc-etc\id_ed25519 ^
  -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile=C:\tmp\dfc-etc\known_hosts2 ^
  -o ExitOnForwardFailure=yes -o ServerAliveInterval=15 -o ServerAliveCountMax=3 ^
  -R 127.0.0.1:17889:127.0.0.1:7889 ^
  -R 127.0.0.1:15432:127.0.0.1:5432 ^
  -R 127.0.0.1:18899:127.0.0.1:8899 ^
  xcl@127.0.0.1
