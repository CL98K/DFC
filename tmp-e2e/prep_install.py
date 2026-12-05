import asyncio, asyncssh
HOST='127.0.0.1'; USER='xcl'; PW='DfcWsl#2026node'
async def main():
    async with asyncssh.connect(HOST, port=22, username=USER, password=PW, known_hosts=None) as c:
        cmds = [
          "ps -eo pid,cmd | grep -E 'start.sh|nats-server|dfc_worker|dfc_report' | grep -v grep || true",
          "kill -TERM $(pgrep -f 'bash ./start.sh' | head -1) 2>/dev/null || true",
          "sleep 8",
          "ps -eo pid,cmd | grep -E 'start.sh|nats-server|dfc_worker|dfc_report' | grep -v grep || true",
          "flock -n /home/xcl/dfc/node/run/node.lock true && echo LOCK_FREE || echo LOCK_HELD",
        ]
        for cmd in cmds:
            r = await c.run(cmd, check=False)
            print('$', cmd, '\n' + (r.stdout or '') + (r.stderr or ''))
asyncio.run(main())
