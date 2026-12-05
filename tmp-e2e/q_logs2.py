import json, sys
import l4_e2e as L
st, token = L.state(), L.admin()
_, det = L.api("GET", f"/executions/{sys.argv[1]}", token=token, label="执行详情")
for lg in det["data"].get("logs") or []:
    print(lg.get("ts"), lg.get("step"), lg.get("level"), str(lg.get("msg"))[:300])
