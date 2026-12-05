import json, sys
import l4_e2e as L
st, token = L.state(), L.admin()
eid = sys.argv[1]
_, row = L.api("GET", f"/executions/{eid}/logs?limit=200", token=token, label="日志")
d = row["data"] or {}
items = d if isinstance(d, list) else (d.get("items") or [])
print("logs:", len(items))
for i in items:
    print(i.get("ts"), str(i.get("step_id")), i.get("level"), str(i.get("message"))[:260])
_, det = L.api("GET", f"/executions/{eid}", token=token, label="执行详情")
print(json.dumps(det["data"].get("logs") if isinstance(det["data"], dict) else None, ensure_ascii=False)[:400])
