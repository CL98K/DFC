import json, sys
import l4_e2e as L
st, token = L.state(), L.admin()
eid, step = sys.argv[1], sys.argv[2]
_, row = L.api("GET", f"/executions/{eid}/steps/{step}/chunks", token=token, label="chunks")
print(json.dumps(row["data"], ensure_ascii=False)[:2000])
