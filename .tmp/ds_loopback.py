import json, urllib.request
BASE="http://127.0.0.1:18080/api/v1"
def call(method, path, body=None, token=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE+path, data=data, method=method,
        headers={"Content-Type":"application/json", "Idempotency-Key": "00000000-0000-4000-8000-0000000000%02d" % (abs(hash(path)) % 100), **({"Authorization":f"Bearer {token}"} if token else {})})
    try:
        return json.load(urllib.request.urlopen(req))
    except urllib.error.HTTPError as e:
        return {"_status": e.code, "_body": e.read().decode()[:400]}

tok = call("POST","/auth/login",{"account":"admin","password":"Dfc#Admin2026"})["data"]["token"]
ws = call("GET","/workspaces",token=tok)["data"]["items"]
print("WS:", [(w["id"], w["name"]) for w in ws])
wid = ws[0]["id"]
cats = call("GET",f"/workspaces/{wid}/categories",token=tok)
print("CATS:", json.dumps(cats, ensure_ascii=False)[:300])

wid2 = "ws_84c04825f138"
c2 = call("GET",f"/workspaces/{wid2}/categories",token=tok)["data"]["items"]
print("CATS2:", [(c["id"], c["name"]) for c in c2])
cid = c2[0]["id"]
created = call("POST","/datasources",{
  "workspace_id": wid2, "category_id": cid, "name":"本机PG验证",
  "type":"postgresql",
  "config":{"host":"127.0.0.1","port":5432,"db_name":"dfc","user":"postgres"},
  "credentials":{"password":"111111"},
  "remark":"回环地址验证"}, token=tok)
print("CREATE:", json.dumps(created, ensure_ascii=False)[:300])
ds_id = (created.get("data") or {}).get("id")
if ds_id:
    tested = call("POST",f"/datasources/{ds_id}/test",{"note":"loopback"},token=tok)
    print("TEST:", json.dumps(tested, ensure_ascii=False)[:400])
    print("DELETE:", json.dumps(call("DELETE",f"/datasources/{ds_id}",token=tok), ensure_ascii=False)[:200])
