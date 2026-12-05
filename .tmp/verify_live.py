import json,urllib.request
base="http://127.0.0.1:8899/api/v1"
def call(method,path,body=None,token=None):
    data=json.dumps(body).encode() if body is not None else None
    req=urllib.request.Request(base+path,data=data,method=method)
    req.add_header("Content-Type","application/json")
    if token: req.add_header("Authorization","Bearer "+token)
    try:
        with urllib.request.urlopen(req,timeout=20) as r:
            return r.status, json.loads(r.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode("utf-8"))
s,d=call("POST","/auth/login",{"account":"admin","password":"Dfc#Admin2026"})
print("login",s)
tok=(d.get("data") or {}).get("token")
if not tok: print(d); raise SystemExit
s,st=call("GET","/system-status/services",token=tok)
print("services",s)
for it in (st.get("data") or {}).get("items",[]):
    print(" ",it.get("component"),it.get("instance_id"),"alive=",it.get("alive"),"ready=",it.get("ready"),"stale=",it.get("stale"))
s,src=call("GET","/service-logs/sources?limit=200",token=tok)
items=(src.get("data") or {}).get("items",[])
print("sources",s,"count",len(items))
for it in items:
    sid=it.get("source_id","")
    if sid.count(":")==2 and sid.startswith("control:"):
        print(" ",sid,"|",it.get("instance_id"),"|",it.get("collection_state"),"|",it.get("last_received_at"))
s,nl=call("GET","/nodes/node_1ce34517f46f/logs?kind=runtime&limit=20",token=tok)
print("node runtime logs",s, json.dumps(nl.get("data") or nl,ensure_ascii=False)[:600])
s,nd=call("GET","/nodes/node_1ce34517f46f",token=tok)
d2=nd.get("data") or {}
print("node",s,{k:d2.get(k) for k in ("id","name","status","heartbeat_at","last_error")})
