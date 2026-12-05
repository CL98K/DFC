import json,urllib.request
base="http://127.0.0.1:8899/api/v1"
def call(method,path,body=None,token=None):
    data=json.dumps(body).encode() if body is not None else None
    req=urllib.request.Request(base+path,data=data,method=method)
    req.add_header("Content-Type","application/json")
    if token: req.add_header("Authorization","Bearer "+token)
    try:
        with urllib.request.urlopen(req,timeout=30) as r:
            raw=r.read(); return r.status, r.headers.get("Content-Type"), raw
    except urllib.error.HTTPError as e:
        return e.code, e.headers.get("Content-Type"), e.read()
s,ct,raw=call("POST","/auth/login",{"account":"admin","password":"Dfc#Admin2026"})
tok=(json.loads(raw)["data"]).get("token")
s,ct,raw=call("GET","/nodes/node_1ce34517f46f/logs",token=tok)
print("logs",s,ct,"bytes",len(raw))
print(raw.decode("utf-8","replace")[:500].replace("\n"," | "))
s,ct,raw=call("GET","/nodes/node_1ce34517f46f",token=tok)
d2=json.loads(raw).get("data") or {}
print("node",s,{k:d2.get(k) for k in ("id","name","status","heartbeat_at","last_error","online","agent_state")})
