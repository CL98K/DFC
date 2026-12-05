import json, urllib.request
BASE="http://127.0.0.1:18080/api/v1"
def call(method, path, body=None, token=None):
    req=urllib.request.Request(BASE+path, data=json.dumps(body).encode() if body is not None else None, method=method,
        headers={"Content-Type":"application/json","Idempotency-Key":"00000000-0000-4000-8000-0000000000dd",
                 **({"Authorization":f"Bearer {token}"} if token else {})})
    return json.load(urllib.request.urlopen(req))
tok=call("POST","/auth/login",{"account":"admin","password":"Dfc#Admin2026"})["data"]["token"]
svc=call("GET","/system-status/services",token=tok)["data"]
for it in svc["items"]:
    print("SVC", it["component"], it["liveness"], it["readiness"], it["quality"], it.get("evidence_source"), it.get("instance_id"))
dep=call("GET","/system-status/dependencies",token=tok)["data"]
print("DEP", json.dumps(dep, ensure_ascii=False)[:300])
