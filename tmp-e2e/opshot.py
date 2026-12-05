import json,ssl,sys,urllib.request,uuid
BASE='https://127.0.0.1:7889'
ctx=ssl.create_default_context(); ctx.check_hostname=False; ctx.verify_mode=ssl.CERT_NONE
def call(method,path,body=None,token=None):
    data=json.dumps(body).encode() if body is not None else None
    req=urllib.request.Request(BASE+path,data=data,method=method)
    req.add_header('Content-Type','application/json')
    req.add_header('Idempotency-Key',str(uuid.uuid4()))
    req.add_header('Accept-Language','zh-CN')
    if token: req.add_header('Authorization','Bearer '+token)
    try:
        with urllib.request.urlopen(req,context=ctx,timeout=30) as r:
            return r.status,json.loads(r.read() or b'{}')
    except urllib.error.HTTPError as e:
        return e.code,json.loads(e.read() or b'{}')
kind=sys.argv[1]
_,j=call('POST','/api/v1/auth/login',{'account':'admin','password':'Dfc#Test2026wsl2'})
tok=j['data']['token']
_,n=call('GET','/api/v1/nodes/node_74c5fb7aa127',token=tok)
node=n['data']; rev=node.get('control_revision') or node.get('revision')
body={'kind':kind,'operation_id':str(uuid.uuid4()),'expected_control_revision':rev}
if kind=='install':
    body['components']=['worker','report','nats']
if kind=='uninstall':
    body['components']=['worker','report','nats']
st,o=call('POST','/api/v1/nodes/node_74c5fb7aa127/operations',body,token=tok)
print(json.dumps({"status":st,"body":o},ensure_ascii=False))
