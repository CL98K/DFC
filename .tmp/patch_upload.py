import io

P = r"C:\Users\black\Desktop\WorkerSpace\DFC\web\src\api\client.js"
S = io.open(P, encoding="utf-8").read()

old = "async function upload(path, { file, fields, timeout = 120000 } = {}) {"
new = "async function upload(path, { file, fields, timeout = 120000, idempotencyKey, headers: extraHeaders } = {}) {"
assert old in S
S = S.replace(old, new)

old2 = """  const headers = { Accept: 'application/json' }
  const token = getToken()
  if (token) headers.Authorization = `Bearer ${token}`"""
new2 = """  const headers = { Accept: 'application/json', ...(extraHeaders || {}) }
  const token = getToken()
  if (token) headers.Authorization = `Bearer ${token}`
  if (idempotencyKey) headers['Idempotency-Key'] = idempotencyKey"""
assert old2 in S
S = S.replace(old2, new2)

io.open(P, "w", encoding="utf-8").write(S)
print("client patched")
