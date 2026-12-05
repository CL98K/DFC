/**
 * 统一请求层（P1 生产客户端壳）
 *
 * 依据：docs/design/接口契约.md §1 五条不变量、§2 信封、§3 错误码表、§4 分页、§9.7 登录/口令。
 *
 * 三条硬约束（改动前先读契约，别凭印象改）：
 *  1. 基址恒为 /api/v1；鉴权只走 `Authorization: Bearer <token>`，token 存 localStorage.dfc_token，**不用 Cookie**
 *     （fetch 显式 credentials: 'omit'）。
 *  2. 响应体恒为 {code, message, data}。code === 0 取 data；code !== 0 是失败，失败体另带 err 与 trace_id。
 *     message 是给人看的中文、只允许当文本渲染 —— 全仓禁止 v-html 渲染 message（XSS 硬约束）。
 *  3. 401（非 /auth/login）→ 清 token + 跳登录；403 + err==='auth.must_change_password' → 跳强制改密页；
 *     403 + err==='auth.forbidden' → 提示无权限、**不登出**。
 *
 * 另：本层**从不自动重试**任何请求。超时/网络中断会抛出 kind === 'timeout' | 'network' 且 unknown === true 的错误，
 * 调用方必须提示用户「先确认当前状态」，不得盲重试（改密尤其如此，见契约 §9.7 PUT /auth/password）。
 */

const BASE = '/api/v1'
const TOKEN_KEY = 'dfc_token'
const LOGIN_PATH = '/auth/login'
const DEFAULT_TIMEOUT_MS = 15000

export function getToken() {
  try {
    return localStorage.getItem(TOKEN_KEY) || ''
  } catch (e) {
    return ''
  }
}

export function setToken(token) {
  try {
    if (token) localStorage.setItem(TOKEN_KEY, token)
    else localStorage.removeItem(TOKEN_KEY)
  } catch (e) {
    /* 隐私模式等场景写不进 localStorage：本次会话内存里仍可用（见 stores/session.js 的 token ref） */
  }
}

/**
 * 统一的错误对象：同时携带 code / err / message / traceId。
 * - kind: 'http'（服务端信封失败）| 'timeout' | 'network' | 'bad_json'（本地/传输层失败）
 * - unknown: true 表示「服务端可能已处理、也可能没处理」，禁止自动重试
 */
export class ApiError extends Error {
  constructor({ code = null, err = null, message = '', status = 0, traceId = '', data = null, kind = 'http', unknown = false } = {}) {
    super(message || '请求失败')
    this.name = 'ApiError'
    this.code = code
    this.err = err
    this.status = status
    this.traceId = traceId
    this.data = data
    this.kind = kind
    this.unknown = unknown
  }

  get isUnauthorized() {
    return this.status === 401
  }

  get isMustChangePassword() {
    return this.err === 'auth.must_change_password'
  }

  get isForbidden() {
    return this.status === 403 && !this.isMustChangePassword
  }
}

/** 认证相关副作用由路由层注册，避免 client ←→ router 循环依赖 */
const handlers = {
  onUnauthorized: null,
  onMustChangePassword: null,
}

export function setAuthHandlers(next) {
  if (typeof next?.onUnauthorized === 'function') handlers.onUnauthorized = next.onUnauthorized
  if (typeof next?.onMustChangePassword === 'function') handlers.onMustChangePassword = next.onMustChangePassword
}

function toQueryString(query) {
  if (!query) return ''
  const params = new URLSearchParams()
  for (const [k, v] of Object.entries(query)) {
    if (v === undefined || v === null || v === '') continue
    params.append(k, String(v))
  }
  const s = params.toString()
  return s ? `?${s}` : ''
}

function headerTraceId(res) {
  try {
    return res.headers.get('X-Trace-ID') || ''
  } catch (e) {
    return ''
  }
}

/**
 * @param {string} path 以 / 开头的 /api/v1 之内路径，如 '/auth/me'
 * @param {object} [options]
 * @param {string} [options.method]
 * @param {any}    [options.body]  对象 → JSON；undefined → 不带 body
 * @param {object} [options.query] 会自动跳过 undefined/null/''（契约 §4.1：空串 = 不过滤）
 * @param {number} [options.timeout]
 * @param {object} [options.headers] 附加请求头（如 PUT /flows/{id}/schedule 的 If-Match，契约 §9.4）
 */
async function request(path, { method = 'GET', body, query, timeout = DEFAULT_TIMEOUT_MS, headers: extraHeaders } = {}) {
  const url = BASE + path + toQueryString(query)
  const headers = { Accept: 'application/json' }
  if (body !== undefined) headers['Content-Type'] = 'application/json'
  if (extraHeaders && typeof extraHeaders === 'object') Object.assign(headers, extraHeaders)

  const token = getToken()
  if (token) headers.Authorization = `Bearer ${token}`

  const controller = new AbortController()
  let timedOut = false
  const timer = setTimeout(() => {
    timedOut = true
    controller.abort()
  }, timeout)

  let res
  try {
    res = await fetch(url, {
      method,
      headers,
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: controller.signal,
      credentials: 'omit', // 契约：不用 Cookie，只认 Bearer
      cache: 'no-store',
    })
  } catch (e) {
    if (timedOut) {
      throw new ApiError({
        kind: 'timeout',
        message: '请求超时，结果未知，请先确认状态',
        unknown: true,
      })
    }
    throw new ApiError({
      kind: 'network',
      message: '网络异常，结果未知，请先确认状态',
      unknown: true,
    })
  } finally {
    clearTimeout(timer)
  }

  if (res.status === 204) return null // 契约 §3.1：204 不读 body

  let payload = null
  let raw = ''
  try {
    raw = await res.text()
  } catch (e) {
    throw new ApiError({
      kind: 'network',
      status: res.status,
      message: '读取失败，结果未知，请先确认状态',
      traceId: headerTraceId(res),
      unknown: true,
    })
  }

  // 契约 §1 要求 `/api/v1` 的响应体恒为 JSON 信封。这里仍保留「声明不是 JSON 的成功
  // 响应按文本返回」的兜底：它只服务非信封的静态/导出类响应（旧 `GET /nodes/{id}/logs`
  // 的 text/plain 已按契约 :1338 / :2007 下线），避免把正常响应误判成 bad_json；
  // 仅当响应声明是 JSON 却解析失败（或状态非 2xx）才继续报 bad_json。
  const contentType = (() => {
    try {
      return (res.headers.get('Content-Type') || '').toLowerCase()
    } catch (e) {
      return ''
    }
  })()
  const looksJson = contentType.includes('json')

  if (raw) {
    try {
      payload = JSON.parse(raw)
    } catch (e) {
      if (res.ok && !looksJson) return raw
      throw new ApiError({
        kind: 'bad_json',
        status: res.status,
        code: res.status,
        message: '返回内容无法识别，请稍后重试',
        traceId: headerTraceId(res),
      })
    }
  }

  // 成功但没有正文：这不是失败，按「没有内容」返回 null，由页面给空态文案
  // （日志读取走 `/nodes/{id}/runtime-logs` 的 JSON 分页，空页由 `items: []` 表达）。
  if (res.ok && !raw.trim()) return null

  const traceId = (payload && typeof payload === 'object' && payload.trace_id) || headerTraceId(res) || ''
  const code = payload && typeof payload === 'object' && typeof payload.code === 'number' ? payload.code : null

  // 成功：HTTP ok 且 code === 0（契约 I-2：两层判断必须指向同一结论）
  if (res.ok && code === 0) {
    return payload.data === undefined ? null : payload.data
  }

  const fail = payload && typeof payload === 'object' ? payload : {}
  const err = typeof fail.err === 'string' && fail.err ? fail.err : null
  const message =
    typeof fail.message === 'string' && fail.message ? fail.message : '请求失败，请稍后重试'

  const error = new ApiError({
    kind: 'http',
    status: res.status,
    code: code === null ? res.status : code,
    err,
    message,
    traceId,
    data: fail.data === undefined ? null : fail.data,
  })

  // —— 状态码语义（契约 §3.1）
  if (res.status === 401 && path !== LOGIN_PATH) {
    // 未认证：清 token 并跳登录。登录接口自身的 401 是口令错/账号禁用，不能当会话失效处理。
    setToken('')
    if (handlers.onUnauthorized) {
      try {
        handlers.onUnauthorized(error)
      } catch (e) {
        /* 路由层异常不影响错误语义 */
      }
    }
  } else if (res.status === 403 && err === 'auth.must_change_password') {
    if (handlers.onMustChangePassword) {
      try {
        handlers.onMustChangePassword(error)
      } catch (e) {
        /* 同上 */
      }
    }
  }
  // 403 auth.forbidden 及其它状态：只抛错，由调用方弹 message、停在原页，不登出。

  throw error
}

/** RFC 4122 v4 UUID；不依赖第三方库（离线环境装不了依赖） */
export function newIdempotencyKey() {
  try {
    if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') return crypto.randomUUID()
  } catch (e) {
    /* 非安全上下文（非 https/localhost）没有 randomUUID，走下面的兜底 */
  }
  const b = new Uint8Array(16)
  if (typeof crypto !== 'undefined' && typeof crypto.getRandomValues === 'function') crypto.getRandomValues(b)
  else for (let i = 0; i < 16; i++) b[i] = Math.floor(Math.random() * 256)
  b[6] = (b[6] & 0x0f) | 0x40
  b[8] = (b[8] & 0x3f) | 0x80
  const h = Array.from(b, (x) => x.toString(16).padStart(2, '0')).join('')
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`
}

/**
 * 动作类 POST（契约 §5：必须带 Idempotency-Key）。
 * 每次用户意图生成一个**新** key；只有在「同一意图重放」时才由调用方显式传入 `idempotencyKey` 复用。
 * 本层永不自动重试。
 */
function action(path, body, options = {}) {
  const { idempotencyKey, headers, ...rest } = options
  return request(path, {
    ...rest,
    method: 'POST',
    body: body === undefined ? {} : body,
    headers: { 'Idempotency-Key': idempotencyKey || newIdempotencyKey(), ...(headers || {}) },
  })
}

/**
 * 带幂等键的通用写方法（契约 §5.1/§5.2：标 `I` 的端点不一定都是 POST）。
 * `POST /workspaces/{wid}/categories`、`PUT /workspaces/{wid}/categories/{cid}`、
 * `DELETE /workspaces/{wid}/categories/{cid}` 三者在契约 §9.9.2 里都带 `I`，
 * 而后端 `dfc/web/handlers/ext/workspaces.py` 全部走 `idempotency.extract_key` 强制校验，
 * 所以 PUT/DELETE 也要带同一个头；只有 POST 能用 `action` 是不够的。
 * 语义与 `action` 一致：一次用户意图一个新 key，本层永不自动重试。
 */
function idempotentWrite(method, path, body, options = {}) {
  const { idempotencyKey, headers, ...rest } = options
  return request(path, {
    ...rest,
    method,
    body: method === 'DELETE' ? body : body === undefined ? {} : body,
    headers: { 'Idempotency-Key': idempotencyKey || newIdempotencyKey(), ...(headers || {}) },
  })
}

/**
 * 二进制下载（CSV 导出等，契约 §9.8 `GET /lineage/export`）。
 * 走同一套 Bearer 鉴权 —— 不用 Cookie，所以不能用裸 `<a href>` 直链。
 * 失败仍按信封解析成 ApiError。
 */
async function download(path, { query, timeout = 60000 } = {}) {
  const token = getToken()
  const controller = new AbortController()
  let timedOut = false
  const timer = setTimeout(() => {
    timedOut = true
    controller.abort()
  }, timeout)
  let res
  try {
    res = await fetch(BASE + path + toQueryString(query), {
      method: 'GET',
      headers: token ? { Authorization: `Bearer ${token}` } : {},
      signal: controller.signal,
      credentials: 'omit',
      cache: 'no-store',
    })
  } catch (e) {
    if (timedOut) throw new ApiError({ kind: 'timeout', message: '下载超时，请稍后重试', unknown: true })
    throw new ApiError({ kind: 'network', message: '网络异常，下载失败', unknown: true })
  } finally {
    clearTimeout(timer)
  }
  if (!res.ok) {
    let payload = null
    try {
      payload = JSON.parse(await res.text())
    } catch (e) {
      payload = null
    }
    const fail = payload && typeof payload === 'object' ? payload : {}
    throw new ApiError({
      kind: 'http',
      status: res.status,
      code: typeof fail.code === 'number' ? fail.code : res.status,
      err: typeof fail.err === 'string' ? fail.err : null,
      message: typeof fail.message === 'string' && fail.message ? fail.message : '下载失败，请稍后重试',
      traceId: fail.trace_id || headerTraceId(res),
    })
  }
  const disposition = res.headers.get('Content-Disposition') || ''
  const m = disposition.match(/filename\*?=(?:UTF-8'')?"?([^";]+)"?/i)
  let filename = m ? decodeURIComponent(m[1]) : ''
  if (!filename) filename = 'dfc-export.csv'
  return { blob: await res.blob(), filename }
}

/**
 * multipart 上传（资源字典 CSV/XLSX 导入，契约 §9.10.2 `POST /resources/{rid}/draft/import`）。
 * 不能用 `request`：JSON 信封只发 application/json，而文件导入必须是 multipart/form-data。
 * `fields` 里除 `file` 之外的字段逐个作为文本 part 发送（`options` 由调用方序列化成 JSON 文本）。
 * 成功仍按信封解出 `data`；失败按 `ApiError` 抛出，与 `request` 语义一致。
 */
async function upload(path, { file, fields, timeout = 120000, idempotencyKey, headers: extraHeaders } = {}) {
  if (!(file instanceof Blob)) {
    throw new ApiError({ kind: 'bad_request', message: '请选择一个文件再上传' })
  }
  const form = new FormData()
  const name = typeof file.name === 'string' && file.name ? file.name : 'upload.bin'
  form.append('file', file, name)
  if (fields && typeof fields === 'object') {
    for (const [key, value] of Object.entries(fields)) {
      if (value === undefined || value === null) continue
      form.append(key, typeof value === 'string' ? value : JSON.stringify(value))
    }
  }

  const headers = { Accept: 'application/json', ...(extraHeaders || {}) }
  const token = getToken()
  if (token) headers.Authorization = `Bearer ${token}`
  if (idempotencyKey) headers['Idempotency-Key'] = idempotencyKey

  const controller = new AbortController()
  let timedOut = false
  const timer = setTimeout(() => {
    timedOut = true
    controller.abort()
  }, timeout)

  let res
  try {
    res = await fetch(BASE + path, {
      method: 'POST',
      headers, // Content-Type 由浏览器按 boundary 自动补，不能手写
      body: form,
      signal: controller.signal,
      credentials: 'omit',
      cache: 'no-store',
    })
  } catch (e) {
    if (timedOut) throw new ApiError({ kind: 'timeout', message: '上传超时，结果未知，请先刷新确认', unknown: true })
    throw new ApiError({ kind: 'network', message: '网络异常，上传失败', unknown: true })
  } finally {
    clearTimeout(timer)
  }

  const raw = await res.text()
  let payload = null
  try {
    payload = raw ? JSON.parse(raw) : null
  } catch (e) {
    payload = null
  }
  const fail = payload && typeof payload === 'object' ? payload : {}
  const code = typeof fail.code === 'number' ? fail.code : null
  if (res.ok && code === 0) return payload.data === undefined ? null : payload.data
  throw new ApiError({
    kind: 'http',
    status: res.status,
    code: code === null ? res.status : code,
    err: typeof fail.err === 'string' ? fail.err : null,
    message: typeof fail.message === 'string' && fail.message ? fail.message : '上传失败，请稍后重试',
    traceId: fail.trace_id || headerTraceId(res),
    data: fail.data === undefined ? null : fail.data,
  })
}

export const api = {
  request,
  get: (path, options) => request(path, { ...options, method: 'GET' }),
  post: (path, body, options) => request(path, { ...options, method: 'POST', body: body === undefined ? {} : body }),
  put: (path, body, options) => request(path, { ...options, method: 'PUT', body: body === undefined ? {} : body }),
  del: (path, options) => request(path, { ...options, method: 'DELETE' }),
  action,
  idempotentPost: (path, body, options) => idempotentWrite('POST', path, body, options),
  idempotentPut: (path, body, options) => idempotentWrite('PUT', path, body, options),
  idempotentDel: (path, body, options) => idempotentWrite('DELETE', path, body, options),
  download,
  upload,
}

export default api