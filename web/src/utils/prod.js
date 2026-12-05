/**
 * 业务页共用小工具（P1 生产客户端壳）
 *
 * 契约：docs/design/接口契约.md §3（信封与错误体）、§4（分页）
 *  · 失败体 `{code,message,data:null,err,trace_id}`，message 给人看、err 给机器读。
 *  · 页面**只**渲染 message（文本插值，禁止 v-html），trace_id 一律以小字展示便于报障。
 */

/** 把任意异常归一成页面可渲染的 {message, traceId, err, code, kind, isAuth} */
export function errInfo(e) {
  if (!e) return null
  const kind = e.kind || 'unknown'
  const message =
    typeof e.message === 'string' && e.message
      ? e.message
      : kind === 'timeout'
        ? '请求超时，请稍后重试'
        : kind === 'network'
          ? '网络异常，请检查网络后重试'
          : '请求失败'
  return {
    message,
    traceId: e.traceId || '',
    err: e.err || '',
    code: typeof e.code === 'number' ? e.code : null,
    kind,
    /** 结果未知：超时/断网时提交相位不明，禁止自动重试（契约 §9.7、§3 的 500/超时口径） */
    unknown: kind === 'timeout' || kind === 'network' || e.unknown === true,
  }
}

/** 分页响应兜底：契约 §4 四字段恒存在，但页面不能因后端早期实现缺字段而崩 */
export function pageOf(data, fallbackSize = 10) {
  const d = data && typeof data === 'object' ? data : {}
  return {
    items: Array.isArray(d.items) ? d.items : [],
    total: Number.isFinite(Number(d.total)) ? Number(d.total) : 0,
    page: Number.isFinite(Number(d.page)) && Number(d.page) > 0 ? Number(d.page) : 1,
    size: Number.isFinite(Number(d.size)) && Number(d.size) > 0 ? Number(d.size) : fallbackSize,
  }
}

/** 列表响应兜底（契约里 /datasources /models /flows /nodes /audits /alerts 是数组） */
export function arrayOf(data) {
  return Array.isArray(data) ? data : []
}

/** 只在值有意义时放进 query（契约 §4.1：空串 = 不过滤，所以空值直接不发） */
export function compactQuery(obj) {
  const out = {}
  for (const [k, v] of Object.entries(obj || {})) {
    if (v === undefined || v === null) continue
    const s = typeof v === 'string' ? v.trim() : v
    if (s === '') continue
    out[k] = s
  }
  return out
}

/** 复制到剪贴板（初始口令只显示一次，必须让用户能带走） */
export async function copyText(text) {
  const value = String(text ?? '')
  try {
    if (navigator.clipboard && window.isSecureContext) {
      await navigator.clipboard.writeText(value)
      return true
    }
  } catch (e) {
    /* 非安全上下文没有 clipboard，走下面的兜底 */
  }
  try {
    const ta = document.createElement('textarea')
    ta.value = value
    ta.style.position = 'fixed'
    ta.style.opacity = '0'
    document.body.appendChild(ta)
    ta.select()
    const ok = document.execCommand('copy')
    document.body.removeChild(ta)
    return ok
  } catch (e) {
    return false
  }
}