/**
 * 展示层格式化（P1 生产客户端壳）
 *
 * 契约依据：docs/design/接口契约.md §7.3 —— **接口只回整数/原始值，格式化一律在前端做**。
 * 因此本文件集中处理：千分位、时长、字节、百分比、状态中文与颜色、相对时间。
 *
 * 注意两条硬约定：
 *  1. 缺失值不得显示成 0（§9.6：节点资源样本缺失/超 180 秒必须显示「未知」）——
 *     统一用 `numOrUnknown()` / `unknownText`，不要用 `Number(x) || 0`。
 *  2. 时间是 `%Y-%m-%d %H:%M:%S`（Asia/Shanghai）的绝对时间，相对时间（「3s 前」）由前端算。
 */

/** 状态 → 中文。沿用既有键，新增键按契约状态机补全。 */
const TEXT = {
  // 执行
  running: '运行中',
  succeeded: '成功',
  failed: '失败',
  pending: '待启动',
  aborting: '停止中',
  stopped: '已停止',
  cancelled: '已取消',
  // 数据源
  connected: '已连接',
  error: '连接异常',
  unknown: '未知',
  // 节点
  online: '在线',
  lost: '失联',
  draining: '排空中',
  // 节点容量 / 采集
  ready: '就绪',
  // 节点维护操作（契约 §9.13.1）：登记后等代理上报，**不得推断成成功/失败**
  awaiting_report: '等待上报',
  // 模型版本（契约 §8.3：构建成功只等于 built，真正的 published 只由上线操作切）
  building: '构建中',
  built: '构建完成',
  published: '已发布',
  grayscale: '灰度中',
  offline: '已下线',
  // 块
  committed: '已提交',
  producing: '生产中',
  discarded: '已丢弃',
  // 启用/禁用
  enabled: '启用',
  disabled: '禁用',
  // 模型/流程草稿态
  draft: '草稿',
  // 血缘解析方式
  direct: '直连',
  lookup: '查表',
  // 审计结果（目标态为码，兼容旧中文文案）
  ok: '成功',
  denied: '无权限',
  // 告警
  严重: '严重',
  警告: '警告',
  提示: '提示',
  未处理: '未处理',
  已处理: '已处理',
}

const TYPE = {
  running: 'warning',
  succeeded: 'success',
  failed: 'danger',
  pending: 'info',
  aborting: 'warning',
  stopped: 'info',
  cancelled: 'info',
  connected: 'success',
  error: 'danger',
  unknown: 'info',
  online: 'success',
  lost: 'danger',
  draining: 'warning',
  ready: 'success',
  awaiting_report: 'warning',
  building: 'warning',
  built: 'success',
  published: 'success',
  grayscale: 'warning',
  offline: 'info',
  committed: 'success',
  producing: 'warning',
  discarded: 'info',
  enabled: 'success',
  disabled: 'info',
  draft: 'info',
  ok: 'success',
  denied: 'warning',
  严重: 'danger',
  警告: 'warning',
  提示: 'info',
  未处理: 'danger',
  已处理: 'success',
}

export function statusText(s) {
  if (s === null || s === undefined || s === '') return '—'
  return TEXT[s] || String(s)
}

export function statusType(s) {
  return TYPE[s] || 'info'
}

/** 展示用占位：空值一律「—」，不臆造 0 */
export function dash(v) {
  return v === null || v === undefined || v === '' ? '—' : String(v)
}

/** 资源采样类字段：缺失 → 「未知」（契约 §9.6 硬要求，不得显示 0） */
export function unknownText(v, unit = '') {
  if (v === null || v === undefined || v === '' || v === 'unknown') return '未知'
  return `${v}${unit}`
}

export function numOrUnknown(v, unit = '') {
  if (v === null || v === undefined || v === '' || typeof v !== 'number' || !Number.isFinite(v)) return '未知'
  return `${fmtInt(v)}${unit}`
}

/** 整数千分位；非数字原样返回（契约 §7.3：接口回整数） */
export function fmtInt(v) {
  if (v === null || v === undefined || v === '') return '—'
  const n = Number(v)
  if (!Number.isFinite(n)) return String(v)
  return n.toLocaleString('zh-CN')
}

/** 大数字缩写（首页统计用）：5,128,904 → 512.9 万 */
export function fmtCompact(v) {
  if (v === null || v === undefined || v === '') return '—'
  const n = Number(v)
  if (!Number.isFinite(n)) return String(v)
  if (Math.abs(n) >= 1e8) return `${(n / 1e8).toFixed(1)} 亿`
  if (Math.abs(n) >= 1e4) return `${(n / 1e4).toFixed(1)} 万`
  return n.toLocaleString('zh-CN')
}

/** 毫秒 → 人读时长（2292000 → 38m12s） */
export function fmtMs(ms) {
  if (ms === null || ms === undefined || ms === '' || !Number.isFinite(Number(ms))) return '—'
  const n = Math.max(0, Number(ms))
  if (n < 1000) return `${n} ms`
  const s = Math.floor(n / 1000)
  if (s < 60) return `${s}s`
  const m = Math.floor(s / 60)
  const rs = s % 60
  if (m < 60) return rs ? `${m}m${rs}s` : `${m}m`
  const h = Math.floor(m / 60)
  const rm = m % 60
  return rm ? `${h}h${rm}m` : `${h}h`
}

/** 字节 → 人读（块大小/流量） */
export function fmtBytes(v) {
  if (v === null || v === undefined || v === '' || !Number.isFinite(Number(v))) return '—'
  const n = Number(v)
  if (n < 1024) return `${n} B`
  const units = ['KB', 'MB', 'GB', 'TB']
  let x = n / 1024
  let i = 0
  while (x >= 1024 && i < units.length - 1) {
    x /= 1024
    i++
  }
  return `${x.toFixed(x >= 10 ? 0 : 1)} ${units[i]}`
}

/** 0~1 或 0~100 → 百分比 */
export function fmtPct(v, total) {
  if (v === null || v === undefined || v === '') return '—'
  if (total !== undefined && total !== null) {
    const t = Number(total)
    if (!Number.isFinite(t) || t <= 0) return '—'
    return `${Math.round((Number(v) / t) * 100)}%`
  }
  const n = Number(v)
  if (!Number.isFinite(n)) return '—'
  return `${Math.round(n <= 1 ? n * 100 : n)}%`
}

/** 进度百分比（块 done/total），分母为 0 时返回 null 供 UI 显示「—」 */
export function percentOf(done, total) {
  const d = Number(done)
  const t = Number(total)
  if (!Number.isFinite(d) || !Number.isFinite(t) || t <= 0) return null
  return Math.min(100, Math.max(0, Math.round((d / t) * 100)))
}

/**
 * 把 `%Y-%m-%d %H:%M:%S`（Asia/Shanghai）解析成时间戳。
 * 显式补 +08:00，避免浏览器时区不同导致相对时间算错。
 */
export function parseTs(s) {
  if (!s || typeof s !== 'string') return null
  // 带时区标记（Z / +08:00 / -05:00）的时间串按它自己的时区解析，
  // 否则会被误当成 Asia/Shanghai 本地时间再减 8 小时（日志时间曾因此差 8 小时）。
  if (/([zZ]|[+-]\d{2}:?\d{2})$/.test(s.trim())) {
    const t = Date.parse(s)
    return Number.isFinite(t) ? t : null
  }
  const m = s.match(/^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):(\d{2})/)
  if (!m) {
    const t = Date.parse(s)
    return Number.isFinite(t) ? t : null
  }
  return Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4] - 8, +m[5], +m[6])
}

/** 相对时间（心跳/采样时间用）；解析失败返回「—」，输入缺失返回「未知」 */
export function sinceText(s) {
  if (s === null || s === undefined || s === '') return '未知'
  const ts = parseTs(s)
  if (ts === null) return String(s)
  const diff = Date.now() - ts
  if (diff < 0) return '刚刚'
  const sec = Math.floor(diff / 1000)
  if (sec < 5) return '刚刚'
  if (sec < 60) return `${sec}s 前`
  const min = Math.floor(sec / 60)
  if (min < 60) return `${min}m 前`
  const h = Math.floor(min / 60)
  if (h < 24) return `${h}h 前`
  return `${Math.floor(h / 24)}d 前`
}

/** 完整时间：本地时区「YYYY-MM-DD HH:mm:ss」（需要精确到秒的列表列用） */
export function fullTime(s) {
  if (s === null || s === undefined || s === '') return '—'
  const ts = parseTs(s)
  if (ts === null) return String(s)
  const d = new Date(ts)
  const pad = (n) => String(n).padStart(2, '0')
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`
}

/** 兼容旧签名：`"46 / 128"` → 百分比；新接口应直接用 percentOf() */
export function pct(blocks) {
  const m = String(blocks || '').match(/([\d,]+)\s*\/\s*([\d,]+)/)
  if (!m) return 0
  const a = Number(m[1].replace(/,/g, ''))
  const b = Number(m[2].replace(/,/g, '')) || 1
  return Math.min(100, Math.round((a / b) * 100))
}

/** JSON 友好展示（节点 spec / release_json 等只读块） */
export function pretty(value) {
  if (value === null || value === undefined) return '—'
  try {
    return JSON.stringify(value, null, 2)
  } catch (e) {
    return String(value)
  }
}