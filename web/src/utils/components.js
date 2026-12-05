/**
 * 组件状态展示映射（契约 §9.17.4）
 *
 * 只做「机器值 → 人话」的展示，不推断、不补默认值：
 * · 枚举外的值一律按「未知」展示，不乐观当作正常。
 * · 时间/年龄缺失显示「未知」而不是 0（§7.3 硬约定）。
 * · alive ≠ ready：运行中不代表就绪，就绪也不代表产物可用（quality 独立展示）。
 */

export const COMPONENT_LABELS = {
  'dfc-api': 'API 服务',
  'dfc-scheduler': '调度服务',
  'dfc-resource': '资源服务',
  'dfc-node': '节点服务',
  'dfc-monitor': '监控服务',
  worker: 'dfc-worker',
  report: 'dfc-report',
  nats: 'NATS',
}

export function componentLabel(id) {
  const key = typeof id === 'string' ? id.trim() : ''
  if (!key) return '未知组件'
  return COMPONENT_LABELS[key] || key
}

const LIVENESS = {
  alive: { text: '运行中', type: 'success' },
  exited: { text: '已退出', type: 'danger' },
  unknown: { text: '未知', type: 'info' },
}

const READINESS = {
  ready: { text: '就绪', type: 'success' },
  not_ready: { text: '未就绪', type: 'warning' },
  unknown: { text: '未知', type: 'info' },
}

const QUALITY = {
  valid: { text: '证据有效', type: 'success' },
  unknown: { text: '证据不可用', type: 'warning' },
}

const COLLECTION = {
  available: { text: '可读', type: 'success' },
  stale: { text: '陈旧', type: 'warning' },
  unavailable: { text: '不可用', type: 'info' },
}

function pick(map, value, fallback) {
  const key = typeof value === 'string' ? value.trim().toLowerCase() : ''
  return map[key] || fallback
}

export const livenessMeta = (v) => pick(LIVENESS, v, { text: '未知', type: 'info' })
export const readinessMeta = (v) => pick(READINESS, v, { text: '未知', type: 'info' })
export const qualityMeta = (v) => pick(QUALITY, v, { text: '未知', type: 'info' })
export const collectionMeta = (v) => pick(COLLECTION, v, { text: '未知', type: 'info' })

/** 服务端算好的 age_sec；缺失就是「未知」，不拿本地时间补算 */
export function ageText(sec) {
  if (typeof sec !== 'number' || !Number.isFinite(sec) || sec < 0) return '未知'
  if (sec < 60) return `${Math.round(sec)} 秒`
  if (sec < 3600) return `${Math.round(sec / 60)} 分钟`
  if (sec < 86400) return `${(sec / 3600).toFixed(1)} 小时`
  return `${(sec / 86400).toFixed(1)} 天`
}

/** quality_reason 是机器码时给人话提示；未知码原样展示，不吞掉 */
const QUALITY_REASON = {
  sample_missing: '没有收到状态采样',
  sample_stale: '采样已超过有效期',
  sample_invalid: '采样内容不合法',
  untrusted_source: '采样来源不可信',
  no_permission: '没有读取该采样的权限',
  role_check_failed: '最近一次角色检查未通过',
  not_checked: '尚未做角色检查',
}

export function qualityReasonText(reason) {
  const key = typeof reason === 'string' ? reason.trim() : ''
  if (!key) return ''
  return QUALITY_REASON[key] || key
}

/** 采集状态横幅文案（系统状态与节点运行日志共用） */
export function collectionBannerText(state) {
  switch (String(state || '').toLowerCase()) {
    case 'available':
      return '采集正常，日志可读。'
    case 'stale':
      return '采集已断开或长时间没有新日志，下面展示的是缓存日志，可能不是最新状态。'
    case 'unavailable':
      return '采集不可用，当前没有可读缓存。'
    default:
      return '采集状态未知：没有日志不代表进程已停止。'
  }
}
