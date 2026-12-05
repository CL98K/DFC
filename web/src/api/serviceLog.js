/**
 * 服务运行日志接口（薄封装，信封/鉴权/错误语义仍由 client.js 决定）
 *
 * 契约：docs/design/接口契约.md §9.17
 *  · GET /service-logs/sources                     来源列表（service_log 模块）
 *  · GET /service-logs/sources/{id}/entries        单个来源的日志页
 *  · GET /nodes/{id}/runtime-logs                  节点 dfc-worker / dfc-report 运行日志
 *
 * 说明：
 * · source_id / cursor 都是服务端不透明值，前端只原样带回，不解析、不拼接。
 * · 无 cursor 取「最新一页」；next_cursor 指向更早的位置，「加载更早」时原样传回。
 * · partial 表示扫描预算用完但结果可用；gaps 只表示真实缺口，不能拿空 items 推断进程停止。
 */
import api from './client'

const sourceBase = (sourceId) => `/service-logs/sources/${encodeURIComponent(sourceId)}`

/**
 * 日志来源列表。
 * @param {{nodeId?: string, cursor?: string, limit?: number}} options
 */
export function listServiceLogSources({ nodeId = '', cursor = '', limit = 100 } = {}) {
  const query = { limit }
  if (nodeId) query.node_id = nodeId
  if (cursor) query.cursor = cursor
  return api.get('/service-logs/sources', { query })
}

/**
 * 某个来源的日志页。
 * @param {string} sourceId
 * @param {{cursor?: string, limit?: number, level?: string, traceId?: string, from?: string, to?: string}} options
 */
export function listServiceLogEntries(sourceId, { cursor = '', limit = 100, level = '', traceId = '', from = '', to = '' } = {}) {
  const query = { limit }
  if (cursor) query.cursor = cursor
  if (level) query.level = level
  if (traceId) query.trace_id = traceId
  if (from) query.from = from
  if (to) query.to = to
  return api.get(`${sourceBase(sourceId)}/entries`, { query })
}

/**
 * 节点运行日志：component 必填，只能是 dfc-worker / dfc-report。
 * 查询参数与来源日志一致。
 */
export function getNodeRuntimeLogs(nodeId, { component, cursor = '', limit = 100, level = '', traceId = '', from = '', to = '' } = {}) {
  const query = { component, limit }
  if (cursor) query.cursor = cursor
  if (level) query.level = level
  if (traceId) query.trace_id = traceId
  if (from) query.from = from
  if (to) query.to = to
  return api.get(`/nodes/${encodeURIComponent(nodeId)}/runtime-logs`, { query })
}
