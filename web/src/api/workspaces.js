/**
 * 业务空间 / 业务分类 / 成员 / 引用 · 契约封装（§9.9.2）
 *
 * 概念口径（与后端一致，页面不再自己拼路径）：
 *  · 业务空间 → 业务分类（单层、无 parent）→ 资产；一资产恰好一个 category_id，没有 root/null
 *    回退，也没有默认空间，也没有「未分类池」这类兜底。
 *  · direction 八选一，创建后不可改；module_type 只由服务端给（business / common），页面只读展示。
 *  · 引用（reference）是跨空间复用 published 资产的固定版本绑定，不是复制归属。
 *
 * 写请求的口径：
 *  · 改名/归档/删除空间、成员变更、分类改名/删除都带 If-Match: "<entity>-<revision>"；
 *  · 同时带 expected_permission_revision，比较 PG 全局 permission_revision；
 *  · 409 permission.version_conflict → 页面提示「权限已被他人修改，请刷新」。
 */
import { api } from './client'

/** 业务空间方向：八选一（§9.9.2，对应八个业务模块），没有 general 这种「通用」方向 */
export const DIRECTIONS = [
  { value: 'datasource', label: '数据源管理', hint: '存放数据源与连接' },
  { value: 'model', label: '融合建模', hint: '存放融合模型草稿与发布版本' },
  { value: 'operator', label: '算子库', hint: '存放算子元数据与源码' },
  { value: 'lineage', label: '血缘分析', hint: '只开派生视图，不存放资产' },
  { value: 'resource', label: '数据字典', hint: '存放数据字典与字典版本' },
  { value: 'flow', label: '流程编排', hint: '存放流程草稿与发布版本' },
  { value: 'execution_log', label: '执行日志', hint: '只开日志视图，不存放资产' },
  { value: 'runtime_monitor', label: '运行监控', hint: '只开监控视图，不存放资产' },
]

export const DIRECTION_VALUES = DIRECTIONS.map((one) => one.value)

/** 只有 operator / model 的业务分类可以设为「共享」（§9.9.2） */
export const SHAREABLE_DIRECTIONS = ['operator', 'model']

export function directionLabel(value) {
  const hit = DIRECTIONS.find((one) => one.value === value)
  return hit ? hit.label : value || '—'
}

export function moduleTypeLabel(value) {
  if (value === 'common') return '内置通用'
  if (value === 'business') return '业务'
  return value || '—'
}

export function canShare(direction) {
  return SHAREABLE_DIRECTIONS.includes(direction)
}

/**
 * 空间方向 → 该空间里「可以给成员配动作」的业务模块（§9.9.2）。
 *
 * 方向约束的是资产类型，成员动作只能在同一个空间里配，所以两者必须对齐：
 * 一个算子库空间里根本没有数据源资产，给它配 datasource 的动作只会让人误以为
 * 「在这里能管数据源」。八个方向一一对应八个业务模块；展示类方向
 * （lineage / execution_log / runtime_monitor）的动作集合恒为空，后端也不会给。
 */
export const DIRECTION_ACTION_MODULES = {
  datasource: ['datasource'],
  model: ['model'],
  operator: ['operator'],
  lineage: ['lineage'],
  resource: ['resource'],
  flow: ['flow'],
  execution_log: ['execution_log'],
  runtime_monitor: ['runtime_monitor'],
}

/** 取某方向可配置动作的模块 id 列表；方向未知时返回空（页面据此提示，而不是退回 8 个全给）。 */
export function actionModulesOf(direction) {
  return DIRECTION_ACTION_MODULES[direction] || []
}

function numOrNull(v) {
  return typeof v === 'number' && Number.isFinite(v) ? v : null
}

function itemsOf(data) {
  if (Array.isArray(data)) return data
  if (Array.isArray(data?.items)) return data.items
  return []
}

/* ---------------- 空间 ---------------- */

export async function listWorkspaces({ direction, page = 1, size = 200, q, status } = {}) {
  const data = await api.get('/workspaces', {
    query: {
      direction: direction || undefined,
      page,
      size,
      q: q || undefined,
      status: status || undefined,
    },
  })
  return {
    items: itemsOf(data),
    total: numOrNull(data?.total) ?? itemsOf(data).length,
    page: numOrNull(data?.page) ?? page,
    size: numOrNull(data?.size) ?? size,
  }
}

export async function createWorkspace({ name, direction, remark, members } = {}) {
  const body = { name, direction }
  if (remark) body.remark = remark
  if (Array.isArray(members) && members.length) body.members = members
  return api.idempotentPost('/workspaces', body)
}

export async function updateWorkspace(id, body, etag) {
  return api.idempotentPut(`/workspaces/${encodeURIComponent(id)}`, body, {
    headers: { 'If-Match': etag },
  })
}

/** 删除空间是异步受理：202 {operation_id,state,status_url} */
export async function deleteWorkspace(id, etag) {
  return api.idempotentDel(`/workspaces/${encodeURIComponent(id)}`, undefined, {
    headers: { 'If-Match': etag },
  })
}

export async function getWorkspaceDeletion(id) {
  return api.get(`/workspaces/${encodeURIComponent(id)}/deletion`)
}

/* ---------------- 成员 ---------------- */

export async function listMembers(id, { page = 1, size = 200 } = {}) {
  const data = await api.get(`/workspaces/${encodeURIComponent(id)}/members`, { query: { page, size } })
  return {
    items: itemsOf(data),
    total: numOrNull(data?.total) ?? itemsOf(data).length,
    revision: numOrNull(data?.revision ?? data?.member_revision),
    etag: typeof data?.etag === 'string' ? data.etag : '',
  }
}

/** module_actions 完整替换：{<module_id>: ['read', 'update', …]} */
export async function putMember(workspaceId, userId, body, etag) {
  return api.idempotentPut(
    `/workspaces/${encodeURIComponent(workspaceId)}/members/${encodeURIComponent(userId)}`,
    body,
    { headers: { 'If-Match': etag } },
  )
}

/* ---------------- 业务分类 ---------------- */

export async function listCategories(workspaceId, { page = 1, size = 200 } = {}) {
  const data = await api.get(`/workspaces/${encodeURIComponent(workspaceId)}/categories`, {
    query: { page, size },
  })
  return {
    items: itemsOf(data),
    total: numOrNull(data?.total) ?? itemsOf(data).length,
  }
}

export async function createCategory(workspaceId, { name, shared = false } = {}) {
  return api.idempotentPost(`/workspaces/${encodeURIComponent(workspaceId)}/categories`, { name, shared })
}

export async function updateCategory(workspaceId, categoryId, body, etag) {
  return api.idempotentPut(
    `/workspaces/${encodeURIComponent(workspaceId)}/categories/${encodeURIComponent(categoryId)}`,
    body,
    { headers: { 'If-Match': etag } },
  )
}

export async function deleteCategory(workspaceId, categoryId, etag) {
  return api.idempotentDel(
    `/workspaces/${encodeURIComponent(workspaceId)}/categories/${encodeURIComponent(categoryId)}`,
    undefined,
    { headers: { 'If-Match': etag } },
  )
}

/* ---------------- 跨空间引用 ---------------- */

export async function listReferences(workspaceId, { page = 1, size = 50 } = {}) {
  const data = await api.get(`/workspaces/${encodeURIComponent(workspaceId)}/references`, {
    query: { page, size },
  })
  return {
    items: itemsOf(data),
    total: numOrNull(data?.total) ?? itemsOf(data).length,
  }
}

export async function createReference(workspaceId, body) {
  return api.idempotentPost(`/workspaces/${encodeURIComponent(workspaceId)}/references`, body)
}

export async function revokeReference(workspaceId, referenceId, etag) {
  return api.idempotentDel(
    `/workspaces/${encodeURIComponent(workspaceId)}/references/${encodeURIComponent(referenceId)}`,
    undefined,
    { headers: { 'If-Match': etag } },
  )
}
