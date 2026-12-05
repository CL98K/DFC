/**
 * 融合模型 · 契约封装（薄封装，不做业务判断，不自动重试）
 *
 * 契约依据：docs/design/接口契约.md §9.3（模型/画布）、§9.11（发布与版本），
 * 文案规范：docs/impl/handler-conventions.md §5（页面只展示服务端 message 与本地
 * 「为什么 + 怎么办」提示，不展示协议细节）。
 *
 *  · GET  /models?workspace_id=&category_id=                   → 数组（列表项含线上指针 current_version/promoted_at）
 *  · POST /models                     {workspace_id,category_id,name,desc?,nodes,edges}（幂等）→ 201 模型头 + draft_revision=1
 *  · GET  /models/{id}                                          → 模型头 + nodes + edges
 *  · PUT  /models/{id}                {expected_draft_revision,nodes,edges,…}（乐观锁，非幂等）→ 新 draft_revision
 *  · POST /models/{id}/publish        {expected_draft_revision,note?}（幂等）→ 受理构建（异步）
 *  · GET  /models/{id}/versions                                 → 版本列表（含 snapshot_id / operation_id）
 *  · POST /models/{id}/versions/{v}/grayscale {operation_id,expected_state_revision,block_limit}（幂等，202）
 *  · POST /models/{id}/versions/{v}/approve   {operation_id,expected_state_revision,decision,note?}（幂等）
 *  · POST /models/{id}/versions/{v}/promote   {operation_id,expected_state_revision}（幂等）→ 切线上指针
 *  · POST /models/{id}/versions/{v}/rollback  {operation_id,expected_state_revision,expected_draft_revision,reason}
 *                                            （幂等，201）→ {new_draft_revision,restored_from_version,operation_id}
 *  · GET  /models/{id}/history?page=&size=                       → {items,total,page,size}
 *  · GET  /models/{id}/history/{snapshot_id}                     → 快照详情（含冻结内容）
 *  · GET  /models/{id}/history/{from}/diff/{to}?cursor=&limit=    → {changes,truncated,has_more}
 *  · GET  /publication-operations/{operation_id}                 → 发布操作（phase / state_revision / checks）
 *
 * 幂等写操作必须走 `api.action`：它会带 Idempotency-Key，重试同一个键才会被服务端去重。
 * 本层不重试——重试时机由页面决定（人工点按），避免把「已受理」重复提交成多次构建。
 */
import api from './client'

const base = (id) => `/models/${encodeURIComponent(id)}`
const versionBase = (id, version) => `${base(id)}/versions/${encodeURIComponent(version)}`

/** 模型清单（列表项不含 nodes/edges） */
export const listModels = (query) => api.get('/models', { query })

/** 模型头 + 节点 + 连线 */
export const getModel = (id) => api.get(base(id))

/** 新建模型（幂等） */
export const createModel = (body, { idempotencyKey } = {}) => api.action('/models', body, { idempotencyKey })

/** 保存草稿：必须带 expected_draft_revision，冲突时服务端回 409 */
export const saveModelDraft = (id, body) => api.put(base(id), body)

/** 发布新版本：受理构建，构建结果靠版本列表轮询 */
export const publishModel = (id, body, { idempotencyKey } = {}) =>
  api.action(`${base(id)}/publish`, body, { idempotencyKey })

/** 版本列表 */
export const listModelVersions = (id) => api.get(`${base(id)}/versions`)

/** 受理灰度（灰度执行器未实现，服务端只推进阶段） */
export const grayscaleModelVersion = (id, version, body) =>
  api.action(`${versionBase(id, version)}/grayscale`, body)

/** 人工确认（申请人 ≠ 确认人） */
export const approveModelVersion = (id, version, body) =>
  api.action(`${versionBase(id, version)}/approve`, body)

/** 上线：切唯一线上指针 */
export const promoteModelVersion = (id, version, body) =>
  api.action(`${versionBase(id, version)}/promote`, body)

/** 回滚：把历史版本的冻结内容恢复成新草稿（不改线上指针） */
export const rollbackModelVersion = (id, version, body) =>
  api.action(`${versionBase(id, version)}/rollback`, body)

/** 快照历史（只含已冻结的构建快照与发布快照） */
export const listModelHistory = (id, query) => api.get(`${base(id)}/history`, { query })

/** 单份快照详情（含冻结内容，可用于排查「当时冻结了什么」） */
export const getModelHistorySnapshot = (id, snapshotId) =>
  api.get(`${base(id)}/history/${encodeURIComponent(snapshotId)}`)

/** 两份快照的差异（cursor 是偏移量，limit 默认 100 / 上限 200） */
export const diffModelHistory = (id, from, to, query) =>
  api.get(`${base(id)}/history/${encodeURIComponent(from)}/diff/${encodeURIComponent(to)}`, { query })

/** 发布操作详情：phase / state_revision / checks（上线前必须先读这两个值） */
export const getPublicationOperation = (operationId) =>
  api.get(`/publication-operations/${encodeURIComponent(operationId)}`)
