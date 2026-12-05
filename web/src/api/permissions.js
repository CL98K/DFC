/**
 * 权限管理 · 契约封装（薄封装：鉴权、信封与错误语义仍由 client.js 决定，这里不改协议）
 *
 * 契约：docs/design/接口契约.md §9.7（角色 / 账户 / 权限）、§9.9.1（模块与动作目录）。
 *
 * 设计模型（与旧代码的根本差异）：
 *  · 角色只授予 **17 个模块的布尔开关**（`modules: {<module_id>: boolean}`），
 *    不再有 full / read / none 三态动作矩阵，也没有 groups / matrix 行。
 *  · 模块只决定「能不能进这个功能」；能不能改某个对象，还要看该账户在**业务空间**
 *    里被授予的动作短名（见 §9.9.1 业务模块动作表、`dfc_workspace_member.module_actions`）。
 *  · GET  /permissions → {permission_revision, module_ids:[17], roles:[{key,name,modules}]}
 *  · PUT  /permissions/{role} → {modules: 恰 17 项 boolean, expected_permission_revision}
 *    成功 200 → {role, modules, permission_revision}
 *  · 角色 CRUD：GET/POST /roles、PUT/DELETE /roles/{key}（均带 expected_permission_revision）。
 *  · 账户 CRUD：GET/POST /users、PUT/DELETE /users/{id}、POST /users/{id}/reset。
 *
 * 不做兼容降级：后端 `dfc/services/auth/accounts.py::get_permissions` 直接返回上述
 * 三键载荷；读不到模块布尔按「无权限」处理（不放行、不猜），真正的判定仍在服务端。
 */
import api from './client'

/** 17 个稳定模块 ID（顺序即契约顺序，界面与写回都按它排列） */
export const MODULE_IDS = [
  'datasource',
  'model',
  'operator',
  'lineage',
  'resource',
  'flow',
  'execution_log',
  'runtime_monitor',
  'overview',
  'bus',
  'node',
  'alert',
  'workspace',
  'identity',
  'audit',
  'settings',
  'service_log',
]

/** 模块展示元数据：名称只用于展示，判定一律用 ID（契约 §9.9.1） */
export const MODULE_META = {
  datasource: { label: '数据源管理', scope: 'business', hint: '查看数据源与连接；探测、改动、删源另需空间动作' },
  model: { label: '融合模型', scope: 'business', hint: '融合建模的草稿、试运行、发布与引用' },
  operator: { label: '算子库', scope: 'business', hint: '算子元数据、源码、发布与下线' },
  lineage: { label: '血缘分析', scope: 'business', hint: '按执行冻结空间查看派生血缘与断点' },
  resource: { label: '数据字典', scope: 'business', hint: '字典、草稿行、导入与刷新计划' },
  flow: { label: '流程编排', scope: 'business', hint: '流程草稿、发布；执行控制另需运行监控动作' },
  execution_log: { label: '调度日志', scope: 'business', hint: '本空间调度与执行日志的只读与导出' },
  runtime_monitor: { label: '运行监控', scope: 'business', hint: '执行详情、停止、重试、补数与对账' },
  overview: { label: '全局总览', scope: 'platform', hint: '仅非敏感基础设施汇总，不含业务名称与客户值' },
  bus: { label: '总线总览', scope: 'platform', hint: '仅非敏感总线汇总；业务明细另需运行监控与空间动作' },
  node: { label: '节点管理', scope: 'platform', hint: '只读安全摘要；注册、维护、终端与凭据变更仅超级管理员' },
  alert: { label: '告警中心', scope: 'platform', hint: '只读平台安全条件；平台告警处置仅超级管理员' },
  workspace: { label: '业务空间', scope: 'platform', hint: '只看本人可见的空间；创建、归档、删除与成员配置仅超级管理员' },
  identity: { label: '权限管理', scope: 'platform', hint: '账户与角色的全部读写仅超级管理员，自定义角色必须关闭本模块' },
  audit: { label: '审计日志', scope: 'platform', hint: '安全只读与导出；审计员只有本模块' },
  settings: { label: '系统设置', scope: 'platform', hint: '只读安全摘要；写入与运维仅超级管理员' },
  service_log: { label: '系统状态', scope: 'platform', hint: '系统状态与运行日志，按模块授权' },
}

/** 矩阵分组：业务 8 个 / 平台 9 个（契约 §9.9.1 表格的两行） */
export const MODULE_GROUPS = [
  { id: 'business', label: '业务模块', hint: '必须同时具备空间成员资格与该空间的动作，才能读写数据', ids: MODULE_IDS.slice(0, 8) },
  { id: 'platform', label: '平台模块', hint: '不按空间授权；操作策略由平台固定（见各模块说明）', ids: MODULE_IDS.slice(8) },
]

/**
 * 业务模块可授予的动作短名（契约 §9.9.1 表格逐项对应）。
 * 空间成员配置、资产页的分类管理等都用这张表渲染，**不要另抄一份**。
 */
export const BUSINESS_ACTIONS = {
  datasource: [
    { id: 'read', label: '查看' },
    { id: 'create', label: '新建' },
    { id: 'update', label: '修改' },
    { id: 'delete', label: '删除' },
    { id: 'probe', label: '探测连接' },
    { id: 'category.manage', label: '管理业务分类' },
  ],
  model: [
    { id: 'read', label: '查看' },
    { id: 'create', label: '新建' },
    { id: 'update', label: '修改' },
    { id: 'delete', label: '删除' },
    { id: 'test', label: '试运行' },
    { id: 'publish', label: '发布' },
    { id: 'use', label: '引用复用' },
    { id: 'category.manage', label: '管理业务分类' },
  ],
  operator: [
    { id: 'read', label: '查看' },
    { id: 'create', label: '新建' },
    { id: 'update', label: '修改' },
    { id: 'delete', label: '删除' },
    { id: 'test', label: '调试' },
    { id: 'publish', label: '发布' },
    { id: 'offline', label: '下线' },
    { id: 'use', label: '使用' },
    { id: 'category.manage', label: '管理业务分类' },
  ],
  lineage: [
    { id: 'read', label: '查看' },
    { id: 'export', label: '导出' },
    { id: 'correct', label: '修正断点' },
  ],
  resource: [
    { id: 'read', label: '查看' },
    { id: 'create', label: '新建' },
    { id: 'update', label: '修改' },
    { id: 'delete', label: '删除' },
    { id: 'test', label: '校验' },
    { id: 'import', label: '导入' },
    { id: 'publish', label: '发布' },
    { id: 'refresh', label: '刷新' },
    { id: 'category.manage', label: '管理业务分类' },
  ],
  flow: [
    { id: 'read', label: '查看' },
    { id: 'create', label: '新建' },
    { id: 'update', label: '修改' },
    { id: 'delete', label: '删除' },
    { id: 'test', label: '试运行' },
    { id: 'publish', label: '发布' },
    { id: 'use', label: '使用' },
    { id: 'category.manage', label: '管理业务分类' },
  ],
  execution_log: [
    { id: 'read', label: '查看' },
    { id: 'export', label: '导出' },
  ],
  runtime_monitor: [
    { id: 'read', label: '查看' },
    { id: 'control', label: '控制执行' },
    { id: 'recovery', label: '重试与补数' },
  ],
}

/** 可开设业务空间的 8 个方向（契约 §2.6、§9.9.2，与 8 个业务模块一一对应）。general 不是方向。 */
export const WORKSPACE_DIRECTIONS = [
  { id: 'datasource', label: '数据源' },
  { id: 'model', label: '融合建模' },
  { id: 'operator', label: '算子库' },
  { id: 'lineage', label: '血缘' },
  { id: 'resource', label: '数据字典' },
  { id: 'flow', label: '流程编排' },
  { id: 'execution_log', label: '执行日志' },
  { id: 'runtime_monitor', label: '运行监控' },
]

/** 只有算子库与融合建模这两个方向的业务分类可以「共享」给其他空间引用 */
export const SHAREABLE_DIRECTIONS = ['operator', 'model']

/** 内置角色（不可删除、不可改名；identity 模块必须关闭） */
export const BUILTIN_ROLE_KEYS = ['super', 'auditor', 'normal']
/** 内置且不可改权限的角色（平台固定策略） */
export const FIXED_ROLE_KEYS = ['super', 'auditor']
/** 自定义角色上限（契约 §9.7） */
export const CUSTOM_ROLE_LIMIT = 20
/** 角色标识规则：小写字母开头，2–32 位小写字母/数字/下划线 */
export const ROLE_KEY_RE = /^[a-z][a-z0-9_]{1,31}$/

/** 角色颜色（服务端只接受这几种语义名） */
export const ROLE_COLORS = ['primary', 'success', 'warning', 'danger', 'info']
export const ROLE_COLOR_HEX = {
  primary: '#409eff',
  success: '#67c23a',
  warning: '#e6a23c',
  danger: '#f56c6c',
  info: '#909399',
}

/** 一次空模块表：17 项全 false（请求体必须恰含 17 项，缺项会被 400 拒绝） */
export function emptyModules() {
  const out = {}
  for (const id of MODULE_IDS) out[id] = false
  return out
}

/** 把任意输入归一成「恰 17 项布尔」；未知键丢弃，缺失键补 false */
export function normalizeModules(raw) {
  const out = emptyModules()
  if (raw && typeof raw === 'object' && !Array.isArray(raw)) {
    for (const id of MODULE_IDS) {
      if (raw[id] === true || raw[id] === 'true' || raw[id] === 1) out[id] = true
    }
  }
  return out
}

function text(value) {
  return typeof value === 'string' ? value.trim() : ''
}

function numberOrNull(value) {
  return typeof value === 'number' && Number.isFinite(value) ? value : null
}

/**
 * 动作标识前缀 → 模块 ID。
 * 新模型下角色只授「模块开关」，页面里的 `can('model.publish')` 这类旧写法统一
 * 折算成「model 模块是否开启」；真正的写权限由该空间的动作集合决定。
 * 前缀表与 MODULE_IDS 同序，未列出的历史动作一律不认（判无权限，不乐观放行）。
 */
export const ACTION_MODULE_PREFIX = [
  [/^datasource\./, 'datasource'],
  [/^model\./, 'model'],
  [/^operator\./, 'operator'],
  [/^lineage\./, 'lineage'],
  [/^resource\./, 'resource'],
  [/^flow\./, 'flow'],
  [/^execution_log\./, 'execution_log'],
  [/^execution\./, 'runtime_monitor'],
  [/^runtime\./, 'runtime_monitor'],
  [/^overview\./, 'overview'],
  [/^bus\./, 'bus'],
  [/^node\./, 'node'],
  [/^alert\./, 'alert'],
  [/^workspace\./, 'workspace'],
  [/^identity\./, 'identity'],
  [/^user\./, 'identity'],
  [/^role\./, 'identity'],
  [/^permission\./, 'identity'],
  [/^perm\./, 'identity'],
  [/^audit\./, 'audit'],
  [/^setting\./, 'settings'],
  [/^settings\./, 'settings'],
]

/** 动作标识 → 模块 ID；认不出来返回 ''（调用方按无权限处理） */
export function moduleOfAction(actionId) {
  const id = text(actionId).toLowerCase()
  if (!id) return ''
  if (MODULE_IDS.includes(id)) return id
  for (const [re, moduleId] of ACTION_MODULE_PREFIX) if (re.test(id)) return moduleId
  return ''
}

function normalizeRoleRow(raw) {
  const key = text(raw?.key ?? raw?.role_key)
  if (!key) return null
  return {
    key,
    name: text(raw?.name ?? raw?.label) || key,
    desc: text(raw?.desc ?? raw?.description),
    remark: text(raw?.remark),
    color: text(raw?.color),
    builtin: raw?.builtin === true || BUILTIN_ROLE_KEYS.includes(key),
    locked_permissions: raw?.locked === true || FIXED_ROLE_KEYS.includes(key),
    user_count: Number.isFinite(raw?.user_count) ? raw.user_count : null,
    created_at: text(raw?.created_at),
    updated_at: text(raw?.updated_at),
    created_by: text(raw?.created_by),
    updated_by: text(raw?.updated_by),
    copy_from: text(raw?.copy_from),
    modules: normalizeModules(raw?.modules),
  }
}

/**
 * 归一 GET /permissions。
 * @returns {{revision:number|null, moduleIds:string[], roles:Array}}
 */
export function normalizePermissions(data) {
  const src = data && typeof data === 'object' ? data : {}
  const revision = numberOrNull(src.permission_revision ?? src.revision)
  const moduleIds = Array.isArray(src.module_ids) && src.module_ids.length
    ? src.module_ids.map(text).filter(Boolean)
    : MODULE_IDS

  const rawRoles = Array.isArray(src.roles) ? src.roles : []
  const roles = []
  const seen = new Set()

  for (const raw of rawRoles) {
    const role = normalizeRoleRow(raw)
    if (!role || seen.has(role.key)) continue
    seen.add(role.key)
    roles.push(role)
  }

  if (!roles.length) {
    for (const key of ['super', 'auditor', 'normal']) {
      roles.push({
        key,
        name: key,
        desc: '',
        remark: '',
        color: '',
        builtin: true,
        locked_permissions: FIXED_ROLE_KEYS.includes(key),
        user_count: null,
        created_at: '',
        updated_at: '',
        created_by: '',
        updated_by: '',
        copy_from: '',
        modules: normalizeModules(null),
      })
    }
  }

  roles.sort((a, b) => a.key.localeCompare(b.key))
  return { revision, moduleIds, roles }
}

/** 读取模块权限矩阵（已归一）；失败由调用方统一提示。 */
export async function getPermissions() {
  return normalizePermissions(await api.get('/permissions'))
}

/**
 * 保存一个角色的模块开关：完整替换 17 项。
 * @param {string} roleKey 角色标识
 * @param {{modules: Record<string,boolean>, expectedRevision: number|null}} payload
 */
export async function putRolePermissions(roleKey, { modules, expectedRevision } = {}) {
  const data = await api.put(`/permissions/${encodeURIComponent(roleKey)}`, {
    modules: normalizeModules(modules),
    expected_permission_revision: expectedRevision,
  })
  return {
    revision: numberOrNull(data?.permission_revision ?? data?.revision),
    role: data?.role ? normalizeRoleRow(data.role) : null,
    modules: data?.modules ? normalizeModules(data.modules) : null,
    raw: data,
  }
}

/** GET /roles（角色目录，含用户数、创建人与备注） */
export async function listRoles() {
  const data = await api.get('/roles')
  const rows = Array.isArray(data) ? data : Array.isArray(data?.items) ? data.items : []
  return rows.map(normalizeRoleRow).filter(Boolean)
}

/**
 * POST /roles —— 新建角色。
 * @param {{key,name,desc?,remark?,color?,copy_from?,expectedRevision:number|null}} payload
 * 注意 copy_from 只是「复制自」留痕，**不会继承**任何模块或空间动作。
 */
export async function createRole({ key, name, desc, remark, color, copy_from, expectedRevision } = {}) {
  const body = {
    key: text(key),
    name: text(name),
    expected_permission_revision: expectedRevision,
  }
  if (text(desc)) body.desc = text(desc)
  if (text(remark)) body.remark = text(remark)
  if (text(color)) body.color = text(color)
  if (text(copy_from)) body.copy_from = text(copy_from)
  const data = await api.post('/roles', body)
  return { role: data ? normalizeRoleRow(data) : null, revision: numberOrNull(data?.permission_revision ?? data?.revision), raw: data }
}

/** PUT /roles/{key} —— 只能改名称/说明/备注/颜色，key 不可变 */
export async function updateRole(roleKey, { name, desc, remark, color, expectedRevision } = {}) {
  const body = { expected_permission_revision: expectedRevision }
  if (name !== undefined) body.name = text(name)
  if (desc !== undefined) body.desc = text(desc)
  if (remark !== undefined) body.remark = text(remark)
  if (color !== undefined) body.color = text(color)
  const data = await api.put(`/roles/${encodeURIComponent(roleKey)}`, body)
  return { role: data ? normalizeRoleRow(data) : null, revision: numberOrNull(data?.permission_revision), raw: data }
}

/** DELETE /roles/{key} —— 内置角色 403、仍有用户 409 */
export async function deleteRole(roleKey, { expectedRevision } = {}) {
  const data = await api.del(`/roles/${encodeURIComponent(roleKey)}`, {
    expected_permission_revision: expectedRevision,
  })
  return { revision: numberOrNull(data?.permission_revision ?? data?.revision), raw: data }
}