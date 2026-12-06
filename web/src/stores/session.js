/**
 * 会话状态（P1 生产客户端壳）
 *
 * 契约依据：docs/design/接口契约.md §9.7、§9.9.1
 *  - token 是服务端会话 ID，只存 localStorage.dfc_token，**不用 Cookie、不落任何用户口令**。
 *  - 用户资料的唯一来源是 GET /auth/me（固定 7 字段），不落 localStorage，避免与 token 失配后展示过期身份。
 *  - 启动时有 token 就拉一次 me 恢复会话；me 返回 401 → 清 token。
 *  - 改密成功后当前 token 仍有效：**不清 token、不跳登录**，只把 must_change_password 置 false。
 *  - 登出无论成败都清本地态（契约：无 token 也 200，幂等）。
 *
 * 权限模型（与旧三态矩阵的根本差异，见 §9.9.1）：
 *  - 角色只授予 **17 个模块的布尔访问**。模块关闭时菜单、页面、直接 URL 都拒绝。
 *  - 模块开关**不等于**能改数据：能不能改某个对象，还取决于该账户在**业务空间**里被授予的
 *    动作短名（`module_actions`）。因此：
 *      · `canModule(id)`      → 能否进入这个功能（路由与页面级门槛）
 *      · `can(actionId)`      → 旧写法的兼容入口，折算到模块；平台写操作仍只认 SUPER
 *      · `spaceAllows(space, moduleId, action)` → 在这个空间里能不能做这个动作
 *  - 前端不内置任何权限表：读不到就判无权限（宁可少一个入口，不放行）。
 *    真正的授权始终在服务端（403 兜底）。
 */
import { defineStore } from 'pinia'
import { computed, ref } from 'vue'
import { ApiError, api, getToken, setToken } from '@/api/client'
import { MODULE_IDS, getPermissions, moduleOfAction } from '@/api/permissions'

/** me / login 返回的 user 固定 7 字段；这里只做布尔归一，不改字段名 */
function normalizeUser(raw) {
  if (!raw || typeof raw !== 'object') return null
  return {
    id: raw.id,
    account: raw.account,
    name: raw.name,
    role: raw.role,
    role_title: raw.role_title,
    dept: raw.dept,
    must_change_password: raw.must_change_password === true,
  }
}

/**
 * 平台模块里「写操作仅 SUPER」的固定策略（契约 §9.9.1 平台操作策略）。
 * 这些模块即使对某角色开启了，也只有浏览与安全摘要，处置/配置仍只有超级管理员能做。
 */
export const SUPER_WRITE_MODULES = ['node', 'alert', 'workspace', 'identity', 'settings']

/** 固定策略的中文说明，页面空态与按钮禁用原因统一从这里取，避免各处自己编文案 */
export const MODULE_POLICY_NOTE = {
  node: '节点管理对非超级管理员只开放安全摘要：注册、维护、终端与凭据变更仅超级管理员可执行。',
  alert: '告警中心对非超级管理员只开放平台安全条件；处置、静默与规则变更仅超级管理员可执行。',
  workspace: '业务空间只展示你有权访问的空间；创建、归档、删除与成员配置仅超级管理员可执行。',
  identity: '账户与角色的全部读写仅超级管理员可执行，自定义角色必须关闭本模块。',
  settings: '系统设置对非超级管理员只开放安全摘要；写入与运维操作仅超级管理员可执行。',
  audit: '审计日志为安全只读：可查询与导出，不提供改写或删除。',
  overview: '全局总览只展示非敏感基础设施汇总，钻取业务明细需要对应的业务模块与空间动作。',
  bus: '总线总览只展示非敏感汇总，业务明细需要运行监控模块与该空间动作。',
}

export const useSession = defineStore('session', () => {
  const token = ref(getToken())
  /** @type {import('vue').Ref<null | {id,account,name,role,role_title,dept,must_change_password}>} */
  const user = ref(null)
  /** idle（还没尝试恢复）| loading | ready（已拿到身份或确认匿名）| anonymous */
  const status = ref(getToken() ? 'idle' : 'anonymous')
  const lastError = ref(null)
  /**
   * GET /auth/me 随身份下发的本人 17 项模块布尔（普通角色读不到全量权限矩阵，
   * 本人能否进入某模块只能以这里为准）。**不落 localStorage**，随会话重置。
   */
  const selfModules = ref({})

  const mustChangePassword = computed(() => user.value?.must_change_password === true)
  const isAuthenticated = computed(() => !!token.value && !!user.value)
  const isSuper = computed(() => user.value?.role === 'super')

  /** 当前角色可访问的模块：`{datasource: true, model: false, ...}`，恰 17 项 */
  const moduleMap = ref({})
  /** GET /permissions 的角色列表（归一后），权限页与账户表单的角色下拉直接用它 */
  const permRoles = ref([])
  /** 权限矩阵版本号；写模块矩阵、角色与账户都要拿它做 CAS */
  const permRevision = ref(null)
  /** idle | loading | ready | forbidden（403）| error */
  const permStatus = ref('idle')

  /**
   * 系统状态 / 运行日志（service_log，契约 §9.17）。
   * 管理员可对 normal 或自定义角色开启本模块；super 恒为 true。
   * 普通角色读不到 /permissions 全量矩阵，因此以 me 下发的本人模块布尔为准，
   * 权限矩阵快照（moduleMap）只作补充，二者任一为 true 即放行。
   */
  const canSeeServiceLog = computed(() => {
    if (!user.value) return false
    if (user.value.role === 'super') return true
    if (selfModules.value.service_log === true) return true
    return moduleMap.value.service_log === true
  })

  /** 有访问权的模块 ID 列表，用于侧栏与路由守卫 */
  const allowedModules = computed(() =>
    MODULE_IDS.filter((id) => selfModules.value[id] === true || moduleMap.value[id] === true),
  )

  let inflight = null
  let permInflight = null

  function absorbToken(next) {
    token.value = next || ''
    setToken(token.value)
  }

  function reset() {
    absorbToken('')
    user.value = null
    lastError.value = null
    status.value = 'anonymous'
    selfModules.value = {}
    moduleMap.value = {}
    permRoles.value = []
    permRevision.value = null
    permStatus.value = 'idle'
    permInflight = null
    inflight = null
  }

  /** 只用服务端 me 的结果覆盖 user；token 以 localStorage 为准 */
  function adoptUser(nextUser) {
    const raw = nextUser && typeof nextUser === 'object' ? nextUser : null
    // me 顶层 modules 是本人 17 项布尔；login 返回的 user 不含该字段
    selfModules.value = raw && raw.modules && typeof raw.modules === 'object' ? { ...raw.modules } : {}
    user.value = normalizeUser(raw)
    token.value = getToken()
    status.value = user.value ? 'ready' : 'anonymous'
    return user.value
  }

  /** GET /auth/me。401 清 token；网络失败不清（避免一次抖动把用户踢出系统）。 */
  async function refresh() {
    if (!getToken()) {
      reset()
      return null
    }
    status.value = 'loading'
    lastError.value = null
    try {
      const me = await api.get('/auth/me')
      return adoptUser(me)
    } catch (e) {
      lastError.value = e
      if (e instanceof ApiError && e.status === 401) {
        reset()
        return null
      }
      // token 仍在：允许进入壳，身份信息留空，由页面自行提示
      status.value = getToken() ? 'ready' : 'anonymous'
      if (!getToken()) user.value = null
      return null
    }
  }

  /** 幂等的会话恢复：并发调用共享同一个请求 */
  async function ensureReady() {
    if (status.value === 'ready' || status.value === 'anonymous') return user.value
    if (!getToken()) {
      reset()
      return null
    }
    if (!inflight) {
      inflight = refresh().finally(() => {
        inflight = null
      })
    }
    return inflight
  }

  /**
   * POST /auth/login {account, password}
   * 成功 → {token, expires_at, user}；只存 token，身份以返回的 user 立即可用，随后以 me 校准。
   */
  async function login(account, password) {
    const data = await api.post('/auth/login', { account: String(account || '').trim(), password: String(password || '') })
    const nextToken = data && typeof data.token === 'string' ? data.token : ''
    if (!nextToken) {
      throw new ApiError({ kind: 'http', message: '登录响应缺少 token', code: 0, status: 200 })
    }
    absorbToken(nextToken)
    // 换了身份，旧权限失效
    moduleMap.value = {}
    permRoles.value = []
    permRevision.value = null
    permStatus.value = 'idle'
    const adopted = adoptUser(data.user)
    if (!adopted) {
      // 后端未回 user 时补一次 me（契约要求登录返回 user，此处仅兜底）
      await refresh()
    } else {
      // login 的 user 固定 7 字段、不含 modules；补一次 me 取本人模块布尔，
      // 否则普通角色登录后直达 /service-logs 会被守卫当成无权限（刷新页面才恢复）。
      await refresh()
    }
    // 预取权限（403 表示读不到矩阵，此时一律判无权限，不阻塞登录）
    if (user.value) loadPermissions(true)
    return user.value
  }

  /**
   * PUT /auth/password {old_password, new_password}
   * 成功 → {must_change_password:false, other_sessions_revoked:true}
   * 注意：当前 token 仍有效，**不登出、不跳登录、不清 token**。
   */
  async function changePassword(oldPassword, newPassword) {
    const data = await api.put('/auth/password', {
      old_password: String(oldPassword || ''),
      new_password: String(newPassword || ''),
    })
    if (user.value) {
      user.value = { ...user.value, must_change_password: false }
    }
    return {
      must_change_password: data?.must_change_password === true,
      other_sessions_revoked: data?.other_sessions_revoked === true,
    }
  }

  /** POST /auth/logout：无论成败都清本地态（无 token 也 200，幂等） */
  async function logout() {
    try {
      await api.post('/auth/logout')
    } catch (e) {
      /* 会话已过期/网络失败都忽略：本地必须清 */
    } finally {
      reset()
    }
  }

  /** 按角色取当前用户的 17 项模块开关 */
  function modulesForRole(roles, roleKey) {
    const hit = roles.find((r) => r.key === roleKey)
    if (hit && hit.modules) return hit.modules
    return {}
  }

  /**
   * GET /permissions → 角色 × 17 模块布尔。
   * 403（普通用户读不到全量矩阵）不算错误：置 forbidden，模块全关，判定一律 false。
   */
  async function loadPermissions(force = false) {
    if (!getToken()) return moduleMap.value
    if (!force && (permStatus.value === 'ready' || permStatus.value === 'forbidden')) return moduleMap.value
    if (!permInflight) {
      permStatus.value = 'loading'
      permInflight = getPermissions()
        .then((snapshot) => {
          permRoles.value = snapshot.roles
          permRevision.value = snapshot.revision
          const mine = modulesForRole(snapshot.roles, user.value?.role)
          const next = {}
          // 超级管理员全局放行（服务端同样短路）；其余只认拿到的那一份快照
          for (const id of snapshot.moduleIds.length ? snapshot.moduleIds : MODULE_IDS) {
            next[id] = user.value?.role === 'super' ? true : mine[id] === true
          }
          moduleMap.value = next
          permStatus.value = Object.keys(next).length ? 'ready' : 'error'
          return moduleMap.value
        })
        .catch((e) => {
          moduleMap.value = {}
          permRevision.value = null
          permStatus.value = e instanceof ApiError && e.status === 403 ? 'forbidden' : 'error'
          return moduleMap.value
        })
        .finally(() => {
          permInflight = null
        })
    }
    return permInflight
  }

  /** 能否进入某个模块（17 个 ID 之一）；认不出的 ID 一律 false */
  function canModule(moduleId, roleKey) {
    const id = typeof moduleId === 'string' ? moduleId.trim() : ''
    if (!id || !MODULE_IDS.includes(id)) return false
    const role = roleKey || user.value?.role
    if (!role) return false
    if (role === 'super') return true
    if (roleKey && roleKey !== user.value?.role) {
      return modulesForRole(permRoles.value, roleKey)[id] === true
    }
    // 普通用户读不到 /permissions 全量矩阵（403 → moduleMap 为空），此时只认 me 下发的本人模块，
    // 否则「自己有这个模块」也会被判 false（F01）；与 canSeeServiceLog 口径一致：任一为 true 即放行
    if (selfModules.value[id] === true) return true
    return moduleMap.value[id] === true
  }

  /**
   * 兼容旧调用点的 `can()`：把动作标识折算成模块，并叠加平台固定策略。
   *   can('identity.manage')            → 维护意图
   *   can('model.publish', 'read')      → 读取意图（模块开启即可）
   * 维护意图在 node / alert / workspace / identity / settings 上只认 SUPER。
   * 认不出来的动作标识一律 false（不猜、不乐观放行，也不抛异常）。
   */
  function can(actionId, intent, extra) {
    if (!user.value) return false
    if (user.value.role === 'super') return true
    const first = typeof actionId === 'string' ? actionId.trim() : ''
    const second = typeof intent === 'string' ? intent.trim() : ''
    let id = first
    let want = second || 'maintenance'
    if (second.includes('.')) {
      // 三元形式 can('model', 'model.publish', 'read')：组名只做一致性校验，不作判定键
      if (first && first !== second.slice(0, second.indexOf('.'))) return false
      id = second
      want = typeof extra === 'string' && extra ? extra : 'maintenance'
    }
    const moduleId = moduleOfAction(id)
    if (!moduleId) return false
    if (!canModule(moduleId)) return false
    if (want !== 'read' && SUPER_WRITE_MODULES.includes(moduleId)) return false
    return true
  }

  /**
   * 兼容旧调用点的 `levelOf()`：新模型下只有「可访问 / 不可访问」，
   * 模块开启返回 'full'，否则 'none'。
   */
  function levelOf(actionId, roleKey) {
    const moduleId = moduleOfAction(actionId)
    if (!moduleId) return 'none'
    return canModule(moduleId, roleKey) ? 'full' : 'none'
  }

  /**
   * 在这份空间快照里能否做某个业务动作（契约 §9.9.1 `module_actions`）。
   * 空间成员资格与动作数组都由服务端下发，前端只读；缺键/空数组一律不放行。
   * @param {object} space  GET /workspaces/{wid} 返回的空间（含 module_actions / effective_actions）
   * @param {string} moduleId 业务模块 ID
   * @param {string} action   动作短名，如 'create'
   */
  function spaceAllows(space, moduleId, action) {
    if (!space || !MODULE_IDS.includes(moduleId)) return false
    if (user.value?.role === 'super') return true
    const source = space.effective_actions || space.module_actions || {}
    const list = source[moduleId]
    return Array.isArray(list) && list.includes(action)
  }

  return {
    token,
    user,
    status,
    lastError,
    mustChangePassword,
    isAuthenticated,
    isSuper,
    canSeeServiceLog,
    selfModules,
    moduleMap,
    allowedModules,
    permRoles,
    permRevision,
    permStatus,
    login,
    logout,
    refresh,
    ensureReady,
    changePassword,
    reset,
    can,
    canModule,
    spaceAllows,
    levelOf,
    loadPermissions,
  }
})