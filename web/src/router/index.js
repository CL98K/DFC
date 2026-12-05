/**
 * 路由表 + 路由守卫（P1 生产客户端壳）
 *
 * 契约依据：docs/design/接口契约.md §9.7、§3.1 状态码语义
 *  - 未登录只能到 /login（其余一律重定向，带 redirect 回跳）。
 *  - 已登录但 user.must_change_password 为真时只能到 /password。
 *  - 登录后回跳原目标（只接受站内路径）。
 *
 * 业务路由说明：
 *  - 全部页面组件都在 views/prod/ 下，views/ 根目录不再有视图文件（DEMO 演示实现已全部删除）。
 *  - 详情类页面（/models/:id、/flows/:id、/executions/:id）是新增路由。
 *  - 「全局搜索」页面已按用户要求移除（无 `/search` 路由、无视图文件）；
 *    后端 `GET /api/v1/search`（契约 §9.8）仍在，此处只去掉前端入口。
 */
import { createRouter, createWebHistory } from 'vue-router'
import { getToken, setAuthHandlers } from '@/api/client'
import { useSession } from '@/stores/session'

/** 列表页 / 单页业务域 */
const BUSINESS_ROUTES = [
  {
    path: '/overview',
    name: 'overview',
    title: '全局总览',
    group: '工作台',
    icon: 'Odometer',
    component: () => import('@/views/prod/Overview.vue'),
  },
  {
    path: '/datasources',
    name: 'datasources',
    title: '数据源管理',
    group: '数据资产',
    icon: 'Coin',
    component: () => import('@/views/prod/Datasources.vue'),
  },
  {
    path: '/models',
    name: 'models',
    title: '融合建模',
    group: '数据资产',
    icon: 'Share',
    component: () => import('@/views/prod/Models.vue'),
  },
  {
    path: '/operators',
    name: 'operators',
    title: '算子库',
    group: '数据资产',
    icon: 'MagicStick',
    component: () => import('@/views/prod/Operators.vue'),
  },
  {
    path: '/lineage',
    name: 'lineage',
    title: '血缘分析',
    group: '数据资产',
    icon: 'Connection',
    component: () => import('@/views/prod/Lineage.vue'),
  },
  {
    path: '/resources',
    name: 'resources',
    title: '数据字典',
    group: '数据资产',
    icon: 'Collection',
    component: () => import('@/views/prod/Resources.vue'),
  },
  {
    path: '/flows',
    name: 'flows',
    title: '流程编排',
    group: '运行',
    icon: 'Connection',
    component: () => import('@/views/prod/Flows.vue'),
  },
  {
    path: '/executions',
    name: 'executions',
    title: '运行监控',
    group: '运行',
    icon: 'Monitor',
    component: () => import('@/views/prod/Executions.vue'),
  },
  {
    path: '/nodes',
    name: 'nodes',
    title: '节点管理',
    group: '运维',
    icon: 'Cpu',
    component: () => import('@/views/prod/Nodes.vue'),
  },
  {
    path: '/bus',
    name: 'bus',
    title: '总线总览',
    group: '工作台',
    icon: 'DataLine',
    component: () => import('@/views/prod/Bus.vue'),
  },
  {
    path: '/workspaces',
    name: 'workspaces',
    title: '业务空间',
    group: '系统',
    icon: 'OfficeBuilding',
    component: () => import('@/views/prod/Workspaces.vue'),
  },
  {
    path: '/permissions',
    name: 'permissions',
    title: '权限管理',
    group: '系统',
    icon: 'Lock',
    component: () => import('@/views/prod/Permissions.vue'),
  },
  {
    path: '/audits',
    name: 'audits',
    title: '审计日志',
    group: '系统',
    icon: 'Tickets',
    component: () => import('@/views/prod/Audits.vue'),
  },
  {
    path: '/alerts',
    name: 'alerts',
    title: '告警中心',
    group: '运维',
    icon: 'Bell',
    component: () => import('@/views/prod/Alerts.vue'),
  },
  {
    // 契约 §9.17：系统状态（service_log 模块）；管理员可对 normal/自定义角色开启，
    // 无权限时菜单隐藏且直达 URL 回总览。
    path: '/service-logs',
    name: 'service-logs',
    title: '系统状态',
    group: '系统',
    icon: 'Tickets',
    component: () => import('@/views/prod/ServiceLogs.vue'),
  },
  {
    path: '/schedule',
    name: 'schedule',
    title: '调度日历',
    group: '运行',
    icon: 'Calendar',
    component: () => import('@/views/prod/Schedule.vue'),
  },
  {
    path: '/settings',
    name: 'settings',
    title: '系统设置',
    group: '系统',
    icon: 'Setting',
    component: () => import('@/views/prod/Settings.vue'),
  },
]

/**
 * 详情页（列表页的下钻目标）。
 * 契约：§9.3 模型详情、§9.4 流程详情、§9.5 执行详情。
 */
const DETAIL_ROUTES = [
  {
    path: '/models/:id',
    name: 'model-detail',
    title: '模型详情',
    group: '数据资产',
    icon: 'Share',
    component: () => import('@/views/prod/ModelDetail.vue'),
  },
  {
    path: '/flows/:id',
    name: 'flow-detail',
    title: '流程详情',
    group: '运行',
    icon: 'Connection',
    component: () => import('@/views/prod/FlowDetail.vue'),
  },
  {
    path: '/executions/:id',
    name: 'execution-detail',
    title: '执行详情',
    group: '运行',
    icon: 'Monitor',
    component: () => import('@/views/prod/ExecutionDetail.vue'),
  },
]

const routes = [
  {
    path: '/login',
    name: 'login',
    // 生产版登录页（DEMO 版已删除，不留对照）
    component: () => import('@/views/prod/LoginPage.vue'),
    meta: { title: '登录', public: true, layout: 'plain' },
  },
  {
    path: '/password',
    name: 'password',
    component: () => import('@/views/prod/Password.vue'),
    meta: { title: '修改口令', layout: 'plain', requiresAuth: true, allowWhenMustChange: true },
  },
  { path: '/', redirect: '/overview' },
  ...[...BUSINESS_ROUTES, ...DETAIL_ROUTES].map((r) => ({
    path: r.path,
    name: r.name,
    component: r.component,
    meta: {
      title: r.title,
      group: r.group,
      icon: r.icon,
      requiresAuth: true,
    },
  })),
  { path: '/:pathMatch(.*)*', redirect: '/overview' },
]

const router = createRouter({
  history: createWebHistory(import.meta.env.BASE_URL),
  routes,
  scrollBehavior: () => ({ top: 0 }),
})

/**
 * 懒加载分块失效兜底（用户 m05998：页面点着没反应，F12 报错）。
 *
 * 发布新前端后旧页面里的路由还指着上一版 index.html 里的 chunk 文件名，
 * 服务端已换名 → 动态 import 404（Failed to fetch dynamically imported module）。
 * 这种情况不是业务错误：清掉缓存、按目标路由整页重载一次即可。10 秒内只重试一次，
 * 避免真的坏包时无限刷新。
 */
const CHUNK_ERROR_RE =
  /Failed to fetch dynamically imported module|Importing a module script failed|error loading dynamically imported module|ChunkLoadError/i
router.onError((err, to) => {
  const message = String(err?.message || err || '')
  if (!CHUNK_ERROR_RE.test(message)) return
  try {
    const key = 'dfc_chunk_reload_at'
    const last = Number(window.sessionStorage.getItem(key) || 0)
    if (Date.now() - last < 10000) return
    window.sessionStorage.setItem(key, String(Date.now()))
  } catch {
    /* 隐私模式禁用 sessionStorage：仍然重载一次 */
  }
  const target = to?.fullPath || window.location.pathname + window.location.search
  window.location.replace(target)
})


/** 只允许站内路径，避免 open redirect */function safeRedirect(value, fallback = '/overview') {
  const raw = Array.isArray(value) ? value[0] : value
  return typeof raw === 'string' && raw.startsWith('/') && !raw.startsWith('//') ? raw : fallback
}

router.beforeEach(async (to) => {
  const session = useSession()
  const hasToken = !!getToken()

  // —— 公开页（/login）
  if (to.meta.public) {
    if (!hasToken) return true
    const user = await session.ensureReady()
    // token 无效：client 已清 token，停在登录页
    if (!user) return true
    if (user.must_change_password) return { path: '/password', query: { redirect: safeRedirect(to.query.redirect) } }
    return { path: safeRedirect(to.query.redirect) }
  }

  // —— 需要登录的页
  if (!hasToken) {
    return { path: '/login', query: to.fullPath === '/' ? {} : { redirect: to.fullPath } }
  }

  const user = await session.ensureReady()
  if (!user) {
    // me 失败：401 已清 token → 回登录；网络异常保留 token，允许进入（页面自行提示身份未知）
    if (!getToken()) return { path: '/login', query: { redirect: to.fullPath } }
    return true
  }

  if (user.must_change_password && !to.meta.allowWhenMustChange) {
    return { path: '/password', query: { redirect: safeRedirect(to.fullPath) } }
  }
  // 主动改密：/password 允许已登录用户随时进入（仅强制改密时不可离开），
  // 因此这里不再把非强制用户反向重定向到 /overview。
  // 系统状态（service_log 模块）：菜单已按模块隐藏，这里兜底拦截直达 URL。
  if (to.name === 'service-logs' && session.canSeeServiceLog !== true) {
    return { path: '/overview' }
  }
  return true
})

router.afterEach((to) => {
  document.title = (to.meta.title ? to.meta.title + ' · ' : '') + '数织云 DFC'
})

/**
 * 把 client.js 的认证副作用接到路由上（client 不 import router，避免循环依赖）
 *  401（非 /auth/login）→ 清本地态 + 跳 /login，保留 redirect
 *  403 auth.must_change_password → 跳 /password
 */
setAuthHandlers({
  onUnauthorized() {
    const session = useSession()
    session.reset()
    const current = router.currentRoute.value
    if (current.name === 'login') return
    router.replace({ path: '/login', query: current.fullPath === '/' ? {} : { redirect: current.fullPath } })
  },
  onMustChangePassword() {
    const current = router.currentRoute.value
    if (current.path === '/password') return
    router.replace({ path: '/password', query: { redirect: safeRedirect(current.fullPath) } })
  },
})

export default router