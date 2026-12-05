<!--
  应用外壳（P1 生产客户端壳）

  职责：
  - 认证页（/login、/password）走 meta.layout === 'plain'，只渲染 router-view，不显示侧栏。
  - 业务页显示侧栏 + 顶栏；用户身份**只来自 GET /auth/me**（stores/session.js），不读 localStorage 里的副本。
  - 退出登录：POST /auth/logout 后无论成败都清本地态并跳登录（契约 §9.7）。
  - 全局错误提示：message 只用文本插值渲染，**禁止 v-html**（XSS 硬约束）；需要定位时附带 trace_id。
  - 侧栏可折叠：折叠态只留图标（宽度 --dfc-side-w-sm），状态存 localStorage；纯展示偏好，不涉权限。
-->
<template>
  <router-view v-if="isPlain" />
  <div v-else class="shell" :class="{ 'side-collapsed': collapsed }">
    <aside class="side">
      <div class="brand">
        <div class="mark">织</div>
        <div class="brand-text">
          <div class="brand-name">数织云 DFC</div>
          <div class="brand-sub">Data Fabric Cloud</div>
        </div>
      </div>

      <nav class="nav" ref="navEl" aria-label="主导航">
        <template v-for="group in groups" :key="group.name">
          <div class="nav-group">{{ group.name }}</div>
          <router-link
            v-for="item in group.items"
            :key="item.path"
            :to="item.path"
            class="nav-item"
            :class="{ active: isActive(item.path) }"
            :title="collapsed ? item.title : ''"
          >
            <el-icon class="nav-icon"><component :is="item.icon" /></el-icon>
            <span class="nav-text">{{ item.title }}</span>
          </router-link>
        </template>
      </nav>

      <div v-show="navRail.on" class="scroll-rail rail-nav" aria-hidden="true">
        <div class="rail-thumb" :style="{ height: navRail.h + 'px', top: navRail.y + 'px' }"></div>
      </div>

      <div class="side-foot">
        <span class="live"></span>
        <span class="foot-text">服务正常</span>
        <button class="collapse-btn" type="button" :title="collapsed ? '展开侧栏' : '收起侧栏'" @click="toggleSide">
          <el-icon><component :is="collapsed ? 'DArrowRight' : 'DArrowLeft'" /></el-icon>
        </button>
      </div>
    </aside>

    <div class="main">
      <header class="topbar">
        <div class="crumb">
          <span class="crumb-group">{{ route.meta.group || '—' }}</span>
          <el-icon class="crumb-sep"><ArrowRight /></el-icon>
          <span class="crumb-cur">{{ route.meta.title || '' }}</span>
        </div>
        <div class="top-actions">
          <span v-if="meError" class="top-hint">身份信息获取失败，部分功能不可用</span>
          <el-dropdown trigger="click" @command="onCommand">
            <span class="user-chip">
              <el-avatar :size="28" class="user-avatar">{{ initial }}</el-avatar>
              <span class="user-meta">
                <span class="user-name">{{ user.name || user.account || '未登录' }}</span>
                <span class="user-role">{{ user.role_title || user.role || '—' }}</span>
              </span>
              <el-icon class="user-caret"><ArrowDown /></el-icon>
            </span>
            <template #dropdown>
              <el-dropdown-menu>
                <el-dropdown-item disabled>{{ user.dept || '—' }} · {{ user.account || '—' }}</el-dropdown-item>
                <el-dropdown-item command="password" divided>修改口令</el-dropdown-item>
                <el-dropdown-item command="logout" class="is-danger">退出登录</el-dropdown-item>
              </el-dropdown-menu>
            </template>
          </el-dropdown>
        </div>
      </header>
      <main class="content" ref="contentEl" @scroll.passive="refreshRails">
        <router-view />
      </main>

      <div v-show="contentRail.on" class="scroll-rail rail-content" aria-hidden="true">
        <div class="rail-thumb" :style="{ height: contentRail.h + 'px', top: contentRail.y + 'px' }"></div>
      </div>
    </div>
  </div>
</template>

<script setup>
import { computed, nextTick, onBeforeUnmount, onMounted, reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { ArrowDown, ArrowRight } from '@element-plus/icons-vue'
import { useSession } from '@/stores/session'

const route = useRoute()
const router = useRouter()
const session = useSession()

const isPlain = computed(() => route.meta.layout === 'plain')
const user = computed(() => session.user || {})
const initial = computed(() => String(user.value.name || user.value.account || '数').slice(0, 1))
const meError = computed(() => !!session.lastError && !!session.token && !session.user)

const SIDE_KEY = 'dfc.side.collapsed'
const collapsed = ref(false)

function readCollapsed() {
  try {
    collapsed.value = window.localStorage.getItem(SIDE_KEY) === '1'
  } catch {
    collapsed.value = false
  }
}

function toggleSide() {
  collapsed.value = !collapsed.value
  try {
    window.localStorage.setItem(SIDE_KEY, collapsed.value ? '1' : '0')
  } catch {
    /* 隐私模式下写不进去也不影响使用 */
  }
}

/**
 * 侧栏分组（与 `router/index.js` 的 `meta.group` 必须逐项一致：
 * 顶栏面包屑的「分组」取自路由 meta，侧栏取自本表，两处漂移会出现面包屑与侧栏不符。）
 */
const BASE_GROUPS = [
  {
    name: '工作台',
    items: [
      { path: '/overview', title: '全局总览', icon: 'Odometer' },
      { path: '/bus', title: '总线总览', icon: 'DataLine' },
    ],
  },
  {
    name: '数据资产',
    items: [
      { path: '/datasources', title: '数据源管理', icon: 'Coin' },
      { path: '/models', title: '融合建模', icon: 'Share' },
      { path: '/operators', title: '算子库', icon: 'MagicStick' },
      { path: '/lineage', title: '血缘分析', icon: 'Connection' },
      { path: '/resources', title: '数据字典', icon: 'Collection' },
    ],
  },
  {
    name: '运行',
    items: [
      { path: '/flows', title: '流程编排', icon: 'Connection' },
      { path: '/schedule', title: '调度日历', icon: 'Calendar' },
      { path: '/executions', title: '运行监控', icon: 'Monitor' },
    ],
  },
  {
    name: '运维',
    items: [
      { path: '/nodes', title: '节点管理', icon: 'Cpu' },
      { path: '/alerts', title: '告警中心', icon: 'Bell' },
    ],
  },
  {
    name: '系统',
    items: [
      { path: '/workspaces', title: '业务空间', icon: 'OfficeBuilding' },
      { path: '/audits', title: '审计日志', icon: 'Tickets' },
      { path: '/service-logs', title: '系统状态', icon: 'Tickets', needServiceLog: true },
      { path: '/permissions', title: '权限管理', icon: 'Lock' },
      { path: '/settings', title: '系统设置', icon: 'Setting' },
    ],
  },
]

/**
 * 侧栏可见项：系统状态（service_log）按模块布尔显示；某组全空时整组隐藏。
 * 其余分组与 router/index.js 的 meta.group 逐项保持一致。
 */
const groups = computed(() =>
  BASE_GROUPS.map((group) => ({
    ...group,
    items: group.items.filter((item) => !item.needServiceLog || session.canSeeServiceLog),
  })).filter((group) => group.items.length),
)

/**
 * 侧栏高亮：列表页精确匹配；详情页（/models/:id 等）点亮对应的列表项。
 * 特点：只比较首层路径段，避免子路由（/flows/x）导致侧栏全部失焦。
 */
function isActive(path) {
  const cur = route.path || ''
  if (cur === path) return true
  return path !== '/overview' && cur.startsWith(path + '/')
}

onMounted(async () => {
  readCollapsed()
  // 有 token 就恢复一次会话（路由守卫已调过 ensureReady，这里的幂等调用只为刷新身份）
  if (session.token && !session.user) await session.ensureReady()
  // 权限矩阵：GET /permissions（只有 super/auditor 可见范围够，普通账号会 403 →
  // store 置 permStatus='forbidden'、can() 一律 false，不回退任何内置权限表，也不整页报错）
  if (session.token && session.user) session.loadPermissions()
})

/* ------------------------------------------------------- 常显滚动条（自绘）
 * Windows 11 / Chrome 默认的 overlay 滚动条静止时不可见，侧栏与内容区都比视口长时
 * 用户看不到「下面还有内容」。这里隐藏原生滚动条，自绘一条常显细轨，长度/位置随
 * 滚动实时更新，任何系统滚动手势设置下都可见。
 */
const contentEl = ref(null)
const navEl = ref(null)
const contentRail = reactive({ on: false, h: 0, y: 0 })
const navRail = reactive({ on: false, h: 0, y: 0 })

function computeRail(el, state) {
  if (!el) return
  const sh = el.scrollHeight
  const ch = el.clientHeight
  if (sh - ch <= 4) {
    state.on = false
    return
  }
  state.on = true
  const track = Math.max(0, ch - 6)
  state.h = Math.max(28, Math.round((track * ch) / sh))
  const maxY = Math.max(0, track - state.h)
  state.y = 3 + Math.round(maxY * (el.scrollTop / (sh - ch)))
}

function refreshRails() {
  computeRail(contentEl.value, contentRail)
  computeRail(navEl.value, navRail)
}

let railTimer = 0
function scheduleRails() {
  window.clearTimeout(railTimer)
  railTimer = window.setTimeout(refreshRails, 60)
}

onMounted(() => {
  refreshRails()
  window.addEventListener('resize', scheduleRails)
  if (contentEl.value) {
    new MutationObserver(scheduleRails).observe(contentEl.value, { childList: true, subtree: true })
  }
  if (navEl.value) {
    new MutationObserver(scheduleRails).observe(navEl.value, { childList: true, subtree: true })
  }
})

onBeforeUnmount(() => {
  window.removeEventListener('resize', scheduleRails)
  window.clearTimeout(railTimer)
})

watch(() => route.fullPath, () => nextTick().then(scheduleRails))

async function onCommand(cmd) {
  if (cmd === 'password') {
    router.push('/password')
    return
  }
  if (cmd === 'logout') {
    try {
      await session.logout()
    } catch (e) {
      // 契约 §9.7：退出接口失败也必须清本地态并回登录页
      session.reset?.()
    }
    ElMessage.success('已退出登录')
    try {
      await router.replace('/login')
    } catch (e) {
      /* 守卫异常不拦住退出：下面兜底整页跳转 */
    }
    // 兜底：仍在业务页（极旧 bundle 或守卫拦截）就整页跳登录
    if (router.currentRoute.value.path !== '/login') window.location.replace('/login')
  }
}
</script>

<style scoped>
.shell {
  display: flex;
  min-height: 100vh;
  background: var(--dfc-bg);
}

/* ------------------------------------------------------------------ 侧栏 */

.side {
  position: sticky;
  top: 0;
  align-self: flex-start;
  height: 100vh;
  width: var(--dfc-side-w);
  flex-shrink: 0;
  background: linear-gradient(180deg, var(--dfc-sidebar) 0%, var(--dfc-sidebar-2) 100%);
  color: var(--dfc-sidebar-text);
  display: flex;
  flex-direction: column;
  border-right: 1px solid #0a1220;
  transition: width 0.18s ease;
  overflow: hidden;
}

.brand {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 18px 16px 14px;
  min-height: 66px;
}

.mark {
  width: 34px;
  height: 34px;
  flex-shrink: 0;
  border-radius: 10px;
  background: linear-gradient(135deg, #38bdf8 0%, #2563eb 100%);
  color: #fff;
  font-weight: 700;
  font-size: 17px;
  display: flex;
  align-items: center;
  justify-content: center;
  box-shadow: 0 4px 14px rgba(37, 99, 235, 0.4);
}

.brand-text { min-width: 0; }

.brand-name {
  color: #f1f5f9;
  font-weight: 650;
  font-size: 14px;
  letter-spacing: 0.3px;
  white-space: nowrap;
}

.brand-sub {
  color: var(--dfc-sidebar-text-2);
  font-size: 10px;
  letter-spacing: 0.7px;
  text-transform: uppercase;
  margin-top: 1px;
  white-space: nowrap;
}

.nav {
  flex: 1;
  min-height: 0;
  overflow-y: auto;
  overflow-x: hidden;
  /* 右侧留出 18px 给常显滚动条，导航项背景色不会压到轨道上 */
  padding: 4px 18px 16px 10px;
  /* 原生滚动条隐藏，改用下方自绘的常显细轨（overlay 滚动条静止时看不见） */
  scrollbar-width: none;
}

.nav::-webkit-scrollbar { width: 0; height: 0; }

.nav-group {
  color: var(--dfc-sidebar-text-2);
  font-size: 10.5px;
  letter-spacing: 1.1px;
  font-weight: 600;
  padding: 14px 8px 6px;
  white-space: nowrap;
}

.nav-item {
  display: flex;
  align-items: center;
  gap: 10px;
  height: 36px;
  padding: 0 10px;
  margin-bottom: 2px;
  border-radius: var(--dfc-radius-sm);
  color: var(--dfc-sidebar-text);
  text-decoration: none;
  font-size: 13px;
  position: relative;
  transition: background 0.15s ease, color 0.15s ease;
  white-space: nowrap;
}

.nav-item:hover {
  background: rgba(148, 163, 184, 0.12);
  color: #e8eefb;
}

.nav-item.active {
  background: linear-gradient(90deg, rgba(56, 189, 248, 0.18) 0%, rgba(37, 99, 235, 0.14) 100%);
  color: #ffffff;
  font-weight: 600;
}

.nav-item.active::before {
  content: '';
  position: absolute;
  left: -10px;
  top: 9px;
  bottom: 9px;
  width: 3px;
  border-radius: 0 3px 3px 0;
  background: var(--dfc-cyan);
}

.nav-icon {
  width: 16px;
  height: 16px;
  flex-shrink: 0;
  opacity: 0.92;
}

.nav-text { min-width: 0; overflow: hidden; text-overflow: ellipsis; }

.side-foot {
  padding: 10px 14px;
  border-top: 1px solid rgba(148, 163, 184, 0.14);
  color: var(--dfc-sidebar-text-2);
  font-size: 11.5px;
  display: flex;
  align-items: center;
  gap: 8px;
  min-height: 48px;
}

.live {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  background: #22c55e;
  box-shadow: 0 0 0 3px rgba(34, 197, 94, 0.18);
  flex-shrink: 0;
}

.foot-text { white-space: nowrap; overflow: hidden; }

.collapse-btn {
  margin-left: auto;
  width: 26px;
  height: 26px;
  flex-shrink: 0;
  border-radius: var(--dfc-radius-xs);
  border: 1px solid rgba(148, 163, 184, 0.22);
  background: transparent;
  color: var(--dfc-sidebar-text);
  cursor: pointer;
  display: flex;
  align-items: center;
  justify-content: center;
  font-size: 12px;
  padding: 0;
  transition: background 0.15s ease, color 0.15s ease;
}

.collapse-btn:hover { background: rgba(148, 163, 184, 0.16); color: #fff; }

/* 折叠态：只留图标，文字与分组标题隐藏（提示交给 title 属性） */
.side-collapsed .side { width: var(--dfc-side-w-sm); }
.side-collapsed .brand-text,
.side-collapsed .nav-group,
.side-collapsed .nav-text,
.side-collapsed .foot-text { display: none; }
.side-collapsed .brand { padding: 18px 0 14px; justify-content: center; }
.side-collapsed .nav { padding: 4px 8px 16px; }
.side-collapsed .nav-item { justify-content: center; padding: 0; }
.side-collapsed .nav-item.active::before { left: -8px; }
.side-collapsed .side-foot { justify-content: center; padding: 10px 0; }
.side-collapsed .collapse-btn { margin-left: 0; }
.side-collapsed .live { display: none; }

/* ------------------------------------------------------------------ 顶栏 */

.main {
  position: relative;
  flex: 1 1 auto;
  min-height: 100vh;
  display: flex;
  flex-direction: column;
  min-width: 0;
}

.topbar {
  position: sticky;
  top: 0;
  height: 54px;
  flex-shrink: 0;
  background: rgba(255, 255, 255, 0.92);
  backdrop-filter: saturate(160%) blur(6px);
  border-bottom: 1px solid var(--dfc-line);
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 16px;
  padding: 0 24px;
  z-index: 10;
}

.crumb {
  font-size: 13px;
  display: flex;
  align-items: center;
  gap: 8px;
  min-width: 0;
}

.crumb-group { color: var(--dfc-text-3); white-space: nowrap; }

.crumb-sep { font-size: 11px; color: #cbd5e1; }

.crumb-cur {
  color: var(--dfc-text);
  font-weight: 600;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.top-actions {
  display: flex;
  align-items: center;
  gap: 12px;
  min-width: 0;
}

.top-hint {
  color: var(--dfc-warn);
  font-size: 12px;
  white-space: nowrap;
}

.user-chip {
  display: flex;
  align-items: center;
  gap: 8px;
  cursor: pointer;
  padding: 3px 8px 3px 3px;
  border-radius: 999px;
  border: 1px solid transparent;
  outline: none;
  transition: background 0.15s ease, border-color 0.15s ease;
}

.user-chip:hover { border-color: var(--dfc-line); background: var(--dfc-surface-2); }

.user-avatar {
  background: linear-gradient(135deg, #2563eb, #38bdf8);
  font-size: 12px;
  font-weight: 600;
  color: #fff;
  flex-shrink: 0;
}

.user-meta { display: flex; flex-direction: column; line-height: 1.25; min-width: 0; }

.user-name {
  font-size: 12.5px;
  color: var(--dfc-text);
  font-weight: 600;
  white-space: nowrap;
}

.user-role { font-size: 10.5px; color: var(--dfc-text-3); white-space: nowrap; }

.user-caret { font-size: 12px; color: var(--dfc-text-3); }

.content {
  flex: 1 0 auto;
  overflow: visible;
  background: var(--dfc-bg);
  scrollbar-width: none;
}

.content::-webkit-scrollbar { width: 0; height: 0; }

/* 自绘常显滚动条：浅色内容区 / 深色侧栏两种色调 */
.scroll-rail {
  position: absolute;
  width: 9px;
  border-radius: 5px;
  background: rgba(148, 163, 184, 0.16);
  pointer-events: none;
  z-index: 30;
}

.rail-nav {
  top: 72px;
  right: 3px;
  bottom: 54px;
  background: rgba(255, 255, 255, 0.07);
}

.rail-content {
  top: 60px;
  right: 3px;
  bottom: 4px;
}

.rail-thumb {
  position: absolute;
  left: 1px;
  right: 1px;
  border-radius: 4px;
  background: #94a3b8;
}

.rail-nav .rail-thumb {
  background: #cbd5e1;
  opacity: 0.62;
}

@media (max-width: 1024px) {
  .side { width: var(--dfc-side-w-sm); }
  .brand-text, .nav-group, .nav-text, .foot-text, .live { display: none; }
  .brand { justify-content: center; padding: 18px 0 14px; }
  .nav { padding: 4px 8px 16px; }
  .nav-item { justify-content: center; padding: 0; }
  .topbar { padding: 0 16px; }
  .user-meta { display: none; }
}
</style>
