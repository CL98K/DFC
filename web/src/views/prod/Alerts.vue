<template>
  <div class="page alert-page">
    <header class="page-head">
      <div class="head-copy">
        <h1 class="page-title">告警中心</h1>
        <p class="head-sub">
          状态（待确认 / 已确认）与条件状态（持续中 / 已恢复）是两个维度：
          已恢复不代表已确认，已确认也不代表条件消失。
        </p>
      </div>
      <div class="head-actions">
        <span class="head-meta">范围版本 #{{ scopeRevision ?? '—' }}</span>
        <el-button :loading="loading" @click="load">刷新</el-button>
      </div>
    </header>

    <AlertKpiCards :counts="counts" :filter="filters" :loading="loading" @pick="pick" />

    <AlertFilterBar
      v-model="filters"
      v-model:localKeyword="pageKeyword"
      :loading="loading"
      @submit="applyFilters"
      @reset="resetFilters"
    />

    <ErrorAlert
      v-if="error"
      :error="error"
      title="告警列表加载失败"
      retryable
      @retry="load"
    />

    <section class="table-card">
      <header class="table-head">
        <div class="table-counts">
          <strong class="dfc-num">{{ totalText }}</strong>
          <span class="muted">条匹配</span>
          <span v-if="pageKeyword.trim()" class="muted">
            · 本页命中 {{ visibleRows.length }}/{{ rows.length }}
          </span>
        </div>
        <span class="muted">统计口径：counts 只受空间 / 目标 / 时间范围影响，不受状态与严重度筛选影响</span>
      </header>

      <el-table
        v-loading="loading"
        :data="visibleRows"
        class="alert-table"
        row-key="id"
        :empty-text="emptyText"
        @row-click="openDetail"
      >
        <el-table-column label="严重度" width="96">
          <template #default="{ row }">
            <AlertBadge kind="severity" :value="row.severity" />
          </template>
        </el-table-column>

        <el-table-column label="规则 / 组件" min-width="260">
          <template #default="{ row }">
            <div class="cell-stack">
              <span class="cell-main" :title="row.title">{{ row.title || '（无标题）' }}</span>
              <span class="cell-sub mono" :title="row.type">{{ row.type || '—' }}</span>
            </div>
          </template>
        </el-table-column>

        <el-table-column label="目标" min-width="210">
          <template #default="{ row }">
            <div class="cell-stack">
              <span class="cell-main mono" :title="row.resource_id">{{ row.resource_id || '—' }}</span>
              <span class="cell-sub">{{ spaceText(row) }}<template v-if="row.component"> · {{ row.component }}</template></span>
            </div>
          </template>
        </el-table-column>

        <el-table-column label="条件状态" width="104">
          <template #default="{ row }">
            <AlertBadge
              kind="condition"
              :value="row.condition_state"
              :hint="row.condition_state === 'resolved' ? `恢复于 ${fullTime(row.resolved_at)}` : '条件仍在持续'"
            />
          </template>
        </el-table-column>

        <el-table-column label="确认状态" width="104">
          <template #default="{ row }">
            <AlertBadge kind="status" :value="row.status" />
          </template>
        </el-table-column>

        <el-table-column label="最后观测" width="176">
          <template #default="{ row }">
            <div class="cell-stack">
              <span class="cell-main dfc-num">{{ fullTime(row.last_seen_at) }}</span>
              <span class="cell-sub dfc-num">首见 {{ fullTime(row.occurred_at) }}</span>
            </div>
          </template>
        </el-table-column>

        <el-table-column label="确认" min-width="150">
          <template #default="{ row }">
            <div v-if="row.ack && row.ack.at" class="cell-stack">
              <span class="cell-main">{{ row.ack.by || '—' }}</span>
              <span class="cell-sub dfc-num">{{ fullTime(row.ack.at) }}</span>
            </div>
            <span v-else class="cell-sub">未确认</span>
          </template>
        </el-table-column>

        <el-table-column label="操作" width="140" :fixed="narrow ? false : 'right'">
          <template #default="{ row }">
            <div class="row-actions">
              <el-button text size="small" @click.stop="openDetail(row)">详情</el-button>
              <el-button
                v-if="row.status === 'open'"
                text
                size="small"
                type="primary"
                :disabled="!canAckRow(row)"
                :title="ackBlockedReason(row)"
                @click.stop="confirmAck(row)"
              >
                确认
              </el-button>
            </div>
          </template>
        </el-table-column>
      </el-table>

      <footer class="table-foot">
        <span class="muted">时间均为本地时区；「最后观测」用于判断 stale，早于当前时间很久说明产生方可能已停止上报。</span>
        <div class="pager">
          <el-pagination
            v-model:current-page="page"
            v-model:page-size="size"
            :total="total"
            :page-sizes="[20, 50, 100]"
            :layout="pagerLayout"
            :pager-count="pagerCount"
            background
            @current-change="load"
            @size-change="onSizeChange"
          />
        </div>
      </footer>
    </section>

    <AlertDetailDrawer
      v-model="drawerOpen"
      :alert="detail"
      :loading="detailLoading"
      :can-ack="canAck"
      :ack-reason="detailBlockedReason"
      :busy="ackBusy"
      @ack="confirmAck"
    />
  </div>
</template>

<script setup>
import { computed, onMounted, onUnmounted, ref } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { api } from '@/api/client'
import { compactQuery, errInfo, pageOf } from '@/utils/prod'
import { fullTime } from '@/utils/format'
import { useSession } from '@/stores/session'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import AlertKpiCards from '@/components/AlertKpiCards.vue'
import AlertFilterBar from '@/components/AlertFilterBar.vue'
import AlertBadge from '@/components/AlertBadge.vue'
import AlertDetailDrawer from '@/components/AlertDetailDrawer.vue'

const session = useSession()

const EMPTY_FILTERS = () => ({
  scope: '',
  workspace_id: '',
  node_id: '',
  execution_id: '',
  status: '',
  condition_state: '',
  severity: '',
  from: '',
  to: '',
})

const loading = ref(false)
const error = ref(null)
const rows = ref([])
const total = ref(0)
const page = ref(1)
const size = ref(20)
const counts = ref(null)
const scopeRevision = ref(null)
const filters = ref(EMPTY_FILTERS())
const pageKeyword = ref('')

const drawerOpen = ref(false)
const detail = ref(null)
const detailLoading = ref(false)
const ackBusy = ref(false)

const totalText = computed(() => (Number.isFinite(total.value) ? total.value.toLocaleString('zh-CN') : '—'))

const hasFilter = computed(() => {
  const f = filters.value
  return Boolean(f.scope || f.workspace_id || f.node_id || f.execution_id || f.status || f.condition_state || f.severity || f.from || f.to)
})

const visibleRows = computed(() => {
  const kw = pageKeyword.value.trim().toLowerCase()
  if (!kw) return rows.value
  return rows.value.filter((row) => {
    const hay = [row.title, row.type, row.component, row.resource_id, row.safe_message, row.resolution_reason]
      .filter(Boolean)
      .join(' ')
      .toLowerCase()
    return hay.includes(kw)
  })
})

const emptyText = computed(() => (hasFilter.value ? '没有符合筛选条件的告警' : '当前范围内没有告警'))

function spaceText(row) {
  if (row.scope === 'platform') return '平台'
  if (row.scope === 'workspace') return row.workspace_id || '工作空间'
  return row.scope || '—'
}

async function load() {
  loading.value = true
  error.value = null
  try {
    const query = compactQuery({ ...filters.value, page: page.value, size: size.value })
    const data = await api.get('/alerts', { query })
    const parsed = pageOf(data, size.value)
    rows.value = parsed.items
    total.value = parsed.total
    counts.value = data?.counts ?? null
    scopeRevision.value = data?.scope_revision ?? null
    if (parsed.page > 1 && parsed.items.length === 0) {
      page.value = 1
      await load()
    }
  } catch (e) {
    error.value = errInfo(e)
    rows.value = []
    total.value = 0
    counts.value = null
    scopeRevision.value = null
  } finally {
    loading.value = false
  }
}

function applyFilters() {
  page.value = 1
  load()
}

function resetFilters() {
  filters.value = EMPTY_FILTERS()
  pageKeyword.value = ''
  page.value = 1
  load()
}

function onSizeChange() {
  page.value = 1
  load()
}

// KPI / 严重度点选：同一维度再次点击即取消，避免用户被自己锁死在某个筛选里。
function pick(patch) {
  const next = { ...filters.value }
  for (const [key, value] of Object.entries(patch)) {
    next[key] = next[key] === value ? '' : value
  }
  filters.value = next
  page.value = 1
  load()
}

function ackBlockedReason(row) {
  if (!row) return '当前账号无确认权限'
  if (!session.can('execution.control', 'maintenance')) return '需要运行时监控的处置权限'
  if (row.scope === 'platform' && !session.isSuper) return '平台告警仅超级管理员可确认'
  return ''
}
function canAckRow(row) {
  return !ackBlockedReason(row)
}
const canAck = computed(() => Boolean(detail.value) && canAckRow(detail.value))
const detailBlockedReason = computed(() => (detail.value ? ackBlockedReason(detail.value) : ''))

async function openDetail(row) {
  if (!row) return
  detail.value = row
  drawerOpen.value = true
  detailLoading.value = true
  try {
    const fresh = await api.get(`/alerts/${encodeURIComponent(row.id)}`)
    if (fresh && fresh.id) detail.value = fresh
  } catch {
    // 详情接口失败时保留列表快照，抽屉仍可读
  } finally {
    detailLoading.value = false
  }
}

async function confirmAck(row) {
  if (!row || !canAckRow(row)) return
  const reason = ackBlockedReason(row)
  if (reason) {
    ElMessage.warning(reason)
    return
  }
  try {
    await ElMessageBox.confirm(
      `确认告警「${row.title || row.id}」？确认只记录知悉，不代表条件已恢复或关闭。`,
      '确认告警',
      { confirmButtonText: '确认', cancelButtonText: '取消', type: 'warning' },
    )
  } catch {
    return
  }
  ackBusy.value = true
  try {
    await api.action(`/alerts/${encodeURIComponent(row.id)}/ack`, { expected_revision: row.revision })
    ElMessage.success('已确认')
    drawerOpen.value = false
    await load()
  } catch (e) {
    const info = errInfo(e)
    if (String(info?.message || '').includes('version_conflict')) {
      ElMessage.warning('该告警已被他人更新，已刷新列表')
      await load()
    } else {
      ElMessage.error(info?.message || '确认失败')
    }
  } finally {
    ackBusy.value = false
  }
}

onMounted(load)

// 窄屏（<720px）分页收窄为 prev/pager/next，否则 el-pagination 会撑出横向溢出。
const narrow = ref(false)
let mql = null
function syncNarrow(event) {
  narrow.value = event.matches
}
const pagerLayout = computed(() =>
  narrow.value ? 'prev, pager, next' : 'total, sizes, prev, pager, next, jumper',
)
const pagerCount = computed(() => (narrow.value ? 3 : 7))
onMounted(() => {
  mql = window.matchMedia('(max-width: 720px)')
  narrow.value = mql.matches
  mql.addEventListener('change', syncNarrow)
})
onUnmounted(() => {
  if (mql) mql.removeEventListener('change', syncNarrow)
})
</script>

<style scoped>
.alert-page {
  display: flex;
  flex-direction: column;
}
.page-head {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: var(--dfc-gap);
  margin-bottom: var(--dfc-gap);
  flex-wrap: wrap;
}
.head-copy {
  max-width: 780px;
}
.head-sub {
  margin: 0;
  font-size: 13px;
  line-height: 20px;
  color: var(--dfc-text-2);
}
.head-actions {
  display: flex;
  align-items: center;
  gap: var(--dfc-gap-sm);
}
.head-meta {
  font-size: 12px;
  color: var(--dfc-text-3);
  font-variant-numeric: tabular-nums;
}
.table-card {
  display: flex;
  flex-direction: column;
  background: var(--dfc-surface);
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius);
  box-shadow: var(--dfc-shadow-1);
  overflow: hidden;
}
.table-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: var(--dfc-gap-sm);
  padding: 12px 16px;
  border-bottom: 1px solid var(--dfc-line);
  flex-wrap: wrap;
}
.table-counts {
  display: flex;
  align-items: baseline;
  gap: 6px;
  font-size: 13px;
  color: var(--dfc-text-2);
}
.table-counts strong {
  font-size: 16px;
  color: var(--dfc-text);
}
.muted {
  font-size: 12px;
  color: var(--dfc-text-3);
}
.alert-table {
  width: 100%;
}
.alert-table :deep(.el-table__row) {
  cursor: pointer;
}
.cell-stack {
  display: flex;
  flex-direction: column;
  gap: 2px;
  min-width: 0;
}
.cell-main {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  font-size: 13px;
  color: var(--dfc-text);
}
.cell-sub {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  font-size: 11.5px;
  color: var(--dfc-text-3);
}
.mono {
  font-family: 'JetBrains Mono', ui-monospace, SFMono-Regular, Menlo, monospace;
}
.row-actions {
  display: flex;
  align-items: center;
  gap: 2px;
  white-space: nowrap;
}
.table-foot {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: var(--dfc-gap);
  padding: 12px 16px;
  border-top: 1px solid var(--dfc-line);
  flex-wrap: wrap;
}
.pager {
  flex: 0 1 auto;
  min-width: 0;
  max-width: 100%;
  overflow-x: auto;
}
/* el-table 的表格体在组件内部：只在本页内调整表头底色与行内留白。 */
.alert-page :deep(.el-table th.el-table__cell) {
  background: var(--dfc-surface-2);
  color: var(--dfc-text-3);
  font-size: 12px;
  font-weight: 600;
}
.alert-page :deep(.el-table td.el-table__cell) {
  padding: 8px 0;
}
</style>
