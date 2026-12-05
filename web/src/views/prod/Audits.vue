<template>
  <div class="page audit-page">
    <header class="page-head">
      <div class="head-copy">
        <h1 class="page-title">审计日志</h1>
        <p class="head-sub">
          只读的安全记录：追加写入，不支持改写或删除。字段缺失时按缺失展示，不做猜测补全。
        </p>
      </div>
      <div class="head-actions">
        <span class="head-meta">只读</span>
        <el-button :loading="loading" @click="load">刷新</el-button>
      </div>
    </header>

    <AuditFilterBar
      v-model="filters"
      :actions="actionOptions"
      :loading="loading"
      @submit="applyFilters"
      @reset="resetFilters"
    />

    <ErrorAlert v-if="error" :error="error" title="审计日志加载失败" retryable @retry="load" />

    <section class="table-card">
      <header class="table-head">
        <div class="table-counts">
          <strong class="dfc-num">{{ totalText }}</strong>
          <span class="muted">条记录</span>
          <span v-if="rows.length" class="muted dfc-num">
            · 本页 {{ rangeText }}
          </span>
        </div>
        <span class="muted">request_id 即响应头 X-Trace-ID，为空表示该操作没有记录链路编号</span>
      </header>

      <el-table
        v-loading="loading"
        :data="rows"
        class="audit-table"
        row-key="id"
        :empty-text="emptyText"
        @row-click="openDetail"
      >
        <el-table-column label="时间" width="176">
          <template #default="{ row }">
            <span class="cell-main dfc-num">{{ row.ts || '—' }}</span>
          </template>
        </el-table-column>

        <el-table-column label="操作" min-width="150">
          <template #default="{ row }">
            <div class="cell-stack">
              <span class="cell-main" :title="row.action">{{ row.action || '—' }}</span>
              <span class="cell-sub mono" :title="row.target_kind">{{ row.target_kind || '—' }}</span>
            </div>
          </template>
        </el-table-column>

        <el-table-column label="目标" min-width="220">
          <template #default="{ row }">
            <span class="cell-main mono" :title="row.target">{{ row.target || '—' }}</span>
          </template>
        </el-table-column>

        <el-table-column label="操作者" min-width="190">
          <template #default="{ row }">
            <div class="cell-stack">
              <span class="cell-main" :title="row.user">{{ row.user || '—' }}</span>
              <span class="cell-sub">
                {{ row.account || '—' }}<template v-if="roleText(row)"> · {{ roleText(row) }}</template>
              </span>
            </div>
          </template>
        </el-table-column>

        <el-table-column label="结果" width="104">
          <template #default="{ row }">
            <AuditBadge :value="row.result" :label="row.result_label" />
          </template>
        </el-table-column>

        <el-table-column label="来源 IP" width="136">
          <template #default="{ row }">
            <span class="cell-main mono">{{ row.ip || '—' }}</span>
          </template>
        </el-table-column>

        <el-table-column label="request_id" width="168">
          <template #default="{ row }">
            <span class="cell-main mono" :title="row.trace_id || ''">{{ shortTrace(row.trace_id) }}</span>
          </template>
        </el-table-column>

        <el-table-column label="操作" width="92" :fixed="narrow ? false : 'right'">
          <template #default="{ row }">
            <el-button text size="small" @click.stop="openDetail(row)">详情</el-button>
          </template>
        </el-table-column>
      </el-table>

      <footer class="table-foot">
        <span class="muted">审计为安全只读，无导出端点被前端调用；行点击或「详情」查看请求 / 响应摘要与关联对象。</span>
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

    <AuditDetailDrawer v-model="drawerOpen" :row="detail" />
  </div>
</template>

<script setup>
import { computed, onMounted, onUnmounted, ref } from 'vue'
import { api } from '@/api/client'
import { compactQuery, errInfo, pageOf } from '@/utils/prod'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import AuditFilterBar from '@/components/AuditFilterBar.vue'
import AuditBadge from '@/components/AuditBadge.vue'
import AuditDetailDrawer from '@/components/AuditDetailDrawer.vue'


const EMPTY_FILTERS = () => ({ keyword: '', action: '', from: '', to: '' })

const loading = ref(false)
const error = ref(null)
const rows = ref([])
const total = ref(0)
const page = ref(1)
const size = ref(50)
const filters = ref(EMPTY_FILTERS())
const seenActions = ref([])

const drawerOpen = ref(false)
const detail = ref(null)

const totalText = computed(() => (Number.isFinite(total.value) ? total.value.toLocaleString('zh-CN') : '—'))

const rangeText = computed(() => {
  if (!rows.value.length) return ''
  const first = (page.value - 1) * size.value + 1
  const last = first + rows.value.length - 1
  return `${first}–${last}`
})

const hasFilter = computed(() => Boolean(filters.value.keyword.trim() || filters.value.action || filters.value.from || filters.value.to))

const emptyText = computed(() => (hasFilter.value ? '没有符合筛选条件的审计记录' : '当前没有审计记录'))

// 操作过滤是服务端等值匹配：下拉项只用「当前会话已见过的动作」，
// 既不给用户一个猜不中的清单，也不伪造不存在的动作名。
const actionOptions = computed(() => {
  const fromRows = rows.value.map((row) => row.action).filter(Boolean)
  const merged = new Set([...seenActions.value, ...fromRows])
  return Array.from(merged).sort((a, b) => a.localeCompare(b, 'zh-Hans-CN'))
})

function roleText(row) {
  return row.role_title || row.role || ''
}

function shortTrace(trace) {
  if (!trace) return '—'
  return trace.length > 20 ? `${trace.slice(0, 8)}…${trace.slice(-6)}` : trace
}

async function load() {
  loading.value = true
  error.value = null
  try {
    const query = compactQuery({ ...filters.value, page: page.value, size: size.value })
    const data = await api.get('/audits', { query })
    const parsed = pageOf(data, size.value)
    rows.value = parsed.items
    total.value = parsed.total
    for (const row of parsed.items) {
      if (row.action && !seenActions.value.includes(row.action)) seenActions.value.push(row.action)
    }
    if (page.value > 1 && parsed.items.length === 0) {
      page.value = 1
      await load()
    }
  } catch (e) {
    error.value = errInfo(e)
    rows.value = []
    total.value = 0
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
  page.value = 1
  load()
}

function onSizeChange() {
  page.value = 1
  load()
}

function openDetail(row) {
  if (!row) return
  detail.value = row
  drawerOpen.value = true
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
.audit-page {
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
  max-width: 720px;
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
  padding: 1px 8px;
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius-xs);
  background: var(--dfc-surface-2);
  font-size: 12px;
  line-height: 18px;
  color: var(--dfc-text-3);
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
.audit-table {
  width: 100%;
}
.audit-table :deep(.el-table__row) {
  cursor: pointer;
}
.audit-table :deep(.el-table th.el-table__cell) {
  background: var(--dfc-surface-2);
  color: var(--dfc-text-3);
  font-size: 12px;
  font-weight: 600;
}
.audit-table :deep(.el-table td.el-table__cell) {
  padding: 8px 0;
}
.cell-stack {
  display: flex;
  flex-direction: column;
  gap: 2px;
  min-width: 0;
}
.cell-main {
  display: block;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  font-size: 13px;
  color: var(--dfc-text);
  font-variant-numeric: tabular-nums;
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
</style>
