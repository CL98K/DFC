<template>
  <div class="page audit-page">
    <header class="page-head">
      <div class="head-copy">
        <h1 class="page-title">审计日志</h1>
        <p class="head-sub">
          记录每一次关键操作的责任人与结果，便于回溯经过。
        </p>
      </div>
      <div class="head-actions">
        <span class="head-meta">只读</span>
      </div>
    </header>

    <ErrorAlert v-if="error" :error="error" title="审计日志加载失败" retryable @retry="refreshAll" />

    <!-- ── ① 统计面板：4 个 KPI 卡，横向 grid，不带图表 ───────────────────── -->
    <div class="stat-grid cols-4 stat-card">
      <div class="stat">
        <div class="stat-icon"><el-icon><Tickets /></el-icon></div>
        <div class="stat-label">审计总量</div>
        <div class="stat-value">{{ fmtNum(summary.total) }}</div>
        <div class="stat-foot">当前筛选范围内的记录数</div>
      </div>
      <div class="stat">
        <div class="stat-icon ok"><el-icon><CircleCheck /></el-icon></div>
        <div class="stat-label">成功</div>
        <div class="stat-value ok">{{ fmtNum(summary.success) }}</div>
        <div class="stat-foot">{{ pctText(summary.success, summary.total) }}</div>
      </div>
      <div class="stat">
        <div class="stat-icon danger"><el-icon><CircleClose /></el-icon></div>
        <div class="stat-label">失败</div>
        <div class="stat-value danger">{{ fmtNum(summary.fail) }}</div>
        <div class="stat-foot">{{ pctText(summary.fail, summary.total) }}（含拒绝 denied）</div>
      </div>
      <div class="stat">
        <div class="stat-icon"><el-icon><User /></el-icon></div>
        <div class="stat-label">涉及账号</div>
        <div class="stat-value">{{ fmtNum(summary.distinct_accounts) }}</div>
        <div class="stat-foot">去重后的操作者数</div>
      </div>
    </div>

    <!-- ── ② 趋势面板：只保留柱状图（蓝色系），点柱下钻；不含任何 TOP 榜单 ───── -->
    <section class="trend-card">
      <header class="trend-head">
        <div class="trend-title">
          <h2 class="section-title">近 24 小时趋势</h2>
        </div>
        <div class="trend-actions">
          <span class="lg"><i class="sw sw-ok" />成功</span>
          <span class="lg"><i class="sw sw-fail" />失败</span>
          <span v-if="stats && stats.coarsened" class="head-meta">已按更粗粒度聚合（超过 400 个时间桶）</span>
          <el-button v-if="drilled" text size="small" @click="clearDrill">清除下钻</el-button>
        </div>
      </header>

      <ErrorAlert
        v-if="statsError"
        :error="statsError"
        title="审计统计加载失败"
        retryable
        @retry="refreshAll"
      />

      <div v-loading="statsLoading" class="trend-body">
        <div v-if="buckets.length" class="bars" role="group" :aria-label="`按${granularityText}聚合的审计条数`">
          <el-tooltip
            v-for="(b, i) in buckets"
            :key="b.start"
            :content="barCount(b)"
            placement="top"
            :show-after="80"
            :hide-after="0"
          >
            <button
              type="button"
              class="bar-col"
              :class="{ 'is-active': isActive(b), 'is-empty': !b.count }"
              :aria-label="barCount(b)"
              :aria-pressed="isActive(b) ? 'true' : 'false'"
              @click="toggleDrill(b)"
            >
              <span class="bar-track">
                <span class="bar-seg seg-ok" :style="{ height: barPct(b.success) }" />
                <span class="bar-seg seg-fail" :style="{ height: barPct(b.fail) }" />
              </span>
              <span class="bar-axis num">{{ axisLabel(b, i) }}</span>
            </button>
          </el-tooltip>
        </div>
        <p v-else class="chart-empty muted">
          {{ statsLoading ? '统计加载中…' : '该时间范围内没有审计记录' }}
        </p>
        <p class="trend-hint muted">点击柱子把范围收窄到该时间桶；再点一次恢复</p>
      </div>
    </section>

    <!-- ── 日志表：三段联动的最后一段；筛选收进列表卡工具条，不再单独占一张卡 ── -->
    <section class="table-card">
      <header class="table-head">
        <div class="table-title">
          <h2 class="section-title">日志明细</h2>
          <span class="muted">request_id 即响应头 X-Trace-ID，为空表示该操作没有记录链路编号</span>
        </div>
        <div class="table-counts">
          <strong class="num">{{ totalText }}</strong>
          <span class="muted">条记录</span>
          <span v-if="rows.length" class="muted num">
            · 本页 {{ rangeText }}
          </span>
          <el-button size="small" :loading="loadingAny" @click="refreshAll()">刷新</el-button>
        </div>
      </header>

      <AuditFilterBar
        v-model="filters"
        :actions="actionOptions"
        :loading="loadingAny"
        :drilled="drilled"
        @submit="applyFilters"
        @reset="resetFilters"
        @clear-drill="clearDrill"
      />

      <el-table
        v-loading="listLoading"
        :data="rows"
        size="small"
        class="dfc-list-table audit-table"
        row-key="id"
        :empty-text="emptyText"
        @row-click="openDetail"
      >
        <el-table-column label="时间" width="176">
          <template #default="{ row }">
            <span class="cell-main mono nowrap">{{ row.ts || '—' }}</span>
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

        <el-table-column label="操作" align="left" width="92" :fixed="narrow ? false : 'right'" class-name="col-ops">
          <template #default="{ row }">
            <div class="row-actions">
              <el-button link type="primary" size="small" @click.stop="openDetail(row)">详情</el-button>
            </div>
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
            @current-change="onPageChange"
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
import { CircleCheck, CircleClose, Tickets, User } from '@element-plus/icons-vue'
import { api } from '@/api/client'
import { arrayOf, compactQuery, errInfo, pageOf } from '@/utils/prod'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import AuditFilterBar from '@/components/AuditFilterBar.vue'
import AuditBadge from '@/components/AuditBadge.vue'
import AuditDetailDrawer from '@/components/AuditDetailDrawer.vue'

// 快捷区间的毫秒数；'custom' 走日期控件，'drill' 由柱子点击临时给出（不入 filters）。
const PRESET_MS = { '1h': 3600e3, '24h': 86400e3, '7d': 7 * 86400e3, '30d': 30 * 86400e3 }
const PRESET_LABEL = { '1h': '近 1 小时', '24h': '近 24 小时', '7d': '近 7 天', '30d': '近 30 天', custom: '自定义' }

// 默认「近 24 小时」：与 stats 端点的缺省口径一致（缺省=最近 24h），不需要两边各猜一次。
const EMPTY_FILTERS = () => ({ keyword: '', action: '', result: '', preset: '24h', from: '', to: '' })

const loadingList = ref(false)
const loadingStats = ref(false)
const loadingAny = computed(() => loadingList.value || loadingStats.value)

const error = ref(null)
const statsError = ref(null)

const rows = ref([])
const total = ref(0)
const page = ref(1)
const size = ref(20)
const filters = ref(EMPTY_FILTERS())
const seenActions = ref([])

const stats = ref(null)
const drilled = ref(null)
const lastRange = ref({ from: '', to: '' })

const drawerOpen = ref(false)
const detail = ref(null)

/* ── 时间范围：快捷区间按「当前时刻」现算，下钻则用桶的 [start, end] ───────── */
function pad2(n) {
  return String(n).padStart(2, '0')
}

// 契约口径：YYYY-MM-DD HH:mm:ss，naive 串由后端按 Asia/Shanghai 解释（timeutil.parse）
function fmtTs(ms) {
  const d = new Date(ms)
  return `${d.getFullYear()}-${pad2(d.getMonth() + 1)}-${pad2(d.getDate())} ${pad2(d.getHours())}:${pad2(d.getMinutes())}:${pad2(d.getSeconds())}`
}

function effectiveRange() {
  if (drilled.value) {
    return { from: drilled.value.start, to: drilled.value.end, label: `自定义：${drilled.value.start} ~ ${drilled.value.end}` }
  }
  if (filters.value.preset === 'custom') {
    const from = filters.value.from
    const to = filters.value.to
    return { from, to, label: from && to ? `自定义：${from} ~ ${to}` : '自定义（未选择区间）' }
  }
  const preset = PRESET_MS[filters.value.preset] ? filters.value.preset : '24h'
  const now = Date.now()
  const from = fmtTs(now - PRESET_MS[preset])
  const to = fmtTs(now)
  return { from, to, label: `${PRESET_LABEL[preset]}：${from} ~ ${to}` }
}


/* ── 统计结果的规整（后端字段见 task-6 契约：buckets / summary / granularity） ── */
function num(value) {
  const n = Number(value)
  return Number.isFinite(n) ? n : 0
}

function normalizeStats(data) {
  const src = data && typeof data === 'object' ? data : {}
  const s = src.summary && typeof src.summary === 'object' ? src.summary : {}
  return {
    from: src.from || '',
    to: src.to || '',
    granularity: src.granularity === 'day' ? 'day' : 'hour',
    coarsened: Boolean(src.coarsened),
    generated_at: src.generated_at || '',
    buckets: arrayOf(src.buckets).map((b) => ({
      start: String(b?.start || ''),
      end: String(b?.end || ''),
      count: num(b?.count),
      success: num(b?.success),
      fail: num(b?.fail),
    })),
    summary: {
      total: num(s.total),
      success: num(s.success),
      fail: num(s.fail),
      distinct_accounts: num(s.distinct_accounts),
    },
  }
}

const EMPTY_SUMMARY = () => ({
  total: 0,
  success: 0,
  fail: 0,
  distinct_accounts: 0,
})

const buckets = computed(() => stats.value?.buckets || [])
const summary = computed(() => stats.value?.summary || EMPTY_SUMMARY())
const granularityText = computed(() => (stats.value?.granularity === 'day' ? '天' : '小时'))

function fmtNum(value) {
  return typeof value === 'number' && Number.isFinite(value) ? value.toLocaleString('zh-CN') : '—'
}

function pctText(part, whole) {
  if (!whole) return '占比 —'
  return `占比 ${Math.round((part / whole) * 100)}%`
}

const maxBucket = computed(() => buckets.value.reduce((m, b) => Math.max(m, b.count), 0) || 1)

function barPct(value) {
  const n = Math.max(0, num(value))
  if (!n) return '0%'
  // 有数据的桶至少给 2px，避免「只有 1 条」的柱子看不见（高度百分比兜底见 CSS min-height）
  return `${Math.min(100, (n / maxBucket.value) * 100)}%`
}

const labelStep = computed(() => {
  const n = buckets.value.length
  if (!n) return 1
  return Math.max(1, Math.ceil(n / 10))
})

function axisLabel(bucket, index) {
  if (index % labelStep.value !== 0) return ''
  const start = bucket.start || ''
  if (stats.value?.granularity === 'day') return start.slice(5, 10) // MM-DD
  return start.slice(11, 16) || start.slice(5, 16) // HH:mm
}

/** 柱上悬浮只报条数，其余口径留在筛选与明细里，避免浮层堆信息。 */
// 与告警页趋势一致：悬浮展示分项（成功/失败），只列非零项；两段之和恒等于 count
function barCount(bucket) {
  const parts = []
  if (bucket.success) parts.push(`成功 ${fmtNum(bucket.success)}`)
  if (bucket.fail) parts.push(`失败 ${fmtNum(bucket.fail)}`)
  return parts.length ? `${fmtNum(bucket.count)} 条（${parts.join(' · ')}）` : `${fmtNum(bucket.count)} 条`
}

function isActive(bucket) {
  return Boolean(drilled.value && drilled.value.start === bucket.start)
}

/* ── 请求：stats + list 共用同一套筛选条件，最后一次请求生效 ─────────────── */
let reqSeq = 0

function baseQuery(range) {
  return compactQuery({
    from: range.from,
    to: range.to,
    action: filters.value.action,
    keyword: filters.value.keyword,
    result: filters.value.result,
  })
}

async function loadStats(base, seq) {
  loadingStats.value = true
  statsError.value = null
  try {
    const data = await api.get('/audits/stats', { query: { ...base, granularity: 'auto' } })
    if (seq !== reqSeq) return
    stats.value = normalizeStats(data)
  } catch (e) {
    if (seq !== reqSeq) return
    statsError.value = errInfo(e)
    stats.value = null
  } finally {
    if (seq === reqSeq) loadingStats.value = false
  }
}

async function loadList(base, seq) {
  loadingList.value = true
  error.value = null
  try {
    const query = compactQuery({ ...base, page: page.value, size: size.value })
    const data = await api.get('/audits', { query })
    if (seq !== reqSeq) return
    const parsed = pageOf(data, size.value)
    rows.value = parsed.items
    total.value = parsed.total
    for (const row of parsed.items) {
      if (row.action && !seenActions.value.includes(row.action)) seenActions.value.push(row.action)
    }
    // 下钻/筛选后当前页可能已经越界：退回第 1 页重取一次（仍受 seq 守卫）
    if (page.value > 1 && parsed.items.length === 0) {
      page.value = 1
      await loadList(base, seq)
    }
  } catch (e) {
    if (seq !== reqSeq) return
    error.value = errInfo(e)
    rows.value = []
    total.value = 0
  } finally {
    if (seq === reqSeq) loadingList.value = false
  }
}

function refreshAll({ resetPage = false } = {}) {
  if (resetPage) page.value = 1
  const seq = ++reqSeq
  const range = effectiveRange()
  lastRange.value = range
  const base = baseQuery(range)
  loadStats(base, seq)
  loadList(base, seq)
}

/* ── 交互 ───────────────────────────────────────────────────────────── */
function applyFilters() {
  // 手改筛选即视为放弃下钻，否则下钻的区间会盖掉刚选的范围
  drilled.value = null
  refreshAll({ resetPage: true })
}

function resetFilters() {
  filters.value = EMPTY_FILTERS()
  drilled.value = null
  refreshAll({ resetPage: true })
}

function onPageChange() {
  refreshAll()
}

function onSizeChange() {
  refreshAll({ resetPage: true })
}

function toggleDrill(bucket) {
  if (!bucket || !bucket.count) return
  if (isActive(bucket)) {
    clearDrill()
    return
  }
  drilled.value = { start: bucket.start, end: bucket.end }
  refreshAll({ resetPage: true })
}

function clearDrill() {
  if (!drilled.value) return
  drilled.value = null
  refreshAll({ resetPage: true })
}

function openDetail(row) {
  if (!row) return
  detail.value = row
  drawerOpen.value = true
}

const totalText = computed(() => (Number.isFinite(total.value) ? total.value.toLocaleString('zh-CN') : '—'))

const rangeText = computed(() => {
  if (!rows.value.length) return ''
  const first = (page.value - 1) * size.value + 1
  const last = first + rows.value.length - 1
  return `${first}–${last}`
})

const hasFilter = computed(() =>
  Boolean(filters.value.keyword.trim() || filters.value.action || filters.value.result || drilled.value),
)

const emptyText = computed(() => (hasFilter.value ? '当前筛选条件下没有审计记录' : '当前筛选条件下没有审计记录'))

// 操作过滤是服务端等值匹配：下拉项只用「当前会话已见过的动作」与统计 Top 动作，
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

onMounted(() => refreshAll({ resetPage: true }))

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
  max-width: 760px;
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

/* ── ① 统计面板（沿用全局 .stat-grid / .stat 统计卡） ───────────────────── */
.stat-card {
  margin-bottom: var(--dfc-gap);
}

/* ── ② 趋势卡：只有柱状图，统一蓝色系 ───────────────────────────────── */
.trend-card {
  display: flex;
  flex-direction: column;
  margin-bottom: var(--dfc-gap);
  background: var(--dfc-surface);
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius);
  box-shadow: var(--dfc-shadow-1);
  overflow: hidden;
}
.trend-head {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: var(--dfc-gap-sm);
  padding: 12px 16px;
  border-bottom: 1px solid var(--dfc-line);
  flex-wrap: wrap;
}
.trend-title {
  min-width: 0;
}
.section-title {
  margin: 0;
  font-size: 13.5px;
  font-weight: 600;
  line-height: 20px;
  color: var(--dfc-text);
}
.trend-sub {
  margin: 2px 0 0;
  font-size: 12px;
  line-height: 18px;
  color: var(--dfc-text-3);
  word-break: break-all;
}
.trend-actions {
  display: flex;
  align-items: center;
  gap: var(--dfc-gap-sm);
}
.trend-body {
  display: flex;
  flex-direction: column;
  gap: 8px;
  padding: 14px 16px 16px;
  min-height: 120px;
}

/* ── 柱状图（纯 CSS/内联样式，无图表库；只用蓝色系） ─────────────────── */
.lg {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  font-size: 12px;
  color: var(--dfc-text-2);
}
.sw {
  display: inline-block;
  width: 9px;
  height: 9px;
  border-radius: 2px;
}
/* 与统计字体同色：成功用 .stat-value.ok（--dfc-success），失败用 .stat-value.danger */
.sw-ok {
  background: var(--dfc-success, #059669);
}
.sw-fail {
  background: var(--dfc-danger, #dc2626);
}
.bars {
  display: flex;
  align-items: flex-end;
  gap: 2px;
  height: 190px;
  padding: 8px 2px 0;
  border-bottom: 1px solid var(--dfc-line);
  overflow-x: auto;
}
.bar-col {
  position: relative;
  flex: 1 1 0;
  min-width: 8px;
  height: 100%;
  display: flex;
  flex-direction: column;
  justify-content: flex-end;
  align-items: stretch;
  gap: 4px;
  padding: 0 1px;
  border: none;
  background: transparent;
  cursor: pointer;
  border-radius: var(--dfc-radius-xs) var(--dfc-radius-xs) 0 0;
}
.bar-col.is-empty {
  cursor: default;
}
.bar-col:not(.is-empty):hover {
  background: var(--dfc-primary-soft);
}
.bar-col.is-active {
  background: #dbeafe;
  outline: 1px solid var(--dfc-primary);
  outline-offset: -1px;
}
.bar-track {
  display: flex;
  flex-direction: column-reverse; /* 成功在下、失败在上，自底向上长 */
  justify-content: flex-start;
  gap: 1px;
  height: 158px;
  min-height: 2px;
}
.bar-seg {
  display: block;
  width: 100%;
  min-height: 0;
  border-radius: 2px 2px 0 0;
  transition: height 0.18s ease;
}
.seg-ok {
  background: var(--dfc-success, #059669);
}
.seg-fail {
  background: var(--dfc-danger, #dc2626);
}
.bar-axis {
  display: block;
  height: 14px;
  font-size: 10.5px;
  line-height: 14px;
  color: var(--dfc-text-3);
  white-space: nowrap;
  overflow: visible;
}
.chart-empty {
  margin: 0;
  padding: 26px 0 18px;
  text-align: center;
}
.trend-hint {
  margin: 0;
  font-size: 12px;
  line-height: 18px;
}

/* ── 日志表（沿用既有卡片与列布局） ─────────────────────────────────── */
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
.table-title {
  display: flex;
  align-items: baseline;
  gap: 8px;
  flex-wrap: wrap;
  min-width: 0;
}
.table-counts {
  display: flex;
  align-items: center;
  gap: 6px;
  font-size: 13px;
  color: var(--dfc-text-2);
}
.table-counts strong {
  font-size: 16px;
  color: var(--dfc-text);
}
.table-counts :deep(.el-button) {
  margin-left: 4px;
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

@media (max-width: 1080px) {
  .stat-grid.cols-4 {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}
@media (max-width: 640px) {
  .stat-grid.cols-4 {
    grid-template-columns: minmax(0, 1fr);
  }
  .bars {
    height: 160px;
  }
  .bar-track {
    height: 128px;
  }
}
</style>
