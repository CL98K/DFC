<!--
  运行监控（执行列表）

  信息层级（依据 docs/design/数织云DFC架构设计.md §8.10.1、§8.3 列表页信息密度与
  接口契约.md §4.1/§4.4）：
    1. 顶部：页面标题 + 实时/降级状态 + 刷新，明确「这一屏是活数据还是兜底轮询」。
    2. 全局概览：四个计数（全部/运行中/失败/已停止）来自接口 summary，**不受筛选影响**，
       页面上必须写清口径，否则「共 3 条」和「全部 120」会打架。
    3. 筛选 + 列表：状态（六种，含 queued/lost）、流程/运行号；表内先身份（执行号、流程版本）
       再状态与进度，最后操作。
    4. 空态区分「真没有执行」与「当前筛选没有」，后者给一键清除。

  状态枚举以服务端 LISTABLE_STATUSES 为准（queued/running/succeeded/failed/stopped/lost），
  页面不自行增删；状态文案与颜色统一走 statusText + ExecStatusBadge。
  本轮未改路由、未改全局样式、未改其他页面。
-->
<template>
  <div class="page">
    <div class="page-head">
      <div class="page-heading">
        <div class="page-title">
          运行监控
          <span class="live-tag" :class="degraded ? 'off' : 'on'">
            <i class="live-dot" />{{ degraded ? '降级轮询' : '实时推送' }}
          </span>
        </div>
        <p class="page-desc">
          执行实例的状态、步骤进度与耗时。选择一行进入执行详情，查看步骤、数据块与日志。
        </p>
      </div>
      <div class="page-actions">
        <span v-if="updatedAt" class="dim small mono">页面刷新 {{ updatedAt }}</span>
        <el-button size="small" :loading="loading" @click="load">刷新</el-button>
      </div>
    </div>

    <ErrorAlert :error="error" :retryable="true" class="mb12" @retry="load" />

    <el-alert
      v-if="degraded"
      class="mb12"
      type="warning"
      show-icon
      :closable="false"
      :title="hint || '实时推送已断开，正在使用降级刷新（可能存在数秒延迟）'"
    />

    <!-- 全局概览：口径独立于筛选 -->
    <div class="stat-grid cols-4">
      <div class="stat">
        <div class="stat-icon"><el-icon><DataLine /></el-icon></div>
        <div class="stat-label">全部执行</div>
        <div class="stat-value mono">{{ fmtInt(summary ? summary.total : null) }}</div>
        <div class="stat-foot">全局口径 · 其它终态（排队/失联等）{{ fmtInt(residualCount) }}</div>
      </div>
      <div class="stat">
        <div class="stat-icon"><el-icon><Monitor /></el-icon></div>
        <div class="stat-label">运行中</div>
        <div class="stat-value mono" :class="{ tone: summary && summary.running > 0 }">
          {{ fmtInt(summary ? summary.running : null) }}
        </div>
        <div class="stat-foot">按当前可见范围统计</div>
      </div>
      <div class="stat">
        <div class="stat-icon"><el-icon><CircleClose /></el-icon></div>
        <div class="stat-label">失败</div>
        <div class="stat-value mono" :class="{ danger: summary && summary.failed > 0 }">
          {{ fmtInt(summary ? summary.failed : null) }}
        </div>
        <div class="stat-foot">终态为失败的执行数</div>
      </div>
      <div class="stat">
        <div class="stat-icon"><el-icon><VideoPause /></el-icon></div>
        <div class="stat-label">已停止</div>
        <div class="stat-value mono">{{ fmtInt(summary ? summary.stopped : null) }}</div>
        <div class="stat-foot">人主动停止的终态</div>
      </div>
    </div>

    <div class="card mt16">
      <div class="card-head">
        <div class="card-title">
          执行记录
          <span class="dim small">当前筛选 {{ fmtInt(total) }} 条</span>
        </div>
        <div class="head-hint dim small">计数为全局口径；列表按开始时间倒序</div>
      </div>

      <div class="filters exec-filters">
        <div class="chip-row" role="radiogroup" aria-label="按状态筛选">
          <button
            v-for="c in CHIPS"
            :key="c.key || 'all'"
            type="button"
            role="radio"
            :aria-checked="query.status === c.key"
            class="filter-chip"
            :class="[{ active: query.status === c.key }, c.tone || '']"
            @click="setStatus(c.key)"
          >
            {{ c.label }}
            <span v-if="c.count && c.count() !== null" class="chip-count mono">{{ fmtInt(c.count()) }}</span>
          </button>
        </div>
        <div class="filter-right">
          <el-input
            v-model="query.flow"
            class="flow-input"
            placeholder="流程 ID / 名称 / run_id"
            clearable
            @keyup.enter="reload"
            @clear="reload"
          />
          <el-button size="small" type="primary" :loading="loading" @click="reload">查询</el-button>
          <el-button v-if="hasFilter" size="small" link @click="clearFilters">重置</el-button>
        </div>
      </div>

      <div class="card-body flush">
        <div class="table-scroll">
          <el-table
            v-loading="loading"
            :data="rows"
            size="small"
            class="dfc-list-table exec-table"
            :row-class-name="rowClass"
            @row-dblclick="openRow"
          >
            <el-table-column label="执行" min-width="225">
              <template #default="{ row }">
                <router-link
                  :to="`/executions/${encodeURIComponent(row.id)}`"
                  class="link id-line mono"
                  :title="row.id"
                >{{ row.id }}</router-link>
                <div class="cell-sub mono" :title="row.run_id || ''">
                  run_id {{ row.run_id || '—' }}
                </div>
              </template>
            </el-table-column>

            <el-table-column label="状态" width="104" class-name="nowrap">
              <template #default="{ row }">
                <ExecStatusBadge :status="row.status" />
              </template>
            </el-table-column>

            <el-table-column label="流程 / 版本" min-width="180">
              <template #default="{ row }">
                <div class="cell-main" :title="row.flow">{{ row.flow || '—' }}</div>
                <div class="cell-sub mono">{{ row.release || '—' }}</div>
              </template>
            </el-table-column>

            <el-table-column label="触发" width="118">
              <template #default="{ row }">
                <div class="cell-main" :title="row.trigger_label || row.trigger">
                  {{ row.trigger_label || row.trigger || '—' }}
                </div>
                <div v-if="row.trigger" class="cell-sub mono">{{ row.trigger }}</div>
              </template>
            </el-table-column>

            <el-table-column label="步骤进度" width="172">
              <template #default="{ row }">
                <div class="progress-cell">
                  <el-progress
                    :percentage="percentOf(row.steps_done, row.steps_total) ?? 0"
                    :stroke-width="5"
                    :show-text="false"
                    :status="row.status === 'failed' ? 'exception' : undefined"
                  />
                  <span class="progress-text mono">
                    {{ fmtInt(row.steps_done) }} / {{ fmtInt(row.steps_total) }}
                    <span class="dim">步</span>
                  </span>
                </div>
                <div class="cell-sub mono">
                  {{ fmtInt(row.blocks_done) }} / {{ fmtInt(row.blocks_total) }} 块 ·
                  {{ fmtInt(row.rows_total) }} 行
                </div>
              </template>
            </el-table-column>

            <el-table-column label="开始时间" width="164" class-name="nowrap">
              <template #default="{ row }">
                <span class="mono small">{{ fullTime(row.started_at) }}</span>
              </template>
            </el-table-column>

            <el-table-column label="耗时" width="88" align="right" class-name="nowrap">
              <template #default="{ row }">
                <span class="mono">{{ fmtMs(row.elapsed_ms) }}</span>
              </template>
            </el-table-column>

            <el-table-column label="操作" align="left" width="104" fixed="right" class-name="nowrap col-ops">
              <template #default="{ row }">
                <div class="row-actions">
                  <router-link :to="`/executions/${encodeURIComponent(row.id)}`" class="link small">
                    详情
                  </router-link>
                  <el-button
                    v-if="row.status === 'running'"
                    link
                    type="danger"
                    :disabled="!canStop"
                    :title="canStop ? '请求停止执行（已提交的块不回滚）' : '没有停止执行的权限'"
                    @click="stop(row)"
                  >停止</el-button>
                </div>
              </template>
            </el-table-column>

            <template #empty>
              <div v-if="error" class="empty-box">
                <div class="empty-title">暂时无法读取执行列表</div>
                <div class="empty-desc">按上方错误信息处理后重试；空表不代表没有执行。</div>
                <el-button size="small" @click="load">重试</el-button>
              </div>
              <div v-else-if="hasFilter" class="empty-box">
                <div class="empty-icon"><el-icon><Filter /></el-icon></div>
                <div class="empty-title">当前筛选下没有执行</div>
                <div class="empty-desc">
                  全量概览里仍有 {{ fmtInt(summary ? summary.total : null) }} 条执行，清除筛选后可以查看。
                </div>
                <el-button size="small" @click="clearFilters">清除筛选</el-button>
              </div>
              <div v-else class="empty-box">
                <div class="empty-icon"><el-icon><Tickets /></el-icon></div>
                <div class="empty-title">暂无执行记录</div>
                <div class="empty-desc">
                  这是真实空态：当前可见范围内还没有任何执行实例。提交一次运行后，执行会在开始时出现在这里。
                </div>
              </div>
            </template>
          </el-table>
        </div>

        <div class="table-foot">
          <span class="dim small">
            第 {{ query.page }} 页 · 每页 {{ query.size }} 条
            <template v-if="pageCount > 1"> · 共 {{ pageCount }} 页</template>
          </span>
          <el-pagination
            :current-page="query.page"
            :page-size="query.size"
            :page-sizes="[10, 20, 50, 100]"
            :total="total"
            layout="sizes, prev, pager, next"
            size="small"
            @current-change="onPageChange"
            @size-change="onSizeChange"
          />
        </div>
      </div>
    </div>
  </div>
</template>

<script setup>
import { computed, onMounted, reactive, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessage, ElMessageBox } from 'element-plus'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import ExecStatusBadge from '@/components/ExecStatusBadge.vue'
import { api } from '@/api/client'
import { useRealtime } from '@/realtime/useRealtime'
import { compactQuery, errInfo, pageOf } from '@/utils/prod'
import { useSession } from '@/stores/session'
import { fmtInt, fmtMs, fullTime, percentOf } from '@/utils/format'

const session = useSession()
const route = useRoute()
const router = useRouter()
const canStop = computed(() => session.can('execution.control', 'maintenance'))

/** 服务端 LISTABLE_STATUSES 全量；顺序按「正在进行 → 异常 → 结束」排 */
const CHIPS = [
  { key: '', label: '全部', count: () => (summary.value ? summary.value.total : null) },
  { key: 'running', label: '运行中', tone: 'run', count: () => (summary.value ? summary.value.running : null) },
  { key: 'queued', label: '排队中' },
  { key: 'failed', label: '失败', tone: 'danger', count: () => (summary.value ? summary.value.failed : null) },
  { key: 'stopped', label: '已停止', count: () => (summary.value ? summary.value.stopped : null) },
  { key: 'succeeded', label: '成功' },
  { key: 'lost', label: '已丢失' },
]

const loading = ref(false)
const error = ref(null)
const rows = ref([])
const total = ref(0)
const summary = ref(null)
const updatedAt = ref('')

// summary 只提供 total / running / failed / stopped；queued、lost 等其它状态用差值单列，
// 避免「全部执行 4、运行中 0、失败 0」这种看起来自相矛盾的读数。
const residualCount = computed(() => {
  const s = summary.value
  if (!s) return null
  const rest = Number(s.total) - Number(s.running || 0) - Number(s.failed || 0) - Number(s.stopped || 0)
  return Number.isFinite(rest) && rest > 0 ? rest : 0
})

const query = reactive({ page: 1, size: 10, status: '', flow: '' })

const hasFilter = computed(() => Boolean(query.status) || Boolean(query.flow && query.flow.trim()))
const pageCount = computed(() => Math.max(1, Math.ceil(total.value / (query.size || 10))))

function applyRouteQuery() {
  const q = route.query || {}
  const status = typeof q.status === 'string' ? q.status : ''
  const flow = typeof q.flow === 'string' ? q.flow : ''
  let changed = false
  // 只接受服务端认可的状态值，避免把任意 query 透传给接口换来 400
  const nextStatus = CHIPS.some((c) => c.key === status) ? status : ''
  if (query.status !== nextStatus) {
    query.status = nextStatus
    changed = true
  }
  if (query.flow !== flow) {
    query.flow = flow
    changed = true
  }
  return changed
}

function setStatus(key) {
  if (query.status === key) return
  query.status = key
  query.page = 1
  load()
}

function clearFilters() {
  query.status = ''
  query.flow = ''
  query.page = 1
  load()
}

// 分页控件是单向绑定的（:current-page 跟着 query.page）：处理器必须把页码写回 query，
// 否则点第 2 页会被 :current-page 立刻拽回第 1 页、请求也还是第 1 页（F09）
function onPageChange(page) {
  const next = Number(page) || 1
  if (next === query.page) return
  query.page = next
  load()
}

function onSizeChange(size) {
  const next = Number(size) || 10
  if (next === query.size) return
  query.size = next
  query.page = 1
  load()
}

function reload() {
  query.page = 1
  load()
}

async function load() {
  loading.value = true
  try {
    const data = await api.get('/executions', { query: compactQuery(query) })
    const page = pageOf(data, 10)
    // 越界页回落到最后一页，而不是展示一张空表
    const last = Math.max(1, Math.ceil(page.total / (query.size || 10)))
    if (query.page > last) {
      query.page = last
      loading.value = false
      return load()
    }
    rows.value = page.items
    total.value = page.total
    summary.value = data && data.summary ? data.summary : null
    updatedAt.value = new Date().toLocaleTimeString('zh-CN', { hour12: false })
    error.value = null
  } catch (e) {
    error.value = errInfo(e)
    rows.value = []
    total.value = 0
  } finally {
    loading.value = false
  }
}

function firstPageUnfiltered() {
  return query.page === 1 && !query.status && !(query.flow && query.flow.trim())
}

function applyItem(item) {
  if (!item || !item.id) return
  const at = rows.value.findIndex((r) => r.id === item.id)
  if (at >= 0) rows.value.splice(at, 1, { ...rows.value[at], ...item })
  else rows.value = [item, ...rows.value].slice(0, query.size)
}

const { degraded, hint } = useRealtime({
  topics: ['executions'],
  onSnapshot(topic, payload) {
    if (!payload) return
    if (payload.summary) summary.value = payload.summary
    if (firstPageUnfiltered() && Array.isArray(payload.items)) {
      rows.value = payload.items
      total.value = payload.total ?? rows.value.length
      updatedAt.value = new Date().toLocaleTimeString('zh-CN', { hour12: false })
    }
  },
  onEvent(topic, kind, payload) {
    if (kind === 'execution.upserted') {
      if (firstPageUnfiltered()) applyItem(payload)
    } else if (kind === 'execution.removed') {
      const id = payload && payload.id
      if (id) rows.value = rows.value.filter((r) => r.id !== id)
    }
  },
  onPoll: () => load(),
})

function rowClass({ row }) {
  return row.status === 'running' ? 'row-running' : ''
}

function openRow(row) {
  if (!row || !row.id) return
  router.push(`/executions/${encodeURIComponent(row.id)}`)
}

async function stop(row) {
  try {
    await ElMessageBox.confirm(
      `停止执行 ${row.run_id || row.id}？已提交的数据块不会回滚，正在运行的步骤会被取消。`,
      '停止执行',
      { type: 'warning', confirmButtonText: '停止', cancelButtonText: '取消' },
    )
  } catch {
    return
  }
  try {
    const res = await api.action(`/executions/${encodeURIComponent(row.id)}/stop`, {})
    ElMessage.success((res && res.message) || '已请求停止')
    load()
  } catch (e) {
    const err = errInfo(e)
    // 409 execution.not_stoppable 是「状态已变」的明确提示，不等于页面故障
    if (err && err.code === 'execution.not_stoppable') ElMessage.warning(err.message || err.code)
    else error.value = err
  }
}

onMounted(() => {
  applyRouteQuery()
  load()
})

watch(
  () => route.query,
  () => {
    if (route.path !== '/executions') return
    if (!applyRouteQuery()) return
    query.page = 1
    load()
  },
)
</script>

<style scoped>
.live-tag {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  margin-left: 8px;
  padding: 1px 8px;
  font-size: 11.5px;
  font-weight: 600;
  color: var(--dfc-text-2);
  vertical-align: middle;
  background: var(--dfc-surface-2);
  border: 1px solid var(--dfc-line);
  border-radius: 999px;
}
.live-tag.on {
  color: var(--dfc-success);
  border-color: var(--dfc-success-soft);
  background: var(--dfc-success-soft);
}
.live-tag.off {
  color: var(--dfc-warn);
  border-color: var(--dfc-warn-soft);
  background: var(--dfc-warn-soft);
}
.live-dot {
  width: 6px;
  height: 6px;
  background: currentColor;
  border-radius: 50%;
}
.live-tag.on .live-dot {
  animation: live-pulse 1.8s ease-in-out infinite;
}
@keyframes live-pulse {
  0%, 100% { opacity: 1; }
  50% { opacity: 0.3; }
}
@media (prefers-reduced-motion: reduce) {
  .live-tag.on .live-dot { animation: none; }
}

.exec-filters {
  display: flex;
  flex-wrap: wrap;
  gap: 10px 12px;
  align-items: center;
  justify-content: space-between;
  padding: 10px 16px;
  border-bottom: 1px solid var(--dfc-line);
}
.chip-row {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  min-width: 0;
}
.filter-chip {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  padding: 3px 10px;
  font-size: 12px;
  color: var(--dfc-text-2);
  cursor: pointer;
  background: var(--dfc-surface);
  border: 1px solid var(--dfc-line);
  border-radius: 999px;
}
.filter-chip:hover {
  color: var(--dfc-primary);
  border-color: var(--dfc-primary-line);
}
.filter-chip:focus-visible {
  outline: 2px solid var(--dfc-primary-line);
  outline-offset: 1px;
}
.filter-chip.active {
  font-weight: 600;
  color: var(--dfc-primary);
  background: var(--dfc-primary-soft);
  border-color: var(--dfc-primary-line);
}
.filter-chip.active.run { color: var(--dfc-primary); }
.filter-chip.active.danger {
  color: var(--dfc-danger);
  background: var(--dfc-danger-soft);
  border-color: var(--dfc-danger-soft);
}
.chip-count {
  padding: 0 5px;
  font-size: 11px;
  color: var(--dfc-text-3);
  background: var(--dfc-surface-2);
  border-radius: 999px;
}
.filter-chip.active .chip-count {
  color: inherit;
  background: transparent;
}
.filter-right {
  display: flex;
  gap: 8px;
  align-items: center;
  flex: none;
}
.flow-input {
  width: 220px;
}
.head-hint {
  white-space: nowrap;
}
.exec-table :deep(.cell) {
  line-height: 1.45;
}
.exec-table :deep(.row-running) td:first-child {
  box-shadow: inset 2px 0 0 var(--dfc-primary);
}
.cell-main {
  overflow: hidden;
  font-size: 12.5px;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.cell-sub {
  overflow: hidden;
  margin-top: 2px;
  font-size: 11.5px;
  color: var(--dfc-text-3);
  text-overflow: ellipsis;
  white-space: nowrap;
}
.id-line {
  display: block;
  overflow: hidden;
  font-size: 12.5px;
  font-weight: 600;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.link {
  color: var(--dfc-primary);
  text-decoration: none;
}
.link:hover {
  text-decoration: underline;
}
.progress-cell {
  display: flex;
  gap: 8px;
  align-items: center;
}
.progress-cell :deep(.el-progress) {
  flex: 1;
  min-width: 0;
  line-height: 0;
}
.progress-text {
  flex: none;
  font-size: 11.5px;
  color: var(--dfc-text-2);
}
.stat-value.tone {
  color: var(--dfc-primary);
}
.stat-value.danger {
  color: var(--dfc-danger);
}
.small {
  font-size: 12px;
}
</style>
