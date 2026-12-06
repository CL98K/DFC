<template>
  <div class="page alert-page">
    <header class="page-head">
      <div class="head-copy">
        <h1 class="page-title">告警中心</h1>
        <p class="head-sub">汇总运行中的异常与告警，按级别确认处置，追溯影响范围。</p>
      </div>
      <div class="head-actions">
        <span class="head-meta">范围版本 #{{ scopeRevision ?? '—' }}</span>
        <el-button :loading="loadingAny" @click="refreshAll()">刷新</el-button>
      </div>
    </header>

    <ErrorAlert v-if="error" :error="error" title="告警列表加载失败" retryable @retry="refreshAll()" />

    <!-- ① 统计面板 -->
    <div class="stat-grid cols-4 stat-card" :title="stats ? '' : '统计接口未就绪，重试后可见'">
      <div class="stat">
        <div class="stat-icon">
          <el-icon><Bell /></el-icon>
        </div>
        <div class="stat-label">告警总量</div>
        <div class="stat-value">{{ statNum('total') }}</div>
        <div class="stat-foot">覆盖 {{ statNum('distinct_targets') }} 个目标</div>
      </div>
      <div class="stat">
        <div class="stat-icon danger">
          <el-icon><Warning /></el-icon>
        </div>
        <div class="stat-label">严重</div>
        <div class="stat-value danger">{{ statNum('critical') }}</div>
        <div class="stat-foot">{{ pctText(summary.critical, summary.total) }} · 需立即处置</div>
      </div>
      <div class="stat">
        <div class="stat-icon warn caution">
          <el-icon><WarnTriangleFilled /></el-icon>
        </div>
        <div class="stat-label">警告</div>
        <div class="stat-value caution">{{ statNum('warning') }}</div>
        <div class="stat-foot">{{ pctText(summary.warning, summary.total) }} · 需尽快关注</div>
      </div>
      <div class="stat">
        <div class="stat-icon info">
          <el-icon><InfoFilled /></el-icon>
        </div>
        <div class="stat-label">提示</div>
        <div class="stat-value info">{{ statNum('info') }}</div>
        <div class="stat-foot">{{ pctText(summary.info, summary.total) }} · 仅需知悉</div>
      </div>
    </div>

    <!-- ② 趋势面板 -->
    <section class="trend-card">
      <header class="trend-head">
        <div class="trend-title">
          <h2 class="section-title">近 24 小时趋势</h2>
        </div>
        <div class="trend-actions">
          <!-- 图例与柱色一一对应；后端 buckets 逐桶给 critical/warning/info，
               三个分项之和就是柱高（旧数据缺分项时整根柱退化为「未分级」灰） -->
          <template v-if="hasLevelSplit">
            <span class="lg"><i class="sw sw-critical" />严重</span>
            <span class="lg"><i class="sw sw-warning" />警告</span>
            <span class="lg"><i class="sw sw-info" />提示</span>
          </template>
          <span v-else class="lg" title="当前时间桶没有等级分项，整根柱只表示条数">
            <i class="sw sw-total" />告警条数
          </span>
          <span v-if="stats?.coarsened" class="trend-note warn">已按更粗粒度聚合</span>
          <el-button v-if="drilled" text size="small" @click="clearDrill()">清除下钻</el-button>
        </div>
      </header>

      <ErrorAlert
        v-if="statsError"
        :error="statsError"
        title="告警统计加载失败"
        retryable
        @retry="refreshAll()"
      >
        <template #hint>统计卡与趋势依赖 <code>GET /alerts/stats</code>，明细仍可用下方筛选继续查。</template>
      </ErrorAlert>

      <div v-loading="statsLoading" class="trend-body">
        <div v-if="buckets.length" class="bars" role="group" aria-label="告警趋势">
          <el-tooltip
            v-for="(b, i) in buckets"
            :key="b.start || i"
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
              :aria-pressed="isActive(b)"
              @click="toggleDrill(b)"
            >
              <span class="bar-track">
                <!-- 堆叠顺序自上而下 = 严重 / 警告 / 提示；高度按各自条数占最高桶的比例 -->
                <template v-if="b.count">
                  <span v-if="b.critical" class="bar-seg seg-critical" :style="{ height: segPct(b.critical) }" />
                  <span v-if="b.warning" class="bar-seg seg-warning" :style="{ height: segPct(b.warning) }" />
                  <span v-if="b.info" class="bar-seg seg-info" :style="{ height: segPct(b.info) }" />
                  <span
                    v-if="!b.critical && !b.warning && !b.info"
                    class="bar-seg seg-total"
                    :style="{ height: segPct(b.count) }"
                  />
                </template>
              </span>
              <span class="bar-axis num">{{ axisLabel(b, i) }}</span>
            </button>
          </el-tooltip>
        </div>
        <p v-else class="chart-empty muted">当前时间范围内没有告警</p>
      </div>
    </section>

    <!-- ③ 明细面板 -->
    <section class="table-card">
      <header class="table-head">
        <div class="table-title">
          <h2 class="section-title">告警明细</h2>
          <span class="muted">共 {{ totalText }} 条</span>
        </div>
        <div class="table-counts">
          <span v-if="keywordActive" class="muted">本页命中 {{ visibleRows.length }} 条</span>
          <el-button size="small" :loading="loadingAny" @click="refreshAll()">刷新</el-button>
        </div>
      </header>

      <!-- 工具栏式筛选：与 ServiceLogs / 审计日志同一套 .filters 口径 -->
      <div class="filters">
        <el-select
          v-model="filters.status"
          size="small"
          class="w130"
          placeholder="全部状态"
          clearable
          @change="applyFilters"
        >
          <el-option label="待确认" value="open" />
          <el-option label="已确认" value="acknowledged" />
        </el-select>
        <el-select
          v-model="filters.severity"
          size="small"
          class="w130"
          placeholder="全部等级"
          clearable
          @change="applyFilters"
        >
          <el-option label="严重" value="critical" />
          <el-option label="警告" value="warning" />
          <el-option label="提示" value="info" />
        </el-select>
        <el-select
          v-model="filters.condition_state"
          size="small"
          class="w140"
          placeholder="全部条件状态"
          clearable
          @change="applyFilters"
        >
          <el-option label="持续中" value="active" />
          <el-option label="已恢复" value="resolved" />
        </el-select>
        <el-select v-model="preset" size="small" class="w130" @change="onPreset">
          <el-option v-for="(label, key) in PRESET_LABEL" :key="key" :label="label" :value="key" />
          <el-option label="自定义" value="custom" />
        </el-select>
        <el-date-picker
          v-if="preset === 'custom'"
          v-model="range"
          class="range-picker"
          type="datetimerange"
          value-format="YYYY-MM-DD HH:mm:ss"
          start-placeholder="开始"
          end-placeholder="结束"
          range-separator="—"
          :clearable="false"
          @change="onRange"
        />
        <el-input
          v-model="filters.keyword"
          size="small"
          clearable
          class="w200"
          placeholder="关键字：标题 / 规则 / 目标"
          @keyup.enter="applyFilters"
          @clear="applyFilters"
        />
        <el-button size="small" type="primary" :loading="loadingAny" @click="applyFilters">查询</el-button>
        <el-button size="small" link @click="resetFilters">重置</el-button>
        <el-tag
          v-if="drilled"
          size="small"
          type="primary"
          effect="plain"
          closable
          :title="'下钻时间段 ' + dtText(drilled.start) + ' ~ ' + dtText(drilled.end)"
          @close="clearDrill()"
        >
          下钻 {{ dtText(drilled.start) }}
        </el-tag>
      </div>

      <el-table
        v-loading="loading"
        size="small"
        class="dfc-list-table alert-table"
        :data="visibleRows"
        row-key="id"
        @row-click="openDetail"
      >
        <el-table-column label="时间" width="170">
          <template #default="{ row }">
            <span class="cell-main mono nowrap">{{ fullTime(row.last_seen_at) }}</span>
          </template>
        </el-table-column>
        <el-table-column label="告警" min-width="280">
          <template #default="{ row }">
            <div class="cell-stack">
              <span class="cell-main ellipsis" :title="row.title">{{ row.title || '（无标题）' }}</span>
              <span class="cell-sub ellipsis mono" :title="row.type">{{ row.type || '—' }}</span>
            </div>
          </template>
        </el-table-column>
        <el-table-column label="等级" width="92">
          <template #default="{ row }">
            <AlertBadge kind="severity" :value="row.severity" />
          </template>
        </el-table-column>
        <el-table-column label="目标" min-width="210">
          <template #default="{ row }">
            <div class="cell-stack">
              <span v-if="targetLink(targetOf(row))" class="cell-main ellipsis">
                <router-link class="target-link mono" :to="targetLink(targetOf(row))" :title="targetOf(row)">{{ targetOf(row) }}</router-link>
              </span>
              <span v-else class="cell-main mono ellipsis" :title="targetOf(row)">{{ targetOf(row) || '—' }}</span>
              <span class="cell-sub ellipsis">{{ spaceText(row) }} · {{ row.component || '—' }}</span>
            </div>
          </template>
        </el-table-column>
        <el-table-column label="条件" width="104">
          <template #default="{ row }">
            <AlertBadge kind="condition" :value="row.condition_state" />
          </template>
        </el-table-column>
        <el-table-column label="状态" width="96">
          <template #default="{ row }">
            <AlertBadge kind="status" :value="row.status" />
          </template>
        </el-table-column>
        <el-table-column label="操作" align="left" width="120" fixed="right" class-name="col-ops">
          <template #default="{ row }">
            <div class="row-actions">
              <el-button link type="primary" size="small" @click.stop="openDetail(row)">详情</el-button>
              <el-button
                v-if="row.status === 'open'"
                link
                type="primary"
                size="small"
                :disabled="!canAckRow(row)"
                :title="ackBlockedReason(row)"
                @click.stop="confirmAck(row)"
              >
                确认
              </el-button>
            </div>
          </template>
        </el-table-column>
        <template #empty>
          <div class="empty-box table-empty">
            <div class="empty-icon"><el-icon><Bell /></el-icon></div>
            <div class="empty-title">{{ emptyText }}</div>
            <div class="empty-desc">
              {{ hasFilter ? '换个条件再看，或重置筛选。' : '告警条件触发后会出现在这里。' }}
            </div>
            <div v-if="hasFilter" class="empty-actions">
              <el-button size="small" @click="resetFilters">重置筛选</el-button>
            </div>
          </div>
        </template>
      </el-table>

      <footer class="table-foot">
        <span class="muted">确认只记录知悉，不代表条件恢复；统计卡按等级计数，状态与条件状态请用上方筛选收窄。</span>
        <div class="pager">
          <el-pagination
            v-model:current-page="page"
            v-model:page-size="size"
            :total="total"
            :layout="pagerLayout"
            :pager-count="pagerCount"
            background
            size="small"
            @current-change="refreshAll()"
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
import { Bell, InfoFilled, Warning, WarnTriangleFilled } from '@element-plus/icons-vue'
import { api } from '@/api/client'
import { compactQuery, errInfo, pageOf } from '@/utils/prod'
import { fullTime } from '@/utils/format'
import { useSession } from '@/stores/session'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import AlertBadge from '@/components/AlertBadge.vue'
import AlertDetailDrawer from '@/components/AlertDetailDrawer.vue'

const session = useSession()

const EMPTY_FILTERS = () => ({
  status: '',
  condition_state: '',
  severity: '',
  keyword: '',
  from: '',
  to: '',
})

// 快捷区间与统计端点缺省口径（24h）保持一致，避免统计与明细范围不同。
const PRESET_MS = { '1h': 3600e3, '24h': 86400e3, '7d': 7 * 86400e3, '30d': 30 * 86400e3 }
const PRESET_LABEL = { '1h': '近 1 小时', '24h': '近 24 小时', '7d': '近 7 天', '30d': '近 30 天' }

const loading = ref(false)
const error = ref(null)
const rows = ref([])
const total = ref(0)
const page = ref(1)
const size = ref(20)
const scopeRevision = ref(null)
const filters = ref(EMPTY_FILTERS())
const preset = ref('24h')
const range = ref(null)

const statsLoading = ref(false)
const statsError = ref(null)
const stats = ref(null)
const drilled = ref(null)
const lastRange = ref(null)

const loadingAny = computed(() => loading.value || statsLoading.value)

const drawerOpen = ref(false)
const detail = ref(null)
const detailLoading = ref(false)
const ackBusy = ref(false)

const totalText = computed(() => (Number.isFinite(total.value) ? total.value.toLocaleString('zh-CN') : '—'))
const keywordActive = computed(() => Boolean(filters.value.keyword.trim()))

// 统计未就绪时用零值占位，避免模板里对 null 取属性。
const EMPTY_SUMMARY = { total: 0, critical: 0, warning: 0, info: 0, distinct_targets: 0 }
const summary = computed(() => stats.value?.summary ?? EMPTY_SUMMARY)
const buckets = computed(() => stats.value?.buckets ?? [])
const granularityText = computed(() =>
  stats.value ? (stats.value.granularity === 'day' ? '天' : '小时') : '—',
)

const hasFilter = computed(() => {
  const f = filters.value
  return Boolean(
    f.status ||
      f.condition_state ||
      f.severity ||
      f.keyword.trim() ||
      f.from ||
      f.to ||
      drilled.value ||
      preset.value !== '24h',
  )
})

// 明细端点没有 keyword 参数：关键字只在本页已加载的数据上过滤。
const visibleRows = computed(() => {
  const kw = filters.value.keyword.trim().toLowerCase()
  if (!kw) return rows.value
  return rows.value.filter((row) => {
    const hay = [row.title, row.type, row.component, row.resource_id, row.safe_message, row.resolution_reason]
      .filter(Boolean)
      .join(' ')
      .toLowerCase()
    return hay.includes(kw)
  })
})

const emptyText = computed(() => {
  if (keywordActive.value) return '本页没有命中关键字的告警'
  return hasFilter.value ? '没有符合筛选条件的告警' : '当前范围内没有告警'
})

function spaceText(row) {
  if (row.scope === 'platform') return '平台'
  if (row.scope === 'workspace') return row.workspace_id || '工作空间'
  return row.scope || '—'
}

/* ── 目标深链 ── */
// 控制服务 role → 组件名（与 systemStatus.js 的 SERVICE_COMPONENTS 对齐）
const CONTROL_ROLES = { api: 'dfc-api', sched: 'dfc-scheduler', resource: 'dfc-resource', node: 'dfc-node' }
// 裸节点 id：库中一律 `ids.new_id("node_")` + 12 位十六进制（dfc/common/ids.py:8），
// 形如 node_c40a6b19785f；没有 `node-` 形式（那是主机名，不是 id，不能当深链键）。
const BARE_NODE_ID = /^node_[0-9a-f]{8,}$/i

/**
 * 把告警 target 映射到定义它的页面条目；映射不了返回 null（保持纯文本）。
 * 目标格式见 dfc/services/monitor/write.py：node_component.<node>.<comp>、
 * identity.<node>、host_budget.<node>.exec_slots、sampler.<node>.<ch>、
 * control_service.<role>；执行侧 <execution_id>/<resource_id>（dfc/services/exec/source_alerts.py）。
 * 节点失联等告警的 target 就是裸 node_id（dfc/services/node/offline.py：
 * `dfc_alert.target = node_id`），单独识别成节点详情深链。
 */
function targetLink(target) {
  const text = String(target || '')
  if (!text) return null
  if (BARE_NODE_ID.test(text)) {
    return { path: '/nodes', query: { node: text } }
  }
  const parts = text.split('.')
  if (parts[0] === 'node_component' && parts[1]) {
    return { path: '/nodes', query: { node: parts[1], tab: 'components' } }
  }
  if (parts[0] === 'identity' && parts[1]) {
    return { path: '/nodes', query: { node: parts[1] } }
  }
  if (parts[0] === 'host_budget' && parts[1]) {
    return { path: '/nodes', query: { node: parts[1], tab: 'capacity' } }
  }
  if (parts[0] === 'sampler' && parts[1]) {
    return { path: '/nodes', query: { node: parts[1] } }
  }
  if (parts[0] === 'control_service' && CONTROL_ROLES[parts[1]]) {
    return { path: '/service-logs', query: { component: CONTROL_ROLES[parts[1]] } }
  }
  const [execId, resourceId] = text.split('/')
  if (execId && resourceId && /^exec/.test(execId)) {
    return { path: `/executions/${encodeURIComponent(execId)}` }
  }
  return null
}

/** 目标列取谁：优先 resource_id；后端对节点失联等行只回裸 node_id（alerts.py:687）时用它兜底。 */
function targetOf(row) {
  return String(row?.resource_id || row?.node_id || '')
}

/* ── 时间与数字 ── */
function pad2(n) {
  return String(n).padStart(2, '0')
}
function fmtTs(ms) {
  const d = new Date(ms)
  return `${d.getFullYear()}-${pad2(d.getMonth() + 1)}-${pad2(d.getDate())} ${pad2(d.getHours())}:${pad2(d.getMinutes())}:${pad2(d.getSeconds())}`
}
// 展示用：YYYY-MM-DD HH:MM
function dtText(value) {
  const text = String(value || '')
  return text.length >= 16 ? text.slice(0, 16) : text || '—'
}
function num(value) {
  const n = Number(value)
  return Number.isFinite(n) ? n : 0
}
function fmtNum(value) {
  return num(value).toLocaleString('zh-CN')
}
function pctText(part, whole) {
  const w = num(whole)
  if (!w) return '—'
  return `占比 ${Math.round((num(part) / w) * 100)}%`
}
function statNum(key) {
  if (!stats.value) return '—'
  return fmtNum(summary.value[key])
}

/* ── 统计结果规整（后端字段：buckets / summary / generated_at / coarsened） ── */
function normalizeBucket(raw) {
  const item = raw && typeof raw === 'object' ? raw : {}
  return {
    start: String(item.start || ''),
    end: String(item.end || ''),
    count: num(item.count),
    critical: num(item.critical),
    warning: num(item.warning),
    info: num(item.info),
  }
}
function inferGranularity(list) {
  if (!list.length) return 'hour'
  const span = Date.parse(list[0].end) - Date.parse(list[0].start)
  return Number.isFinite(span) && span >= 20 * 3600e3 ? 'day' : 'hour'
}
function normalizeStats(data) {
  const src = data && typeof data === 'object' ? data : {}
  const rawSummary = src.summary && typeof src.summary === 'object' ? src.summary : {}
  const list = (Array.isArray(src.buckets) ? src.buckets : []).map(normalizeBucket)
  // 按时间升序，后端顺序不作假设
  list.sort((a, b) => (a.start < b.start ? -1 : a.start > b.start ? 1 : 0))
  return {
    buckets: list,
    summary: {
      total: num(rawSummary.total),
      // 后端 acked 与 acknowledged 同值并存，等级分布只在 summary 里给。
      critical: num(rawSummary.critical),
      warning: num(rawSummary.warning),
      info: num(rawSummary.info),
      distinct_targets: num(rawSummary.distinct_targets),
    },
    granularity:
      src.granularity === 'day' || src.granularity === 'hour'
        ? src.granularity
        : inferGranularity(list),
    generated_at: src.generated_at || '',
    coarsened: Boolean(src.coarsened),
  }
}

/* ── 图表几何 ── */
const maxBucket = computed(() => buckets.value.reduce((max, b) => Math.max(max, b.count), 0) || 0)
// 只要有一段分项就按等级上色，否则统一退回「未分级」，避免旧端点下画出假三色
const hasLevelSplit = computed(() =>
  buckets.value.some((b) => b.count > 0 && (b.critical || b.warning || b.info)),
)
function segPct(count) {
  if (maxBucket.value <= 0) return '0%'
  return `${Math.min(100, (num(count) / maxBucket.value) * 100)}%`
}
function labelStep(list) {
  return Math.max(1, Math.ceil(list.length / 10))
}
function axisLabel(bucket, index) {
  if (index % labelStep(buckets.value) !== 0) return ''
  const start = String(bucket.start || '')
  if (stats.value?.granularity === 'day') return start.slice(5, 10)
  return start.slice(11, 16)
}
// 悬浮只报条数；时间段与分项留给下钻与明细。
function barCount(bucket) {
  const parts = []
  if (bucket.critical) parts.push(`严重 ${fmtNum(bucket.critical)}`)
  if (bucket.warning) parts.push(`警告 ${fmtNum(bucket.warning)}`)
  if (bucket.info) parts.push(`提示 ${fmtNum(bucket.info)}`)
  return parts.length
    ? `${fmtNum(bucket.count)} 条（${parts.join(' · ')}）`
    : `${fmtNum(bucket.count)} 条`
}
// 柱高按桶内总量归一；后端 buckets 逐桶给 critical/warning/info（三者和等于 count），
// 缺分项时整柱退化为灰色总量，避免旧端点下画出假三色。
function isActive(bucket) {
  return Boolean(drilled.value && drilled.value.start === bucket.start && drilled.value.end === bucket.end)
}

/* ── 请求 ── */
const rangeLabel = computed(() => {
  if (lastRange.value?.label) return lastRange.value.label
  return '时间范围加载中…'
})

function effectiveRange() {
  if (drilled.value) {
    return {
      from: drilled.value.start,
      to: drilled.value.end,
      label: `下钻：${dtText(drilled.value.start)} ~ ${dtText(drilled.value.end)}`,
    }
  }
  const f = filters.value
  if (preset.value === 'custom') {
    if (f.from && f.to) return { from: f.from, to: f.to, label: `自定义：${dtText(f.from)} ~ ${dtText(f.to)}` }
    return { from: '', to: '', label: '自定义：未选择时间范围' }
  }
  const now = Date.now()
  const from = fmtTs(now - (PRESET_MS[preset.value] || PRESET_MS['24h']))
  const to = fmtTs(now)
  return { from, to, label: `${PRESET_LABEL[preset.value] || ''}：${dtText(from)} ~ ${dtText(to)}` }
}

function listQuery(range) {
  return compactQuery({
    status: filters.value.status,
    condition_state: filters.value.condition_state,
    severity: filters.value.severity,
    from: range.from,
    to: range.to,
    page: page.value,
    size: size.value,
  })
}

// 统计端点只接时间范围与粒度（不含状态/等级/关键字），故统计卡与趋势按时间范围统计。
function statsQuery(range) {
  return compactQuery({
    from: range.from,
    to: range.to,
    granularity: 'auto',
  })
}

let reqSeq = 0

async function fetchList(range, seq) {
  loading.value = true
  try {
    const data = await api.get('/alerts', { query: listQuery(range) })
    if (seq !== reqSeq) return
    const parsed = pageOf(data, size.value)
    rows.value = parsed.items
    total.value = parsed.total
    scopeRevision.value = data?.scope_revision ?? null
    error.value = null
    // 筛选后当前页越过末页时回到第一页
    if (parsed.page > 1 && parsed.items.length === 0) {
      page.value = 1
      refreshAll()
    }
  } catch (e) {
    if (seq !== reqSeq) return
    error.value = errInfo(e)
    rows.value = []
    total.value = 0
    scopeRevision.value = null
  } finally {
    if (seq === reqSeq) loading.value = false
  }
}

async function fetchStats(range, seq) {
  statsLoading.value = true
  try {
    const data = await api.get('/alerts/stats', { query: statsQuery(range) })
    if (seq !== reqSeq) return
    stats.value = normalizeStats(data)
    statsError.value = null
  } catch (e) {
    if (seq !== reqSeq) return
    // 404 / 604 等一律显式报错，不静默降级
    statsError.value = errInfo(e)
    stats.value = null
  } finally {
    if (seq === reqSeq) statsLoading.value = false
  }
}

function refreshAll() {
  const seq = ++reqSeq
  const range = effectiveRange()
  lastRange.value = range
  fetchStats(range, seq)
  fetchList(range, seq)
}

/* ── 交互 ── */
function onPreset(value) {
  if (value !== 'custom') {
    filters.value.from = ''
    filters.value.to = ''
    range.value = null
  }
  drilled.value = null
  page.value = 1
  refreshAll()
}

function onRange(value) {
  const next = Array.isArray(value) ? value : []
  filters.value.from = next[0] || ''
  filters.value.to = next[1] || ''
  if (preset.value !== 'custom') preset.value = 'custom'
  drilled.value = null
  page.value = 1
  refreshAll()
}

function applyFilters() {
  drilled.value = null
  page.value = 1
  refreshAll()
}

function resetFilters() {
  filters.value = EMPTY_FILTERS()
  preset.value = '24h'
  range.value = null
  drilled.value = null
  page.value = 1
  refreshAll()
}

function onSizeChange() {
  page.value = 1
  refreshAll()
}

function toggleDrill(bucket) {
  if (!bucket || !num(bucket.count)) return
  if (isActive(bucket)) {
    clearDrill()
    return
  }
  drilled.value = { start: bucket.start, end: bucket.end }
  page.value = 1
  refreshAll()
}

function clearDrill() {
  drilled.value = null
  page.value = 1
  refreshAll()
}

/* ── 确认与详情 ── */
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
    refreshAll()
  } catch (e) {
    const info = errInfo(e)
    if (String(info?.message || '').includes('version_conflict')) {
      ElMessage.warning('该告警已被他人更新，已刷新列表')
      refreshAll()
    } else {
      ElMessage.error(info?.message || '确认失败')
    }
  } finally {
    ackBusy.value = false
  }
}

onMounted(refreshAll)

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

/* ── 统计面板 ── */
.stat-card {
  margin-bottom: var(--dfc-gap);
}
/* 等级色只在这一处定义：统计字体、图例色块、柱段全都引用它 */
.alert-page {
  --lv-critical: var(--dfc-danger, #dc2626);
  --lv-warning: #f59e0b;
  --lv-info: var(--dfc-primary, #3b82f6);
}
/* 四张卡按等级取色：总量中性、严重红、警告琥珀、提示蓝 */
.stat-value.danger {
  color: var(--lv-critical);
}
.stat-value.caution,
.stat-icon.caution {
  color: var(--lv-warning);
}
.stat-value.info {
  color: var(--lv-info);
}

/* ── 趋势面板 ── */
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
  align-items: center;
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
  flex-wrap: wrap;
}
.trend-note {
  font-size: 12px;
  color: var(--dfc-text-3);
}
.trend-note.warn {
  color: var(--dfc-warn);
}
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
.sw-total {
  background: #94a3b8;
}
.sw-critical {
  background: var(--lv-critical);
}
.sw-warning {
  background: var(--lv-warning);
}
.sw-info {
  background: var(--lv-info);
}
.trend-body {
  display: flex;
  flex-direction: column;
  gap: 8px;
  padding: 14px 16px 16px;
  min-height: 120px;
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
  flex-direction: column;
  justify-content: flex-end;
  gap: 1px;
  height: 158px;
  min-height: 2px;
  overflow: hidden;
}
.bar-seg {
  display: block;
  width: 100%;
  min-height: 0;
  border-radius: 2px 2px 0 0;
  transition: height 0.18s ease;
}
.seg-total {
  background: #94a3b8;
}
.seg-critical {
  background: var(--lv-critical);
}
.seg-warning {
  background: var(--lv-warning);
}
.seg-info {
  background: var(--lv-info);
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

/* ── 明细面板 ── */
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
.table-counts :deep(.el-button) {
  margin-left: 4px;
}
.muted {
  font-size: 12px;
  color: var(--dfc-text-3);
}

/* 工具栏式筛选：结构沿用全局 .filters */
.filters .w130 {
  width: 130px;
  min-width: 130px;
}
.filters .w140 {
  width: 140px;
  min-width: 140px;
}
.filters .w200 {
  width: 200px;
}
.filters .range-picker {
  width: 320px;
}
.filters .el-tag {
  flex: 0 0 auto;
}

.cell-stack {
  display: flex;
  flex-direction: column;
  gap: 2px;
  min-width: 0;
}
/* 目标可跳转到定义页：与全文其他深链一致，用主色下划线区分可点 */
.target-link {
  color: var(--dfc-primary, #3b82f6);
  text-decoration: none;
  cursor: pointer;
}
.target-link:hover {
  text-decoration: underline;
}
.alert-table :deep(.el-table__row) {
  cursor: pointer;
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
@media (max-width: 720px) {
  .filters .range-picker {
    width: 100%;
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
