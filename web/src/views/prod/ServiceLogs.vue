<!--
  系统状态页（契约 §9.17.2，模块 service_log）

  · 上区：系统服务（控制面进程）的运行状态；清单随服务增减，不在文案里写死数量。
    状态只做展示：没有上报就是 unknown / null，不推导、不补默认值。
  · 下区：点选某个服务后，按「scope + component + instance_id 精确一致」找日志来源，
    找不齐就明确说「无日志来源 / 进程标识不一致」，绝不对其它进程或同类首项降级。
  · 日志查看器保留 5s 有界轮询（仅当前选中组件、最多一个在途）、409 游标过期重取尾。
  · 节点组件状态不在此页展示：旧深链 /service-logs?node_id=... 直接引导到「节点管理」，
    避免同一份状态出现第二个不同步的入口。
-->
<template>
  <div class="page">
    <div class="page-head">
      <div>
        <div class="page-title">系统状态</div>
        <div class="page-sub">
          系统服务的运行状态；点选服务查看它最近的日志。
        </div>
      </div>
      <el-button size="small" :loading="statusLoading" @click="loadStatus">刷新状态</el-button>
    </div>

    <el-alert
      v-if="!canSee"
      type="warning"
      :closable="false"
      show-icon
      title="当前账号没有「系统状态」模块权限"
      description="系统状态与运行日志按模块授权。请管理员在「权限管理 → 模块权限」为当前角色开启 service_log。"
    />

    <template v-else>
      <section class="card">
        <div class="card-head">
          <div class="card-title">
            <span class="dot"></span>系统服务
            <span class="card-sub">点选查看最近日志</span>
          </div>
          <span class="dim small">快照 {{ statusRevision ?? '未知' }} · 每次刷新重新采样，不缓存状态</span>
        </div>
        <div class="card-body">
          <ErrorAlert v-if="statusError" :error="statusError" :retryable="true" @retry="loadStatus">
            <template #hint>
              <span class="hint">{{ statusHint }}</span>
            </template>
          </ErrorAlert>

          <div v-else-if="statusLoading && !rows.length" class="cell-note dim">正在读取组件状态…</div>

          <div v-else class="component-grid">
            <div
              v-for="row in rows"
              :key="row.component"
              class="component-cell"
              :class="{ selected: selected && selected.component === row.component }"
              role="button"
              tabindex="0"
              :aria-pressed="selected && selected.component === row.component ? 'true' : 'false'"
              @click="selectComponent(row)"
              @keydown.enter.prevent="selectComponent(row)"
              @keydown.space.prevent="selectComponent(row)"
            >
              <div class="component-name">
                <span>{{ componentLabel(row.component) }}</span>
                <span class="pill" :class="pillTone(serviceStatus(row).tone)"><span class="dot-sm"></span>{{ serviceStatus(row).text }}</span>
              </div>
              <div class="component-meta">
                <span>上报状态
                  <span class="pill" :class="pillTone(qualityText(row.quality).tone)"><span class="dot-sm"></span>{{ qualityText(row.quality).text }}</span>
                </span>
                <span v-if="row.stale" class="pill danger"><span class="dot-sm"></span>数据陈旧</span>
              </div>
              <div class="component-sub">最近心跳 {{ heartbeatText(row) }}</div>
              <div class="component-sub">最近上报 {{ row.last_seen_at ? fullTime(row.last_seen_at) : '—' }}</div>
              <div v-if="row.quality_reason" class="component-reason">{{ plainReason(row.quality_reason) }}</div>
              <div class="component-sub mono-sm">进程标识 {{ row.instance_id || '未知' }} · {{ evidenceText(row) }}</div>
            </div>
          </div>

          <div v-if="!statusError" class="legend-line">
            <span>运行中只表示进程在；就绪才表示可服务。没有心跳显示「未启动 / 没有心跳」，不用 0 或「在线」代替。</span>
          </div>
        </div>
      </section>

      <!--
        依赖服务：只表示「基本连接探测」（能完成一次 SQL 往返），不代表高可用或业务健康。
        区块始终存在：空记录 = 未上报，接口失败 = 不可用，绝不静默隐藏、绝不把 unknown 画成离线。
      -->
      <section class="card deps-card">
        <div class="card-head">
          <div class="card-title">
            <span class="dot"></span>依赖服务
            <span class="card-sub">基本连接探测 · 只表示该连接当时能完成一次 SQL 往返</span>
          </div>
          <el-button size="small" text :loading="depsLoading" @click="loadDependencies">重新检查</el-button>
        </div>
        <div class="card-body">
          <el-alert
            v-if="depsError"
            type="warning"
            :closable="false"
            show-icon
            title="依赖状态不可用"
            :description="depsHint"
          />
          <div v-else-if="depsLoading && !dependencies.length" class="cell-note dim">正在读取依赖状态…</div>
          <div v-else-if="!dependencies.length" class="cell-note dim">
            尚无依赖探测记录（未上报，不代表健康或未部署）。
          </div>
          <template v-else>
            <div v-for="dep in dependencies" :key="dep.key" class="dep-row">
              <span class="dep-name">{{ dep.name }}</span>
              <span class="pill" :class="pillTone(dependencyStatus(dep).tone)"><span class="dot-sm"></span>{{ dependencyStatus(dep).text }}</span>
              <span class="pill info plain">基本连接探测</span>
              <span class="dim small">最近尝试 {{ dep.checked_at ? fullTime(dep.checked_at) : '—' }}</span>
              <span class="dim small">上次成功 {{ dep.last_success_at ? fullTime(dep.last_success_at) : '未记录' }}</span>
              <span class="dim small">质量 {{ qualityText(dep.quality).text }}</span>
              <span
                v-if="dep.has_storage"
                class="dim small storage-size"
                :title="dep.storage_bytes === null ? '容量读取失败' : `${dep.storage_bytes} 字节`"
              >占用 {{ formatBytes(dep.storage_bytes) }}</span>
              <span class="dim small">{{ depSource(dep) }}</span>
              <span v-if="dep.quality_reason" class="dim small">{{ plainReason(dep.quality_reason) }}</span>
              <span v-if="dep.stale" class="pill muted">数据陈旧</span>
            </div>
          </template>
        </div>
      </section>

      <section v-if="selected" class="card logs-card">
        <div class="card-head">
          <div class="card-title">
            <span class="dot"></span>运行日志
            <span class="card-sub">{{ componentLabel(selected.component) }} · 尾随读取，不做全文检索</span>
          </div>
          <div class="toolbar">
            <el-switch v-model="autoRefresh" size="small" active-text="自动刷新" />
            <el-button size="small" :loading="tailLoading" @click="refreshTail">刷新</el-button>
            <el-button size="small" text :loading="sourceState === 'loading'" @click="openLogs">重新匹配来源</el-button>
            <el-button size="small" text @click="closeLogs">关闭</el-button>
          </div>
        </div>

        <div class="card-body">
          <!-- 身份：契约 §9.17 的 component:instance@host:pid，按段展示；缺哪段写「未提供」，不补默认值 -->
          <div class="src-bar">
            <div class="src-ident">
              <span class="src-cap">日志身份</span>
              <span class="src-seg">
                <span class="src-k">组件</span>
                <span class="mono src-v">{{ selected.component }}</span>
              </span>
              <span class="src-colon">:</span>
              <span class="src-seg">
                <span class="src-k">进程</span>
                <span class="mono src-v" :class="{ 'is-null': !selected.instance_id }">{{ selected.instance_id || '未提供' }}</span>
              </span>
              <span class="src-colon">@</span>
              <span class="src-seg">
                <span class="src-k">节点</span>
                <span class="mono src-v" :class="{ 'is-null': !selected.node_id }">{{ selected.node_id || '未提供' }}</span>
              </span>
            </div>
            <div class="src-actions">
              <el-tooltip
                v-if="selected.node_id"
                content="到节点管理查看该节点的容量、组件与预检"
                placement="top"
              >
                <el-button size="small" text @click="jumpNode">节点详情</el-button>
              </el-tooltip>
              <el-tooltip content="到运行监控按执行查看调度" placement="top">
                <el-button size="small" text @click="goRuntime">运行监控</el-button>
              </el-tooltip>
            </div>
          </div>

          <!-- 容量 / spool 状态条：只显示接口真的给了的读数，其余写口径 -->
          <div v-if="source" class="cap-strip">
            <div class="cap-item">
              <span class="cap-k">采集状态</span>
              <span class="pill" :class="collectionTone"><span class="dot-sm"></span>{{ collectionText }}</span>
            </div>
            <div class="cap-item">
              <span class="cap-k">来源世代</span>
              <span class="cap-v mono">{{ source.source_generation == null ? '—' : source.source_generation }}</span>
            </div>
            <div class="cap-item">
              <span class="cap-k">缓存窗口</span>
              <span class="cap-v mono">{{ cacheWindow }}</span>
            </div>
            <div class="cap-item">
              <span class="cap-k">最近接收</span>
              <span class="cap-v mono">{{ source.last_received_at ? fullTime(source.last_received_at) : '—' }}</span>
            </div>
            <div class="cap-item">
              <span class="cap-k">缺口</span>
              <span class="cap-v">{{ gapText }}</span>
            </div>
            <div class="cap-item">
              <span class="cap-k">来源登记</span>
              <span class="cap-v mono" title="接口每次最多扫描 256 个来源">{{ sourceTotal }} / 256</span>
            </div>
          </div>
          <div v-if="source" class="cap-note">
            容量口径：单源 4 × 16 MiB、保留 14 天；上报 spool 32 MiB/源、128 MiB/节点；接口 spool 64 MiB/源、1 GiB 全局（可观测性设计 §3.3）。
            接口不返回实时字节读数，这里不编造占用率。
          </div>

          <div class="filters">
            <el-select v-model="level" size="small" class="w110" placeholder="全部级别" @change="onFilterChange">
              <el-option v-for="l in LEVELS" :key="l.value || 'all'" :label="l.label" :value="l.value" />
            </el-select>
            <el-select v-model="windowMinutes" size="small" class="w130" @change="onFilterChange">
              <el-option label="最近 15 分钟" :value="15" />
              <el-option label="最近 1 小时" :value="60" />
              <el-option label="最近 24 小时" :value="1440" />
            </el-select>
            <el-input
              v-model="traceId"
              size="small"
              clearable
              class="w190"
              placeholder="trace_id（精确匹配）"
              @keyup.enter="onFilterChange"
              @clear="onFilterChange"
            />
            <el-input
              v-model="keyword"
              size="small"
              clearable
              class="kw"
              placeholder="关键字：消息 / logger / trace_id"
            />
            <span class="filter-hint">关键字只过滤已加载的这一页</span>
          </div>

          <div v-if="sourceState === 'loading'" class="cell-note dim">正在按组件与进程标识匹配日志来源…</div>

          <el-alert
            v-else-if="sourceState === 'instance_missing'"
            type="warning"
            :closable="false"
            show-icon
            title="进程标识不一致：状态缺少进程标识"
            description="无法确认日志来源属于当前进程；为避免串读其它进程，这里不选任何来源，也不回退到同类首项。"
          />

          <el-alert
            v-else-if="sourceState === 'no_source'"
            type="info"
            :closable="false"
            show-icon
            title="无日志来源"
            :description="'当前没有登记 ' + selected.component + (selected.instance_id ? ' / ' + selected.instance_id : '') + ' 的日志来源；上报接通后这里会出现最近日志。'"
          />

          <el-alert
            v-else-if="sourceState === 'mismatch'"
            type="warning"
            :closable="false"
            show-icon
            title="进程标识不一致"
            :description="'已登记来源的进程标识与当前组件状态不一致，不能猜用其它进程的日志。候选进程标识：' + (candidates.map((c) => c.instance_id || '（无进程标识）').join('、') || '无')"
          />

          <el-alert
            v-else-if="sourceState === 'unavailable'"
            type="warning"
            :closable="false"
            show-icon
            title="日志来源暂不可用"
            description="已精确匹配到来源，但它当前没有可读缓存（采集不可用或正在轮转）。不切换到其它进程，稍后再刷新。"
          />

          <ErrorAlert v-else-if="sourceError" :error="sourceError" :retryable="true" @retry="openLogs">
            <template #hint><span class="hint">{{ sourceHint }}</span></template>
          </ErrorAlert>

          <template v-else-if="source">
            <div v-if="pagePartial" class="warn-text small partial-note">本页不完整（来源有过期或缺口）</div>

            <ErrorAlert v-if="entriesError" :error="entriesError" :retryable="true" @retry="refreshTail">
              <template #hint><span class="hint">{{ entriesHint }}</span></template>
            </ErrorAlert>

            <el-alert
              v-else-if="noHistoryCache"
              type="info"
              :closable="false"
              show-icon
              title="暂无历史缓存"
              description="来源已登记，但这段时间没有可读缓存；0 条不等于进程没有日志输出。请稍后再刷新。"
            />

            <div v-else class="table-scroll log-scroll">
              <el-table
                class="dfc-list-table svc-log-table"
                :data="visibleItems"
                size="small"
                :row-key="rowKeyOf"
                :empty-text="emptyText"
              >
                <el-table-column type="expand" width="38">
                  <template #default="{ row }">
                    <div class="raw-wrap">
                      <div class="raw-meta">
                        <span class="raw-chip">第 {{ row.sequence }} 条</span>
                        <span class="raw-chip">世代 {{ row.generation == null ? '—' : row.generation }}</span>
                        <span class="raw-chip mono">{{ row.logger || '—' }}</span>
                        <span class="raw-chip mono">{{ fullTime(row.ts) }}</span>
                        <span v-if="row.truncated" class="pill warn"><span class="dot-sm"></span>已截断（单行 ≤ 8 KiB）</span>
                        <span class="spacer"></span>
                        <el-button v-if="row.trace_id" size="small" text @click="copyTrace(row)">复制 trace_id</el-button>
                      </div>
                      <pre class="raw-pre">{{ row.msg || '（空消息）' }}</pre>
                    </div>
                  </template>
                </el-table-column>
                <el-table-column label="时间" width="172">
                  <template #default="{ row }"><span class="mono-sm">{{ fullTime(row.ts) }}</span></template>
                </el-table-column>
                <el-table-column label="级别" width="94">
                  <template #default="{ row }">
                    <el-tag size="small" :type="levelType(row.level)" effect="plain">{{ row.level || '—' }}</el-tag>
                  </template>
                </el-table-column>
                <el-table-column label="logger" width="180" show-overflow-tooltip>
                  <template #default="{ row }"><span class="mono-sm">{{ row.logger || '—' }}</span></template>
                </el-table-column>
                <el-table-column label="消息" min-width="360">
                  <template #default="{ row }">
                    <span class="msg msg-clip" :title="row.msg || ''">{{ row.msg || '—' }}</span>
                  </template>
                </el-table-column>
                <el-table-column label="trace_id" width="150" show-overflow-tooltip>
                  <template #default="{ row }">
                    <span class="mono-sm">{{ row.trace_id || '—' }}</span>
                  </template>
                </el-table-column>
              </el-table>
            </div>

            <div class="log-foot">
              <span class="dim small">
                {{ visibleItems.length }} / {{ items.length }} 条
                <template v-if="keyword.trim()">（当前页关键字过滤）</template>
                · {{ autoRefresh ? '每 5 秒刷新最新' : '自动刷新已关闭' }}
                · 按世代 + sequence 排序，不按时钟
              </span>
              <span class="spacer"></span>
              <el-button v-if="olderCursor" size="small" :loading="olderLoading" @click="loadOlder">加载更早</el-button>
              <span v-else-if="items.length" class="dim small">已到可读窗口起点</span>
            </div>
          </template>
        </div>
      </section>
    </template>
  </div>
</template>

<script setup>
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import {
  SERVICE_COMPONENTS,
  getSystemStatusDependencies,
  getSystemStatusServices,
} from '@/api/systemStatus'
import { listServiceLogEntries, listServiceLogSources } from '@/api/serviceLog'
import { useSession } from '@/stores/session'
import { arrayOf, copyText, errInfo } from '@/utils/prod'
import { fullTime } from '@/utils/format'
import { ageText, componentLabel } from '@/utils/components'

const session = useSession()
const canSee = computed(() => session.canSeeServiceLog === true)

const LEVELS = [
  { value: '', label: '全部级别' },
  { value: 'DEBUG', label: 'DEBUG' },
  { value: 'INFO', label: 'INFO' },
  { value: 'WARNING', label: 'WARNING' },
  { value: 'ERROR', label: 'ERROR' },
]

const POLL_MS = 5000
const PAGE_LIMIT = 100

/* ---------------- 控制服务状态 ---------------- */
const rows = ref([])
const statusRevision = ref(null)
const statusLoading = ref(false)
const statusError = ref(null)
const statusSeq = ref(0)

const statusHint = computed(() => {
  const code = statusError.value?.code
  if (code === 403) return '当前角色没有 service_log 模块权限，联系管理员在「权限管理 → 模块权限」开启。'
  if (code === 503) return '服务端尚未生成状态快照，稍后再试；这期间不显示猜测值。'
  if (code === 404) return '接口不存在或服务未就绪，确认后端版本已包含 §9.17 端点。'
  if (code === 429) return '请求过于频繁，稍等几秒再刷新。'
  return '读取组件状态失败，可重试；状态未知不代表服务异常。'
})

/** 控制面服务清单：接口缺项时保留占位，但状态一律 unknown，不推导。 */
function mergeRows(items) {
  const byComponent = new Map()
  for (const item of items) {
    if (item && typeof item === 'object' && item.component) byComponent.set(item.component, item)
  }
  return SERVICE_COMPONENTS.map(
    (component) =>
      byComponent.get(component) || {
        component,
        instance_id: null,
        liveness: 'unknown',
        readiness: 'unknown',
        quality: 'unknown',
        quality_reason: '尚未采集到可信证据',
        age_sec: null,
        last_seen_at: null,
        stale: false,
        evidence_source: 'none',
      },
  )
}

async function loadStatus() {
  const seq = ++statusSeq.value
  statusLoading.value = true
  statusError.value = null
  try {
    const payload = await getSystemStatusServices()
    if (seq !== statusSeq.value) return
    rows.value = mergeRows(arrayOf(payload?.items))
    statusRevision.value = payload?.snapshot_revision ?? null
  } catch (e) {
    if (seq !== statusSeq.value) return
    statusError.value = errInfo(e)
    rows.value = []
  } finally {
    if (seq === statusSeq.value) statusLoading.value = false
  }
}

/* ---------------- 路由（旧深链兼容） ---------------- */
const route = useRoute()
const router = useRouter()

/* ---------------- 白话状态映射 ---------------- */
const QUALITY_UI = {
  valid: { text: '正常', type: 'success', tone: 'is-ok' },
  stale: { text: '已过期', type: 'warning', tone: 'is-warn' },
  unknown: { text: '未上报', type: 'warning', tone: 'is-idle' },
}

/** 上报状态：valid → 正常；unknown → 未上报；其它值不乐观显示。 */
function pillTone(tone) {
  if (tone === 'is-ok') return 'ok'
  if (tone === 'is-warn') return 'warn'
  if (tone === 'is-bad') return 'danger'
  if (tone === 'is-idle') return 'muted'
  return ''
}

function qualityText(quality) {
  const key = typeof quality === 'string' ? quality.trim().toLowerCase() : ''
  return QUALITY_UI[key] || { text: '未知', type: 'info', tone: 'is-idle' }
}

/**
 * 控制服务状态一句话：运行中·就绪 / 运行中·未就绪 / 未启动·没有心跳 / 已退出 / 未知。
 * 只按机器值映射，不做任何推断。
 */
function serviceStatus(row) {
  const liveness = row?.liveness
  const readiness = row?.readiness
  if (liveness === 'alive' && readiness === 'ready') return { text: '运行中 · 就绪', type: 'success', tone: 'is-ok' }
  if (liveness === 'alive' && readiness === 'not_ready') return { text: '运行中 · 未就绪', type: 'warning', tone: 'is-bad' }
  if (liveness === 'exited') return { text: '已退出', type: 'danger', tone: 'is-bad' }
  if (liveness === 'unknown' && row?.reason_code === 'not_collected') {
    return { text: '未启动 / 没有心跳', type: 'info', tone: 'is-idle' }
  }
  return { text: '未知', type: 'info', tone: 'is-idle' }
}

function heartbeatText(row) {
  if (row?.reason_code === 'not_collected' && row?.age_sec == null) return '没有心跳'
  return ageText(row?.age_sec)
}

/** 依赖服务状态：在线 / 运行中·未就绪 / 离线 / 未知。 */
function dependencyStatus(dep) {
  const liveness = dep?.liveness
  const readiness = dep?.readiness
  // 只是「基本连接探测」的读数：unknown 一律中性，不画成离线/红色。
  if (liveness === 'alive' && readiness === 'ready') return { text: '在线', type: 'success', tone: 'is-ok' }
  if (liveness === 'alive' && readiness === 'not_ready') return { text: '运行中 · 未就绪', type: 'warning', tone: 'is-warn' }
  if (liveness === 'exited') return { text: '离线', type: 'danger', tone: 'is-bad' }
  return { text: '未知', type: 'info', tone: '' }
}

/** 质量原因转白话：不出现「证据」字样。 */
const REASON_TEXT = { 尚未采集到可信证据: '尚未收到监控上报' }

function plainReason(reason) {
  const text = typeof reason === 'string' ? reason.trim() : ''
  if (!text) return ''
  return (REASON_TEXT[text] || text).replace(/证据/g, '上报')
}

function evidenceText(row) {
  if (!row.evidence_source || row.evidence_source === 'none') return '无上报来源'
  return '来源 ' + row.evidence_source
}

/* ---------------- 依赖服务（数据库等，基本连接探测） ---------------- */
const dependencies = ref([])
const depsLoading = ref(false)
const depsError = ref(null)

const DEP_LABELS = { pgsql: '数据库 PostgreSQL', postgres: '数据库 PostgreSQL', postgresql: '数据库 PostgreSQL' }

function normalizeDependencies(payload) {
  const raw = payload?.items ?? payload?.dependencies ?? (Array.isArray(payload) ? payload : payload ? [payload] : [])
  const list = arrayOf(raw)
  const out = []
  for (const item of list) {
    if (!item || typeof item !== 'object') continue
    const key = String(item.component || item.name || '').trim()
    if (!key) continue
    out.push({
      key,
      name: DEP_LABELS[key.toLowerCase()] || item.label || item.name || key,
      liveness: item.liveness ?? 'unknown',
      readiness: item.readiness ?? 'unknown',
      quality: item.quality ?? 'unknown',
      quality_reason: item.quality_reason ?? null,
      evidence_source: item.evidence_source ?? null,
      checked_at: item.checked_at ?? item.last_seen_at ?? item.observed_at ?? null,
      // 契约 §9.17.2：last_success_at 是上次成功；后端字段缺失时如实显示「未记录」。
      last_success_at: item.last_success_at ?? null,
      age_sec: typeof item.age_sec === 'number' && Number.isFinite(item.age_sec) ? item.age_sec : null,
      stale: item.stale === true,
      received_at: item.received_at ?? null,
      // 只有后端给了 `storage_bytes` 才展示容量（PostgreSQL 且 alive）；null=读取失败，不得画成 0。
      has_storage: Object.prototype.hasOwnProperty.call(item, 'storage_bytes'),
      storage_bytes: typeof item.storage_bytes === 'number' && Number.isFinite(item.storage_bytes) && item.storage_bytes >= 0
        ? Math.round(item.storage_bytes)
        : null,
    })
  }
  return out
}

/**
 * 依赖状态始终请求、始终展示区块（task-24 要求）：
 * - 无记录 → 「尚无依赖探测记录」（未上报）；
 * - 请求失败 → 「依赖状态不可用」，不隐藏、不伪造全绿。
 */
async function loadDependencies() {
  depsLoading.value = true
  depsError.value = null
  try {
    const payload = await getSystemStatusDependencies()
    dependencies.value = normalizeDependencies(payload)
  } catch (e) {
    dependencies.value = []
    depsError.value = errInfo(e)
  } finally {
    depsLoading.value = false
  }
}

const depsHint = computed(() => {
  const code = depsError.value?.code
  if (code === 403) return '当前角色没有 service_log 模块权限，无法读取依赖状态。'
  if (code === 503) return '服务端暂时读不到依赖探测结果；这不代表数据库离线。'
  if (code === 404) return '接口不存在或服务未就绪，需要后端版本包含 §9.17 依赖端点。'
  if (code === 429) return '请求过于频繁，稍等几秒再点「重新检查」。'
  return '未能读取依赖状态；这不代表数据库离线，可稍后重试。'
})

/** 容量：B/KB/MB/GB 自适应、1 位小数；null（读取失败）显示「—」，绝不显示 0。 */
function formatBytes(bytes) {
  if (typeof bytes !== 'number' || !Number.isFinite(bytes) || bytes < 0) return '—'
  if (bytes < 1024) return `${bytes} B`
  const units = ['KB', 'MB', 'GB', 'TB', 'PB']
  let value = bytes / 1024
  let unit = 0
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024
    unit += 1
  }
  return `${value.toFixed(1)} ${units[unit]}`
}

/** 依赖状态的来源白话：服务自检 / 监控上报 / 未标明。 */
function depSource(dep) {
  const source = dep?.evidence_source
  if (source === 'self') return '来源：服务自检'
  if (source === 'monitor') return '来源：监控上报'
  if (!source || source === 'none') return '来源：未标明'
  return '来源：' + source
}

/* ---------------- 日志：选择 / 来源匹配 ---------------- */
const selected = ref(null)
const source = ref(null)
/** 本次扫描到的来源登记数（接口不返回 total，按分页累计） */
const sourceTotal = ref(0)
const candidates = ref([])
const sourceState = ref('idle') // idle | loading | ready | no_source | instance_missing | mismatch | error
const sourceError = ref(null)
const viewerSeq = ref(0)

const sourceHint = computed(() => {
  const code = sourceError.value?.code
  if (code === 403) return '当前角色没有 service_log 模块权限，无法读取日志来源。'
  if (code === 503) return '日志服务尚未就绪；来源登记接通后再试。'
  if (code === 429) return '请求过于频繁，稍等几秒再试。'
  return '读取日志来源失败，可重试；这不影响上面的组件状态。'
})

function resetLogs() {
  viewerSeq.value++
  stopPoll()
  source.value = null
  candidates.value = []
  sourceState.value = 'idle'
  sourceError.value = null
  entriesError.value = null
  items.value = []
  olderCursor.value = null
  olderLoading.value = false
  tailLoading.value = false
}

function isSelected(row) {
  return !!selected.value && !!row && selected.value.component === row.component
}

function selectComponent(row) {
  if (isSelected(row)) return
  selected.value = { ...row, scope: 'control' }
  autoRefresh.value = true
  resetLogs()
  openLogs()
}

function closeLogs() {
  selected.value = null
  resetLogs()
}

async function collectSources() {
  const collected = []
  let cursor = null
  for (let i = 0; i < 10; i++) {
    const page = await listServiceLogSources({ cursor, limit: 200 })
    collected.push(...arrayOf(page?.items))
    cursor = page?.next_cursor || null
    if (!cursor || !page?.has_more) break
  }
  return collected
}

function applyMatch(all) {
  const target = selected.value
  // 契约：scope + component + instance_id 全部一致才算同一来源，绝不降级到同类首项。
  const sameClass = all.filter((s) => s && s.scope === 'control' && s.component === target.component)
  if (!sameClass.length) return { state: 'no_source', source: null, candidates: [] }
  if (!target.instance_id) return { state: 'instance_missing', source: null, candidates: sameClass }
  const exact = sameClass.filter((s) => s.instance_id === target.instance_id)
  if (!exact.length) return { state: 'mismatch', source: null, candidates: sameClass }
  exact.sort((a, b) => Number(b.source_generation ?? 0) - Number(a.source_generation ?? 0))
  const best = exact[0]
  return {
    state: best.collection_state === 'unavailable' ? 'unavailable' : 'ready',
    source: best,
    candidates: [],
  }
}

async function openLogs() {
  const target = selected.value
  if (!target) return
  const seq = ++viewerSeq.value
  sourceState.value = 'loading'
  sourceError.value = null
  source.value = null
  candidates.value = []
  try {
    const all = await collectSources()
    if (seq !== viewerSeq.value) return
    sourceTotal.value = all.length
    const matched = applyMatch(all)
    if (seq !== viewerSeq.value) return
    candidates.value = matched.candidates
    source.value = matched.source
    sourceState.value = matched.state
    if (matched.state === 'ready') {
      await refreshTail()
    }
  } catch (e) {
    if (seq !== viewerSeq.value) return
    sourceState.value = 'error'
    sourceError.value = errInfo(e)
  }
}

/* ---------------- 日志：条目 ---------------- */
const items = ref([])
const itemsError = ref(null)
const entriesError = itemsError
const tailLoading = ref(false)
const olderLoading = ref(false)
const olderCursor = ref(null)
const pagePartial = ref(false)
const noHistoryCache = computed(
  () => sourceState.value === 'ready' && !!source.value && !tailLoading.value && items.value.length === 0 && !olderCursor.value && !pagePartial.value,
)
const level = ref('')
const keyword = ref('')
const traceId = ref('')
const windowMinutes = ref(15)
const autoRefresh = ref(true)
const entriesHint = computed(() => {
  const code = entriesError.value?.code
  if (code === 403) return '当前角色没有 service_log 模块权限。'
  if (code === 404) return '日志来源已不存在（可能被重新登记），点「刷新」重新匹配来源。'
  if (code === 409) return '日志游标或去重窗口已过期，已尝试重新从最新开始。'
  if (code === 503) return '日志服务尚未就绪；来源可能已登记但缓存还没接通。'
  if (code === 429) return '请求过于频繁，稍后再试。'
  return '读取日志失败，可重试；失败不代表组件异常。'
})

const visibleItems = computed(() => {
  // 接口按 sequence 升序返回（契约要求，游标依赖该顺序）；
  // 展示时倒序，让最新一条在最上面。
  const kw = keyword.value.trim().toLowerCase()
  const list = kw
    ? items.value.filter((row) =>
        [row.msg, row.logger, row.trace_id]
          .filter(Boolean)
          .some((v) => String(v).toLowerCase().includes(kw)),
      )
    : items.value
  return list.slice().reverse()
})

/* ---------------- 日志：身份 / 容量 / 跳转 ---------------- */
const COLLECTION_TEXT = {
  available: '采集可用',
  stale: '采集已过期',
  unavailable: '采集不可用',
}
const COLLECTION_TONE = { available: 'ok', stale: 'warn', unavailable: 'danger' }

const collectionText = computed(() => COLLECTION_TEXT[source.value?.collection_state] || '未标明')
const collectionTone = computed(() => COLLECTION_TONE[source.value?.collection_state] || 'muted')

/** 缓存窗口：oldest_available_at → last_received_at；缺一端就写「未提供」。 */
const cacheWindow = computed(() => {
  const s = source.value
  if (!s) return '—'
  const from = s.oldest_available_at ? fullTime(s.oldest_available_at) : '未提供'
  const to = s.last_received_at ? fullTime(s.last_received_at) : '未提供'
  return `${from} → ${to}`
})

/** 缺口：契约给了 gaps 就报数量与区间，没给就写「未报告」，不写 0。 */
const gapText = computed(() => {
  const gaps = source.value?.gaps
  if (!Array.isArray(gaps)) return '未报告'
  if (!gaps.length) return '无缺口'
  const first = gaps[0] || {}
  const range = first.from_sequence != null || first.to_sequence != null
    ? `（${first.from_sequence ?? '?'}–${first.to_sequence ?? '?'}）`
    : ''
  return `${gaps.length} 处${range}`
})

/** 空表要分三种：没缓存 / 过滤后为空 / 服务端确实没有这一窗口的日志。 */
const emptyText = computed(() => {
  if (keyword.value.trim() || traceId.value.trim()) {
    return '当前页没有匹配的日志；关键字与 trace_id 只作用于已加载的这一页'
  }
  return '该时间窗内没有日志；0 条只代表这段窗口没有可读缓存，不等于进程没有输出'
})

function rowKeyOf(row) {
  return `${row?.generation ?? 0}-${row?.sequence ?? 0}-${row?.ts ?? ''}`
}

async function copyTrace(row) {
  if (!row?.trace_id) return
  const ok = await copyText(row.trace_id)
  if (ok) ElMessage.success('trace_id 已复制')
  else ElMessage.warning('复制失败，请手动选中 trace_id')
}

function jumpNode() {
  const nodeId = selected.value?.node_id
  if (!nodeId) return
  router.push({ path: '/nodes', query: { node: nodeId } })
}

function goRuntime() {
  router.push({ path: '/executions' })
}

function timeRange() {
  const to = new Date()
  const from = new Date(to.getTime() - windowMinutes.value * 60000)
  return { from: from.toISOString(), to: to.toISOString() }
}

function levelType(l) {
  if (l === 'ERROR') return 'danger'
  if (l === 'WARNING') return 'warning'
  if (l === 'DEBUG') return 'info'
  return 'success'
}

async function fetchPage({ cursor = null } = {}) {
  if (!source.value) return null
  return listServiceLogEntries(source.value.source_id, {
    cursor,
    limit: PAGE_LIMIT,
    level: level.value || undefined,
    traceId: traceId.value.trim() || undefined,
    ...timeRange(),
  })
}

async function refreshTail() {
  if (!source.value || tailLoading.value) return
  tailLoading.value = true
  try {
    const page = await fetchPage()
    items.value = arrayOf(page?.items)
    olderCursor.value = page?.has_more ? page.next_cursor || null : null
    pagePartial.value = page?.partial === true
    itemsError.value = null
  } catch (e) {
    const info = errInfo(e)
    if (info.code === 409) {
      // 取尾不带游标仍过期：说明来源轮转，重新匹配一次来源（不清空当前选中组件）
      ElMessage.warning('日志游标已过期，已重新匹配来源并取最新。')
      tailLoading.value = false
      sourceState.value = 'loading'
      await openLogs()
      return
    }
    itemsError.value = info
    items.value = []
  } finally {
    tailLoading.value = false
  }
}

async function loadOlder() {
  if (!olderCursor.value || olderLoading.value) return
  olderLoading.value = true
  try {
    const page = await fetchPage({ cursor: olderCursor.value })
    const more = arrayOf(page?.items)
    items.value = items.value.concat(more)
    olderCursor.value = page?.has_more ? page.next_cursor || null : null
    if (page?.partial) pagePartial.value = true
  } catch (e) {
    const info = errInfo(e)
    if (info.code === 409) {
      ElMessage.warning('日志游标或去重窗口已过期，已重新从最新开始。')
      olderCursor.value = null
      await refreshTail()
      return
    }
    ElMessage.warning(info.message || '加载更早日志失败')
  } finally {
    olderLoading.value = false
  }
}

function onFilterChange() {
  olderCursor.value = null
  items.value = []
  refreshTail()
}

/* ---------------- 5s 有界轮询（只针对当前选中组件） ---------------- */
let timer = null

function startPoll() {
  stopPoll()
  timer = window.setInterval(() => {
    if (!autoRefresh.value || !selected.value || !source.value) return
    if (document.hidden) return
    refreshTail()
  }, POLL_MS)
}

function stopPoll() {
  if (timer !== null) {
    window.clearInterval(timer)
    timer = null
  }
}

watch([autoRefresh, source], () => {
  if (autoRefresh.value && source.value && selected.value) startPoll()
  else stopPoll()
})

onMounted(async () => {
  if (!canSee.value) return
  loadDependencies()
  await loadStatus()
  // 旧深链：节点组件状态已统一到「节点管理」，这里不再重复实现查询入口。
  if (String(route.query.node_id || '').trim()) {
    ElMessage.info('节点组件状态请到「节点管理」查看。')
    router.replace({ path: '/nodes' })
  }
})

onBeforeUnmount(() => {
  stopPoll()
  viewerSeq.value++
})
</script>

<style scoped>
.page { display: flex; flex-direction: column; gap: 14px; }
.page-head { display: flex; align-items: flex-start; justify-content: space-between; gap: 12px; }
.page-title { font-size: 20px; font-weight: 650; color: var(--dfc-text); }
.page-sub { margin-top: 4px; font-size: 13px; color: var(--dfc-text-3); }
.small { font-size: 12px; }
.dim { color: var(--dfc-text-3); }
.warn-text { color: var(--dfc-warn); }
.spacer { flex: 1; }
.toolbar { display: flex; align-items: center; gap: 8px; }

.component-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(190px, 1fr));
  gap: 10px;
}
.component-cell {
  min-width: 0;
  padding: 10px 12px;
  border: 1px solid var(--dfc-line);
  border-radius: 8px;
  background: var(--dfc-surface-2);
  cursor: pointer;
  transition: border-color 0.15s, box-shadow 0.15s;
}
.component-cell:hover { border-color: var(--dfc-primary); }
.component-cell:focus-visible { outline: 2px solid var(--dfc-primary); outline-offset: 1px; }
.component-cell.selected {
  border-color: var(--dfc-primary);
  box-shadow: 0 0 0 1px var(--dfc-primary) inset;
  background: var(--dfc-primary-soft);
}
.component-name {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  font-size: 13px;
  font-weight: 600;
}
.component-head { display: flex; align-items: center; flex-wrap: wrap; gap: 8px; }
.component-head .component-name { flex: 0 1 auto; margin-right: auto; }
.empty-hint { padding: 8px 0; font-size: 13px; }
.component-meta {
  display: flex;
  gap: 14px;
  margin-top: 8px;
  font-size: 12px;
  color: var(--dfc-text-2);
}
.component-meta > span { display: inline-flex; align-items: center; gap: 4px; }
.component-sub {
  display: flex;
  align-items: center;
  gap: 6px;
  margin-top: 6px;
  font-size: 12px;
  color: var(--dfc-text-3);
}
.component-reason { margin-top: 6px; font-size: 12px; color: var(--dfc-warn); }
.legend-line { margin-top: 10px; font-size: 12px; color: var(--dfc-text-3); }
.status-text { font-size: 13px; font-weight: 600; white-space: nowrap; }
.status-text.is-ok { color: var(--dfc-success); }
.status-text.is-bad { color: var(--dfc-danger); }
.status-text.is-idle { color: var(--dfc-text-3); font-weight: 400; }

.deps-card .card-body { display: flex; flex-direction: column; gap: 8px; }
.dep-row { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; font-size: 13px; }
.dep-name { font-weight: 600; }
.storage-size { font-variant-numeric: tabular-nums; white-space: nowrap; }

.logs-card .card-body { display: flex; flex-direction: column; gap: 10px; }
.filters { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
.filters .w110 { width: 110px; }
.filters .w130 { width: 130px; }
.filters .kw { width: 260px; }
.partial-note { margin-bottom: 8px; }
.log-scroll { max-height: 420px; overflow: auto; }
.msg { white-space: pre-wrap; word-break: break-word; }
.log-foot { display: flex; align-items: center; gap: 8px; }
.cell-note { padding: 4px 0; font-size: 13px; }
.hint { font-size: 12px; color: var(--dfc-text-2); }
.mono-sm { font-family: var(--dfc-mono, ui-monospace, SFMono-Regular, Menlo, monospace); font-size: 12px; }

/* ── 日志身份条 ───────────────────────────────────────── */
.src-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  flex-wrap: wrap;
  padding: 9px 12px;
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius-sm);
  background: var(--dfc-surface-2);
}
.src-ident { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; min-width: 0; }
.src-cap {
  font-size: 11.5px;
  color: var(--dfc-text-3);
  letter-spacing: 0.02em;
  margin-right: 2px;
}
.src-seg {
  display: inline-flex;
  align-items: baseline;
  gap: 5px;
  min-width: 0;
  padding: 2px 8px;
  border: 1px solid var(--dfc-line-strong);
  border-radius: var(--dfc-radius-xs);
  background: var(--dfc-surface);
}
.src-k { font-size: 11px; color: var(--dfc-text-3); }
.src-v {
  font-size: 12px;
  color: var(--dfc-text);
  max-width: 260px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.src-v.is-null { color: var(--dfc-warn); }
.src-colon { color: var(--dfc-text-3); font-family: var(--dfc-mono, monospace); }
.src-actions { display: inline-flex; align-items: center; gap: 4px; }

/* ── 容量 / spool 状态条 ──────────────────────────────── */
.cap-strip {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px 18px;
  padding: 8px 12px;
  border: 1px dashed var(--dfc-line-strong);
  border-radius: var(--dfc-radius-sm);
  background: var(--dfc-surface);
}
.cap-item { display: inline-flex; align-items: center; gap: 6px; min-width: 0; }
.cap-k { font-size: 11.5px; color: var(--dfc-text-3); white-space: nowrap; }
.cap-v { font-size: 12px; color: var(--dfc-text-2); white-space: nowrap; }
.cap-note { font-size: 11.5px; line-height: 1.7; color: var(--dfc-text-3); }

.filters .w190 { width: 190px; }
.filter-hint { font-size: 11.5px; color: var(--dfc-text-3); }

/* ── 行展开：原文按等宽、保留换行 ─────────────────────── */
.msg-clip {
  display: -webkit-box;
  -webkit-line-clamp: 2;
  -webkit-box-orient: vertical;
  overflow: hidden;
}
.raw-wrap { padding: 4px 12px 10px 46px; }
.raw-meta { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; margin-bottom: 6px; }
.raw-chip {
  display: inline-flex;
  align-items: center;
  height: 20px;
  padding: 0 7px;
  border-radius: var(--dfc-radius-xs);
  background: var(--dfc-surface-2);
  border: 1px solid var(--dfc-line);
  font-size: 11.5px;
  color: var(--dfc-text-2);
}
.raw-pre {
  margin: 0;
  padding: 10px 12px;
  max-height: 320px;
  overflow: auto;
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius-sm);
  background: var(--dfc-surface-2);
  font-family: var(--dfc-mono, ui-monospace, SFMono-Regular, Menlo, monospace);
  font-size: 12px;
  line-height: 1.65;
  color: var(--dfc-text);
  white-space: pre-wrap;
  word-break: break-word;
  tab-size: 4;
}
</style>
