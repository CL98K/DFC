<!--
  总览

  契约：docs/design/接口契约.md §9.1 `GET /overview`
  data = {datasources, datasources_error, models, flows, nodes_online, nodes_total,
          running_executions, today_rows, recent:[…4 条倒序], flow:{…完整流程含 steps}}
  另含若干**向后兼容的增量键**（超出 §9.1 最小集合，老客户端忽略即可）：
    alerts           {open, acked, critical, warning, info, items:[…最多 5 条, 与 GET /alerts 元素同构]}
    executions_today {total, succeeded, failed, running, stopped}
    nodes            {online, lost, draining, total}
    published        {models, flows}
    schedule_next    {flow_id, flow, cron, next_run}（无启用调度时为 {}）
    rows_hourly      {date:"YYYY-MM-DD", granularity:"hour", total,
                      buckets:[{hour:0..23, rows, executions}] 固定 24 项}
                      「处理数据（按小时）」柱状图数据源，按 `?date=` 所选日期聚合；
                      标题文案由 `hourlyTitle` 计算：统计日=服务端今天才写「今日」，
                      历史日期写实际日期（如「2026-11-20 处理数据（按小时）」），不得写死：
                     · hour 必然存在；rows/executions 缺失（null）时柱高按 0 画、tooltip 显示「—」，
                       不得把缺失当成真实的 0。
                     · 整个键缺失或形状不对（非对象 / buckets 非数组）→ 卡内显示「暂无小时统计」，
                       不渲染一排 0。
                     · `date` 是**实际聚合的那一天**（不是本地选择值），与本地今天不同时不高亮「当前小时」柱。
                     · `total` 与 `today_rows` 同源同值（所选日期合计），本页不再单独展示，
                       保留键名是为了不破坏实时推送白名单与既有测试。
  · 日期选择器只影响 `today_rows` / `rows_hourly` 两项；`executions_today` 等仍是「今天」口径。
    接口增量为可选 query `?date=YYYY-MM-DD`（缺省今天，非法 400 `common.bad_param`），
    §9.1 表格尚未记载该参数，属向后兼容的增量，待设计同步到契约。
  · 看历史日期时不接受这两项的实时推送：WS 的 `overview` 快照与 `counters.updated` 永远是今天的
    口径，合并进来会把用户正在翻看的那一天悄悄改写成今天（推送里的其它计数照常合并）。
  · `datasources_error` 为真表示数据源统计失败（其它统计仍然可信），必须单独提示，不能把 0 当正常值。
  · 缺失值（null/undefined）一律显示「—」或「未知」，**不得显示成 0**（契约 §7.3 / 架构硬约定）。
  · `recent` 固定 4 条，字段与执行列表项一致（elapsed_ms/blocks_done/blocks_total/steps_done/steps_total/rows_total）。
  · 统计块可点击跳转到对应功能页（数据源/模型/流程/节点/执行/告警），路由均来自侧栏既有条目。
  · 告警与统计同源于 `overview` payload，故实时推送替换 `data` 时本页数字与「告警中心」口径一致，
    不会出现「首页说 2 条、告警页说 3 条」的漂移。
  · message 只做文本插值，禁止 v-html。
-->
<template>
  <div class="page ov">
    <div class="page-head">
      <div class="page-heading">
        <div class="page-title">
          全局总览
          <span class="page-badge">{{ degraded ? '降级轮询' : '实时' }}</span>
        </div>
        <p class="page-desc">平台运行全景：资产规模、执行与告警、今日处理流量与主流程。</p>
      </div>
      <div class="page-actions">
        <span v-if="updatedAt" class="upd num">更新于 {{ updatedAt }}</span>
        <el-button size="small" :loading="loading" @click="load">刷新</el-button>
      </div>
    </div>

    <ErrorAlert v-if="error" :error="error" retryable class="mb16" @retry="load" />

    <el-alert v-if="degraded" type="warning" :closable="false" show-icon class="degrade-note">
      <template #title>
        实时推送已降级，改为定时轮询{{ hint ? `：${hint}` : '' }}
      </template>
    </el-alert>

    <section class="kpi-section">
      <div class="sec-head">
        <span class="sec-title">运行态势</span>
        <span class="svc" :class="`svc-${svc.tone}`" :title="svc.detail">
          <i class="svc-dot"></i>{{ svc.text }}
        </span>
      </div>
      <div class="kpi-grid">
        <OverviewKpiTile
          v-for="k in kpiTiles"
          :key="k.label"
          :label="k.label"
          :value="k.value"
          :unit="k.unit"
          :foot="k.foot"
          :foot-tone="k.footTone"
          :tone="k.tone"
          :to="k.to"
          :loading="loading && !loadedOnce"
        />
      </div>
    </section>

    <div class="ov-main">
      <section class="card recent-card">
        <div class="card-head">
          <div class="card-title">
            最近执行
            <span class="card-sub">固定 4 条 · 按开始时间倒序</span>
          </div>
          <router-link class="card-link" to="/executions">查看全部 →</router-link>
        </div>
        <div class="card-body flush">
          <div v-if="!recentRows.length" class="empty-box recent-empty">
            <div class="empty-title">暂无执行记录</div>
            <div class="empty-desc">执行提交后会出现在这里；可前往流程编排发起一次运行。</div>
          </div>
          <ul v-else class="recent-list">
            <li v-for="row in recentRows" :key="row.id" class="recent-row">
              <div class="r-exec">
                <span class="r-id mono" :title="row.id">{{ row.id || '—' }}</span>
                <span class="r-flow" :title="row.flow">{{ row.flow || '未命名流程' }}</span>
              </div>
              <div class="r-status">
                <span class="st" :class="`st-${statusTone(row.status)}`">
                  <i class="st-dot"></i>{{ statusText(row.status) }}
                </span>
              </div>
              <div class="r-progress" :title="`${row.progress} 节点`">
                <span class="rp-bar"><i :style="{ width: row.pct + '%' }"></i></span>
                <span class="rp-text num">{{ row.progress }}</span>
              </div>
              <div class="r-rows num">{{ row.rowsText }}</div>
              <div class="r-time mono">{{ row.started_at || '—' }}</div>
              <router-link class="r-go" :to="`/executions/${row.id}`">查看</router-link>
            </li>
          </ul>
        </div>
      </section>

      <OverviewAlertCard
        :counts="alerts"
        :items="alertItems"
        :items-error="alertItemsError"
        :loading="alertsLoading"
      />
    </div>

    <section class="card chart-card">
      <div class="card-head">
        <div class="card-title">
          {{ hourlyTitle }}
          <span class="card-sub">按执行开始时间统计</span>
        </div>
        <div class="chart-tools">
          <span class="chart-total">合计 <b class="num">{{ hourlyTotalText }}</b> 行</span>
          <span v-if="peak" class="chart-peak">
            峰值 <b class="num">{{ pad2(peak.hour) }}:00</b> · {{ fmtInt(peak.rows) }} 行
          </span>
          <el-date-picker
            class="chart-date"
            size="small"
            type="date"
            value-format="YYYY-MM-DD"
            placeholder="选择日期"
            :model-value="shownDate"
            :clearable="true"
            :disabled-date="isFutureDate"
            @update:model-value="onPickDate"
          />
        </div>
      </div>
      <div class="card-body">
        <OverviewHourlyChart
          :ok="hourly.ok"
          :buckets="hourly.buckets"
          :current-hour="currentHour"
          :is-today="hourly.date !== null && hourly.date === serverToday"
          :loading="loading && !loadedOnce"
        />
      </div>
    </section>

    <section class="card flow-card">
      <div class="card-head">
        <div class="card-title">
          当前主流程
          <span class="card-sub">总览展示的主流程与步骤</span>
        </div>
        <router-link class="card-link" to="/flows">流程编排 →</router-link>
      </div>
      <div v-if="!flow.name && !flow.id && !steps.length" class="empty-box compact">
        <div class="empty-title">尚未配置主流程</div>
        <div class="empty-desc">主流程确定后，这里展示它的发布版本与步骤。</div>
      </div>
      <div v-else class="flow-body">
        <div class="flow-head">
          <div class="flow-name">{{ flow.name || flow.id || '未命名流程' }}</div>
          <div class="flow-meta">
            <span class="meta-item">
              <span class="meta-k">发布版本</span>
              <b class="mono">{{ flow.release || flow.version || '—' }}</b>
            </span>
            <span class="meta-item">
              <span class="meta-k">状态</span>
              <b :class="`tone-${statusTone(flow.status)}`">{{ statusText(flow.status) }}</b>
            </span>
            <span class="meta-item">
              <span class="meta-k">步骤</span>
              <b class="num">{{ steps.length }}</b>
            </span>
          </div>
        </div>
        <ul v-if="steps.length" class="step-list">
          <li v-for="(s, i) in steps" :key="s.id || i" class="step-row">
            <span class="step-idx num">{{ pad2(i + 1) }}</span>
            <span class="step-name" :title="s.name || s.id">{{ s.name || s.id || '未命名步骤' }}</span>
            <span class="step-kind">{{ kindText(s.kind) }}</span>
            <span class="step-status" :class="`tone-${statusTone(s.status)}`">{{ statusText(s.status) }}</span>
          </li>
        </ul>
      </div>
    </section>

    <section class="card assets-card">
      <div class="card-head">
        <div class="card-title">
          跨模块资产速查
          <span class="card-sub">按模块筛选，只读当前账号可见范围</span>
        </div>
        <div class="assets-tools">
          <el-select v-model="modKind" size="small" class="assets-kind" placeholder="全部模块" @change="onModuleKind">
            <el-option label="全部模块" value="" />
            <el-option v-for="m in MODULES" :key="m.kind" :label="m.label" :value="m.kind" />
          </el-select>
          <el-input
            v-model="modKeyword"
            size="small"
            placeholder="按名称 / ID 过滤"
            clearable
            class="assets-search"
          />
          <el-button size="small" :loading="modLoading" @click="loadModules">
            {{ modLoaded ? '重新加载' : '加载资产' }}
          </el-button>
        </div>
      </div>
      <div class="card-body">
        <div v-if="!modLoaded" class="empty-box compact">
          <div class="empty-title">资产未加载</div>
          <div class="empty-desc">加载后按模块汇总数据源、数据字典、算子、模型与流程；无权限的模块只标记不可用，不影响其他模块。</div>
        </div>
        <template v-else>
          <div v-if="modUnavailable.length" class="assets-note">
            不可用模块：{{ modUnavailable.join('、') }}（未返回数据，不按 0 计）
          </div>
          <div class="table-scroll">
            <el-table class="dfc-list-table" :data="modFiltered" size="small" empty-text="没有匹配的资产">
              <el-table-column label="模块" width="110">
                <template #default="{ row }">{{ moduleLabel(row.kind) }}</template>
              </el-table-column>
              <el-table-column label="名称" min-width="200">
                <template #default="{ row }">{{ row.name || '—' }}</template>
              </el-table-column>
              <el-table-column label="ID" min-width="220">
                <template #default="{ row }"><span class="mono small">{{ row.id || '—' }}</span></template>
              </el-table-column>
              <el-table-column label="状态" width="120">
                <template #default="{ row }">
                  <span v-if="row.status" :class="`tone-${statusTone(row.status)}`">{{ statusText(row.status) }}</span>
                  <span v-else>—</span>
                </template>
              </el-table-column>
            </el-table>
          </div>
        </template>
      </div>
    </section>
  </div>
</template>

<script setup>
import { computed, onMounted, ref } from 'vue'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import { api } from '@/api/client'
import { useRealtime } from '@/realtime/useRealtime'
import { arrayOf, errInfo, pageOf } from '@/utils/prod'
import { fmtInt, statusText } from '@/utils/format'
import OverviewKpiTile from '@/components/OverviewKpiTile.vue'
import OverviewAlertCard from '@/components/OverviewAlertCard.vue'
import OverviewHourlyChart from '@/components/OverviewHourlyChart.vue'

const loading = ref(false)
const error = ref(null)
const data = ref({})

/**
 * 日期状态分两个：
 * - `pickedDate`：用户**显式选择**的历史日期（`YYYY-MM-DD`）；null = 看今天（缺省口径，接受实时推送）。
 * - `serverToday`：服务端回写的今天（首次不带 `date` 请求时从 `rows_hourly.date` 取），
 *   只用于选择器默认显示与「禁用未来日期」。用服务端的日期而不是浏览器的，
 *   是因为服务端按 Asia/Shanghai 聚合、前端时区未必一致。
 */
const pickedDate = ref(null)
const serverToday = ref(null)
const shownDate = computed(() => pickedDate.value || serverToday.value || null)

/** 增量键可能缺失（老服务端 / 推送里只带变化字段）→ 统一给「未知」而不是 0 */
const group = (key, keys) => {
  const raw = data.value[key]
  const src = raw && typeof raw === 'object' && !Array.isArray(raw) ? raw : {}
  const out = {}
  for (const k of keys) out[k] = src[k] ?? null
  return out
}

const stat = computed(() => ({
  datasources: data.value.datasources ?? null,
  datasources_error: data.value.datasources_error ?? null,
  models: data.value.models ?? null,
  flows: data.value.flows ?? null,
  nodes_online: data.value.nodes_online ?? null,
  nodes_total: data.value.nodes_total ?? null,
  running_executions: data.value.running_executions ?? null,
}))
const alerts = computed(() => group('alerts', ['open', 'acked', 'critical', 'warning', 'info']))
const nodes = computed(() => group('nodes', ['online', 'lost', 'draining', 'total']))
const published = computed(() => group('published', ['models', 'flows']))


/** 取整数值：缺失/非法一律 null（不得折叠成 0，契约 §7.3） */
const numOrNull = (v) => {
  if (v === null || v === undefined || v === '') return null
  const n = Number(v)
  return Number.isFinite(n) ? n : null
}
const pad2 = (n) => String(n).padStart(2, '0')
const localDateStr = () => {
  const d = new Date()
  return `${d.getFullYear()}-${pad2(d.getMonth() + 1)}-${pad2(d.getDate())}`
}

/**
 * 处理数据（按小时）——`rows_hourly` 增量键（标题文案见 `hourlyTitle`）
 * - 键整体缺失或形状不对（非对象 / buckets 非数组）→ ok:false，卡内走「暂无小时统计」，
 *   绝不渲染一排 0（缺失不得显示成 0）。
 * - hour 必定存在；rows/executions 缺失按 null 保留，柱高按 0 画、tooltip 显示「—」。
 * - 固定补满 24 桶（hour 0..23），缺桶按 null。
 * - 数据按 `?date=` 所选日期聚合，`date` 由服务端回写。
 */
const hourly = computed(() => {
  const raw = data.value.rows_hourly
  const ok = !!raw && typeof raw === 'object' && !Array.isArray(raw) && Array.isArray(raw.buckets)
  if (!ok) {
    return { ok: false, date: null, buckets: [], max: 0 }
  }
  const byHour = new Map()
  for (const item of raw.buckets) {
    if (!item || typeof item !== 'object') continue
    const h = numOrNull(item.hour)
    if (h === null || !Number.isInteger(h) || h < 0 || h > 23) continue
    byHour.set(h, item)
  }
  const buckets = []
  for (let h = 0; h < 24; h++) {
    const b = byHour.get(h)
    buckets.push({
      hour: h,
      rows: b ? numOrNull(b.rows) : null,
      executions: b ? numOrNull(b.executions) : null,
    })
  }
  const max = buckets.reduce((m, b) => (b.rows !== null && b.rows > m ? b.rows : m), 0)
  return {
    ok: true,
    date: typeof raw.date === 'string' && raw.date ? raw.date : null,
    buckets,
    max,
  }
})

/**
 * 卡片标题：只有统计日就是今天才写「今日」，看历史日期时必须回显所选/实际聚合日期。
 * 数据源优先取服务端回写的 `rows_hourly.date`（那才是真正聚合的那一天），
 * 其次取选择器当前值；两者都缺就退化成不含日期的中性文案，绝不再写死「今日」。
 */
const hourlyTitle = computed(() => {
  const day = hourly.value.date || shownDate.value || null
  if (!day) return '处理数据（按小时）'
  if (serverToday.value && day === serverToday.value) return '今日处理数据（按小时）'
  return `${day} 处理数据（按小时）`
})

/** 仅当统计日期就是本地今天时才高亮当前小时 */
const currentHour = computed(() => {
  if (!hourly.value.ok || hourly.value.date !== localDateStr()) return -1
  return new Date().getHours()
})

/** 柱高百分比：max 为 0 / 全 0 / 缺值 → 0%（CSS min-height 保证 2px 零值基线可见） */
const barPct = (b) => {
  const max = hourly.value.max
  if (!max || !b.rows || b.rows <= 0) return 0
  return Math.min(100, (b.rows / max) * 100)
}
const barClass = (b) => ({
  'is-now': b.hour === currentHour.value,
  'is-zero': b.rows === null || b.rows <= 0,
})
/** 原生 tooltip：HH:00 · N 行 · M 次执行（缺值显示「—」） */
const barTitle = (b) => `${pad2(b.hour)}:00 · ${fmtInt(b.rows)} 行 · ${fmtInt(b.executions)} 次执行`


/* ---------------- 展示层：KPI、告警明细、控制服务摘要、最近执行 ---------------- */

const updatedAt = ref('')
const loadedOnce = ref(false)

/** 数据源连接异常数：契约是计数（0/1/…），兼容布尔与缺失；缺失 = 未知，不显示 0 */
const dsErrorCount = computed(() => {
  const v = data.value.datasources_error
  if (v === true) return 1
  if (v === false || v === null || v === undefined || v === '') return null
  return numOrNull(v)
})

const numText = (v) => (v === null || v === undefined ? '未知' : fmtInt(v))

const STATUS_TONES = {
  succeeded: 'ok',
  success: 'ok',
  running: 'run',
  failed: 'danger',
  error: 'danger',
  stopped: 'stop',
  canceled: 'stop',
  cancelled: 'stop',
  pending: 'idle',
}
const statusTone = (s) => STATUS_TONES[String(s || '').toLowerCase()] || 'unknown'

/** 六张运行态势卡：数值缺失一律「未知」，脚注只陈述接口给的事实 */
const kpiTiles = computed(() => {
  const s = stat.value
  const n = nodes.value
  const et = data.value.executions_today && typeof data.value.executions_today === 'object' ? data.value.executions_today : {}
  const modelPublished = published.value.models
  const flowPublished = published.value.flows
  const modelDrafts =
    s.models !== null && modelPublished !== null && s.models >= modelPublished ? s.models - modelPublished : null
  const flowDrafts =
    s.flows !== null && flowPublished !== null && s.flows >= flowPublished ? s.flows - flowPublished : null
  const dsBad = dsErrorCount.value
  const lost = n.lost
  const failed = numOrNull(et.failed)

  return [
    {
      label: '数据源',
      value: numText(s.datasources),
      foot: dsBad === null ? '连接状态未返回' : dsBad > 0 ? `${fmtInt(dsBad)} 个连接异常` : '全部连接正常',
      footTone: dsBad > 0 ? 'danger' : '',
      tone: dsBad === null ? 'primary' : dsBad > 0 ? 'danger' : 'primary',
      to: '/datasources',
    },
    {
      label: '融合模型',
      value: numText(s.models),
      foot:
        modelPublished === null
          ? '发布数未知'
          : `已发布 ${fmtInt(modelPublished)}${modelDrafts !== null ? ` · 草稿 ${fmtInt(modelDrafts)}` : ''}`,
      tone: 'primary',
      to: '/models',
    },
    {
      label: '流程',
      value: numText(s.flows),
      foot:
        flowPublished === null
          ? '发布数未知'
          : `已发布 ${fmtInt(flowPublished)}${flowDrafts !== null ? ` · 草稿 ${fmtInt(flowDrafts)}` : ''}`,
      tone: 'primary',
      to: '/flows',
    },
    {
      label: '在线节点',
      value: numText(n.online ?? s.nodes_online),
      unit: n.total === null && s.nodes_total === null ? '' : `/ ${numText(n.total ?? s.nodes_total)}`,
      foot: lost === null ? '失联数未知' : lost > 0 ? `失联 ${fmtInt(lost)}${n.draining ? ` · 排空 ${fmtInt(n.draining)}` : ''}` : '无失联节点',
      footTone: lost > 0 ? 'warn' : '',
      tone: lost === null ? 'primary' : lost > 0 ? 'warn' : 'primary',
      to: '/nodes',
    },
    {
      label: '运行中执行',
      value: numText(s.running_executions),
      foot: `今日 ${numText(et.total)} 次${failed > 0 ? ` · 失败 ${fmtInt(failed)}` : ''}`,
      footTone: failed > 0 ? 'danger' : '',
      tone: 'primary',
      to: '/executions?status=running',
    },
    {
      label: '待处理告警',
      value: numText(alerts.value.open),
      foot:
        alerts.value.critical === null
          ? '分级未知'
          : `严重 ${fmtInt(alerts.value.critical)} · 警告 ${fmtInt(alerts.value.warning ?? 0)}`,
      footTone: numOrNull(alerts.value.critical) > 0 ? 'danger' : '',
      tone:
        alerts.value.open === null ? 'muted' : numOrNull(alerts.value.open) > 0 ? 'danger' : 'ok',
      to: '/alerts',
    },
  ]
})

/** 小时统计合计：只对非 null 桶求和；全缺 → null（未知），不折叠成 0 */
const hourlyTotal = computed(() => {
  if (!hourly.value.ok) return null
  const vals = hourly.value.buckets.map((b) => b.rows).filter((v) => v !== null)
  return vals.length ? vals.reduce((a, b) => a + b, 0) : null
})
const hourlyTotalText = computed(() => (hourlyTotal.value === null ? '未知' : fmtInt(hourlyTotal.value)))

const peak = computed(() => {
  if (!hourly.value.ok || !hourly.value.max) return null
  return hourly.value.buckets.find((b) => b.rows === hourly.value.max) || null
})

/** 最近执行行：附加进度与行数文本，行数缺失用「—」而非 0 */
const recentRows = computed(() =>
  recent.value.map((row) => {
    const done = numOrNull(row.blocks_done)
    const total = numOrNull(row.blocks_total)
    const pct = total !== null && total > 0 ? Math.min(100, Math.round(((done ?? 0) / total) * 100)) : 0
    return {
      ...row,
      pct,
      progress: total !== null && total > 0 ? `${done ?? '—'}/${total}` : '—',
      rowsText: row.rows_total === null || row.rows_total === undefined ? '—' : `${fmtInt(row.rows_total)} 行`,
    }
  }),
)

/**
 * 告警明细走 /alerts（overview.alerts 的 title/level 存在后端编码问题，计数仍用 overview）。
 * 明细失败只影响列表明细，卡片计数照常显示，并明确标注「仅展示计数」。
 */
const alertItems = ref([])
const alertItemsError = ref(false)
const alertsLoading = ref(false)

async function loadAlerts() {
  alertsLoading.value = true
  alertItemsError.value = false
  try {
    const payload = await api.get('/alerts', { query: { status: 'open', limit: 5 } })
    alertItems.value = Array.isArray(payload?.items) ? payload.items : []
  } catch (e) {
    alertItems.value = []
    alertItemsError.value = true
  } finally {
    alertsLoading.value = false
  }
}

/** 控制服务（dfc-api/scheduler/…）只做摘要；读取失败显示「状态不可用」，不显示全绿 */
const svc = ref({ text: '控制服务状态读取中', tone: 'muted', detail: '' })

async function loadServices() {
  try {
    const payload = await api.get('/services/status')
    const items = Array.isArray(payload?.items) ? payload.items : []
    if (!items.length) {
      svc.value = { text: '控制服务状态不可用', tone: 'muted', detail: '接口未返回控制服务状态项' }
      return
    }
    const dead = items.filter((i) => String(i?.liveness || '').toLowerCase() === 'exited')
    const notReady = items.filter((i) => String(i?.readiness || '').toLowerCase() === 'not_ready')
    const noEvidence = items.filter((i) => (i?.quality && i.quality !== 'valid') || i?.stale === true)
    const detail = items
      .map((i) => `${i.component || '?'}: ${i.liveness || '未知'}/${i.readiness || '未知'}${i.stale ? ' (stale)' : ''}`)
      .join(' · ')
    if (dead.length || notReady.length) {
      svc.value = { text: `控制服务 ${dead.length + notReady.length} 项异常（共 ${items.length}）`, tone: 'danger', detail }
    } else if (noEvidence.length) {
      svc.value = { text: `控制服务 ${noEvidence.length} 项证据不足（共 ${items.length}）`, tone: 'warn', detail }
    } else {
      svc.value = { text: `控制服务 ${items.length}/${items.length} 正常`, tone: 'ok', detail }
    }
  } catch (e) {
    svc.value = { text: '控制服务状态不可用', tone: 'muted', detail: (e && (e.message || e.code)) || '' }
  }
}

const recent = computed(() => (Array.isArray(data.value.recent) ? data.value.recent : []))
const flow = computed(() => (data.value.flow && typeof data.value.flow === 'object' ? data.value.flow : {}))
const steps = computed(() => (Array.isArray(flow.value.steps) ? flow.value.steps : []))

const KIND = { extract: '抽取', transform: '融合', load: '装载' }
const kindText = (k) => KIND[k] || k || '—'
function inputsText(inputs) {
  if (!Array.isArray(inputs) || !inputs.length) return '—'
  return inputs.map((i) => `${i.from}:${i.role}`).join('，')
}

/**
 * 实时推送（架构 §8.14.1 `overview` topic）
 * - 快照 payload 与 `GET /overview` 的 data 同构（含上述增量键），可直接替换 `data`。
 * - `counters.updated` 只带**变化字段**（§8.15），浅合并即可，不能整块替换。
 * - 降级（连续 6 次连不上）时 onPoll 用 HTTP 兜底，界面必须显示提示条——
 *   降级期间数据仍然要对得上，只是变成定时刷新。
 * - 推送永远是「今天」口径（`payload` 不带 date）。用户正在看历史日期时，只有
 *   `today_rows` / `rows_hourly` 两项会被它改写，所以两项剔掉、其余照常合并。
 */
const HISTORY_ONLY_KEYS = ['today_rows', 'rows_hourly']

/** 推送 payload 里「今天」口径的两项；看历史日期时必须剔除，避免覆盖所选日期 */
function dropHistoryKeys(payload) {
  if (!pickedDate.value) return payload
  const out = { ...payload }
  for (const key of HISTORY_ONLY_KEYS) delete out[key]
  return out
}

const { degraded, hint } = useRealtime({
  onSnapshot: (topic, payload) => {
    if (topic !== 'overview' || !payload || typeof payload !== 'object') return
    if (!pickedDate.value) {
      data.value = payload
      return
    }
    // 看历史日期：今天的快照不能整块替换，只能合并「与日期无关」的那部分
    data.value = { ...data.value, ...dropHistoryKeys(payload) }
  },
  onEvent: (topic, kind, payload) => {
    if (topic !== 'overview' || !payload || typeof payload !== 'object') return
    if (kind === 'counters.updated') data.value = { ...data.value, ...dropHistoryKeys(payload) }
  },
  onPoll: () => load(),
})

/** 日期选择器：选中 → 按该日重新拉；清空 → 回到缺省的今天（并恢复接受实时推送） */
function onPickDate(value) {
  pickedDate.value = typeof value === 'string' && value ? value : null
  load()
}

/** 未来日期没有数据可看，直接禁用（服务端不拦，属于前端体验约束） */
function isFutureDate(date) {
  const today = serverToday.value
  if (!today) return false
  const picked = `${date.getFullYear()}-${pad2(date.getMonth() + 1)}-${pad2(date.getDate())}`
  return picked > today
}

/**
 * 日期切换/刷新共用这一个入口：每次发起都递增代际，响应回来时代际已经变了
 * （说明期间又切了日期或刷新过），整条丢弃——否则先发的旧日期请求晚到，
 * 会把新日期的视图写回旧数据。写法与 `ModelDetail.vue` 的 `loadAll()` 一致：
 * 过期请求不改数据、不清 loading、也不覆盖新请求的错误。
 */
let loadGen = 0

async function load() {
  const gen = ++loadGen
  loading.value = true
  error.value = null
  try {
    const query = pickedDate.value ? { date: pickedDate.value } : undefined
    const payload = (await api.get('/overview', query ? { query } : undefined)) || {}
    if (gen !== loadGen) return
    data.value = payload
    // 服务端回写的 `rows_hourly.date` 就是它的「今天」，第一次拿它当选择器默认值与日期上限
    const served = payload.rows_hourly?.date
    if (typeof served === 'string' && served && !serverToday.value) serverToday.value = served
    updatedAt.value = new Date().toLocaleTimeString('zh-CN', { hour12: false })
    void loadAlerts()
  } catch (e) {
    if (gen === loadGen) error.value = errInfo(e)
  } finally {
    if (gen === loadGen) {
      loading.value = false
      loadedOnce.value = true
    }
  }
}

/**
 * 跨模块资产速查（架构 §2.6「模块筛选」）
 * · 模块选择决定**请求哪些端点**：`modKind` 非空时只查该模块，空则汇总全部模块；
 *   关键词在已拉取的集合上即时过滤。筛选条件既改请求、也改结果。
 * · 端点形状：/datasources /models /flows /operators 返回数组；/resources 返回 {items,…}。
 * · 任一模块失败（403 无权限 / 404 未就绪）只把该模块记入「不可用」，其余照常展示，
 *   不白屏、不抛未捕获异常。
 */
const MODULES = [
  { kind: 'datasource', label: '数据源', path: '/datasources' },
  { kind: 'resource', label: '数据字典', path: '/resources' },
  { kind: 'operator', label: '算子', path: '/operators' },
  { kind: 'model', label: '融合模型', path: '/models' },
  { kind: 'flow', label: '流程', path: '/flows' },
]
const modKind = ref('')
const modKeyword = ref('')
const modLoading = ref(false)
const modLoaded = ref(false)
const modRows = ref([])
const modUnavailable = ref([])

const moduleLabel = (kind) => MODULES.find((m) => m.kind === kind)?.label || kind || '—'

/** 统一成 {kind,id,name,status}；模型/流程/算子/字典的字段名不完全一致，逐项兜底 */
function rowsOf(kind, data) {
  const items = Array.isArray(data) ? arrayOf(data) : pageOf(data, 100).items
  return items.map((it) => ({
    kind,
    id: it.id || it.resource_id || it.op || '',
    name: it.name || it.type_label || it.op || '',
    status: it.status || it.state || null,
  }))
}

const modFiltered = computed(() => {
  const k = modKeyword.value.trim().toLowerCase()
  return modRows.value.filter((row) => {
    if (modKind.value && row.kind !== modKind.value) return false
    if (!k) return true
    return `${row.name || ''} ${row.id || ''}`.toLowerCase().includes(k)
  })
})

async function loadModules() {
  const targets = modKind.value ? MODULES.filter((m) => m.kind === modKind.value) : MODULES
  modLoading.value = true
  const rows = []
  const unavailable = []
  const results = await Promise.allSettled(targets.map((m) => api.get(m.path)))
  results.forEach((r, i) => {
    const m = targets[i]
    if (r.status === 'fulfilled') rows.push(...rowsOf(m.kind, r.value))
    else unavailable.push(m.label)
  })
  modRows.value = rows
  modUnavailable.value = unavailable
  modLoaded.value = true
  modLoading.value = false
}

/** 切模块 → 重新按新模块发请求（而不是只在前端过滤旧集合） */
function onModuleKind() {
  if (modLoaded.value) loadModules()
}

onMounted(() => {
  load()
  loadServices()
})
</script>

<style scoped>
.ov {
  display: flex;
  flex-direction: column;
  gap: 16px;
}

.ov .page-head {
  margin-bottom: 2px;
}

.upd {
  font-size: 11.5px;
  color: var(--dfc-text-3);
  white-space: nowrap;
}

.degrade-note {
  margin-bottom: -4px;
}

/* ------------------------------------------------------------ 运行态势 */

.kpi-section {
  display: flex;
  flex-direction: column;
  gap: 9px;
}

.sec-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
}

.sec-title {
  font-size: 11.5px;
  font-weight: 650;
  letter-spacing: 0.08em;
  color: var(--dfc-text-3);
}

.svc {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  font-size: 11.5px;
  color: var(--dfc-text-2);
  white-space: nowrap;
}

.svc-dot {
  width: 7px;
  height: 7px;
  border-radius: 50%;
  background: var(--dfc-text-3);
}

.svc-ok .svc-dot { background: var(--dfc-success); }
.svc-warn .svc-dot { background: var(--dfc-warn); }
.svc-danger .svc-dot { background: var(--dfc-danger); }
.svc-ok { color: color-mix(in srgb, var(--dfc-success) 72%, var(--dfc-text)); }
.svc-warn { color: color-mix(in srgb, var(--dfc-warn) 72%, var(--dfc-text)); }
.svc-danger { color: var(--dfc-danger); }

.kpi-grid {
  display: grid;
  grid-template-columns: repeat(6, minmax(0, 1fr));
  gap: 12px;
}

@media (max-width: 1359px) {
  .kpi-grid { grid-template-columns: repeat(3, minmax(0, 1fr)); }
}

@media (max-width: 1180px) {
  .kpi-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
}

/* -------------------------------------------------------------- 主区 */

.ov-main {
  display: grid;
  grid-template-columns: minmax(0, 1.85fr) minmax(0, 1fr);
  gap: 16px;
  align-items: stretch;
}

.recent-card {
  display: flex;
  flex-direction: column;
  min-width: 0;
}

.recent-card .card-body {
  flex: 1;
  display: flex;
  flex-direction: column;
}

.recent-card :deep(.alert-card) {
  height: 100%;
}

.card-link {
  margin-left: auto;
  font-size: 12px;
  color: var(--dfc-text-2);
  white-space: nowrap;
}

.card-link:hover { color: var(--dfc-primary); }

.recent-empty {
  min-height: 196px;
  justify-content: center;
}

.recent-list {
  display: flex;
  flex-direction: column;
  margin: 0;
  padding: 0;
  list-style: none;
}

.recent-row {
  display: grid;
  grid-template-columns: minmax(0, 1.75fr) 86px minmax(0, 0.9fr) 78px 132px 44px;
  align-items: center;
  gap: 12px;
  padding: 11px 18px;
  border-bottom: 1px solid var(--dfc-line);
  transition: background 0.14s ease;
}

.recent-row:last-child { border-bottom: 0; }
.recent-row:hover { background: var(--dfc-surface-2); }

.r-exec {
  display: flex;
  flex-direction: column;
  gap: 1px;
  min-width: 0;
}

.r-id {
  font-size: 11.5px;
  color: var(--dfc-text);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.r-flow {
  font-size: 11px;
  color: var(--dfc-text-3);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.st {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  font-size: 11.5px;
  line-height: 20px;
  padding: 0 8px;
  border-radius: 999px;
  border: 1px solid var(--dfc-line);
  background: var(--dfc-surface-2);
  color: var(--dfc-text-2);
  white-space: nowrap;
}

.st-dot {
  width: 5px;
  height: 5px;
  border-radius: 50%;
  background: currentColor;
}

.st-ok { color: color-mix(in srgb, var(--dfc-success) 82%, var(--dfc-text)); background: var(--dfc-success-soft); border-color: color-mix(in srgb, var(--dfc-success) 22%, var(--dfc-line)); }
.st-run { color: color-mix(in srgb, var(--dfc-primary) 85%, var(--dfc-text)); background: var(--dfc-primary-soft); border-color: var(--dfc-primary-line); }
.st-danger { color: var(--dfc-danger); background: var(--dfc-danger-soft); border-color: color-mix(in srgb, var(--dfc-danger) 22%, var(--dfc-line)); }
.st-stop { color: var(--dfc-text-2); }
.st-idle { color: var(--dfc-primary); background: var(--dfc-primary-soft); border-color: var(--dfc-primary-line); }
.st-unknown { color: var(--dfc-text-3); }

.r-progress {
  display: flex;
  align-items: center;
  gap: 8px;
  min-width: 0;
}

.rp-bar {
  position: relative;
  flex: 1;
  min-width: 34px;
  height: 4px;
  border-radius: 2px;
  background: var(--dfc-line);
  overflow: hidden;
}

.rp-bar i {
  display: block;
  height: 100%;
  border-radius: 2px;
  background: var(--dfc-primary);
}

.rp-text {
  font-size: 10.5px;
  color: var(--dfc-text-3);
  white-space: nowrap;
}

.r-rows,
.r-time {
  font-size: 11.5px;
  color: var(--dfc-text-2);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.r-go {
  font-size: 11.5px;
  color: var(--dfc-text-3);
  justify-self: end;
  white-space: nowrap;
}

.r-go:hover { color: var(--dfc-primary); }

@media (max-width: 1180px) {
  .ov-main { grid-template-columns: minmax(0, 1fr); }
  .recent-row {
    grid-template-columns: minmax(0, 1.6fr) 80px minmax(0, 0.8fr) 70px 120px 40px;
    gap: 10px;
    padding: 10px 14px;
  }
}

/* -------------------------------------------------------------- 小时图 */

.chart-card { min-width: 0; }

.chart-tools {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px 14px;
  margin-left: auto;
}

.chart-total,
.chart-peak {
  font-size: 11.5px;
  color: var(--dfc-text-3);
  white-space: nowrap;
}

.chart-total b,
.chart-peak b {
  color: var(--dfc-text);
  font-weight: 650;
}

.chart-date { width: 138px; }

/* -------------------------------------------------------------- 主流程 */

.flow-body {
  padding: 16px 18px 18px;
}

.flow-head {
  display: flex;
  align-items: baseline;
  justify-content: space-between;
  gap: 16px;
  flex-wrap: wrap;
  margin-bottom: 12px;
}

.flow-name {
  font-size: 14px;
  font-weight: 650;
  color: var(--dfc-text);
}

.flow-meta {
  display: flex;
  align-items: baseline;
  gap: 18px;
  flex-wrap: wrap;
}

.meta-item {
  display: inline-flex;
  align-items: baseline;
  gap: 6px;
  font-size: 12px;
}

.meta-k { font-size: 11.5px; color: var(--dfc-text-3); }
.meta-item b { font-weight: 600; color: var(--dfc-text-2); }

.step-list {
  display: flex;
  flex-direction: column;
  margin: 0;
  padding: 0;
  list-style: none;
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius-sm);
  overflow: hidden;
}

.step-row {
  display: grid;
  grid-template-columns: 34px minmax(0, 1fr) 96px 96px;
  align-items: center;
  gap: 12px;
  padding: 9px 12px;
  border-bottom: 1px solid var(--dfc-line);
  background: var(--dfc-surface);
}

.step-row:last-child { border-bottom: 0; }

.step-idx { font-size: 11px; color: var(--dfc-text-3); }
.step-name { font-size: 12.5px; color: var(--dfc-text); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.step-kind { font-size: 11.5px; color: var(--dfc-text-3); }
.step-status { font-size: 11.5px; color: var(--dfc-text-2); justify-self: end; }

/* -------------------------------------------------------------- 资产速查 */

.assets-tools {
  display: flex;
  align-items: center;
  gap: 8px;
  margin-left: auto;
  flex-wrap: wrap;
}

.assets-kind { width: 122px; }
.assets-search { width: 196px; }

.assets-note {
  margin-bottom: 10px;
  font-size: 11.5px;
  color: var(--dfc-warn);
}

/* 语义文字色（仅本页使用，不改全局） */
.tone-ok { color: color-mix(in srgb, var(--dfc-success) 82%, var(--dfc-text)); }
.tone-danger { color: var(--dfc-danger); }
.tone-run { color: var(--dfc-primary); }
.tone-warn { color: var(--dfc-warn); }
.tone-stop,
.tone-unknown { color: var(--dfc-text-3); }

.small { font-size: 11.5px; }

@media (max-width: 1180px) {
  .chart-tools { margin-left: 0; }
  .assets-tools { margin-left: 0; width: 100%; }
  .assets-search { flex: 1; width: auto; }
  .step-row { grid-template-columns: 28px minmax(0, 1fr) 80px 80px; }
}
</style>
