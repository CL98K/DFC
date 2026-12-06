<!--
  节点钻取星图（黑底矢量，原生 SVG 自绘）

  进入方式：全局星图上点击某颗「节点星球」。返回全局星图由父组件（Bus.vue）负责。
  数据：`GET /nodes/{id}/bus` 是有界实时快照（D-071），没有历史窗口/resolution：
        `{node_id, snapshot_id, quality, quality_reason,
        items[{execution_id,bus_placement,roles,sampled_at,quality,producer_broker,broker_consumer}],
        running_tasks[{execution_id,step_id,task_id,epoch,node_id,state,last_heartbeat_at}],
        total, limit, next_cursor, has_more}`
        （`running_tasks` 与 `items` 沿同一个 cursor 前进，`limit` 默认 50、上限 200）

  语义映射（与全局星图同一套口径，见 Bus.vue 文件头第 5 条）：
  · 宿主星 = 本节点本身（中心大星，不代表流量）。
  · 任务星球 = 该节点上 `running_tasks`（用 step_id / state 标注）。
  · 航道（NATS）= 该节点上每条 execution 的 `producer_broker` 与 `broker_consumer`
    两段腿，靠 `roles`（compute_producer / broker / consumer）判定这一段是否落在本机；
    某一段不属于本机就**不画**，在图例与提示里说明「该段不在本节点」。
    broker 星球 = `bus_placement.broker_identity/broker_owner` 的冻结身份；未知时画成
    虚线空星球并标「broker 身份未知」，不冒充本机 broker。
  · 亮度 ∝ `payload_bytes_per_sec`（对数）；阻塞（blocked / 积压）转红；
    无样本（quality=unknown|stale / DTO 为 null）→ 暗虚线 + 只标「未知」。
  · 延迟只取 `oldest_unacked_age_s`，与积压（num_pending/num_ack_pending）分开标注。
-->
<template>
  <div ref="rootEl" class="nodestar" :class="{ loading }">
    <svg class="sky" :viewBox="`0 0 ${VB.w} ${VB.h}`" preserveAspectRatio="xMidYMid meet" @mousemove="onMove" @mouseleave="hover = null">
      <defs>
        <filter id="nsm-soft" x="-60%" y="-60%" width="220%" height="220%">
          <feGaussianBlur stdDeviation="10" />
        </filter>
        <filter id="nsm-tight" x="-50%" y="-50%" width="200%" height="200%">
          <feGaussianBlur stdDeviation="3" />
        </filter>
        <radialGradient id="nsm-deep" cx="50%" cy="45%" r="72%">
          <stop offset="0%" stop-color="#0e1b3a" />
          <stop offset="50%" stop-color="#080e1c" />
          <stop offset="100%" stop-color="#05070d" />
        </radialGradient>
        <radialGradient id="nsm-core" cx="50%" cy="50%" r="50%">
          <stop offset="0%" stop-color="#fef9c3" stop-opacity="0.95" />
          <stop offset="45%" stop-color="#fbbf24" stop-opacity="0.8" />
          <stop offset="100%" stop-color="#b45309" stop-opacity="0.55" />
        </radialGradient>
      </defs>

      <rect :width="VB.w" :height="VB.h" fill="url(#nsm-deep)" />
      <circle v-for="(s, i) in stars" :key="`s-${i}`" :cx="s.x" :cy="s.y" :r="s.r" fill="#dbeafe" :opacity="s.o" />

      <!-- 轨道圈：任务星球的层级参考线 -->
      <circle :cx="CX" :cy="CY" :r="ringOuter" fill="none" stroke="#1e293b" stroke-width="0.8" stroke-dasharray="2 6" />
      <circle :cx="CX" :cy="CY" :r="ringInner" fill="none" stroke="#1e293b" stroke-width="0.8" stroke-dasharray="2 6" opacity="0.6" />

      <!-- 航道 -->
      <g class="lanes">
        <g v-for="e in lanes" :key="e.id" class="lane" :class="{ hot: hover && hover.id === e.id, unknown: e.unknown }">
          <path :d="e.d" :stroke="e.stroke" :stroke-width="e.width" :stroke-opacity="e.opacity" :stroke-dasharray="e.dash" fill="none" stroke-linecap="round" />
          <path :d="e.d" stroke="transparent" stroke-width="16" fill="none" class="lane-hit" @mouseenter="onEnter(e.hoverItem, $event)" @mouseleave="hover = null" />
          <text :x="e.mx" :y="e.my - 4" class="lane-label" text-anchor="middle">{{ e.rateText }}</text>
          <text :x="e.mx" :y="e.my + 9" class="lane-label sub" :class="{ warn: e.unknown }" text-anchor="middle">{{ e.ageText }}</text>
        </g>
      </g>

      <!-- 任务星球 / 角色占位 / broker 网关：必须走 bodiesRender（= tasks + bodies） -->
      <g class="bodies">
        <g
          v-for="b in bodiesRender"
          :key="b.id"
          class="body"
          :class="b.tone"
          @mouseenter="onEnter(b.hoverItem, $event)"
          @mouseleave="hover = null"
          @click="b.executionId && $emit('select-execution', b.executionId)"
        >
          <circle v-if="b.kind === 'task'" :cx="b.x" :cy="b.y" :r="b.r * 1.9" :fill="b.color" opacity="0.16" filter="url(#nsm-soft)" />
          <circle v-if="b.kind === 'task'" :cx="b.x" :cy="b.y" :r="b.r * 1.25" :fill="b.color" opacity="0.24" filter="url(#nsm-tight)" />
          <circle
            :cx="b.x"
            :cy="b.y"
            :r="b.r"
            :fill="b.fill"
            :stroke="b.stroke"
            :stroke-width="b.kind === 'task' ? 0 : 1.2"
            :stroke-dasharray="b.kind === 'task' ? null : '4 4'"
            :opacity="b.opacity"
          />
          <ellipse v-if="b.kind === 'task'" :cx="b.x - b.r * 0.28" :cy="b.y - b.r * 0.32" :rx="b.r * 0.3" :ry="b.r * 0.2" fill="#fff" opacity="0.2" />
          <text :x="b.x" :y="b.y + b.r + 16" class="body-name" text-anchor="middle">{{ b.label }}</text>
          <text :x="b.x" :y="b.y + b.r + 30" class="body-sub" text-anchor="middle">{{ b.sub }}</text>
        </g>

        <!-- 宿主星：本节点 -->
        <g class="host" @mouseenter="onEnter(hostHover, $event)" @mouseleave="hover = null">
          <circle :cx="CX" :cy="CY" :r="96" fill="url(#nsm-core)" opacity="0.16" filter="url(#nsm-soft)" />
          <circle :cx="CX" :cy="CY" :r="62" fill="url(#nsm-core)" />
          <circle :cx="CX" :cy="CY" :r="62" fill="none" stroke="#fde68a" stroke-width="1" stroke-opacity="0.55" />
          <text :x="CX" :y="CY + 4" class="host-name" text-anchor="middle">{{ hostName }}</text>
          <text :x="CX" :y="CY + 20" class="host-sub" text-anchor="middle">本机 · {{ hostStatus }}</text>
        </g>
      </g>
    </svg>

    <div class="legend">
      <div class="legend-row"><span class="dot-host"></span>中心星 = 本节点</div>
      <div class="legend-row"><span class="dot-node"></span>星球 = 本机运行任务（步骤与状态）</div>
      <div class="legend-row"><span class="line-prod"></span>实线：生产到转发</div>
      <div class="legend-row"><span class="line-cons"></span>点划线：转发到消费</div>
      <div class="legend-row"><span class="line-bright"></span>线越亮 = 每秒字节量越大（对数）</div>
      <div class="legend-row"><span class="line-red"></span>线偏红 = 阻塞边 / 积压升高</div>
      <div class="legend-row"><span class="line-unknown"></span>暗虚线/空星球：无数据</div>
    </div>

    <div class="state-strip">
      <span class="chip" :class="`q-${nodeBus?.quality || 'unknown'}`">节点质量：{{ qualityLabel }}</span>
      <span v-if="nodeBus?.quality_reason" class="chip-reason">{{ nodeBus.quality_reason }}<template v-if="reasonNote"> · {{ reasonNote }}</template></span>
      <span class="chip-dim">任务 {{ taskCount }} · 角色 {{ roleCount }} · 转发端 {{ brokerCount }} · 航道 {{ lanes.length }}</span>
      <span class="chip-dim">快照 {{ snapshotShort }} · 最近观测 {{ latestSampledAt }}</span>
    </div>

    <div v-if="!taskCount && !roleCount" class="empty-note">
      暂无运行任务与总线角色记录。
    </div>

    <div v-if="hover" class="tip" :style="tipStyle">
      <div class="tip-title">{{ hover.title }}</div>
      <div v-for="(line, i) in hover.lines" :key="`nl-${i}`" class="tip-line" :class="{ warn: line.warn }">{{ line.text }}</div>
    </div>
  </div>
</template>

<script setup>
import { computed, ref } from 'vue'

const props = defineProps({
  /** GET /nodes 里选中的那个节点对象（可能为空） */
  node: { type: Object, default: null },
  /** GET /nodes/{id}/bus 的 data */
  nodeBus: { type: Object, default: null },
  loading: { type: Boolean, default: false },
})
defineEmits(['select-execution'])

const VB = { w: 1240, h: 620 }
const CX = VB.w / 2
const CY = VB.h / 2
const ringOuter = 226
const ringInner = 118

function mulberry32(seed) {
  let a = seed >>> 0
  return function next() {
    a = (a + 0x6d2b79f5) >>> 0
    let t = a
    t = Math.imul(t ^ (t >>> 15), t | 1)
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

const stars = computed(() => {
  const rnd = mulberry32(0x9a17c)
  const out = []
  for (let i = 0; i < 190; i += 1) {
    out.push({
      x: Number((rnd() * VB.w).toFixed(1)),
      y: Number((rnd() * VB.h).toFixed(1)),
      r: Number((0.4 + rnd() * 1).toFixed(2)),
      o: Number((0.14 + rnd() * 0.5).toFixed(2)),
    })
  }
  return out
})

const QUALITY_LABEL = { fresh: '实时', idle: '空闲', unknown: '未知', stale: '已陈旧', blocked: '阻塞' }
const REASON_NOTE = {
  no_samples: '窗口内没采到样本（不等于 0）',
  sample_not_updated: '超过 30 秒没更新',
  metrics_storage_not_ready: '采集未启用',
}
const snapshotShort = computed(() => {
  const id = props.nodeBus?.snapshot_id
  return id ? String(id).slice(0, 8) : '未知'
})
const latestSampledAt = computed(() => {
  const items = Array.isArray(props.nodeBus?.items) ? props.nodeBus.items : []
  let max = ''
  for (const item of items) {
    const at = item?.sampled_at
    if (typeof at === 'string' && at > max) max = at
  }
  return max || (items.length ? '未知' : '无样本')
})
const qualityLabel = computed(() => QUALITY_LABEL[props.nodeBus?.quality] || (props.nodeBus?.quality ? String(props.nodeBus.quality) : '未知'))
const reasonNote = computed(() => REASON_NOTE[props.nodeBus?.quality_reason] || '')

const STATUS_TEXT = { online: '在线', draining: '排空中', lost: '失联' }
const TASK_COLOR = {
  running: '#7dd3fc',
  pending: '#a78bfa',
  succeeded: '#34d399',
  failed: '#f87171',
  stopped: '#94a3b8',
  unknown: '#64748b',
}

const hostName = computed(() => props.node?.name || props.nodeBus?.node_id || '节点')
const hostStatus = computed(() => STATUS_TEXT[props.node?.status] || '状态未知')
/** 契约 §9.6：机器事实为 cpu_logical_cores（cpu_cores 旧字段回落）；人工配额为 quota/effective_quota（quota_cap 已废弃） */
const hostCores = computed(() => {
  const v = props.node?.cpu_logical_cores != null ? props.node.cpu_logical_cores : props.node?.cpu_cores
  return typeof v === 'number' && Number.isFinite(v) ? v : '未知'
})
const hostQuota = computed(() => {
  const v = props.node?.effective_quota != null ? props.node.effective_quota : props.node?.quota
  return typeof v === 'number' && Number.isFinite(v) ? v : '未知'
})
const hostHover = computed(() => ({
  id: 'host',
  title: `${hostName.value}（${props.node?.id || props.nodeBus?.node_id || '—'}）`,
  lines: [
    { text: `状态：${hostStatus.value} · IP ${props.node?.ip || '未知'} · ${props.node?.os || '未知'}/${props.node?.arch || '未知'}` },
    { text: `CPU ${props.node?.cpu ?? '未知'}% · 内存 ${props.node?.mem ?? '未知'} / ${props.node?.mem_total_mb ?? '未知'} MB` },
    { text: `配额 ${hostQuota.value} · 逻辑核 ${hostCores.value} · 可用槽位 ${props.node?.available_slots ?? '未知'} · 运行任务 ${props.node?.running ?? '未知'}` },
    { text: '星球是该节点上的任务，航道是任务之间的数据流。' },
  ],
}))

/* --------------------------------------------------------------- 体型/亮度 */
const MB = 1024 * 1024
function fmtRate(rate) {
  if (rate == null) return '未知'
  const n = Number(rate)
  if (!Number.isFinite(n)) return '未知'
  return `${(n / MB).toFixed(n / MB < 1 ? 2 : 1)} MB/s`
}
function fmtAge(v) {
  if (v == null) return '未知'
  const n = Number(v)
  if (!Number.isFinite(n)) return '未知'
  if (n < 1) return `${(n * 1000).toFixed(0)} ms`
  return `${n.toFixed(1)} s`
}
function fmtBacklog(dto) {
  if (!dto) return '未知'
  const p = dto.num_pending
  const a = dto.num_ack_pending
  if (p == null && a == null) return '未知'
  return `${p ?? '未知'} / ${a ?? '未知'}`
}
function brightnessOf(rate) {
  if (rate == null) return null
  const n = Number(rate)
  if (!Number.isFinite(n) || n <= 0) return null
  const t = Math.log10(1 + n) / Math.log10(1 + 1024 * 1024 * 1024)
  return Math.min(1, Math.max(0.16, 0.18 + t * 0.82))
}
function congestionOf(item, leg) {
  const dto = item?.[leg] || null
  const q = dto?.quality || item?.quality || 'unknown'
  if (q === 'blocked') return 1
  const backlog = (Number(dto?.num_pending) || 0) + (Number(dto?.num_ack_pending) || 0)
  if (backlog > 0) return Math.min(0.85, 0.35 + Math.log10(1 + backlog) * 0.28)
  return 0
}
function laneStroke(congestion) {
  if (congestion >= 1) return '#ef4444'
  if (congestion > 0) return '#f97316'
  return '#38bdf8'
}
function curve(x1, y1, x2, y2, bow) {
  const mx = (x1 + x2) / 2
  const my = (y1 + y2) / 2
  const dx = x2 - x1
  const dy = y2 - y1
  const len = Math.hypot(dx, dy) || 1
  const cx = mx + (-dy / len) * bow
  const cy = my + (dx / len) * bow
  return {
    d: `M ${x1.toFixed(1)} ${y1.toFixed(1)} Q ${cx.toFixed(1)} ${cy.toFixed(1)} ${x2.toFixed(1)} ${y2.toFixed(1)}`,
    mx: 0.25 * x1 + 0.5 * cx + 0.25 * x2,
    my: 0.25 * y1 + 0.5 * cy + 0.25 * y2,
  }
}

/* --------------------------------------------------------------- 任务星球 */
const tasks = computed(() => {
  const list = Array.isArray(props.nodeBus?.running_tasks) ? props.nodeBus.running_tasks : []
  const n = list.length
  if (!n) return []
  // 任务少放内圈、多则外圈，两圈之间按 index 交替，确定性布局
  return list.map((t, i) => {
    const twoRing = n > 10
    const ring = twoRing && i % 2 === 1 ? ringInner : ringOuter
    const slotCount = twoRing && i % 2 === 1 ? Math.ceil(n / 2) : Math.floor((n + 1) / 2)
    const slot = twoRing ? Math.floor(i / 2) : i
    const angle = -Math.PI / 2 + (slot * 2 * Math.PI) / Math.max(slotCount, 1) + (ring === ringInner ? Math.PI / Math.max(slotCount, 1) : 0)
    const state = t.state || 'unknown'
    return {
      id: `task-${t.execution_id}-${t.step_id}`,
      executionId: t.execution_id,
      stepId: t.step_id,
      x: CX + Math.cos(angle) * ring,
      y: CY + Math.sin(angle) * ring * 0.86,
      r: 19,
      color: TASK_COLOR[state] || TASK_COLOR.unknown,
      state,
    }
  })
})
const taskCount = computed(() => tasks.value.length)

/* --------------------------------------------------------------- 角色占位 & broker 星球 */
function brokerOf(item) {
  const bp = item?.bus_placement
  if (!bp || typeof bp !== 'object') return null
  return bp.broker_identity || bp.broker_owner || null
}

const executions = computed(() => {
  const items = Array.isArray(props.nodeBus?.items) ? props.nodeBus.items : []
  return items
})

const ROLE_TEXT = { compute_producer: '计算生产端', broker: '转发端', consumer: '消费端' }
const ROLE_COLOR = { compute_producer: '#38bdf8', broker: '#a78bfa', consumer: '#34d399' }

/**
 * 每个 execution 一个角度扇区：角色占位与 broker 网关都落在该扇区，
 * 保证同一 execution 的两段腿不会与别的 execution 交叉成一团。
 */
const bodies = computed(() => {
  const out = []
  const items = executions.value
  const n = items.length
  items.forEach((item, idx) => {
    const angle = -Math.PI / 2 + (idx * 2 * Math.PI) / Math.max(n, 1)
    // 无运行任务时，用「角色占位」把这台机器上的角色如实画出（虚线空心，表示任务未知）
    for (const role of item.roles || []) {
      const hasTask = tasks.value.some((t) => t.executionId === item.execution_id)
      if (hasTask) continue
      const a = angle + (role === 'broker' ? 0 : role === 'compute_producer' ? -0.12 : 0.12)
      const ring = role === 'broker' ? ringInner : ringOuter - 18
      out.push({
        id: `role-${item.execution_id}-${role}`,
        kind: 'role',
        tone: 'dim',
        executionId: item.execution_id,
        role,
        x: CX + Math.cos(a) * ring,
        y: CY + Math.sin(a) * ring * 0.86,
        r: 13,
        fill: '#0b1220',
        stroke: ROLE_COLOR[role] || '#475569',
        opacity: 0.85,
        label: `${ROLE_TEXT[role] || role}`,
        sub: `${item.execution_id.replace(/^exe_/, '')} · 无运行任务`,
        hoverItem: {
          id: `role-${item.execution_id}-${role}`,
          title: `${ROLE_TEXT[role] || role} · ${item.execution_id}`,
          lines: [
            { text: '该节点承担这个角色，但当前没有运行中的任务。' },
            { text: `质量：${QUALITY_LABEL[item.quality] || '未知'} · 观测时刻 ${item.sampled_at || '未知'}` },
          ],
        },
      })
    }
    const broker = brokerOf(item)
    if (broker) {
      const a = angle + 0.5
      out.push({
        id: `broker-${item.execution_id}`,
        kind: 'broker',
        tone: 'broker',
        executionId: item.execution_id,
        x: CX + Math.cos(a) * (ringInner + 24),
        y: CY + Math.sin(a) * (ringInner + 24) * 0.86,
        r: 16,
        fill: '#131c3a',
        stroke: '#a78bfa',
        opacity: 0.95,
        label: String(broker).slice(0, 18),
        sub: '冻结转发端',
        hoverItem: {
          id: `broker-${item.execution_id}`,
          title: `转发端：${broker}`,
          lines: [
            { text: `执行 ${item.execution_id}` },
            { text: '身份取自执行时冻结的放置信息。' },
            { text: '这个转发端的宿主不在本接口范围内。', warn: true },
          ],
        },
      })
    }
  })
  return out
})

const roleCount = computed(() => bodies.value.filter((b) => b.kind === 'role').length)
const brokerCount = computed(() => bodies.value.filter((b) => b.kind === 'broker').length)

/** 渲染列表 = 任务星球 + 角色占位 + broker 网关，统一字段供模板消费 */
const bodiesAll = computed(() => {
  const taskBodies = tasks.value.map((t) => ({
    id: t.id,
    kind: 'task',
    tone: `task-${t.state}`,
    executionId: t.executionId,
    x: t.x,
    y: t.y,
    r: t.r,
    fill: t.color,
    stroke: 'transparent',
    opacity: 1,
    color: t.color,
    label: t.stepId,
    sub: `${t.executionId.replace(/^exe_/, '')} · ${stateText(t.state)}`,
    hoverItem: {
      id: t.id,
      title: `${t.stepId} · ${t.executionId}`,
      lines: [
        { text: `状态：${stateText(t.state)}` },
        { text: '该任务在本节点运行，数据经转发端传输。' },
        { text: '点击查看该执行的明细。' },
      ],
    },
  }))
  return [...taskBodies, ...bodies.value]
})
/**
 * 模板唯一渲染源（F16）：tasks 只进 bodiesAll，而 bodies 里只有角色占位/网关，
 * 模板若直接 v-for="bodies" 就永远画不出任务星球（且 @click/select-execution 也失效）。
 * 角色占位在同执行有任务时本来就跳过，所以这里不会与任务星球重叠。
 */
const bodiesRender = computed(() => bodiesAll.value)

function stateText(s) {
  return { running: '运行中', pending: '待启动', succeeded: '成功', failed: '失败', stopped: '已停止' }[s] || (s ? String(s) : '未知')
}

/* --------------------------------------------------------------- 航道 */
const LEG_LABEL = { producer_broker: '生产→转发', broker_consumer: '转发→消费' }

/**
 * 只画「这一段确实落在本机」的腿：
 *  · producer_broker 需要本机角色含 compute_producer；
 *  · broker_consumer 需要本机角色含 consumer；
 *  · broker 一端用冻结身份星球。
 * 角色不含该段 → 该段不在本节点，不画（不冒充）。
 */
const lanes = computed(() => {
  const out = []
  const items = executions.value
  for (const item of items) {
    const roles = Array.isArray(item.roles) ? item.roles : []
    const brokerBody = bodiesRender.value.find((b) => b.kind === 'broker' && b.executionId === item.execution_id)
    if (!brokerBody) continue
    const taskBodies = bodiesRender.value.filter((b) => b.kind === 'task' && b.executionId === item.execution_id)
    const roleBodies = (role) => bodiesRender.value.filter((b) => b.kind === 'role' && b.executionId === item.execution_id && b.role === role)
    for (const leg of ['producer_broker', 'broker_consumer']) {
      const needed = leg === 'producer_broker' ? 'compute_producer' : 'consumer'
      if (!roles.includes(needed)) continue
      const local = taskBodies.length ? taskBodies : roleBodies(needed)
      if (!local.length) continue
      // 多点取质心：一个执行在本机可能有多颗任务星球
      const px = local.reduce((s, b) => s + b.x, 0) / local.length
      const py = local.reduce((s, b) => s + b.y, 0) / local.length
      const dto = item[leg] || null
      const rate = dto?.payload_bytes_per_sec ?? dto?.bytes_per_sec ?? null
      const bright = brightnessOf(rate)
      const cong = congestionOf(item, leg)
      const unknown = bright == null
      const geo = curve(px, py, brokerBody.x, brokerBody.y, leg === 'producer_broker' ? 18 : -18)
      out.push({
        id: `${item.execution_id}-${leg}`,
        d: geo.d,
        mx: geo.mx,
        my: geo.my,
        unknown,
        stroke: unknown ? '#475569' : laneStroke(cong),
        width: unknown ? 1.2 : 1.4 + bright * 2.8,
        opacity: unknown ? 0.75 : 0.35 + bright * 0.65,
        dash: unknown ? '4 6' : leg === 'broker_consumer' ? '10 5' : null,
        rateText: `每秒 ${fmtRate(rate)}`,
        ageText: `延迟 ${fmtAge(dto?.oldest_unacked_age_s)}`,
        hoverItem: {
          id: `${item.execution_id}-${leg}`,
          title: `${LEG_LABEL[leg]} · ${item.execution_id}`,
          lines: [
            { text: `${local.length} 个任务 → 经转发端 ${brokerOf(item) || '（身份未知）'}` },
            { text: `每秒字节：${fmtRate(rate)}`, warn: unknown },
            { text: `最久未确认：${fmtAge(dto?.oldest_unacked_age_s)}`, warn: true },
            { text: `待取 / 待确认：${fmtBacklog(dto)}` },
            { text: `质量：${QUALITY_LABEL[dto?.quality || item.quality] || '未知'}${dto?.quality_reason ? ` · ${dto.quality_reason}` : ''}` },
            { text: `观测时刻：${dto?.observed_at || item.sampled_at || '未知'}` },
          ],
        },
      })
    }
  }
  return out
})

/* --------------------------------------------------------------- 悬停 */
const rootEl = ref(null)
const hover = ref(null)
const tipPos = ref({ x: 0, y: 0 })
function moveTip(ev) {
  const rect = rootEl.value?.getBoundingClientRect()
  if (!rect || !ev) return
  tipPos.value = { x: ev.clientX - rect.left + 14, y: ev.clientY - rect.top + 12 }
}
function onMove(ev) {
  moveTip(ev)
}
/** 进入元素时就定位：新视图刚挂载、鼠标未移动时 tooltip 不会卡在 (0,0) */
function onEnter(item, ev) {
  hover.value = item
  moveTip(ev)
}
const tipStyle = computed(() => ({ left: `${tipPos.value.x}px`, top: `${tipPos.value.y}px` }))

defineExpose({ lanes, bodiesRender, tasks })
</script>

<style scoped>
.nodestar {
  position: relative;
  width: 100%;
  min-height: 540px;
  height: clamp(540px, 60vh, 720px);
  border-radius: 14px;
  overflow: hidden;
  background: radial-gradient(circle at 50% 45%, #0e1b3a 0%, #080e1c 48%, #05070d 100%);
  border: 1px solid #1e293b;
  box-shadow: inset 0 0 140px rgba(251, 191, 36, 0.05);
}
.nodestar.loading {
  opacity: 0.7;
}
.sky {
  display: block;
  width: 100%;
  height: 100%;
}
.lane.hot path:first-child {
  stroke-opacity: 1;
  filter: drop-shadow(0 0 6px currentColor);
}
.lane-hit {
  cursor: help;
}
.lane-label {
  fill: #93c5fd;
  font-size: 10px;
  font-family: "JetBrains Mono", Consolas, monospace;
  pointer-events: none;
  paint-order: stroke;
  stroke: #05070d;
  stroke-width: 3px;
  stroke-linejoin: round;
}
.lane-label.sub {
  fill: #7c8aa5;
}
.lane.unknown .lane-label {
  fill: #64748b;
}
.body {
  cursor: pointer;
}
.body-name {
  fill: #e2e8f0;
  font-size: 11.5px;
  font-weight: 600;
}
.body-sub {
  fill: #74829a;
  font-size: 9.5px;
}
.body.dim .body-name {
  fill: #94a3b8;
  font-weight: 500;
}
.host {
  cursor: help;
}
.host-name {
  fill: #1e1b0f;
  font-size: 15px;
  font-weight: 700;
}
.host-sub {
  fill: #4a3a12;
  font-size: 10px;
}
.legend {
  position: absolute;
  left: 16px;
  bottom: 14px;
  display: grid;
  gap: 5px;
  padding: 10px 12px;
  background: rgba(5, 7, 13, 0.74);
  border: 1px solid #1e293b;
  border-radius: 10px;
  font-size: 11.5px;
  color: #94a3b8;
}
.legend-row {
  display: flex;
  align-items: center;
  gap: 8px;
  white-space: nowrap;
}
.dot-host {
  width: 10px;
  height: 10px;
  border-radius: 50%;
  background: radial-gradient(circle at 50% 50%, #fef9c3, #fbbf24 60%, #b45309);
}
.dot-node {
  width: 9px;
  height: 9px;
  border-radius: 50%;
  background: #7dd3fc;
  box-shadow: 0 0 6px #38bdf8;
}
.line-prod {
  width: 24px;
  height: 0;
  border-top: 2px solid #38bdf8;
}
.line-cons {
  width: 24px;
  height: 0;
  border-top: 2px dashed #a78bfa;
}
.line-bright {
  width: 24px;
  height: 0;
  border-top: 3px solid #7dd3fc;
  box-shadow: 0 0 8px #38bdf8;
}
.line-red {
  width: 24px;
  height: 0;
  border-top: 2px solid #ef4444;
}
.line-unknown {
  width: 24px;
  height: 0;
  border-top: 1px dashed #475569;
}
.state-strip {
  position: absolute;
  top: 12px;
  left: 16px;
  right: 16px;
  display: flex;
  align-items: center;
  gap: 10px;
  flex-wrap: wrap;
  font-size: 11.5px;
  color: #94a3b8;
  pointer-events: none;
}
.chip {
  padding: 2px 9px;
  border-radius: 999px;
  border: 1px solid #334155;
  background: rgba(15, 23, 42, 0.85);
  color: #cbd5e1;
}
.chip.q-fresh {
  border-color: #1d6f4a;
  color: #6ee7b7;
}
.chip.q-idle,
.chip.q-unknown {
  border-color: #3b4a63;
  color: #94a3b8;
}
.chip.q-stale {
  border-color: #7c5a12;
  color: #fbbf24;
}
.chip.q-blocked {
  border-color: #7f1d1d;
  color: #fca5a5;
}
.chip-reason {
  color: #7c8aa5;
  font-family: "JetBrains Mono", Consolas, monospace;
}
.chip-dim {
  color: #5d6b82;
}
.empty-note {
  position: absolute;
  left: 50%;
  bottom: 26px;
  transform: translateX(-50%);
  max-width: 560px;
  text-align: center;
  color: #64748b;
  font-size: 12px;
  pointer-events: none;
}
.tip {
  position: absolute;
  z-index: 20;
  max-width: 360px;
  padding: 9px 11px;
  border-radius: 9px;
  background: rgba(8, 12, 22, 0.95);
  border: 1px solid #334155;
  box-shadow: 0 10px 26px rgba(0, 0, 0, 0.55);
  font-size: 11.5px;
  color: #cbd5e1;
  pointer-events: none;
}
.tip-title {
  font-weight: 650;
  color: #e2e8f0;
  margin-bottom: 4px;
  font-size: 12px;
  word-break: break-all;
}
.tip-line {
  color: #94a3b8;
  line-height: 1.6;
}
.tip-line.warn {
  color: #fbbf24;
}
</style>