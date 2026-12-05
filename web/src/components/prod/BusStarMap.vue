<!--
  全局总线星图（黑底矢量，原生 SVG 自绘）

  设计约束（docs/design/数织云DFC架构设计.md:63「画布与拓扑自绘 SVG，暂不引入图表库」）：
  · 只用 `<svg>` + `<circle>`/`<path>` + blur filter，**不引入任何图表库、不新增 npm 依赖**。
  · 布局完全确定性（环形均分 + 固定伪随机星空种子），不使用物理引擎，任何两次渲染位置一致。

  语义映射（与 Bus.vue 文件头第 5 条口径一致）：
  · 星球 = 节点（`GET /nodes`）；大小 ∝ effective_quota（回落 cpu_logical_cores，旧字段 cpu_cores 兼容）；颜色 ∝ status。
  · 航道 = 数据总线「腿」。`producer_broker`（计算→冻结 broker）与 `broker_consumer`
    （broker→消费端）是两段不同路径，**分开画两段、不相加**，用不同色系 + 不同线型区分。
  · 亮度 ∝ 速率 `bytes_per_sec`（按覆盖时长算出的权威速率，`leg_dto` 直给）；
    只有它缺失时才回落 `payload_bytes_per_sec`。对数刻度，量越大越亮，线也略粗。
    两者都没有 → 未知（不折算成 0）。
  · 颜色随阻塞转红：`blocked_edges>0` 或 `num_pending+num_ack_pending` 高 → 偏红。
  · 未知 ≠ 0：腿为 null / quality 为 unknown|stale → **最暗 + 虚线 + 只标「未知」**，
    绝不画成亮线，也绝不显示 0。
  · 延迟只取 `oldest_unacked_age_s`；积压（num_pending/num_ack_pending）另标，
    两者分开显示，不合成一个数。无可靠跨机时钟时不承诺端到端单向延时（可观测性.md:105），
    所以这里只展示 broker 侧「最久未确认年龄」，不叫「端到端延迟」。

  当前环境事实：`dfc_bus_metric_sample` 无采集写入方，全部腿为 null，
  所以星图呈现「结构可画、流量未知」。归属（哪条腿连哪两个节点）来自
  `GET /executions/{id}/layout` 的冻结图 + `bus_placement`；推断不出来时**只画节点**，
  冻结图以「归属未知的暗虚线星座」呈现并在图例写明，不编造节点间航道。
-->
<template>
  <div ref="rootEl" class="starmap" :class="{ loading }">
    <svg class="sky" :viewBox="`0 0 ${VB.w} ${VB.h}`" preserveAspectRatio="xMidYMid meet" @mousemove="onMove" @mouseleave="onLeave">
      <defs>
        <filter id="bsm-soft" x="-60%" y="-60%" width="220%" height="220%">
          <feGaussianBlur stdDeviation="9" />
        </filter>
        <filter id="bsm-tight" x="-50%" y="-50%" width="200%" height="200%">
          <feGaussianBlur stdDeviation="3.2" />
        </filter>
        <radialGradient id="bsm-deep" cx="32%" cy="26%" r="78%">
          <stop offset="0%" stop-color="#0d1730" />
          <stop offset="55%" stop-color="#070c18" />
          <stop offset="100%" stop-color="#05070d" />
        </radialGradient>
        <radialGradient id="bsm-nebula" cx="50%" cy="50%" r="50%">
          <stop offset="0%" stop-color="#1b2a5a" stop-opacity="0.55" />
          <stop offset="60%" stop-color="#101a3a" stop-opacity="0.18" />
          <stop offset="100%" stop-color="#05070d" stop-opacity="0" />
        </radialGradient>
        <radialGradient id="bsm-halo" cx="50%" cy="50%" r="50%">
          <stop offset="0%" stop-color="#7dd3fc" stop-opacity="0.22" />
          <stop offset="100%" stop-color="#7dd3fc" stop-opacity="0" />
        </radialGradient>
      </defs>

      <!-- 深空背景：黑底渐变 + 两团星云 + 确定性星点 -->
      <rect :width="VB.w" :height="VB.h" fill="url(#bsm-deep)" />
      <ellipse :cx="VB.w * 0.24" :cy="VB.h * 0.3" :rx="VB.w * 0.3" :ry="VB.h * 0.42" fill="url(#bsm-nebula)" />
      <ellipse :cx="VB.w * 0.78" :cy="VB.h * 0.72" :rx="VB.w * 0.26" :ry="VB.h * 0.34" fill="url(#bsm-nebula)" opacity="0.7" />
      <circle v-for="(s, i) in stars" :key="`star-${i}`" :cx="s.x" :cy="s.y" :r="s.r" fill="#dbeafe" :opacity="s.o" />

      <!-- 航道：先画线，再画星球，避免线压住星球 -->
      <g class="lanes">
        <g v-for="e in lanes" :key="e.id" class="lane" :class="[`lane-${e.kind}`, { hot: hover && hover.id === e.id, unknown: e.unknown }]">
          <path :d="e.d" :stroke="e.stroke" :stroke-width="e.width" :stroke-opacity="e.opacity" :stroke-dasharray="e.dash" fill="none" stroke-linecap="round">
            <title>{{ e.tip }}</title>
          </path>
          <path :d="e.d" stroke="transparent" stroke-width="16" fill="none" class="lane-hit" @mouseenter="onEnter(e.hoverItem, $event)" @mouseleave="hover = null" />
          <!-- 航道标签：每秒流量与延迟**分开两行**，未知明确写「未知」，不写 0 -->
          <text :x="e.mx" :y="e.my - 4" class="lane-label" text-anchor="middle">{{ e.rateText }}</text>
          <text :x="e.mx" :y="e.my + 9" class="lane-label sub" :class="{ warn: e.unknown }" text-anchor="middle">{{ e.ageText }}</text>
        </g>
      </g>

      <!-- 归属未知的冻结图星座：真实冻结边，但节点归属/流量未知，故暗虚线 -->
      <g class="ghosts">
        <!-- 星座点只画点、不常驻文字：环形外圈没有空间放 12 个标签，任何位移都会压住
             图例 / 星球 / 彼此。执行 ID 在明细表逐行都有，悬停看 tooltip，信息不丢。 -->
        <g
          v-for="g in ghosts"
          :key="g.id"
          class="ghost"
          :class="{ hot: hover && hover.id === g.id }"
          @mouseenter="onEnter(g.hoverItem, $event)"
          @mouseleave="hover = null"
        >
          <path
            v-for="(seg, i) in g.segs"
            :key="`seg-${i}`"
            :d="seg.d"
            stroke="#475569"
            stroke-width="1"
            stroke-dasharray="3 5"
            stroke-opacity="0.9"
            fill="none"
          />
          <circle
            v-for="(p, i) in g.points"
            :key="`gp-${i}`"
            :cx="p.x"
            :cy="p.y"
            :r="p.r"
            fill="#0b1220"
            stroke="#6b7f9c"
            stroke-width="1.1"
            stroke-dasharray="2 2"
          />
          <!-- 透明命中圆：星座点 r 只有 5.3 且会横向散开 ±22，命中区要盖住整个星座 -->
          <circle :cx="g.cx" :cy="g.cy" :r="g.hitR" fill="transparent" />
        </g>
      </g>

      <!-- 星球 = 节点 -->
      <g class="planets">
        <g
          v-for="p in planets"
          :key="p.id"
          class="planet"
          :class="{ hot: hover && hover.id === p.id }"
          @click="$emit('select-node', p.id)"
          @mouseenter="onEnter(p.hoverItem, $event)"
          @mouseleave="hover = null"
        >
          <circle :cx="p.x" :cy="p.y" :r="p.r * 2.1" :fill="p.color" opacity="0.1" filter="url(#bsm-soft)" />
          <circle :cx="p.x" :cy="p.y" :r="p.r * 1.35" :fill="p.color" opacity="0.2" filter="url(#bsm-tight)" />
          <circle :cx="p.x" :cy="p.y" :r="p.r" :fill="p.color" :opacity="p.coreOpacity" />
          <circle :cx="p.x + p.r * 0.18" :cy="p.y + p.r * 0.2" :r="p.r * 0.78" fill="#05070d" opacity="0.28" />
          <ellipse :cx="p.x - p.r * 0.3" :cy="p.y - p.r * 0.34" :rx="p.r * 0.34" :ry="p.r * 0.22" fill="#ffffff" opacity="0.22" />
          <circle
            v-if="p.status === 'online'"
            :cx="p.x"
            :cy="p.y"
            :r="p.r + 6"
            fill="none"
            :stroke="p.color"
            stroke-width="0.8"
            stroke-opacity="0.45"
            stroke-dasharray="2 4"
          />
          <text :x="p.x" :y="p.y + p.r + 20" class="planet-name" text-anchor="middle">{{ p.name }}</text>
          <text :x="p.x" :y="p.y + p.r + 36" class="planet-sub" text-anchor="middle">{{ p.sub }}</text>
        </g>
      </g>
    </svg>

    <!-- 图例（HTML 覆盖层，小字可读性优先）
         默认只留一行标题、悬停展开全部 7 行：7 行全展开约占 261 个 viewBox 单位高度，
         会压住左下角那一片「归属未知」星座点（实测 2 个星座 / 6 个散点被盖住），
         收起来之后星座点全部可见；展开是用户主动行为，临时遮住可接受。 -->
    <div class="legend" :class="{ open: legendOpen }" @mouseenter="legendOpen = true" @mouseleave="legendOpen = false">
      <div class="legend-row legend-head">
        <span class="caret">{{ legendOpen ? '▾' : '▸' }}</span>图例 · 节点与总线腿
      </div>
      <div class="legend-body">
        <div class="legend-row"><span class="dot-node"></span>星球：节点</div>
        <div class="legend-row"><span class="line-prod"></span>实线：生产→broker</div>
        <div class="legend-row"><span class="line-cons"></span>点划线：broker→消费</div>
        <div class="legend-row"><span class="line-bright"></span>越亮：流量越大</div>
        <div class="legend-row"><span class="line-red"></span>偏红：通道拥塞</div>
        <div class="legend-row"><span class="line-unknown"></span>暗虚线：无数据</div>
        <div class="legend-row"><span class="dot-ghost"></span>星座点：归属未知</div>
      </div>
    </div>

    <!-- 顶部状态口径，明确区分 quality_reason -->
    <div class="state-strip">
      <span class="chip" :class="qualityChipClass">整体质量：{{ qualityLabel }}</span>
      <span v-if="qualityReason" class="chip-reason">质量原因：{{ qualityReason }}<template v-if="reasonNote"> · {{ reasonNote }}</template></span>
      <span class="chip-dim">星球 {{ planets.length }} · 航道 {{ lanes.length }} · 未知归属 {{ ghosts.length }}</span>
    </div>

    <!-- 空态：没有任何节点 -->
    <div v-if="!loading && !planets.length" class="empty-note">
      没有可见节点
    </div>

    <div v-if="hover" class="tip" :style="tipStyle">
      <div class="tip-title">{{ hover.title }}</div>
      <div v-for="(line, i) in hover.lines" :key="`tl-${i}`" class="tip-line" :class="{ warn: line.warn }">{{ line.text }}</div>
    </div>
  </div>
</template>

<script setup>
import { computed, ref } from 'vue'

const props = defineProps({
  /** GET /nodes（裸数组） */
  nodes: { type: Array, default: () => [] },
  /** GET /bus/overview 的 data.items */
  items: { type: Array, default: () => [] },
  /** { [execution_id]: layout | null } —— GET /executions/{id}/layout 冻结图 */
  layouts: { type: Object, default: () => ({}) },
  quality: { type: String, default: '' },
  qualityReason: { type: String, default: '' },
  totals: { type: Object, default: null },
  loading: { type: Boolean, default: false },
})
defineEmits(['select-node'])

const VB = { w: 1240, h: 640 }
const CX = VB.w / 2
const CY = VB.h / 2 - 6

/* --------------------------------------------------------------- 确定性伪随机 */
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

/** 星空：固定种子，重渲染位置不变（不引入随机抖动导致视觉跳变） */
const stars = computed(() => {
  const rnd = mulberry32(0x5eed1)
  const out = []
  for (let i = 0; i < 240; i += 1) {
    out.push({
      x: Number((rnd() * VB.w).toFixed(1)),
      y: Number((rnd() * VB.h).toFixed(1)),
      r: Number((0.5 + rnd() * 1.1).toFixed(2)),
      o: Number((0.15 + rnd() * 0.55).toFixed(2)),
    })
  }
  return out
})

/* --------------------------------------------------------------- 质量口径 */
const QUALITY_LABEL = { fresh: '实时', idle: '空闲', unknown: '未知', stale: '已陈旧', blocked: '阻塞' }
const REASON_NOTE = {
  no_samples: '快照内没有任何采集样本（不是 0）',
  sample_not_updated: '曾有样本，但超过 30 秒没有更新',
  metrics_storage_not_ready: '指标持久化未就绪，采集未启用',
}
const qualityLabel = computed(() => QUALITY_LABEL[props.quality] || (props.quality ? String(props.quality) : '未知'))
const qualityChipClass = computed(() => `q-${props.quality || 'unknown'}`)
const reasonNote = computed(() => REASON_NOTE[props.qualityReason] || '')

const STATUS_STYLE = {
  online: { color: '#7dd3fc', opacity: 1 },
  draining: { color: '#fbbf24', opacity: 0.92 },
  lost: { color: '#9f2a3a', opacity: 0.75 },
  unknown: { color: '#64748b', opacity: 0.7 },
}

/* --------------------------------------------------------------- 节点 → 星球 */
/**
 * 契约 §9.6 新 DTO：机器事实是 `cpu_logical_cores`（`cpu_cores` 为旧字段，仅作回落），
 * 人工配额是 `quota` / `effective_quota`（`quota_cap` 已废弃）。缺失一律 null → 展示「未知」，
 * **不得把未知当 0**（否则星球会被压到最小半径，误导读数）。
 */
function logicalCoresOf(n) {
  const v = n?.cpu_logical_cores != null ? n.cpu_logical_cores : n?.cpu_cores
  return typeof v === 'number' && Number.isFinite(v) ? v : null
}

function quotaOf(n) {
  const v = n?.effective_quota != null ? n.effective_quota : n?.quota
  return typeof v === 'number' && Number.isFinite(v) ? v : null
}

function nodeRadius(n) {
  // 星球大小 ∝ 生效配额（缺失则回落到逻辑核数），两者都未知时用中性基准 1
  const basis = quotaOf(n) ?? logicalCoresOf(n) ?? 1
  const r = 15 + Math.sqrt(Math.max(basis, 1)) * 5.2
  return Math.max(18, Math.min(44, r))
}

const planets = computed(() => {
  const list = Array.isArray(props.nodes) ? props.nodes : []
  if (!list.length) return []
  const n = list.length
  const radius = n === 1 ? 0 : n <= 8 ? Math.min(230, 120 + n * 22) : 250
  return list.map((node, i) => {
    const angle = -Math.PI / 2 + (i * 2 * Math.PI) / n
    const x = CX + Math.cos(angle) * radius
    const y = CY + Math.sin(angle) * radius * 0.82
    const st = STATUS_STYLE[node.status] || STATUS_STYLE.unknown
    const r = nodeRadius(node)
    const statusText = { online: '在线', draining: '排空中', lost: '失联' }[node.status] || '状态未知'
    const running = node.running == null ? '运行数未知' : `运行 ${node.running}`
    const qText = quotaOf(node) ?? '未知'
    const cText = logicalCoresOf(node) ?? '未知'
    return {
      id: node.id,
      name: node.name || node.id,
      x,
      y,
      r,
      color: st.color,
      coreOpacity: st.opacity,
      status: node.status,
      sub: `${statusText} · 配额 ${qText} · 逻辑核 ${cText} · ${running}`,
      hoverItem: {
        id: node.id,
        title: `${node.name || node.id}（${node.id}）`,
        lines: [
          { text: `状态：${statusText} · IP ${node.ip || '未知'}` },
          { text: `CPU ${node.cpu ?? '未知'}% · 内存 ${node.mem ?? '未知'} / ${node.mem_total_mb ?? '未知'} MB` },
          { text: `配额 ${qText} · 逻辑核 ${cText} · 可用槽位 ${node.available_slots ?? '未知'} · ${running}` },
          { text: '点击星图可查看该节点' },
        ],
      },
    }
  })
})

const planetById = computed(() => {
  const m = {}
  for (const p of planets.value) m[p.id] = p
  return m
})
const planetByName = computed(() => {
  const m = {}
  for (const p of planets.value) m[p.name] = p
  for (const p of planets.value) m[p.id] = p
  return m
})

/* --------------------------------------------------------------- 冻结图归属推断 */
/** 冻结图里 step 落在哪个节点：只有 layout.nodes[].steps 有 step 时才可推断 */
function nodeOfStep(layout, stepId) {
  for (const n of layout?.nodes || []) {
    if ((n.steps || []).some((s) => s.step === stepId)) return n.node
  }
  return null
}
/** broker 节点身份：bus_placement.broker_owner / broker_identity（契约 :1138 冻结不可变） */
function brokerOf(layout) {
  const bp = layout?.bus_placement
  if (!bp || typeof bp !== 'object') return null
  return bp.broker_owner || bp.broker_identity || null
}

function legDto(item, leg) {
  return item?.[leg] || null
}

/**
 * 一条腿的速率：`bytes_per_sec` 优先（服务端按覆盖时长算出的权威速率，
 * 不会把「窗口两端差」当成瞬时速率），缺失时回落 `payload_bytes_per_sec`；
 * 两者都缺失返回 null（= 未知，调用方画暗虚线，绝不画成 0）。
 */
function legRateOf(dto) {
  if (!dto) return null
  const v = dto.bytes_per_sec != null ? dto.bytes_per_sec : dto.payload_bytes_per_sec
  return v == null ? null : v
}

/** 对数亮度：0 → 最暗，越大越亮；未知返回 null（由调用方画虚线） */
function brightnessOf(rate) {
  if (rate == null) return null
  const n = Number(rate)
  if (!Number.isFinite(n) || n <= 0) return null
  const t = Math.log10(1 + n) / Math.log10(1 + 1024 * 1024 * 1024) // 归一化到 ~1GB/s
  return Math.min(1, Math.max(0.16, 0.18 + t * 0.82))
}

function congestionOf(item, leg) {
  const blocked = Number(item?.blocked_edges || 0)
  const dto = legDto(item, leg)
  const pending = dto?.num_pending
  const ack = dto?.num_ack_pending
  const backlog = (Number(pending) || 0) + (Number(ack) || 0)
  const q = dto?.quality || item?.quality || 'unknown'
  // 只有真实阻塞信号才转红：blocked 质量、blocked_edges>0、或积压 > 0
  if (blocked > 0 || q === 'blocked') return 1
  if (backlog > 0) return Math.min(0.85, 0.35 + Math.log10(1 + backlog) * 0.28)
  return 0
}

function laneStroke(congestion) {
  if (congestion >= 1) return '#ef4444'
  if (congestion > 0) return '#f97316'
  return '#38bdf8'
}

/** 速率按量级换单位：固定 MB 会把 1 KB/s 显示成 0.00 MB/s（读起来像 0，但又不是未知） */
function fmtRate(rate) {
  if (rate == null) return '未知'
  const n = Number(rate)
  if (!Number.isFinite(n)) return '未知'
  if (n < 1024) return `${n.toFixed(n < 10 ? 1 : 0)} B/s`
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB/s`
  if (n < 1024 * 1024 * 1024) return `${(n / 1024 / 1024).toFixed(1)} MB/s`
  return `${(n / 1024 / 1024 / 1024).toFixed(2)} GB/s`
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

/** 曲线：端点之间做一点弓形，避免两段腿重叠；同时返回曲线中点供标签定位 */
function curve(x1, y1, x2, y2, bow) {
  const mx = (x1 + x2) / 2
  const my = (y1 + y2) / 2
  const dx = x2 - x1
  const dy = y2 - y1
  const len = Math.hypot(dx, dy) || 1
  const nx = -dy / len
  const ny = dx / len
  const cx = mx + nx * bow
  const cy = my + ny * bow
  return {
    d: `M ${x1.toFixed(1)} ${y1.toFixed(1)} Q ${cx.toFixed(1)} ${cy.toFixed(1)} ${x2.toFixed(1)} ${y2.toFixed(1)}`,
    mx: 0.25 * x1 + 0.5 * cx + 0.25 * x2,
    my: 0.25 * y1 + 0.5 * cy + 0.25 * y2,
  }
}

const LEG_SHORT = { producer_broker: '生产→broker', broker_consumer: 'broker→消费' }

/**
 * 可归属航道：需要三件事同时成立才画
 *  ① 冻结图里 step 能映射到节点（layout.nodes[].steps）或 home_node 可用；
 *  ② broker 身份能对上某个节点（bus_placement.broker_owner/broker_identity）；
 *  ③ 该腿在 overview 里有 DTO（哪怕 quality=unknown，也可以画「暗虚线 + 未知」）。
 * 任一不成立就**不画**，交给 ghosts 层并写明归属未知。
 */
const lanes = computed(() => {
  const out = []
  const items = Array.isArray(props.items) ? props.items : []
  for (const item of items) {
    const layout = props.layouts?.[item.execution_id]
    if (!layout) continue
    const broker = brokerOf(layout)
    const brokerPlanet = broker ? planetByName.value[broker] || null : null
    if (!brokerPlanet) continue
    const edges = Array.isArray(layout.edges) ? layout.edges : []
    const producerNodes = new Set()
    const consumerNodes = new Set()
    for (const e of edges) {
      const from = nodeOfStep(layout, e.from)
      const to = nodeOfStep(layout, e.to)
      if (from) producerNodes.add(from)
      if (to) consumerNodes.add(to)
    }
    const producer = producerNodes.size === 1 ? planetByName.value[[...producerNodes][0]] : null
    const consumer = consumerNodes.size === 1 ? planetByName.value[[...consumerNodes][0]] : null
    const legs = ['producer_broker', 'broker_consumer']
    for (const leg of legs) {
      const peer = leg === 'producer_broker' ? producer : consumer
      if (!peer || peer.id === brokerPlanet.id) continue
      const dto = legDto(item, leg)
      const rate = legRateOf(dto)
      const bright = brightnessOf(rate)
      const cong = congestionOf(item, leg)
      const unknown = bright == null
      const bow = leg === 'producer_broker' ? 26 : -26
      const label = LEG_SHORT[leg]
      const geo = curve(peer.x, peer.y, brokerPlanet.x, brokerPlanet.y, bow)
      out.push({
        id: `${item.execution_id}-${leg}`,
        kind: leg,
        d: geo.d,
        mx: geo.mx,
        my: geo.my,
        rateText: `每秒 ${fmtRate(rate)}`,
        ageText: `延迟 ${fmtAge(dto?.oldest_unacked_age_s)}`,
        labelKind: label,
        unknown,
        cong,
        stroke: unknown ? '#475569' : laneStroke(cong),
        width: unknown ? 1.2 : 1.4 + bright * 2.8,
        opacity: unknown ? 0.75 : 0.35 + bright * 0.65,
        dash: unknown ? '4 6' : leg === 'broker_consumer' ? '10 5' : null,
        tip: `${label} · ${fmtRate(rate)} · 最久未确认 ${fmtAge(dto?.oldest_unacked_age_s)}`,
        hoverItem: {
          id: `${item.execution_id}-${leg}`,
          title: `${label} · ${item.execution_id}`,
          lines: [
            { text: `${peer.name} → ${brokerPlanet.name}（两段腿分开画，不相加）` },
            { text: `每秒字节：${fmtRate(rate)}`, warn: unknown },
            { text: `最久未确认：${fmtAge(dto?.oldest_unacked_age_s)}（按延迟口径）`, warn: true },
            { text: `待取 / 待确认：${fmtBacklog(dto)}（积压 ≠ 延迟）` },
            { text: `质量：${QUALITY_LABEL[dto?.quality || item.quality] || '未知'}${dto?.quality_reason ? ` · ${dto.quality_reason}` : ''}` },
            { text: `样本窗：${dto?.window_start || '未知'} → ${dto?.window_end || '未知'}` },
          ],
        },
      })
    }
  }
  return out
})

/* --------------------------------------------------------------- 归属未知星座 */
/**
 * 归属未知：冻结图存在、但 step 映射不到节点（layout.nodes 为空 / 无 home_node / 无 bus_placement）。
 * 这里画的是**真实冻结边**（layout.edges），只是不冒充节点间航道：暗虚线 + 「归属未知」标签。
 */
const ghosts = computed(() => {
  const out = []
  const items = Array.isArray(props.items) ? props.items : []
  const unresolved = items.filter((it) => {
    const layout = props.layouts?.[it.execution_id]
    if (!layout) return true
    return !brokerOf(layout) || !(layout.edges || []).length
  })
  const list = unresolved.slice(0, 12)
  const n = list.length
  if (!n) return out
  const rx = 430
  const ry = 236
  list.forEach((it, i) => {
    const angle = -Math.PI / 2 + (i * 2 * Math.PI) / n + Math.PI / n
    const cxp = CX + Math.cos(angle) * rx
    const cyp = CY + Math.sin(angle) * ry
    const layout = props.layouts?.[it.execution_id]
    const edges = Array.isArray(layout?.edges) ? layout.edges.slice(0, 2) : []
    const steps = []
    for (const e of edges) {
      if (!steps.includes(e.from)) steps.push(e.from)
      if (!steps.includes(e.to)) steps.push(e.to)
    }
    const spread = 15
    const points = steps.map((s, k) => ({
      x: cxp + (k - (steps.length - 1) / 2) * spread * 1.5,
      y: cyp + (k % 2 === 0 ? -3 : 3),
      r: 5.3,
      step: s,
    }))
    const segs = []
    for (const e of edges) {
      const a = points[steps.indexOf(e.from)]
      const b = points[steps.indexOf(e.to)]
      if (a && b) segs.push({ d: `M ${a.x.toFixed(1)} ${a.y.toFixed(1)} L ${b.x.toFixed(1)} ${b.y.toFixed(1)}` })
    }
    // 命中半径要覆盖散开后的星座点（±22.5），只按中心给 r=13 会点不到最外侧那两个点
    const hitR = points.length ? Math.max(...points.map((p) => Math.hypot(p.x - cxp, p.y - cyp))) + 9 : 13
    out.push({
      id: `ghost-${it.execution_id}`,
      cx: cxp,
      cy: cyp,
      hitR,
      points,
      segs,
      hoverItem: {
        id: `ghost-${it.execution_id}`,
        title: it.execution_id,
        lines: [
          { text: `业务空间：${it.workspace_id || '未知'} · 质量：${QUALITY_LABEL[it.quality] || '未知'}` },
          { text: `冻结图结构：${steps.length ? steps.join(' → ') : '无冻结边'}` },
          { text: `放置：${it.bus_placement && Object.keys(it.bus_placement || {}).length ? '已冻结（broker 身份未对上节点）' : '无放置信息'}` },
          {
            text: `生产→broker：${fmtRate(legRateOf(it.producer_broker))} · 最久未确认 ${fmtAge(it.producer_broker?.oldest_unacked_age_s)}`,
            warn: !legRateOf(it.producer_broker),
          },
          {
            text: `broker→消费：${fmtRate(legRateOf(it.broker_consumer))} · 待取/待确认 ${fmtBacklog(it.broker_consumer)}（两段不相加）`,
            warn: !legRateOf(it.broker_consumer),
          },
          { text: '归属未知：不画成节点间航道，避免编造拓扑' },
        ],
      },
    })
  })
  return out
})

/* --------------------------------------------------------------- 图例展开 */
/* 图例默认收起只留标题一行（模板 :147 的 .legend.open / :149 的 caret 依赖它），悬停展开。 */
const legendOpen = ref(false)

/* --------------------------------------------------------------- 悬停定位 */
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
function onLeave() {
  hover.value = null
}
const tipStyle = computed(() => ({ left: `${tipPos.value.x}px`, top: `${tipPos.value.y}px` }))

defineExpose({ planets, lanes, ghosts })
</script>

<style scoped>
.starmap {
  position: relative;
  width: 100%;
  min-height: 560px;
  height: clamp(560px, 62vh, 760px);
  border-radius: 14px;
  overflow: hidden;
  background: radial-gradient(circle at 30% 25%, #0d1730 0%, #070c18 45%, #05070d 100%);
  border: 1px solid #1e293b;
  box-shadow: inset 0 0 120px rgba(56, 189, 248, 0.05);
}
.starmap.loading {
  opacity: 0.7;
}
.sky {
  display: block;
  width: 100%;
  height: 100%;
}
.lane path {
  transition: stroke-opacity 0.15s;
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
.lane-label.warn {
  fill: #6b7a91;
}
.lane.unknown .lane-label {
  fill: #64748b;
}
.planet {
  cursor: pointer;
}
.planet.hot circle:nth-child(2) {
  opacity: 0.42;
}
.planet-name {
  fill: #e2e8f0;
  font-size: 13px;
  font-weight: 600;
  letter-spacing: 0.3px;
}
.planet-sub {
  fill: #7c8aa5;
  font-size: 10.5px;
}
/* 星座点悬停命中时给一圈提示，避免「点到了但看不出」。
   最后一个 circle 是透明命中圈，画淡虚线光环，别跟星座点本身抢注意力 */
.ghost.hot circle {
  stroke: #a5b4cf;
}
.ghost.hot circle:last-child {
  stroke: #64748b;
  stroke-opacity: 0.45;
  stroke-dasharray: 3 4;
}
.legend {
  position: absolute;
  left: 16px;
  bottom: 14px;
  display: grid;
  gap: 5px;
  padding: 10px 12px;
  background: rgba(5, 7, 13, 0.72);
  border: 1px solid #1e293b;
  border-radius: 10px;
  backdrop-filter: blur(3px);
  font-size: 11.5px;
  color: #94a3b8;
}
.legend .caret {
  display: inline-block;
  width: 10px;
  color: #64748b;
}
.legend:not(.open) .legend-body {
  display: none;
}
.legend.open .legend-body {
  display: grid;
  gap: 5px;
}
.legend-row {
  display: flex;
  align-items: center;
  gap: 8px;
  white-space: nowrap;
}
.dot-node {
  width: 9px;
  height: 9px;
  border-radius: 50%;
  background: #7dd3fc;
  box-shadow: 0 0 6px #38bdf8;
}
.dot-ghost {
  width: 9px;
  height: 9px;
  border-radius: 50%;
  border: 1px dashed #475569;
  background: #0b1220;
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
  inset: 0;
  display: flex;
  align-items: center;
  justify-content: center;
  color: #64748b;
  font-size: 13px;
  pointer-events: none;
}
.tip {
  position: absolute;
  z-index: 20;
  max-width: 340px;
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