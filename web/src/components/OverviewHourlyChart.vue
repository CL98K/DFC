<template>
  <div class="hourly" :class="{ 'is-loading': loading, 'is-empty': !ok }">
    <div v-if="loading" class="hourly-skel" aria-hidden="true">
      <span v-for="i in 24" :key="i" class="skel-col" :style="{ height: 18 + ((i * 37) % 62) + '%' }"></span>
    </div>

    <div v-else-if="!ok" class="empty-box chart-empty">
      <div class="empty-title">暂无小时统计</div>
      <div class="empty-desc">该日期没有返回按小时聚合的数据，未按 0 填充。</div>
    </div>

    <template v-else>
      <div class="plot-row">
        <div class="y-axis">
          <span v-for="t in ticks" :key="t.pct" class="y-label num" :style="{ bottom: t.pct + '%' }">
            {{ t.label }}
          </span>
        </div>
        <div class="plot">
          <div v-for="t in ticks" :key="t.pct" class="grid-line" :style="{ bottom: t.pct + '%' }"></div>
          <div class="bars">
            <div
              v-for="b in normalized"
              :key="b.hour"
              class="bar-slot"
              :class="{ 'is-now': b.hour === currentHour && isToday }"
              :title="tip(b)"
            >
              <div
                class="bar"
                :class="{ 'is-zero': !b.rows, 'is-peak': b.rows > 0 && b.rows === maxRows }"
                :style="{ height: barPct(b.rows) + '%' }"
              >
                <span class="bar-head"></span>
              </div>
            </div>
          </div>
          <div v-if="maxRows === 0" class="plot-flat">
            24 个小时桶均为 0 · 当日无处理行数（按真实 0 展示）
          </div>
        </div>
      </div>
      <div class="x-row">
        <span class="x-spacer"></span>
        <div class="x-axis">
          <span v-for="b in normalized" :key="b.hour" class="x-label num">
            {{ b.hour % 3 === 0 ? String(b.hour).padStart(2, '0') : '' }}
          </span>
        </div>
      </div>
    </template>
  </div>
</template>

<script setup>
import { computed } from 'vue'

const props = defineProps({
  ok: { type: Boolean, default: false },
  buckets: { type: Array, default: () => [] },
  currentHour: { type: Number, default: null },
  isToday: { type: Boolean, default: true },
  loading: { type: Boolean, default: false },
})

const normalized = computed(() => {
  const map = new Map()
  for (const b of props.buckets || []) {
    const h = Number(b?.hour)
    if (Number.isInteger(h) && h >= 0 && h < 24) map.set(h, b)
  }
  return Array.from({ length: 24 }, (_, h) => {
    const b = map.get(h)
    return { hour: h, rows: numOrNull(b?.rows), executions: numOrNull(b?.executions) }
  })
})

const maxRows = computed(() =>
  normalized.value.reduce((m, b) => (b.rows !== null && b.rows > m ? b.rows : m), 0),
)

const scaleMax = computed(() => (maxRows.value > 0 ? maxRows.value : 1))

const ticks = computed(() => {
  // 全 0 / 无正样本时刻度不给出误导性的 1，只保留 0 基线与两条参考线
  if (maxRows.value <= 0) {
    return [
      { pct: 0, label: '0' },
      { pct: 50, label: '' },
      { pct: 100, label: '' },
    ]
  }
  return [
    { pct: 0, label: '0' },
    { pct: 50, label: shortNum(scaleMax.value / 2) },
    { pct: 100, label: shortNum(scaleMax.value) },
  ]
})

function barPct(rows) {
  if (rows === null || rows <= 0) return 0
  return Math.max((rows / scaleMax.value) * 100, 1.2)
}

function tip(b) {
  const rows = b.rows === null ? '未知' : `${fmtInt(b.rows)} 行`
  const executions = b.executions === null ? '未知' : `${fmtInt(b.executions)} 次执行`
  return `${String(b.hour).padStart(2, '0')}:00–${String(b.hour + 1).padStart(2, '0')}:00 · ${rows} · ${executions}`
}

function numOrNull(v) {
  return v === null || v === undefined || v === '' || Number.isNaN(Number(v)) ? null : Number(v)
}

function fmtInt(v) {
  return Number(v).toLocaleString('zh-CN')
}

function shortNum(v) {
  const n = Number(v)
  if (!Number.isFinite(n) || n <= 0) return '0'
  if (n >= 1e8) return `${(n / 1e8).toFixed(2)} 亿`
  if (n >= 1e4) return `${(n / 1e4).toFixed(n >= 1e6 ? 0 : 1)} 万`
  return String(Math.round(n))
}
</script>

<style scoped>
.hourly {
  display: flex;
  flex-direction: column;
  gap: 4px;
  min-width: 0;
}

.plot-row {
  display: flex;
  gap: 8px;
  height: 172px;
}

.y-axis {
  position: relative;
  width: 46px;
  flex: none;
  height: 100%;
}

.y-label {
  position: absolute;
  right: 0;
  transform: translateY(50%);
  font-size: 10.5px;
  line-height: 1;
  color: var(--dfc-text-3);
  white-space: nowrap;
}

.plot {
  position: relative;
  flex: 1;
  min-width: 0;
  border-bottom: 1px solid var(--dfc-line-strong);
}

.grid-line {
  position: absolute;
  left: 0;
  right: 0;
  border-top: 1px dashed var(--dfc-line);
  pointer-events: none;
}

.bars {
  position: relative;
  z-index: 1;
  display: flex;
  align-items: flex-end;
  gap: 2px;
  height: 100%;
  padding: 0 2px;
}

.bar-slot {
  display: flex;
  flex: 1;
  min-width: 0;
  height: 100%;
  align-items: flex-end;
  justify-content: center;
  border-radius: 4px;
}

.bar-slot:hover { background: color-mix(in srgb, var(--dfc-primary-soft) 65%, transparent); }

.bar {
  position: relative;
  width: 100%;
  max-width: 22px;
  min-height: 0;
  border-radius: 3px 3px 0 0;
  background: color-mix(in srgb, var(--dfc-primary) 42%, var(--dfc-surface));
  transition: height 0.35s ease, background 0.16s ease;
}

.bar.is-peak { background: var(--dfc-primary); }
.bar.is-zero { background: var(--dfc-line-strong); height: 2px !important; }
.bar-slot.is-now .bar { background: var(--dfc-primary); box-shadow: 0 0 0 1px var(--dfc-primary-line); }
.bar-slot:hover .bar { background: var(--dfc-primary); }

.bar-head {
  position: absolute;
  inset: 0 0 auto;
  height: 1px;
  background: rgba(255, 255, 255, 0.55);
}

.x-row {
  display: flex;
  gap: 8px;
}

.x-spacer { width: 46px; flex: none; }

.x-axis {
  display: flex;
  flex: 1;
  min-width: 0;
  padding: 0 2px;
}

.x-label {
  flex: 1;
  min-width: 0;
  text-align: center;
  font-size: 10.5px;
  line-height: 18px;
  color: var(--dfc-text-3);
  white-space: nowrap;
  overflow: hidden;
}

.chart-note {
  margin-top: 6px;
  padding-left: 54px;
  font-size: 11.5px;
  color: var(--dfc-text-3);
}

.plot-flat {
  position: absolute;
  inset: 0;
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 0 12px;
  font-size: 11.5px;
  color: var(--dfc-text-3);
  pointer-events: none;
}

.chart-empty { min-height: 208px; }

.hourly-skel {
  display: flex;
  align-items: flex-end;
  gap: 4px;
  height: 208px;
  padding: 0 46px 0 54px;
}

.skel-col {
  flex: 1;
  border-radius: 3px 3px 0 0;
  background: var(--dfc-surface-2);
  border: 1px solid var(--dfc-line);
  border-bottom: none;
  animation: hourly-pulse 1.4s ease-in-out infinite;
}

@keyframes hourly-pulse {
  0%, 100% { opacity: 0.55; }
  50% { opacity: 1; }
}

@media (max-width: 1180px) {
  .chart-note { padding-left: 54px; }
}
</style>
