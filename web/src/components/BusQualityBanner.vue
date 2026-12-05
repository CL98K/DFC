<template>
  <section class="qbar" :class="`tone-${tone}`">
    <div class="q-status">
      <span class="q-dot"></span>
      <div class="q-text">
        <div class="q-kicker">
          采集质量
          <b>{{ qualityLabel }}</b>
          <code v-if="reason" class="q-reason">{{ reason }}</code>
        </div>
        <div class="q-title">{{ title }}</div>
      </div>
    </div>

    <div class="q-coverage">
      <div class="q-cells">
        <div class="q-cell">
          <span class="q-cell-k">预期腿</span>
          <b class="q-cell-v num">{{ numText(coverage.expected_legs) }}</b>
        </div>
        <div class="q-cell">
          <span class="q-cell-k">已观测</span>
          <b class="q-cell-v num">{{ numText(coverage.observed_legs) }}</b>
        </div>
        <div class="q-cell">
          <span class="q-cell-k">陈旧</span>
          <b class="q-cell-v num" :class="{ 'is-stale': Number(coverage.stale_legs) > 0 }">
            {{ numText(coverage.stale_legs) }}
          </b>
        </div>
      </div>
      <div class="q-progress" :title="progressTitle">
        <i class="q-progress-fill" :style="{ width: pct === null ? '0%' : pct + '%' }"></i>
      </div>
      <div class="q-progress-note">
        {{ pct === null ? '覆盖率不可证（预期腿未知）' : `两腿覆盖 ${pct}%` }}
      </div>
    </div>

    <div class="q-meta">
      <div class="q-meta-row">
        <span class="q-meta-k">采样时刻</span>
        <span class="mono">{{ snapshot?.sampled_at || '未知' }}</span>
      </div>
      <div class="q-meta-row">
        <span class="q-meta-k">快照</span>
        <span class="mono q-snap" :title="snapshot?.snapshot_id || ''">{{ snapshot?.snapshot_id || '未知' }}</span>
      </div>
    </div>
  </section>
</template>

<script setup>
import { computed } from 'vue'

const props = defineProps({
  snapshot: { type: Object, default: null },
  loading: { type: Boolean, default: false },
})

const QUALITY = {
  fresh: '实时',
  idle: '空闲',
  stale: '已陈旧',
  blocked: '阻塞',
  unknown: '未知',
}

const REASON_NOTE = {
  no_samples: '快照内没有任何采集样本，计数与速率一律显示未知，不按 0 计。',
  sample_not_updated: '采样通道未更新，沿用最近快照，数值可能已陈旧。',
  metrics_storage_not_ready: '指标存储未就绪，读数不可证，不做补 0。',
}

const quality = computed(() => props.snapshot?.quality || null)

const qualityLabel = computed(() => {
  if (!props.snapshot && !props.loading) return '不可用'
  return QUALITY[quality.value] || '未知'
})

const tone = computed(() => {
  if (!props.snapshot && !props.loading) return 'neutral'
  switch (quality.value) {
    case 'fresh':
      return 'ok'
    case 'blocked':
      return 'danger'
    case 'stale':
      return 'warn'
    default:
      return 'neutral'
  }
})

const title = computed(() => {
  if (!props.snapshot && !props.loading) return '总线快照读取失败：不展示任何推定的 0 值。'
  if (props.loading && !props.snapshot) return '正在读取总线快照…'
  const reason = props.snapshot?.quality_reason
  if (reason && REASON_NOTE[reason]) return REASON_NOTE[reason]
  if (quality.value === 'blocked') return '存在阻塞边：相关计数与速率不可全信，按样本展示。'
  if (quality.value === 'stale') return '样本已超过新鲜期：保留最近值，但不再代表当前状态。'
  if (quality.value === 'idle') return '有足量新样本证明零流量，空闲不等于无来源。'
  return '两段总线腿各自观测、不相加；未知值不按 0 计。'
})

const reason = computed(() => props.snapshot?.quality_reason || '')

const coverage = computed(() => ({
  expected_legs: props.snapshot?.coverage?.expected_legs,
  observed_legs: props.snapshot?.coverage?.observed_legs,
  stale_legs: props.snapshot?.coverage?.stale_legs,
}))

const pct = computed(() => {
  const e = Number(coverage.value.expected_legs)
  const o = Number(coverage.value.observed_legs)
  if (!Number.isFinite(e) || e <= 0) return null
  if (!Number.isFinite(o)) return null
  return Math.min(100, Math.max(0, Math.round((o / e) * 100)))
})

const progressTitle = computed(() => {
  const c = coverage.value
  return `预期 ${numText(c.expected_legs)} 条腿 · 已观测 ${numText(c.observed_legs)} · 陈旧 ${numText(c.stale_legs)}`
})

function numText(v) {
  return v === null || v === undefined || v === '' || Number.isNaN(Number(v)) ? '未知' : String(v)
}
</script>

<style scoped>
.qbar {
  display: grid;
  grid-template-columns: minmax(280px, 1.35fr) minmax(260px, 1.1fr) auto;
  align-items: center;
  gap: 20px;
  padding: 13px 18px;
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius);
  background: var(--dfc-surface);
  box-shadow: var(--dfc-shadow-1);
}

.qbar.tone-ok { border-color: color-mix(in srgb, var(--dfc-success) 22%, var(--dfc-line)); }
.qbar.tone-warn { border-color: color-mix(in srgb, var(--dfc-warn) 30%, var(--dfc-line)); background: var(--dfc-warn-soft); }
.qbar.tone-danger { border-color: color-mix(in srgb, var(--dfc-danger) 28%, var(--dfc-line)); background: var(--dfc-danger-soft); }
.qbar.tone-neutral { background: var(--dfc-surface-2); }

.q-status {
  display: flex;
  align-items: flex-start;
  gap: 10px;
  min-width: 0;
}

.q-dot {
  width: 9px;
  height: 9px;
  margin-top: 5px;
  flex: none;
  border-radius: 50%;
  background: var(--dfc-text-3);
  box-shadow: 0 0 0 3px color-mix(in srgb, var(--dfc-text-3) 15%, transparent);
}

.tone-ok .q-dot { background: var(--dfc-success); box-shadow: 0 0 0 3px var(--dfc-success-soft); }
.tone-warn .q-dot { background: var(--dfc-warn); box-shadow: 0 0 0 3px color-mix(in srgb, var(--dfc-warn) 16%, transparent); }
.tone-danger .q-dot { background: var(--dfc-danger); box-shadow: 0 0 0 3px color-mix(in srgb, var(--dfc-danger) 16%, transparent); }

.q-text { min-width: 0; }

.q-kicker {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px;
  font-size: 11.5px;
  color: var(--dfc-text-3);
}

.q-kicker b {
  font-size: 12px;
  font-weight: 650;
  color: var(--dfc-text);
}

.tone-warn .q-kicker b { color: var(--dfc-warn); }
.tone-danger .q-kicker b { color: var(--dfc-danger); }
.tone-ok .q-kicker b { color: var(--dfc-success); }

.q-reason {
  padding: 0 5px;
  border-radius: 4px;
  border: 1px solid var(--dfc-line);
  background: color-mix(in srgb, var(--dfc-surface) 70%, transparent);
  font-size: 10.5px;
  line-height: 16px;
  color: var(--dfc-text-2);
}

.q-title {
  margin-top: 2px;
  font-size: 12px;
  line-height: 1.45;
  color: var(--dfc-text-2);
}

.tone-warn .q-title { color: color-mix(in srgb, var(--dfc-warn) 62%, var(--dfc-text)); }
.tone-danger .q-title { color: color-mix(in srgb, var(--dfc-danger) 62%, var(--dfc-text)); }

.q-coverage { min-width: 0; }

.q-cells {
  display: flex;
  gap: 18px;
}

.q-cell {
  display: flex;
  align-items: baseline;
  gap: 6px;
}

.q-cell-k { font-size: 11.5px; color: var(--dfc-text-3); white-space: nowrap; }
.q-cell-v { font-size: 13px; font-weight: 650; color: var(--dfc-text); }
.q-cell-v.is-stale { color: var(--dfc-warn); }

.q-progress {
  position: relative;
  height: 4px;
  margin-top: 7px;
  border-radius: 2px;
  background: var(--dfc-line);
  overflow: hidden;
}

.q-progress-fill {
  display: block;
  height: 100%;
  border-radius: 2px;
  background: var(--dfc-text-3);
  transition: width 0.3s ease;
}

.tone-ok .q-progress-fill { background: var(--dfc-success); }
.tone-warn .q-progress-fill { background: var(--dfc-warn); }
.tone-danger .q-progress-fill { background: var(--dfc-danger); }

.q-progress-note {
  margin-top: 5px;
  font-size: 10.5px;
  color: var(--dfc-text-3);
}

.q-meta {
  display: flex;
  flex-direction: column;
  gap: 3px;
  min-width: 0;
  font-size: 11px;
  color: var(--dfc-text-2);
}

.q-meta-row {
  display: flex;
  align-items: baseline;
  gap: 6px;
  min-width: 0;
}

.q-meta-k { color: var(--dfc-text-3); white-space: nowrap; }

.q-snap {
  max-width: 190px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

@media (max-width: 1180px) {
  .qbar {
    grid-template-columns: minmax(0, 1fr);
    gap: 12px;
  }
  .q-snap { max-width: none; }
}
</style>
