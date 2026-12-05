<template>
  <section class="alert-kpi" aria-label="告警统计">
    <article
      v-for="card in cards"
      :key="card.key"
      class="kpi-card"
      :class="[`tone-${card.tone}`, { 'is-picked': card.picked, 'is-unknown': card.unknown }]"
      role="button"
      tabindex="0"
      @click="emit('pick', card.pick)"
      @keydown.enter.prevent="emit('pick', card.pick)"
      @keydown.space.prevent="emit('pick', card.pick)"
    >
      <header class="kpi-head">
        <span class="kpi-label">{{ card.label }}</span>
        <span v-if="card.unknown" class="kpi-flag">统计未提供</span>
        <span v-else-if="card.picked" class="kpi-flag is-on">筛选生效</span>
      </header>
      <p class="kpi-value">
        <span class="dfc-num">{{ card.value }}</span>
        <span v-if="!card.unknown" class="kpi-unit">条</span>
      </p>
      <p class="kpi-foot">{{ card.foot }}</p>
      <p class="kpi-note">{{ card.note }}</p>
    </article>

    <article class="kpi-card kpi-sev">
      <header class="kpi-head">
        <span class="kpi-label">严重度分布</span>
        <span v-if="unknownAll" class="kpi-flag">统计未提供</span>
      </header>
      <ul class="sev-list">
        <li v-for="row in severityRows" :key="row.key">
          <button
            type="button"
            class="sev-btn"
            :class="[`tone-${row.tone}`, { 'is-picked': row.picked }]"
            @click="emit('pick', { severity: row.key })"
          >
            <i class="dot" aria-hidden="true" />
            <span class="sev-label">{{ row.label }}</span>
            <span class="sev-value dfc-num">{{ row.value }}</span>
          </button>
        </li>
      </ul>
      <p class="kpi-note">严重度只影响可见项，不改变上方状态统计</p>
    </article>
  </section>
</template>

<script setup>
import { computed } from 'vue'

const props = defineProps({
  counts: { type: Object, default: null },
  filter: { type: Object, default: () => ({}) },
  loading: { type: Boolean, default: false },
})
const emit = defineEmits(['pick'])

const SEP = { thousands: (n) => n.toLocaleString('zh-CN') }

function count(key) {
  const v = props.counts?.[key]
  return typeof v === 'number' ? v : null
}
function text(key) {
  const v = count(key)
  return v === null ? '—' : SEP.thousands(v)
}
const unknownAll = computed(() => props.counts == null)
const resolvedText = computed(() => text('resolved'))

const cards = computed(() => [
  {
    key: 'active',
    label: '活跃条件',
    value: text('active'),
    unknown: count('active') === null,
    tone: 'danger',
    foot: 'condition_state = active：条件仍在持续',
    note: '「活跃」与「待确认」是两个维度，可同时命中',
    pick: { condition_state: 'active' },
    picked: props.filter?.condition_state === 'active',
  },
  {
    key: 'open',
    label: '待确认',
    value: text('open'),
    unknown: count('open') === null,
    tone: 'warn',
    foot: `open 含已恢复的历史段 ${resolvedText.value} 条`,
    note: '待确认只说明没人知悉，不代表条件仍在',
    pick: { status: 'open' },
    picked: props.filter?.status === 'open',
  },
  {
    key: 'acknowledged',
    label: '已确认',
    value: text('acknowledged'),
    unknown: count('acknowledged') === null,
    tone: 'neutral',
    foot: '已知悉，条件可能仍活跃',
    note: '确认仅记录知悉，不等于关闭',
    pick: { status: 'acknowledged' },
    picked: props.filter?.status === 'acknowledged',
  },
])

const severityRows = computed(() => [
  { key: 'critical', label: '严重', tone: 'danger', value: text('critical'), picked: props.filter?.severity === 'critical' },
  { key: 'warning', label: '警告', tone: 'warn', value: text('warning'), picked: props.filter?.severity === 'warning' },
  { key: 'info', label: '提示', tone: 'info', value: text('info'), picked: props.filter?.severity === 'info' },
])
</script>

<style scoped>
.alert-kpi {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: var(--dfc-gap);
  margin-bottom: var(--dfc-gap);
}
.kpi-card {
  position: relative;
  display: flex;
  flex-direction: column;
  gap: 6px;
  padding: 14px 16px 12px;
  background: var(--dfc-surface);
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius);
  box-shadow: var(--dfc-shadow-1);
  cursor: pointer;
  transition: border-color 0.15s, box-shadow 0.15s, transform 0.15s;
}
.kpi-card::before {
  content: '';
  position: absolute;
  inset: 0 auto 0 0;
  width: 3px;
  border-radius: var(--dfc-radius) 0 0 var(--dfc-radius);
  background: var(--dfc-line-strong);
}
.kpi-card:hover {
  border-color: var(--dfc-line-strong);
  box-shadow: var(--dfc-shadow-2);
}
.kpi-card:focus-visible {
  outline: 2px solid var(--dfc-primary);
  outline-offset: 2px;
}
.kpi-card.tone-danger::before {
  background: var(--dfc-danger);
}
.kpi-card.tone-warn::before {
  background: var(--dfc-warn);
}
.kpi-card.is-picked {
  border-color: var(--dfc-primary-line);
  background: var(--dfc-primary-soft);
}
.kpi-card.is-unknown .kpi-value {
  color: var(--dfc-text-3);
}
.kpi-sev {
  cursor: default;
}
.kpi-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
}
.kpi-label {
  font-size: 13px;
  font-weight: 600;
  color: var(--dfc-text-2);
}
.kpi-flag {
  padding: 0 6px;
  border-radius: var(--dfc-radius-xs);
  background: var(--dfc-surface-2);
  font-size: 11px;
  line-height: 18px;
  color: var(--dfc-text-3);
}
.kpi-flag.is-on {
  background: var(--dfc-primary-soft);
  color: var(--dfc-primary);
}
.kpi-value {
  display: flex;
  align-items: baseline;
  gap: 4px;
  margin: 2px 0 0;
  font-size: 24px;
  font-weight: 650;
  line-height: 30px;
  color: var(--dfc-text);
}
.kpi-unit {
  font-size: 12px;
  font-weight: 500;
  color: var(--dfc-text-3);
}
.kpi-foot {
  margin: 0;
  font-size: 12px;
  line-height: 18px;
  color: var(--dfc-text-2);
}
.kpi-note {
  margin: auto 0 0;
  font-size: 11px;
  line-height: 16px;
  color: var(--dfc-text-3);
}
.sev-list {
  display: flex;
  flex-direction: column;
  gap: 4px;
  margin: 2px 0 0;
  padding: 0;
  list-style: none;
}
.sev-btn {
  display: flex;
  align-items: center;
  gap: 8px;
  width: 100%;
  padding: 5px 8px;
  border: 1px solid transparent;
  border-radius: var(--dfc-radius-sm);
  background: transparent;
  font-size: 12px;
  color: var(--dfc-text-2);
  cursor: pointer;
  transition: background 0.15s, border-color 0.15s;
}
.sev-btn:hover {
  background: var(--dfc-surface-2);
}
.sev-btn.is-picked {
  border-color: var(--dfc-primary-line);
  background: var(--dfc-primary-soft);
}
.sev-btn .dot {
  width: 6px;
  height: 6px;
  flex: none;
  border-radius: 50%;
  background: currentColor;
}
.sev-btn.tone-danger .dot {
  background: var(--dfc-danger);
}
.sev-btn.tone-warn .dot {
  background: var(--dfc-warn);
}
.sev-btn.tone-info .dot {
  background: var(--dfc-info);
}
.sev-label {
  flex: 1;
  text-align: left;
}
.sev-value {
  font-size: 13px;
  font-weight: 600;
  color: var(--dfc-text);
}
@media (max-width: 1180px) {
  .alert-kpi {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}
@media (max-width: 640px) {
  .alert-kpi {
    grid-template-columns: minmax(0, 1fr);
    gap: var(--dfc-gap-sm);
  }
  .kpi-card {
    padding: 12px 14px 10px;
    gap: 4px;
  }
  .kpi-value {
    font-size: 21px;
    line-height: 26px;
  }
  .kpi-note {
    margin-top: 2px;
  }
}
</style>
