<template>
  <div class="kpi-groups">
    <section v-for="(g, gi) in groups" :key="g.key || gi" class="kpi-group" :class="{ 'is-split': gi > 0 }">
      <div class="group-head">
        <span class="group-label">{{ g.label }}</span>
        <span v-if="g.note" class="group-note">{{ g.note }}</span>
      </div>
      <div class="kpi-row">
        <div
          v-for="m in g.items"
          :key="m.label"
          class="b-kpi"
          :class="[`tone-${m.tone || 'default'}`, { 'is-unknown': isUnknown(m.value) }]"
        >
          <div class="b-kpi-label">{{ m.label }}</div>
          <div class="b-kpi-value num">
            <span class="b-kpi-num">{{ m.value }}</span>
            <span v-if="m.unit" class="b-kpi-unit">{{ m.unit }}</span>
          </div>
          <div class="b-kpi-foot" :title="m.foot">{{ m.foot }}</div>
        </div>
      </div>
    </section>
  </div>
</template>

<script setup>
defineProps({
  groups: { type: Array, default: () => [] },
})

function isUnknown(v) {
  if (v === null || v === undefined) return true
  const s = String(v).trim()
  return s === '' || s === '—' || s.startsWith('未知')
}
</script>

<style scoped>
.kpi-groups {
  display: grid;
  grid-template-columns: minmax(0, 2fr) minmax(0, 1fr);
  gap: 22px;
  min-width: 0;
}

.kpi-group { min-width: 0; }

.kpi-group.is-split {
  padding-left: 22px;
  border-left: 1px solid var(--dfc-line);
}

.group-head {
  display: flex;
  align-items: baseline;
  gap: 8px;
  margin-bottom: 8px;
}

.group-label {
  font-size: 11px;
  font-weight: 650;
  letter-spacing: 0.08em;
  color: var(--dfc-text-3);
}

.group-note {
  font-size: 10.5px;
  color: var(--dfc-text-3);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.kpi-row {
  display: grid;
  gap: 10px;
  min-width: 0;
}

.kpi-group:not(.is-split) .kpi-row { grid-template-columns: repeat(4, minmax(0, 1fr)); }
.kpi-group.is-split .kpi-row { grid-template-columns: repeat(2, minmax(0, 1fr)); }

.b-kpi {
  position: relative;
  min-width: 0;
  padding: 11px 13px 10px;
  background: var(--dfc-surface);
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius-sm);
  box-shadow: var(--dfc-shadow-1);
}

.b-kpi::before {
  content: '';
  position: absolute;
  inset: -1px -1px auto;
  height: 2px;
  border-radius: var(--dfc-radius-sm) var(--dfc-radius-sm) 0 0;
  background: var(--dfc-line-strong);
}

.b-kpi.tone-warn::before { background: var(--dfc-warn); }
.b-kpi.tone-danger::before { background: var(--dfc-danger); }
.b-kpi.tone-ok::before { background: var(--dfc-success); }
.b-kpi.is-unknown::before { background: var(--dfc-line); }

.b-kpi-label {
  font-size: 11.5px;
  line-height: 1.3;
  color: var(--dfc-text-2);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.b-kpi-value {
  display: flex;
  align-items: baseline;
  gap: 4px;
  margin-top: 3px;
  min-height: 27px;
}

.b-kpi-num {
  font-size: 21px;
  font-weight: 650;
  line-height: 1.2;
  letter-spacing: -0.01em;
  color: var(--dfc-text);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.b-kpi-unit { font-size: 11.5px; color: var(--dfc-text-3); }

.b-kpi.is-unknown .b-kpi-num {
  font-size: 18px;
  font-weight: 550;
  color: var(--dfc-text-3);
}

.b-kpi.tone-warn .b-kpi-num { color: var(--dfc-warn); }
.b-kpi.tone-danger .b-kpi-num { color: var(--dfc-danger); }

.b-kpi-foot {
  margin-top: 2px;
  font-size: 10.5px;
  line-height: 1.35;
  color: var(--dfc-text-3);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

@media (max-width: 1359px) {
  .kpi-group:not(.is-split) .kpi-row { grid-template-columns: repeat(2, minmax(0, 1fr)); }
}

@media (max-width: 1180px) {
  .kpi-groups { grid-template-columns: minmax(0, 1fr); gap: 16px; }
  .kpi-group.is-split { padding-left: 0; border-left: 0; padding-top: 14px; border-top: 1px solid var(--dfc-line); }
  .kpi-group.is-split .kpi-row { grid-template-columns: repeat(2, minmax(0, 1fr)); }
}
</style>
