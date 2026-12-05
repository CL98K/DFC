<template>
  <component
    :is="to ? 'router-link' : 'div'"
    :to="to || undefined"
    class="kpi"
    :class="[`tone-${tone}`, { 'is-link': !!to, 'is-loading': loading }]"
  >
    <div class="kpi-head">
      <span class="kpi-label">{{ label }}</span>
      <span v-if="to" class="kpi-go" aria-hidden="true">↗</span>
    </div>
    <div class="kpi-value num">
      <template v-if="!loading">
        <span class="kpi-num">{{ value }}</span>
        <span v-if="unit" class="kpi-unit">{{ unit }}</span>
      </template>
      <span v-else class="kpi-skel" aria-hidden="true"></span>
    </div>
    <div class="kpi-foot" :class="footTone && `foot-${footTone}`">
      <slot name="foot">{{ foot }}</slot>
    </div>
  </component>
</template>

<script setup>
import { computed } from 'vue'

const props = defineProps({
  label: { type: String, required: true },
  value: { type: [String, Number], default: null },
  unit: { type: String, default: '' },
  foot: { type: String, default: '' },
  footTone: { type: String, default: '' },
  tone: { type: String, default: 'default' },
  to: { type: [String, Object], default: null },
  loading: { type: Boolean, default: false },
})

const tone = computed(() => props.tone || 'default')
</script>

<style scoped>
.kpi {
  position: relative;
  display: flex;
  flex-direction: column;
  gap: 6px;
  min-width: 0;
  padding: 13px 15px 12px;
  background: var(--dfc-surface);
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius-sm);
  box-shadow: var(--dfc-shadow-1);
  color: var(--dfc-text);
  transition: border-color 0.16s ease, box-shadow 0.16s ease, transform 0.16s ease;
}

.kpi::before {
  content: '';
  position: absolute;
  inset: -1px -1px auto;
  height: 2px;
  border-radius: var(--dfc-radius-sm) var(--dfc-radius-sm) 0 0;
  background: var(--dfc-line-strong);
}

.kpi.tone-primary::before { background: var(--dfc-primary); }
.kpi.tone-ok::before { background: var(--dfc-success); }
.kpi.tone-warn::before { background: var(--dfc-warn); }
.kpi.tone-danger::before { background: var(--dfc-danger); }
.kpi.tone-muted::before { background: var(--dfc-line-strong); }

.kpi.is-link:hover {
  border-color: var(--dfc-primary-line);
  box-shadow: var(--dfc-shadow-2);
  transform: translateY(-1px);
}

.kpi.is-link:hover .kpi-go { color: var(--dfc-primary); opacity: 1; }
.kpi.is-link:hover .kpi-label { color: var(--dfc-text); }

.kpi-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 6px;
}

.kpi-label {
  font-size: 12px;
  line-height: 1.3;
  color: var(--dfc-text-2);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.kpi-go {
  font-size: 11px;
  line-height: 1;
  color: var(--dfc-text-3);
  opacity: 0.65;
  transition: color 0.16s ease, opacity 0.16s ease;
}

.kpi-value {
  display: flex;
  align-items: baseline;
  gap: 4px;
  min-height: 30px;
  font-variant-numeric: tabular-nums;
  font-feature-settings: 'tnum' 1;
}

.kpi-num {
  font-size: 25px;
  font-weight: 650;
  line-height: 1.15;
  letter-spacing: -0.01em;
  color: var(--dfc-text);
}

.kpi-unit {
  font-size: 12px;
  font-weight: 500;
  color: var(--dfc-text-3);
}

.tone-danger .kpi-num { color: var(--dfc-danger); }
.tone-warn .kpi-num { color: var(--dfc-warn); }
.tone-ok .kpi-num { color: var(--dfc-success); }
.tone-muted .kpi-num { color: var(--dfc-text-3); }

.kpi-foot {
  font-size: 11.5px;
  line-height: 1.35;
  color: var(--dfc-text-3);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
}

.kpi-foot.foot-warn { color: var(--dfc-warn); }
.kpi-foot.foot-danger { color: var(--dfc-danger); }
.kpi-foot.foot-ok { color: var(--dfc-success); }

.kpi-skel {
  display: inline-block;
  width: 56px;
  height: 18px;
  border-radius: var(--dfc-radius-xs);
  background: var(--dfc-surface-2);
  border: 1px solid var(--dfc-line);
}

@media (max-width: 1180px) {
  .kpi-label,
  .kpi-foot { white-space: normal; }
}
</style>
