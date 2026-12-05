<template>
  <span class="alert-badge" :class="`tone-${tone}`" :title="hint || text">
    <i class="dot" aria-hidden="true" />
    <span class="txt">{{ text }}</span>
  </span>
</template>

<script setup>
import { computed } from 'vue'

// 单一职责：把后端机器值（severity/status/condition_state）翻成中文徽标。
// 语义配色沿用全局约定：失败红 / 警告琥珀 / 运行蓝 / 成功绿 / 停止灰。
const props = defineProps({
  kind: { type: String, default: 'severity' }, // severity | status | condition
  value: { type: String, default: '' },
  hint: { type: String, default: '' },
})

const DICT = {
  severity: {
    critical: ['严重', 'danger'],
    warning: ['警告', 'warn'],
    info: ['提示', 'info'],
  },
  status: {
    open: ['待确认', 'warn'],
    acknowledged: ['已确认', 'neutral'],
    acked: ['已确认', 'neutral'],
  },
  condition: {
    active: ['持续中', 'danger'],
    resolved: ['已恢复', 'success'],
  },
}

const hit = computed(() => (DICT[props.kind] || {})[props.value] || null)
const text = computed(() => {
  if (hit.value) return hit.value[0]
  if (!props.value) return '—'
  return String(props.value)
})
const tone = computed(() => (hit.value ? hit.value[1] : 'neutral'))
</script>

<style scoped>
.alert-badge {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 1px 9px;
  border: 1px solid transparent;
  border-radius: 999px;
  font-size: 12px;
  font-weight: 600;
  line-height: 20px;
  white-space: nowrap;
}
.dot {
  width: 6px;
  height: 6px;
  flex: none;
  border-radius: 50%;
  background: currentColor;
}
.tone-danger {
  color: var(--dfc-danger);
  background: var(--dfc-danger-soft);
}
.tone-warn {
  color: var(--dfc-warn);
  background: var(--dfc-warn-soft);
}
.tone-info {
  color: var(--dfc-info);
  background: var(--dfc-info-soft);
}
.tone-success {
  color: var(--dfc-success);
  background: var(--dfc-success-soft);
}
.tone-neutral {
  color: var(--dfc-text-2);
  background: var(--dfc-surface-2);
  border-color: var(--dfc-line);
}
</style>
