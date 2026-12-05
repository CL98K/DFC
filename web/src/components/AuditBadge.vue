<template>
  <span class="audit-badge" :class="`tone-${tone}`" :title="hint || text">
    <i class="dot" aria-hidden="true" />
    <span class="txt">{{ text }}</span>
  </span>
</template>

<script setup>
import { computed } from 'vue'

// result 是稳定机器码（ok/denied/error），result_label 是给人看的文案。
// 配色沿用全局语义：成功绿 / 警告琥珀 / 失败红 / 停止灰。
const props = defineProps({
  value: { type: String, default: '' },
  label: { type: String, default: '' },
  hint: { type: String, default: '' },
})

const DICT = {
  ok: ['成功', 'success'],
  denied: ['拒绝', 'warn'],
  error: ['失败', 'danger'],
}

const hit = computed(() => DICT[props.value] || null)
const text = computed(() => props.label || hit.value?.[0] || (props.value || '—'))
const tone = computed(() => hit.value?.[1] || 'neutral')
</script>

<style scoped>
.audit-badge {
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
.tone-success {
  color: var(--dfc-success);
  background: var(--dfc-success-soft);
}
.tone-warn {
  color: var(--dfc-warn);
  background: var(--dfc-warn-soft);
}
.tone-danger {
  color: var(--dfc-danger);
  background: var(--dfc-danger-soft);
}
.tone-neutral {
  color: var(--dfc-text-2);
  background: var(--dfc-surface-2);
  border-color: var(--dfc-line);
}
</style>
