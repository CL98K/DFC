<!--
  可复制的标识 / 原因码文本（运行监控专用）

  用途：执行编号、run_id、trace_id、步骤失败原因。失败原因必须能整段复制去对日志或工单，
  因此这里不做内部截断——超长时由 CSS 省略，title 保留全文，复制取原文。
  复制走 utils/prod 的 copyText（安全上下文用 clipboard，其余走兜底），失败不静默：
  按钮会短暂显示「复制失败」而不是假装成功。
-->
<template>
  <span class="exec-copy">
    <span v-if="label" class="exec-copy-label">{{ label }}</span>
    <span
      class="exec-copy-value"
      :class="{ mono, ellip: compact, danger: tone === 'danger' }"
      :title="full"
    >{{ full || '—' }}</span>
    <button
      v-if="full"
      type="button"
      class="exec-copy-btn"
      :aria-label="`复制${label || '内容'}`"
      :title="state === 'fail' ? '复制失败，请手动选择文本' : '复制'"
      @click.stop="doCopy"
    >
      <el-icon><CopyDocument /></el-icon>
    </button>
    <span v-if="state" class="exec-copy-state" :class="state">{{ state === 'ok' ? '已复制' : '复制失败' }}</span>
  </span>
</template>

<script setup>
import { computed, onBeforeUnmount, ref } from 'vue'
import { copyText } from '@/utils/prod'

const props = defineProps({
  value: { type: [String, Number], default: '' },
  label: { type: String, default: '' },
  mono: { type: Boolean, default: false },
  /** 单元格内使用：单行省略，避免撑破表格列宽 */
  compact: { type: Boolean, default: false },
  tone: { type: String, default: '' }, // '' | danger
})

const full = computed(() => {
  const v = props.value
  if (v === null || v === undefined) return ''
  return String(v)
})

const state = ref('') // '' | ok | fail
let timer = 0

async function doCopy() {
  const ok = await copyText(full.value)
  state.value = ok ? 'ok' : 'fail'
  window.clearTimeout(timer)
  timer = window.setTimeout(() => {
    state.value = ''
  }, 1400)
}

onBeforeUnmount(() => window.clearTimeout(timer))
</script>

<style scoped>
.exec-copy {
  display: inline-flex;
  align-items: baseline;
  gap: 6px;
  min-width: 0;
  max-width: 100%;
}
.exec-copy-label {
  color: var(--dfc-text-3);
  font-size: 12px;
  white-space: nowrap;
}
.exec-copy-value {
  min-width: 0;
  font-size: 12.5px;
  color: var(--dfc-text);
}
.exec-copy-value.mono {
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, 'Liberation Mono', monospace;
}
.exec-copy-value.ellip {
  display: block;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.exec-copy-value.danger {
  color: var(--dfc-danger);
}
.exec-copy-btn {
  display: inline-flex;
  align-items: center;
  padding: 0 2px;
  font-size: 12px;
  color: var(--dfc-text-3);
  cursor: pointer;
  background: none;
  border: 0;
  border-radius: 4px;
  flex: none;
}
.exec-copy-btn:hover {
  color: var(--dfc-primary);
  background: var(--dfc-primary-soft);
}
.exec-copy-btn:focus-visible {
  outline: 2px solid var(--dfc-primary-line);
  outline-offset: 1px;
}
.exec-copy-state {
  font-size: 11px;
  white-space: nowrap;
}
.exec-copy-state.ok { color: var(--dfc-success); }
.exec-copy-state.fail { color: var(--dfc-danger); }
</style>
