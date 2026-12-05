<!--
  执行 / 步骤 / 数据块的状态徽标（运行监控专用）

  设计依据：docs/design/数织云DFC架构设计.md §8.10.1（执行状态、step 状态、块进度、日志尾四类
  数据同屏）、§9.5 状态机。文案与色调统一取 utils/format 的 statusText/statusType 口径，
  本组件只补「圆点 + 底色」，不新增状态枚举、不改写状态含义：
    queued/pending        中性（尚未开跑）
    running/leased        运行中（主色 + 呼吸点）
    succeeded/ready       成功
    failed/lost/rejected  失败（lost 是失联终态，按危险展示）
    stopped/cancelled     停止/取消（中性，不冒充失败）
  状态取值一律以接口实际返回为准；未知值原样显示而非猜测。
-->
<template>
  <span
    class="exec-badge"
    :class="[tone, size === 'sm' ? 'sm' : '']"
    :title="title || label"
    role="status"
  >
    <i class="exec-badge-dot" aria-hidden="true" />{{ label }}
  </span>
</template>

<script setup>
import { computed } from 'vue'
import { statusText } from '@/utils/format'

const props = defineProps({
  status: { type: String, default: '' },
  /** 覆盖文案（例如块状态显示 state 而不是 status） */
  label: { type: String, default: '' },
  size: { type: String, default: 'md' }, // md | sm
  title: { type: String, default: '' },
})

const TONES = {
  queued: 'idle',
  pending: 'idle',
  running: 'run',
  leased: 'run',
  aborting: 'warn',
  draining: 'warn',
  producing: 'warn',
  succeeded: 'ok',
  committed: 'ok',
  failed: 'danger',
  lost: 'danger',
  rejected: 'danger',
  stopped: 'stop',
  cancelled: 'stop',
  discarded: 'stop',
}

const tone = computed(() => TONES[props.status] || 'idle')

// format.js 的 statusText 只覆盖执行/发布等主状态；step 与块的细分状态在这里补中文口径，
// 值仍严格来自接口枚举，未知值回落到 statusText（其原样返回英文），不猜。
const LABELS = {
  queued: '排队中',
  pending: '待调度',
  leased: '已派发',
  running: '运行中',
  aborting: '停止中',
  draining: '排空中',
  producing: '生产中',
  succeeded: '成功',
  committed: '已提交',
  failed: '失败',
  lost: '已失联',
  rejected: '已拒绝',
  stopped: '已停止',
  cancelled: '已取消',
  discarded: '已丢弃',
  ready: '就绪',
}

const label = computed(() => props.label || LABELS[props.status] || statusText(props.status))
</script>

<style scoped>
.exec-badge {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 2px 9px;
  font-size: 12px;
  font-weight: 600;
  line-height: 1.5;
  white-space: nowrap;
  border: 1px solid transparent;
  border-radius: 999px;
}
.exec-badge.sm {
  gap: 5px;
  padding: 1px 7px;
  font-size: 11.5px;
}
.exec-badge-dot {
  width: 6px;
  height: 6px;
  background: currentColor;
  border-radius: 50%;
  flex: none;
}
.exec-badge.idle {
  color: var(--dfc-text-2);
  background: var(--dfc-surface-2);
  border-color: var(--dfc-line);
}
.exec-badge.run {
  color: var(--dfc-primary);
  background: var(--dfc-primary-soft);
  border-color: var(--dfc-primary-line);
}
.exec-badge.run .exec-badge-dot {
  animation: exec-badge-pulse 1.8s ease-in-out infinite;
}
.exec-badge.ok {
  color: var(--dfc-success);
  background: var(--dfc-success-soft);
  border-color: var(--dfc-success-soft);
}
.exec-badge.warn {
  color: var(--dfc-warn);
  background: var(--dfc-warn-soft);
  border-color: var(--dfc-warn-soft);
}
.exec-badge.danger {
  color: var(--dfc-danger);
  background: var(--dfc-danger-soft);
  border-color: var(--dfc-danger-soft);
}
.exec-badge.stop {
  color: var(--dfc-text-2);
  background: var(--dfc-surface-2);
  border-color: var(--dfc-line-strong);
}
@keyframes exec-badge-pulse {
  0%, 100% { opacity: 1; }
  50% { opacity: 0.35; }
}
@media (prefers-reduced-motion: reduce) {
  .exec-badge.run .exec-badge-dot { animation: none; }
}
</style>
