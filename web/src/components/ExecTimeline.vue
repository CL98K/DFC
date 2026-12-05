<!--
  执行时间线（运行监控 · 执行详情专用）

  依据 docs/design/数织云DFC架构设计.md §8.10.1：执行状态与 step 状态是两类独立、独立推送的数据；
  时间线只负责把「已发生的事实」按时间摆出来，不推断、不补齐没发生过的节点：
    · 每个节点的时间一律来自接口字段（started_at / stopped_at / finalized_at / step 的
      started_at、finished_at），缺失就是「—」，不用页面时间冒充。
    · 尚未发生的节点用 pending 灰点，发生过的用 done，当前停靠点用 current，异常终态用 danger。
    · 终态只由 summary.status 决定，时间线不自己判定成功/失败。
-->
<template>
  <ol class="exec-timeline">
    <li
      v-for="(item, i) in items"
      :key="item.key || i"
      class="tl-item"
      :class="item.tone || 'pending'"
    >
      <div class="tl-rail">
        <span class="tl-dot">
          <el-icon v-if="item.tone === 'done'"><Check /></el-icon>
          <el-icon v-else-if="item.tone === 'danger'"><CloseBold /></el-icon>
          <i v-else class="tl-dot-core" />
        </span>
        <span v-if="i < items.length - 1" class="tl-bar" aria-hidden="true" />
      </div>
      <div class="tl-body">
        <div class="tl-label">{{ item.label }}</div>
        <div class="tl-time mono">{{ item.time || '—' }}</div>
        <div v-if="item.detail" class="tl-detail">{{ item.detail }}</div>
      </div>
    </li>
  </ol>
</template>

<script setup>
defineProps({
  /** [{ key, label, time, detail, tone: done|current|pending|danger }] */
  items: { type: Array, default: () => [] },
})
</script>

<style scoped>
.exec-timeline {
  display: flex;
  gap: 0;
  padding: 0;
  margin: 0;
  list-style: none;
}
.tl-item {
  display: flex;
  flex: 1 1 0;
  min-width: 0;
}
.tl-rail {
  position: relative;
  display: flex;
  flex-direction: column;
  align-items: center;
  width: 22px;
  flex: none;
}
.tl-dot {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 18px;
  height: 18px;
  font-size: 10px;
  color: var(--dfc-surface);
  background: var(--dfc-surface-2);
  border: 1px solid var(--dfc-line-strong);
  border-radius: 50%;
  z-index: 1;
}
.tl-dot-core {
  width: 6px;
  height: 6px;
  background: var(--dfc-text-3);
  border-radius: 50%;
}
.tl-bar {
  position: absolute;
  top: 9px;
  left: 50%;
  width: 100%;
  height: 1px;
  background: var(--dfc-line);
}
.tl-body {
  min-width: 0;
  padding: 0 14px 4px 8px;
}
.tl-label {
  overflow: hidden;
  font-size: 12.5px;
  font-weight: 600;
  color: var(--dfc-text);
  text-overflow: ellipsis;
  white-space: nowrap;
}
.tl-time {
  margin-top: 3px;
  font-size: 11.5px;
  color: var(--dfc-text-2);
}
.tl-detail {
  margin-top: 2px;
  overflow: hidden;
  font-size: 11.5px;
  color: var(--dfc-text-3);
  text-overflow: ellipsis;
  white-space: nowrap;
}
/* 已完成 */
.tl-item.done .tl-dot {
  color: var(--dfc-surface);
  background: var(--dfc-success);
  border-color: var(--dfc-success);
}
.tl-item.done .tl-bar {
  background: var(--dfc-success-soft);
}
/* 当前停靠点 */
.tl-item.current .tl-dot {
  background: var(--dfc-primary-soft);
  border-color: var(--dfc-primary);
  color: var(--dfc-primary);
}
.tl-item.current .tl-dot-core {
  background: var(--dfc-primary);
}
.tl-item.current .tl-label {
  color: var(--dfc-primary);
}
/* 异常终态 */
.tl-item.danger .tl-dot {
  color: var(--dfc-surface);
  background: var(--dfc-danger);
  border-color: var(--dfc-danger);
}
.tl-item.danger .tl-label {
  color: var(--dfc-danger);
}
@media (max-width: 900px) {
  .exec-timeline {
    flex-direction: column;
    gap: 6px;
  }
  .tl-item {
    flex: none;
  }
  .tl-rail {
    width: 18px;
  }
  .tl-bar {
    display: none;
  }
}
</style>
