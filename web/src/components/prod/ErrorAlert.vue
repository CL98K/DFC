<!--
  统一错误块（业务页共用）

  契约：docs/design/接口契约.md §3 —— message 给人看、err 给机器读、trace_id 供报障。
  · message 只做文本插值，**禁止 v-html**（XSS 硬约束）。
  · trace_id 用等宽小字展示，用户报障时直接给这一串；页面不解析/不拼装它。
  · err / code 只在开发态以 `mono` 小字给出，线上定位仍以 trace_id 为准。
-->
<template>
  <div v-if="info" class="err-block" :class="{ soft }">
    <el-icon class="err-icon"><WarningFilled /></el-icon>
    <div class="err-main">
      <div class="err-title">
        <span>{{ title }}</span>
        <!-- 机器码与 HTTP 码只在开发态显示：客户机上只留人话 message / hint 与 trace_id -->
        <el-tag v-if="info.err && dev" size="small" effect="plain" type="danger">{{ info.err }}</el-tag>
      </div>
      <div class="err-msg">{{ info.message }}</div>
      <!-- 具名插槽：调用方按 err 追加更具体的处置说明（同样只做文本插值） -->
      <slot name="hint" />
      <div v-if="info.traceId" class="err-trace">排查编号：<span class="mono">{{ info.traceId }}</span></div>
      <div v-else-if="info.code && dev" class="err-trace">HTTP {{ info.code }}</div>
    </div>
    <el-button v-if="retryable" size="small" text type="primary" @click="$emit('retry')">重试</el-button>
  </div>
</template>

<script setup>
import { computed } from 'vue'
import { WarningFilled } from '@element-plus/icons-vue'

const props = defineProps({
  /** errInfo() 的返回值；null 时不渲染 */
  error: { type: Object, default: null },
  title: { type: String, default: '操作失败' },
  retryable: { type: Boolean, default: false },
  soft: { type: Boolean, default: false },
})
defineEmits(['retry'])

const info = computed(() => props.error || null)
/** 机器码（err / HTTP 码）只在开发态露出，客户界面不出现这类技术标识 */
const dev = import.meta.env.DEV
</script>

<style scoped>
.err-block {
  display: flex;
  align-items: flex-start;
  gap: 10px;
  padding: 12px 14px;
  border-radius: 8px;
  background: #fef2f2;
  border: 1px solid #fecaca;
  color: #b91c1c;
}

.err-block.soft {
  background: #fffbeb;
  border-color: #fde68a;
  color: #b45309;
}

.err-icon {
  font-size: 16px;
  margin-top: 2px;
  flex-shrink: 0;
}

.err-main {
  flex: 1;
  min-width: 0;
}

.err-title {
  display: flex;
  align-items: center;
  gap: 8px;
  font-weight: 600;
  font-size: 13px;
}

.err-msg {
  margin-top: 3px;
  font-size: 13px;
  line-height: 1.5;
  word-break: break-word;
}

.err-trace {
  margin-top: 4px;
  font-size: 11.5px;
  opacity: 0.8;
}
</style>