<template>
  <!-- 纯工具条形态：不再是一张独立卡片，直接嵌进列表卡的 `.filters` 行（与系统状态-运行日志同一写法）。
       筛选逻辑、emits 与 modelValue 形状与改造前完全一致，只是外观收进工具条。 -->
  <div class="filters audit-toolbar">
    <el-select
      v-model="local.preset"
      size="small"
      class="w130"
      placeholder="时间范围"
      @change="onPreset"
    >
      <el-option label="近 1 小时" value="1h" />
      <el-option label="近 24 小时" value="24h" />
      <el-option label="近 7 天" value="7d" />
      <el-option label="近 30 天" value="30d" />
      <el-option label="自定义" value="custom" />
    </el-select>

    <el-date-picker
      v-if="local.preset === 'custom'"
      v-model="range"
      class="range-picker"
      size="small"
      type="datetimerange"
      value-format="YYYY-MM-DD HH:mm:ss"
      start-placeholder="开始"
      end-placeholder="结束"
      range-separator="—"
      :clearable="false"
      @change="onRange"
    />

    <el-select v-model="local.result" size="small" class="w120" :value-on-clear="''" @change="submit">
      <el-option v-for="opt in RESULT_OPTIONS" :key="opt.value" :label="opt.label" :value="opt.value" />
    </el-select>

    <el-select
      v-model="local.action"
      size="small"
      class="w170"
      placeholder="全部操作"
      clearable
      filterable
      allow-create
      default-first-option
      :value-on-clear="''"
      @change="submit"
    >
      <el-option v-for="name in actions" :key="name" :label="name" :value="name" />
    </el-select>

    <el-input
      v-model="local.keyword"
      size="small"
      class="kw"
      placeholder="关键字：账号 / 姓名 / 目标 / 动作"
      clearable
      @keyup.enter="submit"
      @clear="submit"
    />

    <span v-if="drilled" class="drill-chip">
      <span class="drill-tag">下钻</span>
      <span class="drill-range num">自定义：{{ drilled.start }} ~ {{ drilled.end }}</span>
      <el-button text size="small" @click="emit('clear-drill')">清除</el-button>
    </span>

    <span class="filter-hint">操作为等值匹配；结果取 ok / denied / error</span>

    <el-button size="small" type="primary" :loading="loading" @click="submit">查询</el-button>
    <el-button size="small" link @click="emit('reset')">重置</el-button>
  </div>
</template>

<script setup>
import { reactive, ref, watch } from 'vue'

const RESULT_OPTIONS = [
  { value: '', label: '全部结果' },
  { value: 'ok', label: '成功（ok）' },
  { value: 'denied', label: '拒绝（denied）' },
  { value: 'error', label: '失败（error）' },
]

const props = defineProps({
  modelValue: { type: Object, required: true },
  actions: { type: Array, default: () => [] },
  loading: { type: Boolean, default: false },
  // 下钻中的时间桶 { start, end }；为 null 表示没下钻
  drilled: { type: Object, default: null },
})
const emit = defineEmits(['update:modelValue', 'submit', 'reset', 'clear-drill'])

const local = reactive({ keyword: '', action: '', result: '', preset: '24h', from: '', to: '', ...props.modelValue })
const range = ref(local.from && local.to ? [local.from, local.to] : null)

watch(
  () => props.modelValue,
  (next) => {
    Object.assign(local, next)
    range.value = next.from && next.to ? [next.from, next.to] : null
  },
  { deep: true },
)

function onPreset(value) {
  local.preset = value
  if (value !== 'custom') {
    // 快捷区间由页面现算，这里把手工起止清掉，避免工具条与请求口径不一致
    local.from = ''
    local.to = ''
    range.value = null
  }
  submit()
}

function onRange(value) {
  range.value = value || null
  local.from = value?.[0] || ''
  local.to = value?.[1] || ''
  local.preset = 'custom'
  submit()
}

function submit() {
  emit('update:modelValue', { ...local })
  emit('submit')
}
</script>

<style scoped>
/* 布局由全局 `.filters` 提供（padding / 下边框 / surface-2 背景 / flex-wrap），
   这里只补控件宽度与下钻片、窄屏换行。 */
.filters .w120 {
  width: 120px;
}
.filters .w130 {
  width: 130px;
}
.filters .w170 {
  width: 170px;
}
.filters .kw {
  width: 240px;
}
.filter-hint {
  flex: 1 1 auto;
  min-width: 0;
  font-size: 11.5px;
  color: var(--dfc-text-3);
}
.drill-chip {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 1px 4px 1px 6px;
  border: 1px solid #cfdcf7;
  border-radius: 999px;
  background: var(--dfc-primary-soft);
}
.drill-tag {
  padding: 0 6px;
  border-radius: 999px;
  background: var(--dfc-primary);
  color: #fff;
  font-size: 11px;
  font-weight: 600;
  line-height: 16px;
}
.drill-range {
  font-size: 11.5px;
  font-weight: 600;
  color: var(--dfc-text);
  white-space: nowrap;
}

/* EP 给 datetimerange 内置 400px 固定宽度，窄屏会撑出横向溢出；这里交给工具条收缩。 */
.filters :deep(.el-date-editor.el-date-editor--datetimerange) {
  width: 320px;
  min-width: 0;
  max-width: 100%;
}
.filters :deep(.el-date-editor .el-range-input) {
  min-width: 0;
}

@media (max-width: 720px) {
  .filters .w120,
  .filters .w130,
  .filters .w170,
  .filters .kw {
    width: 100%;
  }
  .filter-hint {
    flex-basis: 100%;
  }
}
</style>
