<template>
  <section class="audit-filter">
    <div class="filter-grid">
      <div class="field field-wide">
        <span class="field-label">时间范围</span>
        <el-date-picker
          v-model="range"
          type="datetimerange"
          value-format="YYYY-MM-DD HH:mm:ss"
          start-placeholder="开始"
          end-placeholder="结束"
          range-separator="—"
          @change="onRange"
        />
      </div>
      <div class="field">
        <span class="field-label">关键字</span>
        <el-input
          v-model="local.keyword"
          placeholder="账号 / 姓名 / 目标 / 动作"
          clearable
          @keyup.enter="submit"
        />
      </div>
      <div class="field">
        <span class="field-label">操作</span>
        <el-select
          v-model="local.action"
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
      </div>
    </div>
    <div class="filter-actions">
      <span class="filter-hint">操作为等值匹配；关键字会模糊匹配账号、姓名、目标与动作</span>
      <el-button :loading="loading" @click="submit">应用筛选</el-button>
      <el-button text @click="emit('reset')">重置</el-button>
    </div>
  </section>
</template>

<script setup>
import { reactive, ref, watch } from 'vue'

const props = defineProps({
  modelValue: { type: Object, required: true },
  actions: { type: Array, default: () => [] },
  loading: { type: Boolean, default: false },
})
const emit = defineEmits(['update:modelValue', 'submit', 'reset'])

const local = reactive({ keyword: '', action: '', from: '', to: '', ...props.modelValue })
const range = ref(local.from && local.to ? [local.from, local.to] : null)

watch(
  () => props.modelValue,
  (next) => {
    Object.assign(local, next)
    range.value = next.from && next.to ? [next.from, next.to] : null
  },
  { deep: true },
)

function onRange(value) {
  range.value = value || null
  local.from = value?.[0] || ''
  local.to = value?.[1] || ''
  submit()
}

function submit() {
  emit('update:modelValue', { ...local })
  emit('submit')
}
</script>

<style scoped>
.audit-filter {
  display: flex;
  flex-direction: column;
  gap: 10px;
  padding: 14px 16px 12px;
  margin-bottom: var(--dfc-gap);
  background: var(--dfc-surface);
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius);
  box-shadow: var(--dfc-shadow-1);
}
.filter-grid {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 10px 14px;
}
.field {
  display: flex;
  flex-direction: column;
  gap: 4px;
  min-width: 0;
}
.field-wide {
  grid-column: span 2;
}
.field-label {
  font-size: 12px;
  font-weight: 500;
  color: var(--dfc-text-3);
  letter-spacing: 0.02em;
}
.filter-actions {
  display: flex;
  align-items: center;
  gap: var(--dfc-gap-sm);
}
.filter-hint {
  flex: 1;
  font-size: 12px;
  color: var(--dfc-text-3);
}
@media (max-width: 900px) {
  .filter-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}
@media (max-width: 640px) {
  .filter-grid {
    grid-template-columns: minmax(0, 1fr);
  }
  .field-wide {
    grid-column: span 1;
  }
  .filter-actions {
    flex-wrap: wrap;
  }
  .filter-hint {
    flex-basis: 100%;
  }
}

/* Element Plus 给 datetimerange 内置固定宽度（400px），窄屏会把整页撑出横向溢出，
   这里改由栅格决定宽度，内部两段输入按百分比收缩。 */
.field :deep(.el-date-editor.el-date-editor--datetimerange) {
  width: 100%;
  min-width: 0;
  max-width: 100%;
}
.field :deep(.el-date-editor .el-range-input) {
  min-width: 0;
}
</style>
