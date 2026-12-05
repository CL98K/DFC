<template>
  <section class="alert-filter">
    <div class="filter-grid">
      <div class="field">
        <span class="field-label">空间</span>
        <el-select
          v-model="local.scope"
          placeholder="全部空间"
          clearable
          :value-on-clear="''"
          @change="submit"
        >
          <el-option label="平台" value="platform" />
          <el-option label="工作空间" value="workspace" />
        </el-select>
      </div>
      <div class="field">
        <span class="field-label">工作空间</span>
        <el-input
          v-model="local.workspace_id"
          placeholder="ws_…"
          clearable
          :disabled="local.scope === 'platform'"
          @keyup.enter="submit"
        />
      </div>
      <div class="field">
        <span class="field-label">目标节点</span>
        <el-input v-model="local.node_id" placeholder="node_…" clearable @keyup.enter="submit" />
      </div>
      <div class="field">
        <span class="field-label">执行</span>
        <el-input v-model="local.execution_id" placeholder="exec_…" clearable @keyup.enter="submit" />
      </div>
      <div class="field">
        <span class="field-label">状态</span>
        <el-select v-model="local.status" placeholder="全部状态" clearable :value-on-clear="''" @change="submit">
          <el-option label="待确认" value="open" />
          <el-option label="已确认" value="acknowledged" />
        </el-select>
      </div>
      <div class="field">
        <span class="field-label">条件状态</span>
        <el-select
          v-model="local.condition_state"
          placeholder="全部条件"
          clearable
          :value-on-clear="''"
          @change="submit"
        >
          <el-option label="持续中" value="active" />
          <el-option label="已恢复" value="resolved" />
        </el-select>
      </div>
      <div class="field">
        <span class="field-label">严重度</span>
        <el-select v-model="local.severity" placeholder="全部级别" clearable :value-on-clear="''" @change="submit">
          <el-option label="严重" value="critical" />
          <el-option label="警告" value="warning" />
          <el-option label="提示" value="info" />
        </el-select>
      </div>
      <div class="field field-wide">
        <span class="field-label">最近观测时间</span>
        <el-date-picker
          v-model="range"
          type="datetimerange"
          value-format="YYYY-MM-DD HH:mm:ss"
          start-placeholder="开始"
          end-placeholder="结束"
          range-separator="—"
          :clearable="true"
          @change="onRange"
        />
      </div>
      <div class="field">
        <span class="field-label">本页查找</span>
        <el-input
          :model-value="localKeyword"
          placeholder="规则 / 标题 / 组件"
          clearable
          @update:model-value="emit('update:localKeyword', $event)"
        />
      </div>
    </div>
    <div class="filter-actions">
      <span class="filter-hint">规则与目标不支持服务端过滤，仅在本页内查找</span>
      <el-button :loading="loading" @click="submit">应用筛选</el-button>
      <el-button text @click="emit('reset')">重置</el-button>
    </div>
  </section>
</template>

<script setup>
import { reactive, ref, watch } from 'vue'

const props = defineProps({
  modelValue: { type: Object, required: true },
  localKeyword: { type: String, default: '' },
  loading: { type: Boolean, default: false },
})
const emit = defineEmits(['update:modelValue', 'update:localKeyword', 'submit', 'reset'])

const local = reactive({
  scope: '',
  workspace_id: '',
  node_id: '',
  execution_id: '',
  status: '',
  condition_state: '',
  severity: '',
  from: '',
  to: '',
  ...props.modelValue,
})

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
.alert-filter {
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
  grid-template-columns: repeat(5, minmax(0, 1fr));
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
@media (max-width: 1180px) {
  .filter-grid {
    grid-template-columns: repeat(3, minmax(0, 1fr));
  }
}
@media (max-width: 760px) {
  .filter-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
  .field-wide {
    grid-column: span 2;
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
