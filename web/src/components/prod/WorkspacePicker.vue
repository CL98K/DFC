<!--
  业务空间切换器（架构设计 §2.6）

  props  workspaces: [{id,name,status,...}]   modelValue: 当前空间 id
  emits  update:modelValue(id)、refresh
  归档空间（status !== 'active'）只展示、不可选。
-->
<template>
  <div class="ws-picker">
    <el-select
      :model-value="modelValue"
      size="default"
      placeholder="选择业务空间"
      class="ws-select"
      @update:model-value="(v) => $emit('update:modelValue', v || '')"
    >
      <el-option
        v-for="w in workspaces"
        :key="w.id"
        :label="labelOf(w)"
        :value="w.id"
        :disabled="w.status !== 'active'"
      >
        <span class="ws-opt-name">{{ w.name }}</span>
        <span v-if="w.status !== 'active'" class="ws-opt-archived">（已归档）</span>
      </el-option>
      <template #empty>
        <div class="ws-empty">暂无可选业务空间</div>
      </template>
    </el-select>
    <el-tooltip content="重新加载空间列表" placement="top">
      <el-button size="small" class="ws-refresh" @click="$emit('refresh')">
        <el-icon><Refresh /></el-icon>
      </el-button>
    </el-tooltip>
  </div>
</template>

<script setup>
defineOptions({ name: 'WorkspacePicker' })

const props = defineProps({
  /** [{id,name,status,revision,permission_revision,...}] */
  workspaces: { type: Array, default: () => [] },
  /** 当前空间 id（空串=未选） */
  modelValue: { type: String, default: '' },
})

defineEmits(['update:modelValue', 'refresh'])

function labelOf(w) {
  if (!w) return ''
  return w.status && w.status !== 'active' ? `${w.name}（已归档）` : w.name || w.id
}
</script>

<style scoped>
.ws-picker {
  display: flex;
  align-items: center;
  gap: 8px;
  width: 100%;
}
.ws-select { width: 200px; flex-shrink: 0; }
.ws-refresh { flex-shrink: 0; }
.ws-opt-name { flex: 1; }
.ws-opt-archived { color: var(--dfc-text-3); font-size: 12px; }
.ws-empty { padding: 10px 12px; color: var(--dfc-text-3); font-size: 12px; }
</style>