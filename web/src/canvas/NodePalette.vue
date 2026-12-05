<template>
  <aside class="palette" :class="{ collapsed: collapsed, readonly: readonly }">
    <button
      v-if="collapsed"
      class="pa-expand"
      type="button"
      title="展开工具栏"
      aria-label="展开工具栏"
      @click="emit('toggle-collapse')"
    >
      <span class="chev open">▸</span>
      <span class="pa-expand-label">工具栏</span>
    </button>

    <template v-else>
      <div class="palette-head">
        <button class="pa-title" title="收起工具栏" @click="emit('toggle-collapse')">
          <span class="chev open">▸</span>
          <span>工具栏</span>
        </button>
      </div>

      <div class="pa-search">
        <input v-model="keyword" type="search" placeholder="搜索节点 / 算子…" spellcheck="false" />
      </div>

      <div class="pa-body">
        <PaletteBranch
          v-for="sec in sections"
          :key="sec.group"
          :node="sec"
          :depth="0"
          :keyword="keyword"
          :readonly="readonly"
          :colors="typeColors"
          :state="openState"
          :path="String(sec.group || '')"
          @pick="emit('pick', $event)"
          @drag-start="emit('drag-start', $event)"
          @drag-end="emit('drag-end')"
        />
        <div v-if="!sections.length" class="pa-empty">{{ keyword ? '没有匹配的节点' : '暂无可放置的节点' }}</div>
      </div>
    </template>
  </aside>
</template>

<script setup>
import { computed, reactive, ref } from 'vue'
import PaletteBranch from './PaletteBranch.vue'
import { NODE_TYPE_COLORS, nodeTypeColor } from './nodeTypes.js'

const props = defineProps({
  // [{ group, items:[{key,label,type,hint,spec}] }]
  // 或三段式：[{ group:'算子', children:[{ group:'内置算子', children:[{ group:'数值与格式', items:[…] }] }] }]
  palette: { type: Array, default: () => [] },
  readonly: { type: Boolean, default: false },
  // 折叠状态由父级 GraphCanvas / ModelDetail 持有，组件本身不再自建状态
  collapsed: { type: Boolean, default: false },
  // 供「拖拽预览/落点」时父组件读取
  typeColors: { type: Object, default: () => ({}) },
})

const emit = defineEmits(['pick', 'drag-start', 'drag-end', 'toggle-collapse'])

const keyword = ref('')
const openState = reactive({})

// 颜色/名字与画布卡片共用同一份定义（nodeTypes.js）：父组件传色优先，兜底用共享色板
const typeColor = (t) => props.typeColors?.[t] || nodeTypeColor(t)

const sections = computed(() => (Array.isArray(props.palette) ? props.palette : []))
</script>

<style scoped>
.palette {
  display: flex;
  flex-direction: column;
  width: 100%;
  flex: 1 1 auto;
  min-width: 0;
  min-height: 0;
  background: #fff;
  text-align: left;
}

.palette.collapsed {
  width: 40px;
  flex: 0 0 40px;
  overflow: hidden;
}

.pa-expand {
  display: flex;
  flex: 1 1 auto;
  flex-direction: column;
  align-items: center;
  gap: 8px;
  width: 100%;
  padding: 12px 0;
  border: 0;
  background: #fff;
  color: #334155;
  cursor: pointer;
}

.pa-expand:hover { background: #f8fafc; }

.pa-expand-label {
  font-size: 12px;
  font-weight: 600;
  letter-spacing: 1px;
  writing-mode: vertical-rl;
}

.palette-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 4px;
  padding: 8px 8px 8px 10px;
  border-bottom: 1px solid #eef2f7;
}

.pa-title {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  padding: 0;
  border: 0;
  background: transparent;
  font-size: 12px;
  font-weight: 600;
  color: #334155;
  cursor: pointer;
}

.chev {
  display: inline-block;
  font-size: 9px;
  color: #94a3b8;
  transition: transform 0.14s ease;
}

.chev.open {
  transform: rotate(90deg);
}

.pa-search {
  padding: 8px;
  border-bottom: 1px solid #f1f5f9;
}

.pa-search input {
  width: 100%;
  height: 26px;
  padding: 0 8px;
  border: 1px solid #e2e8f0;
  border-radius: 6px;
  background: #f8fafc;
  font-size: 12px;
  color: #0f172a;
  outline: none;
}

.pa-body {
  flex: 1;
  min-height: 0;
  overflow: auto;
  padding: 2px 6px 10px;
}

.pa-empty {
  padding: 16px 8px;
  font-size: 12px;
  color: #94a3b8;
  text-align: center;
}
</style>
