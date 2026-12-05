<template>
  <div class="pbranch" :class="[`d${depth}`, { root: depth === 0 }]">
    <button
      v-if="node.group && !(muted && kw)"
      class="pb-head"
      :class="{ empty: !leafCount && !muted, 'is-muted': muted }"
      :title="muted ? mutedHint : expanded ? '收起' : '展开'"
      @click="toggle"
    >
      <span class="chev" :class="{ open: expanded, off: !leafCount && !muted }">▸</span>
      <span class="pb-label">{{ node.group }}</span>
      <span v-if="leafCount && !muted" class="pb-count">{{ leafCount }}</span>
    </button>

    <div v-if="expanded" class="pb-body">
      <button
        v-for="it in visibleItems"
        :key="it.key || it.label"
        class="pa-item"
        :class="`t-${it.type || 'operator'}`"
        :title="it.hint || '点击或拖到画布添加'"
        :draggable="!readonly"
        @click="emit('pick', it)"
        @dragstart="onDragStart($event, it)"
        @dragend="emit('drag-end')"
      >
        <span class="pa-dot" :style="{ background: typeColor(it.type) }" />
        <span class="pa-label">{{ it.label }}</span>
      </button>

      <div v-if="muted && !visibleItems.length && !visibleChildren.length" class="pb-empty">
        {{ mutedHint }}
      </div>

      <PaletteBranch
        v-for="ch in visibleChildren"
        :key="ch.key || ch.group"
        :node="ch"
        :depth="depth + 1"
        :keyword="keyword"
        :readonly="readonly"
        :colors="colors"
        :state="state"
        :path="childPath(ch)"
        @pick="emit('pick', $event)"
        @drag-start="emit('drag-start', $event)"
        @drag-end="emit('drag-end')"
      />
    </div>
  </div>
</template>

<script setup>
import { computed } from 'vue'
import { nodeTypeColor } from './nodeTypes.js'

const props = defineProps({
  node: { type: Object, required: true },
  depth: { type: Number, default: 0 },
  keyword: { type: String, default: '' },
  readonly: { type: Boolean, default: false },
  colors: { type: Object, default: () => ({}) },
  // 折叠状态由父级统一持有（key = 路径），重建分支不丢展开状态
  state: { type: Object, default: () => ({}) },
  path: { type: String, default: '' },
})

const emit = defineEmits(['pick', 'drag-start', 'drag-end'])

const typeColor = (t) => props.colors?.[t] || nodeTypeColor(t)

/**
 * muted：业务空间下「只有一个空业务分类」的空间。按用户裁定保留显示、置灰、
 * 排在最下面，可展开看到「该空间暂无算子」，而不是整块消失。
 */
const muted = computed(() => props.node?.muted === true)
const mutedHint = computed(() => String(props.node?.emptyText || '该空间暂无算子'))

const ownPath = computed(() => props.path || String(props.node.group || ''))

const kw = computed(() => props.keyword.trim().toLowerCase())
const match = (it) =>
  !kw.value ||
  [it.label, it.key, it.hint].some((v) => String(v || '').toLowerCase().includes(kw.value))

const visibleItems = computed(() => (props.node.items || []).filter(match))
const visibleChildren = computed(() =>
  (props.node.children || [])
    .map((ch) => ({ ...ch, items: ch.items || [] }))
    .filter((ch) => {
      if (!kw.value) return true
      if ((ch.items || []).some(match)) return true
      return (ch.children || []).some(hasMatchDeep)
    })
)

function hasMatchDeep(node) {
  if ((node.items || []).some(match)) return true
  return (node.children || []).some(hasMatchDeep)
}

const leafCount = computed(() => {
  if (!kw.value) return countLeaves(props.node)
  let n = visibleItems.value.length
  for (const ch of visibleChildren.value) n += countLeaves(ch, true)
  return n
})

function countLeaves(node, filtered = false) {
  const items = filtered ? (node.items || []).filter(match) : node.items || []
  let n = items.length
  for (const ch of node.children || []) {
    if (filtered && !hasMatchDeep(ch) && !(ch.items || []).some(match)) continue
    n += countLeaves(ch, filtered)
  }
  return n
}

const isOpen = computed(() => {
  const v = props.state[ownPath.value]
  // 空空间默认收起（置灰态不该在展开列表里占位置），用户点开才看提示
  if (muted.value) return v === true
  if (kw.value) return true
  if (v !== undefined) return v
  return props.depth <= 1
})
const expanded = computed(() => isOpen.value)

function toggle() {
  // 空空间也要能展开（展开后给「暂无算子」的说明），所以不只按叶子数拦截
  if (!leafCount.value && !muted.value) return
  props.state[ownPath.value] = !expanded.value
}

function childPath(ch) {
  return `${ownPath.value}›${ch.group || ''}`
}

function onDragStart(ev, item) {
  if (props.readonly) return
  const payload = { ...item }
  try {
    ev.dataTransfer.effectAllowed = 'copy'
    ev.dataTransfer.setData('application/x-dfc-node', JSON.stringify(payload))
    ev.dataTransfer.setData('text/plain', payload.label || payload.key || '')
  } catch {
    /* 自定义 MIME 受限时由父组件的 drag 事件兜底 */
  }
  emit('drag-start', payload)
}
</script>

<style scoped>
.pbranch.d0 {
  border-bottom: 1px solid #eef2f7;
}

.pb-head {
  display: flex;
  align-items: center;
  gap: 4px;
  width: 100%;
  padding: 6px 8px 6px 6px;
  border: 0;
  background: transparent;
  text-align: left;
  cursor: pointer;
}

.pb-head.empty {
  cursor: default;
  opacity: 0.6;
}

/* 空业务分类空间：中性灰置灰（不用告警色），仍可点开看说明 */
.pb-head.is-muted {
  cursor: pointer;
  opacity: 1;
}

.pb-head.is-muted .pb-label,
.d1 > .pb-head.is-muted .pb-label {
  color: #94a3b8;
  font-weight: 400;
}

.pb-head.is-muted .chev {
  color: #cbd5e1;
}

.pb-empty {
  padding: 2px 8px 6px 22px;
  font-size: 11px;
  color: #94a3b8;
}

.pb-label {
  flex: 1;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  font-size: 12px;
  color: #334155;
}

.d0 > .pb-head .pb-label {
  font-weight: 700;
  color: #0f172a;
  letter-spacing: 0.02em;
}

.d1 > .pb-head .pb-label {
  font-weight: 600;
  font-size: 11.5px;
  color: #334155;
}

.d2 > .pb-head .pb-label,
.d3 > .pb-head .pb-label {
  font-size: 11.5px;
  color: #64748b;
}

.chev {
  width: 10px;
  font-size: 9px;
  color: #94a3b8;
  transition: transform 0.14s ease;
  flex: none;
}

.chev.open {
  transform: rotate(90deg);
}

.chev.off {
  visibility: hidden;
}

.pb-count {
  flex: none;
  min-width: 16px;
  padding: 0 4px;
  border-radius: 6px;
  background: #f1f5f9;
  font-size: 10px;
  line-height: 16px;
  color: #64748b;
  text-align: center;
}

.pb-body {
  padding-bottom: 4px;
}

.d1 > .pb-body {
  padding-left: 10px;
}

.d2 > .pb-body {
  padding-left: 8px;
}

.pa-item {
  display: flex;
  align-items: center;
  gap: 6px;
  width: 100%;
  padding: 4px 8px 4px 22px;
  border: 0;
  background: transparent;
  text-align: left;
  cursor: grab;
  font-size: 12px;
  color: #0f172a;
  border-radius: 5px;
}

.d0 > .pb-body > .pa-item {
  padding-left: 22px;
}

.pa-item:hover {
  background: #f1f5f9;
}

.pa-item:active {
  cursor: grabbing;
}

.pa-dot {
  width: 6px;
  height: 6px;
  border-radius: 50%;
  flex: none;
}

.pa-label {
  flex: 1;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.pa-type {
  flex: none;
  font-size: 10px;
  color: #94a3b8;
}
</style>
