<template>
  <div class="gc-shell" :class="{ 'with-palette': paletteVisible, 'is-readonly': !editEnabled, 'is-fill': isFill, 'is-resizing': resizing }" :style="shellStyle">
    <div
      v-if="paletteVisible"
      class="palette-wrap"
      :class="{ 'is-collapsed': paletteCollapsed }"
      :style="paletteWrapStyle"
    >
      <NodePalette
        :palette="paletteGroups"
        :readonly="!editEnabled"
        :collapsed="paletteCollapsed"
        :type-colors="TYPE_COLORS"
        @pick="addFromPalette"
        @drag-start="onPaletteDragStart"
        @drag-end="onPaletteDragEnd"
        @toggle-collapse="emit('toggle-palette')"
      />
    </div>

    <!-- 拖拽分隔条：左侧节点树宽度由用户决定（200–520px），双击复位 -->
    <div
      v-if="paletteVisible && !paletteCollapsed"
      class="gc-splitter"
      :class="{ 'is-active': resizing }"
      role="separator"
      aria-orientation="vertical"
      aria-label="调整节点树宽度"
      :aria-valuenow="paletteWidth"
      :aria-valuemin="PALETTE_MIN"
      :aria-valuemax="PALETTE_MAX"
      tabindex="0"
      title="拖动调整节点树宽度，双击复位"
      @mousedown="onResizeStart"
      @dblclick="resetPaletteWidth"
      @keydown="onResizeKeydown"
    ></div>

    <div ref="wrap" class="gc-flow" :style="canvasStyle" @click="onCanvasClick" @dragover.prevent="onDragOver" @drop.prevent="onDrop">
      <VueFlow
        :nodes="flowNodes"
        :edges="flowEdges"
        :nodes-draggable="editEnabled"
        :nodes-connectable="editEnabled"
        :connection-mode="ConnectionMode"
        :is-valid-connection="isValidConnection"
        :elements-selectable="editEnabled"
        :edges-updatable="false"
        :zoom-on-double-click="false"
        :min-zoom="0.15"
        :max-zoom="2.5"
        :default-viewport="{ x: 0, y: 0, zoom: 1 }"
        fit-view-on-init
        :connection-line-options="{ style: { stroke: '#2563eb', strokeWidth: 1.6, strokeDasharray: '5 4' } }"
        @node-click="onNodeClick"
        @edge-click="onEdgeClick"
        @pane-click="onPaneClick"
        @node-drag-stop="onNodeDragStop"
        @connect="onConnect"
      >
        <Background v-if="grid" :gap="20" :size="1.2" pattern-color="#d7dee9" />
        <MiniMap v-if="minimap" pannable zoomable :node-color="miniColor" :height="96" :width="150" />
        <Controls :show-interactive="false" position="bottom-left">
          <button class="gc-beautify" type="button" title="一键美化" aria-label="一键美化" @click="beautify">
            <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">
              <path d="M15 4V2" />
              <path d="M15 16v-2" />
              <path d="M8 9h2" />
              <path d="M20 9h2" />
              <path d="M17.8 11.8 19 13" />
              <path d="M15 9h.01" />
              <path d="M17.8 6.2 19 5" />
              <path d="m3 21 9-9" />
              <path d="M12.2 6.2 11 5" />
            </svg>
          </button>
        </Controls>

        <template #node-dfc="p">
          <div class="dfc-node" :class="[p.data.selected ? 'is-selected' : '', `t-${p.data.type || 'other'}`]">
            <slot name="node" :node="p.data.raw">
              <div class="dfc-node-fallback">
                <div class="dfc-node-type">{{ typeLabel(p.data.type) }}</div>
                <div class="dfc-node-title">{{ p.data.raw.title || p.data.raw.name || p.data.raw.id }}</div>
              </div>
            </slot>
            <!-- 开始节点只有出端口，结束节点只有入端口（与 canvasKit.connectProblem 的校验一致） -->
            <Handle
              v-if="editEnabled && p.data.type !== 'start'"
              type="target"
              :position="Position.Left"
              class="dfc-handle"
              :style="handleStyle(p.data.type)"
            />
            <Handle
              v-if="editEnabled && p.data.type !== 'end'"
              type="source"
              :position="Position.Right"
              class="dfc-handle"
              :style="handleStyle(p.data.type)"
            />
          </div>
        </template>
      </VueFlow>

      <div v-if="editEnabled && invalidEdgeIds.length" class="gc-invalid-bar">
        <span class="gc-act-hint">
          有 <b>{{ invalidEdgeIds.length }}</b> 条无效连线（指向开始 / 从结束引出）
        </span>
        <el-button size="small" plain @click.stop="dropInvalidEdges">一键清除</el-button>
      </div>

      <div v-if="editEnabled && selectedEdge" class="gc-actions">
        <span v-if="selectedEdge" class="gc-act-hint">已选连线</span>
        <el-button v-if="selectedEdge" size="small" type="danger" plain @click.stop="dropSelectedEdge">断开连线</el-button>
      </div>

      <div v-if="!editEnabled" class="gc-readonly-tip">只读画布 · 可拖动查看</div>
    </div>
  </div>
</template>

<script setup>
import { computed, nextTick, onBeforeUnmount, ref, watch } from 'vue'
import { VueFlow, ConnectionMode, Handle, Position, MarkerType, useVueFlow } from '@vue-flow/core'
import { Background } from '@vue-flow/background'
import { Controls } from '@vue-flow/controls'
import { MiniMap } from '@vue-flow/minimap'
import NodePalette from './NodePalette.vue'
import { autoLayout } from './useLayout.js'
import { NODE_TYPE_COLORS, NODE_TYPE_META, nodeTypeColor, nodeTypeLabel } from './nodeTypes.js'
import { connectProblem } from './canvasKit.js'
import { ElMessage } from 'element-plus'

import '@vue-flow/core/dist/style.css'
import '@vue-flow/core/dist/theme-default.css'
import '@vue-flow/controls/dist/style.css'
import '@vue-flow/minimap/dist/style.css'

const props = defineProps({
  nodes: { type: Array, default: () => [] },
  edges: { type: Array, default: () => [] },
  selected: { type: String, default: '' },
  selectedEdge: { type: String, default: '' },
  editable: { type: Boolean, default: false },
  readonly: { type: Boolean, default: false },
  palette: { type: Array, default: () => [] },
  height: { type: [Number, String], default: 520 },
  fill: { type: Boolean, default: false },
  grid: { type: Boolean, default: true },
  minimap: { type: Boolean, default: true },
  snap: { type: [Boolean, Number], default: true },
  palettePosition: { type: String, default: 'left' },
  paletteCollapsed: { type: Boolean, default: false },
})

const emit = defineEmits([
  'select',
  'move',
  'add-node',
  'remove-node',
  'connect',
  'disconnect',
  'delete-edge',
  'select-edge',
  'insert-node',
  'rename-node',
  'toggle-palette',
])

// 七类节点的颜色/名字只在 nodeTypes.js 定义一次：卡片头、左侧树圆点、图例必须同色
const TYPE_META = NODE_TYPE_META
const TYPE_COLORS = NODE_TYPE_COLORS
const typeLabel = (t) => nodeTypeLabel(t)
const miniColor = (n) => nodeTypeColor(n.data?.type)
const handleStyle = (t) => ({ background: nodeTypeColor(t), borderColor: nodeTypeColor(t) })

const EDGE_COLORS = {
  read: '#2563eb',
  write: '#059669',
  input: '#7c3aed',
  output: '#0891b2',
  flow: '#64748b',
}

const editEnabled = computed(() => (props.readonly ? false : props.editable))
const paletteVisible = computed(() => props.palettePosition !== 'hidden' && !!props.palette?.length)
const paletteGroups = computed(() => props.palette || [])

/* 左侧节点树宽度：用户拖分隔条决定，localStorage 记住（与左右栏开关同一套偏好）。
   下限 200 保证三级树文本不被挤没，上限 520 保证画布还留得下可看的区域。 */
const PALETTE_LS_WIDTH = 'dfc.model.canvas.palette_w'
const PALETTE_MIN = 200
const PALETTE_MAX = 520
const PALETTE_DEFAULT = 240
const PALETTE_STEP = 16

function clampPaletteWidth(v) {
  const n = Number(v)
  if (!Number.isFinite(n)) return PALETTE_DEFAULT
  return Math.min(PALETTE_MAX, Math.max(PALETTE_MIN, Math.round(n)))
}

function readPaletteWidth() {
  try {
    const raw = window.localStorage.getItem(PALETTE_LS_WIDTH)
    return raw == null || raw === '' ? PALETTE_DEFAULT : clampPaletteWidth(raw)
  } catch {
    // 隐私模式下 localStorage 会抛错：宽度只是偏好，读不到就用默认值
    return PALETTE_DEFAULT
  }
}

const paletteWidth = ref(readPaletteWidth())
const resizing = ref(false)
// 折叠态交给 .is-collapsed（40px 展开条），这里不能再写死内联宽度
const paletteWrapStyle = computed(() =>
  props.paletteCollapsed ? {} : { width: `${paletteWidth.value}px`, flexBasis: `${paletteWidth.value}px` },
)

let resizeOrigin = null

function persistPaletteWidth() {
  try {
    window.localStorage.setItem(PALETTE_LS_WIDTH, String(paletteWidth.value))
  } catch {
    /* 存不上不影响交互 */
  }
}

function onResizeMove(ev) {
  if (!resizeOrigin) return
  paletteWidth.value = clampPaletteWidth(resizeOrigin.width + (ev.clientX - resizeOrigin.x))
}

function stopResize() {
  if (!resizeOrigin) return
  resizeOrigin = null
  resizing.value = false
  window.removeEventListener('mousemove', onResizeMove)
  window.removeEventListener('mouseup', stopResize)
  document.body.style.userSelect = ''
  document.body.style.cursor = ''
  persistPaletteWidth()
}

function onResizeStart(ev) {
  if (ev.button !== undefined && ev.button !== 0) return
  resizeOrigin = { x: ev.clientX, width: paletteWidth.value }
  resizing.value = true
  window.addEventListener('mousemove', onResizeMove)
  window.addEventListener('mouseup', stopResize)
  document.body.style.userSelect = 'none'
  document.body.style.cursor = 'col-resize'
  ev.preventDefault()
}

function resetPaletteWidth() {
  paletteWidth.value = PALETTE_DEFAULT
  persistPaletteWidth()
}

function onResizeKeydown(ev) {
  if (ev.key === 'ArrowLeft') {
    ev.preventDefault()
    paletteWidth.value = clampPaletteWidth(paletteWidth.value - PALETTE_STEP)
    persistPaletteWidth()
  } else if (ev.key === 'ArrowRight') {
    ev.preventDefault()
    paletteWidth.value = clampPaletteWidth(paletteWidth.value + PALETTE_STEP)
    persistPaletteWidth()
  } else if (ev.key === 'Home') {
    ev.preventDefault()
    resetPaletteWidth()
  }
}

onBeforeUnmount(stopResize)
const isFill = computed(() => props.fill || props.height === 'fill')
const shellStyle = computed(() => (isFill.value ? { height: '100%' } : {}))
const canvasStyle = computed(() => (isFill.value ? { flex: '1 1 auto', height: '100%' } : { height: typeof props.height === 'number' ? `${props.height}px` : String(props.height) }))

/* 数据映射：原始节点/边 → Vue Flow 模型（渲染细节都在 data.raw 里，插槽原样交给页面） */
const flowNodes = computed(() =>
  (props.nodes || []).map((n) => ({
    id: String(n.id),
    type: 'dfc',
    position: { x: Number(n.x) || 0, y: Number(n.y) || 0 },
    sourcePosition: Position.Right,
    targetPosition: Position.Left,
    class: String(n.id) === String(props.selected) ? 'is-selected' : '',
    data: { raw: n, type: n.type || n.kind || 'operator', selected: String(n.id) === String(props.selected) },
  })),
)

/* 旧草稿里可能留着「指向开始」或「从结束引出」的边：不拦保存，但渲染成灰色虚线，可一键清除 */
const INVALID_EDGE_COLOR = '#cbd5e1'
const nodeKinds = computed(() => {
  const map = new Map()
  for (const n of Array.isArray(props.nodes) ? props.nodes : []) {
    map.set(String(n?.id ?? ''), n?.type || n?.kind || '')
  }
  return map
})
/* A16 连接矩阵的实时预览：Vue Flow 在落点前逐个候选调用，resource→非 vtable、
   指向 start、从 end 引出这些未定义边直接拒绝，不再先画出一条假线再弹警告。
   判定与文案都出自 canvasKit.connectProblem，和后端 `_structure_problems` 同矩阵。 */
function isValidConnection(conn) {
  if (!conn) return false
  const from = nodeKinds.value.get(String(conn.source)) || ''
  const to = nodeKinds.value.get(String(conn.target)) || ''
  // 认不出类型的旧数据不在这里拦（与 connectProblem 的宽松口径一致）
  if (!from || !to) return true
  return !connectProblem(from, to, String(conn.source), String(conn.target))
}

const invalidEdgeIds = computed(() =>
  (props.edges || [])
    .filter((e) => {
      const from = nodeKinds.value.get(String(e.from)) || ''
      const to = nodeKinds.value.get(String(e.to)) || ''
      return to === 'start' || from === 'end'
    })
    .map((e, i) => String(e.id || `${e.from}->${e.to}#${i}`)),
)

const flowEdges = computed(() =>
  (props.edges || []).map((e, i) => {
    const id = String(e.id || `${e.from}->${e.to}#${i}`)
    const invalid = invalidEdgeIds.value.includes(id)
    const color = invalid ? INVALID_EDGE_COLOR : EDGE_COLORS[e.kind] || '#94a3b8'
    const selected = id === String(props.selectedEdge)
    return {
      id,
      source: String(e.from),
      target: String(e.to),
      label: invalid ? '无效连线' : e.label || '',
      type: 'smoothstep',
      markerEnd: MarkerType.ArrowClosed,
      class: [selected ? 'is-selected' : '', invalid ? 'is-invalid' : ''].filter(Boolean).join(' '),
      style: {
        stroke: color,
        strokeWidth: selected ? 2.2 : 1.5,
        ...(invalid ? { strokeDasharray: '4 3' } : {}),
      },
      labelBgStyle: { fill: '#ffffff', fillOpacity: 0.92 },
      labelStyle: { fill: invalid ? '#94a3b8' : '#475569', fontSize: '10px' },
      data: { raw: e, invalid },
    }
  }),
)

const wrap = ref(null)
const { fitView, zoomBy: vfZoomBy, screenToFlowCoordinate, getViewport, findNode } = useVueFlow()

function fit() {
  fitView({ padding: 0.18, duration: 200 })
}
const snap8 = (v) => Math.round(Number(v) / 8) * 8
/* 量一下真实渲染高度：字段多的卡片更高，按 8px 向上补齐，保证 120 间距不会被压扁 */
function layoutBox(n) {
  const h = Number(findNode(String(n.id))?.dimensions?.height) || Number(n.h) || 92
  return { ...n, w: 240, h: Math.max(48, Math.ceil(h / 8) * 8) }
}
/* 一键美化：按依赖分层重排，位置对齐到 8px 网格后交给父级落 dirty */
function beautify() {
  const list = Array.isArray(props.nodes) ? props.nodes : []
  if (!list.length) {
    ElMessage.info('画布还没有节点')
    return
  }
  const edges = (Array.isArray(props.edges) ? props.edges : []).map((e) => ({ from: e.from ?? e.source, to: e.to ?? e.target }))
  const boxes = list.map(layoutBox)
  const { positions } = autoLayout(boxes, edges, {
    colGap: 280,
    rowGap: 120,
    nodeW: 240,
    padX: 0,
    padY: 0,
    sortBy: 'y',
    align: 'left',
  })
  // 先把目标坐标定下来并吸附 8px，再逐个 emit：ModelDetail 会合并成一步撤销
  const target = {}
  for (const box of boxes) {
    const p = positions[String(box.id)]
    if (!p) continue
    target[String(box.id)] = { x: snap8(p.x), y: snap8(p.y) }
  }
  for (const n of list) {
    const p = target[String(n.id)]
    if (!p) continue
    emit('move', { id: String(n.id), x: p.x, y: p.y })
  }
  nextTick(() => setTimeout(() => {
    // 无缩放下限：必须让所有节点（含最右列）完整落在视口内，宁可字小也不裁剪
    fitView({ padding: 0.15, duration: 300 })
  }, 80))
}
function zoomBy(delta) {
  vfZoomBy(delta)
}

/* 首次拿到节点 / 整体换成另一张图时自动适配视口；同图内增删节点不打断用户视角 */
let lastSig = ''
watch(
  () => (props.nodes || []).map((n) => String(n.id)).join('|'),
  (sig) => {
    if (!sig) {
      lastSig = ''
      return
    }
    const prev = lastSig ? lastSig.split('|') : []
    const now = sig.split('|')
    const sameFamily = prev.length > 0 && now.some((id) => prev.includes(id))
    if (!prev.length || !sameFamily) {
      nextTick(() => setTimeout(() => fit(), 60))
    }
    lastSig = sig
  },
  { immediate: true },
)

function onNodeClick({ node }) {
  emit('select', String(node.id))
}
function onEdgeClick({ edge }) {
  emit('select-edge', String(edge.id))
}
function onPaneClick() {
  if (props.selected) emit('select', '')
  if (props.selectedEdge) emit('select-edge', '')
}

/* 兜底：Vue Flow 的 pane-click 在部分容器（外层留白、缩放层）上不会触发，
 * 这里按点击落点判断——只要没落在节点/连线/控件上，就当作点了空白，清空选中。
 * 与 onPaneClick 重复触发无害（同一个空 id 连发两次）。 */
function onCanvasClick(event) {
  const target = event.target
  if (!(target instanceof Element)) return
  if (target.closest('.vue-flow__node, .vue-flow__edge, .vue-flow__minimap, .vue-flow__controls, .vue-flow__panel')) return
  if (props.selected) emit('select', '')
  if (props.selectedEdge) emit('select-edge', '')
}

function snapPosition(x, y) {
  if (props.snap === false) return { x, y }
  const step = props.snap === true ? 10 : Number(props.snap) || 10
  return { x: Math.round(x / step) * step, y: Math.round(y / step) * step }
}

function onNodeDragStop({ node }) {
  const p = snapPosition(node.position.x, node.position.y)
  emit('move', { id: String(node.id), x: p.x, y: p.y })
}

function onConnect({ source, target }) {
  if (!editEnabled.value || !source || !target) return
  emit('connect', { from: String(source), to: String(target) })
}

function dropInvalidEdges() {
  const ids = [...invalidEdgeIds.value]
  for (const id of ids) emit('disconnect', id)
  if (ids.includes(String(props.selectedEdge))) emit('select-edge', '')
}

function dropSelectedEdge() {
  if (!props.selectedEdge) return
  emit('disconnect', String(props.selectedEdge))
  emit('select-edge', '')
}

/* 左侧节点树：点击放到视口中央；拖拽按落点投放 */
let paletteDrag = null
function onPaletteDragStart(item) {
  paletteDrag = item || null
}
function onPaletteDragEnd() {
  paletteDrag = null
}

function rectCenterWorld() {
  const el = wrap.value
  if (!el) return { x: 0, y: 0 }
  const r = el.getBoundingClientRect()
  return screenToFlowCoordinate({ x: r.left + r.width / 2, y: r.top + r.height / 2 })
}

function emitAdd(item, x, y) {
  const type = String(item?.type || 'operator')
  const before = new Set((props.nodes || []).map((n) => String(n.id)))
  emit('add-node', {
    type,
    title: String(item?.label || item?.title || '新节点'),
    x: Math.round(x),
    y: Math.round(y),
    spec: item?.spec ?? {},
  })
  selectNewNode(before)
}

function selectNewNode(before) {
  let tries = 0
  const pick = () => {
    const fresh = (props.nodes || []).find((n) => !before.has(String(n.id)))
    if (fresh) {
      if (String(props.selected) !== String(fresh.id)) emit('select', fresh.id)
      return
    }
    if (tries++ < 16) setTimeout(pick, 50)
  }
  nextTick(pick)
}

function addFromPalette(item) {
  const it = item || paletteGroups.value?.[0]?.items?.[0] || { type: 'operator', label: '新节点' }
  const p = rectCenterWorld()
  emitAdd(it, p.x, p.y)
}

function onDragOver() {
  /* 允许投放，实际处理在 drop */
}

function onDrop(ev) {
  if (!editEnabled.value) return
  let item = paletteDrag
  if (!item) {
    try {
      const raw = ev.dataTransfer?.getData('application/x-dfc-node') || ev.dataTransfer?.getData('text/plain')
      if (raw) item = JSON.parse(raw)
    } catch {
      item = null
    }
  }
  if (!item) return
  const p = screenToFlowCoordinate({ x: ev.clientX, y: ev.clientY })
  emitAdd(item, p.x, p.y)
}

defineExpose({ fit, zoomBy, getViewport })
</script>

<style scoped>
.gc-shell {
  display: flex;
  /* 作为 .wb-canvas 的 flex 子项时不能按内容收缩：左侧面板固定 208px，
     收缩后画布区宽度变 0、Vue Flow 画布整块空白。 */
  flex: 1 1 auto;
  width: 100%;
  min-width: 0;
  min-height: 0;
  background: #f8fafc;
  border: 1px solid var(--dfc-line);
  border-radius: 10px;
  overflow: hidden;
}
.gc-shell.is-fill {
  height: 100%;
  border: 0;
  border-radius: 0;
}
.palette-wrap {
  /* 宽度由内联 style 控制（可拖拽），这里不再写死；
     高度必须由 .gc-shell 的拉伸约束（flex 列 + min-height:0），否则面板会随内容长高、
     .pa-body 的 overflow:auto 失效，展开分组后既看不到也滚不动。 */
  flex: 0 0 auto;
  display: flex;
  flex-direction: column;
  min-height: 0;
  background: #fff;
  overflow: hidden;
  transition: width 0.18s ease, flex-basis 0.18s ease;
}
.palette-wrap.is-collapsed {
  width: 40px;
  flex: 0 0 40px;
}
.gc-shell.is-resizing .palette-wrap {
  transition: none;
}
.gc-splitter {
  position: relative;
  flex: 0 0 5px;
  width: 5px;
  align-self: stretch;
  border: 0;
  border-right: 1px solid var(--dfc-line);
  background: #fff;
  cursor: col-resize;
  touch-action: none;
}
.gc-splitter::after {
  content: '';
  position: absolute;
  left: 1px;
  top: 50%;
  width: 2px;
  height: 28px;
  margin-top: -14px;
  border-radius: 2px;
  background: #cbd5e1;
  transition: height 0.15s ease, margin-top 0.15s ease, background 0.15s ease;
}
.gc-splitter:hover::after,
.gc-splitter:focus-visible::after,
.gc-splitter.is-active::after {
  height: 44px;
  margin-top: -22px;
  background: #2563eb;
}
.gc-splitter:focus-visible {
  outline: none;
}
.gc-flow {
  position: relative;
  flex: 1 1 auto;
  min-width: 0;
  min-height: 260px;
}
.gc-flow :deep(.vue-flow__node) {
  border: 0;
  padding: 0;
  background: transparent;
  border-radius: 8px;
}
.dfc-node {
  /* 容器只负责挂 Handle 与选中环；卡片外观（类型色头部）在 ModelNodeCard 里 */
  position: relative;
  min-width: 0;
  max-width: none;
  background: transparent;
  border: 0;
  border-radius: 9px;
  cursor: grab;
  transition: box-shadow 0.15s ease;
}
.dfc-node:hover {
  box-shadow: 0 0 0 1px rgba(37, 99, 235, 0.3);
}
.dfc-node.is-selected {
  box-shadow: 0 0 0 2px rgba(37, 99, 235, 0.55);
}
.dfc-node-fallback {
  padding: 8px 10px;
}
.dfc-node-type {
  font-size: 10px;
  text-transform: uppercase;
  letter-spacing: 0.04em;
  color: var(--dfc-text-3);
}
.dfc-node-title {
  font-size: 13px;
  font-weight: 600;
  color: var(--dfc-text);
}
.gc-flow :deep(.dfc-handle) {
  width: 7px;
  height: 7px;
  background: #93c5fd;
  border: 1px solid #2563eb;
}
.gc-actions {
  position: absolute;
  right: 10px;
  top: 10px;
  z-index: 5;
  display: flex;
  align-items: center;
  gap: 6px;
  padding: 6px 8px;
  background: rgba(255, 255, 255, 0.94);
  border: 1px solid var(--dfc-line);
  border-radius: 8px;
  box-shadow: 0 4px 14px rgba(15, 23, 42, 0.08);
}
/* 无效连线提示条：落在画布左上，不和右侧「已选连线」操作条抢位置 */
.gc-invalid-bar {
  position: absolute;
  left: 10px;
  top: 10px;
  z-index: 5;
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 5px 8px;
  background: rgba(255, 255, 255, 0.94);
  border: 1px solid var(--dfc-line);
  border-radius: 8px;
  box-shadow: 0 4px 14px rgba(15, 23, 42, 0.08);
}
.gc-flow :deep(.vue-flow__edge.is-invalid .vue-flow__edge-path) {
  stroke: #cbd5e1;
  stroke-dasharray: 4 3;
}
.gc-act-hint {
  font-size: 11.5px;
  color: var(--dfc-text-3);
}
.gc-readonly-tip {
  position: absolute;
  left: 10px;
  top: 10px;
  z-index: 4;
  padding: 2px 8px;
  font-size: 11.5px;
  color: var(--dfc-text-3);
  background: rgba(255, 255, 255, 0.85);
  border-radius: 999px;
}
.gc-flow :deep(.vue-flow__edge.selected .vue-flow__edge-path),
.gc-flow :deep(.vue-flow__edge.is-selected .vue-flow__edge-path) {
  stroke: #2563eb;
  stroke-width: 2.4;
}
.gc-flow :deep(.vue-flow__minimap) {
  border: 1px solid var(--dfc-line);
  border-radius: 8px;
  background: #fff;
}
.gc-flow :deep(.vue-flow__controls) {
  border: 1px solid var(--dfc-line);
  border-radius: 8px;
  overflow: hidden;
  box-shadow: 0 2px 8px rgba(15, 23, 42, 0.08);
}
.gc-flow :deep(.gc-beautify) {
  display: flex;
  align-items: center;
  justify-content: center;
  width: 26px;
  height: 26px;
  padding: 0;
  border: 0;
  border-top: 1px solid var(--dfc-line);
  background: #fff;
  color: #334155;
  cursor: pointer;
}
.gc-flow :deep(.gc-beautify:hover) {
  background: #f1f5f9;
}
.gc-flow :deep(.gc-beautify svg) {
  stroke: currentColor;
}
</style>
