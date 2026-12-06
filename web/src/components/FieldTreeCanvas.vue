<script setup>
// 输入结构树画布（纯展示 + 交互外壳）：左→右分层布局、子节点全展开、平移/缩放、点选节点。
// compact=true 时只读且自动适应容器（用于配置面板里的缩略图）。
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { ROOT_KEY, ROOT_NAME, rootView } from '../views/prod/inputTree.js'

const props = defineProps({
  nodes: { type: Array, default: () => [] },
  selectedKey: { type: String, default: '' },
  compact: { type: Boolean, default: false },
  // 带虚拟根 $：结构树在界面上统一从根开始挂（用户 22:45 / lead 22:47 第 3 点）
  withRoot: { type: Boolean, default: false },
})
const emit = defineEmits(['select'])

const NODE_W = 168
const NODE_H = 34
const H_GAP = 64
const V_GAP = 14
const PAD = 16
// 缩略图里的竖向缩进布局：根 $ 一行，第一层字段各一行、缩进 18px（用户 22:58）
const C_TREE_W = 240
const C_ROW_H = 22
const C_ROW_GAP = 2
const C_CHILD_X = 18
const C_BAR_X = 9

const svgEl = ref(null)
const boxEl = ref(null)
const view = ref({ tx: PAD, ty: PAD, scale: 1 })
const rootCollapsed = ref(false)
const dragging = ref(false)
// 首次量到尺寸后才有「当前视图」可言；之后的增删改只保持中心，不重新归位（用户 23:29）
let hasFit = false
let dragFrom = null

const KIND_TEXT = { root: '根', group: '对象', list: '列表', elem: '元素', field: '字段' }

function countKids(node) {
  const kids = Array.isArray(node?.children) ? node.children.filter(Boolean) : []
  return kids.reduce((n, kid) => n + 1 + countKids(kid), 0)
}

// 缩略图布局：一行一个顶层字段，右侧标「N 项」，抽屉里才画完整树。
// 148px 高的缩略图里硬塞十几列会比蚂蚁还小，读不出东西（实测 scale 只有 0.2）。
function shortEdge(from, to) {
  const x1 = from.x + (from.w || NODE_W) / 2
  const y1 = from.y + (from.h || NODE_H)
  const x2 = to.x + (to.w || NODE_W) / 2
  const y2 = to.y
  return `M${x1},${y1} C${x1},${y1 + 8} ${x2},${y2 - 8} ${x2},${y2}`
}

// 缩略图布局：根 $（可折叠，默认展开）占第一行，第一层字段逐行缩进挂在下面，
// 位一条竖脊把「$ → 字段」画成父子关系，不再让根和字段分两排站着（用户 22:58）。
// 1:1 画；字段多到超过缩略图高度时按需要缩小（fit 里夹到 0.6 以上）。
function layoutCompact(nodes) {
  const list = Array.isArray(nodes) ? nodes.filter(Boolean) : []
  if (!props.withRoot) return layoutCompactGrid(list)
  const w = C_TREE_W
  // 没有字段时不显示根节点，只给空态（用户 23:57）
  if (!list.length) {
    return {
      boxes: [],
      edges: [],
      width: w + PAD * 2,
      height: C_ROW_H * 2 + 20 + PAD * 2,
      hint: [
        { x: 8, y: 26, text: '尚未定义结构' },
        { x: 8, y: 46, text: '导入数据后自动生成' },
      ],
    }
  }
  const h = C_ROW_H
  const boxes = [
    {
      node: rootView(list),
      uid: ROOT_KEY,
      x: 0,
      y: 0,
      w,
      h,
      tight: true,
      nameX: 20,
      typeLabel: `${list.length} 项`,
      kindLabel: rootCollapsed.value ? '\u25b8' : '\u25be',
      nameLabel: ROOT_NAME,
    },
  ]
  const edges = []
  if (rootCollapsed.value) {
    return { boxes, edges, width: w + PAD * 2, height: h + PAD * 2, hint: null }
  }
  const step = h + C_ROW_GAP
  list.forEach((node, i) => {
    boxes.push({
      node,
      uid: node.key || `c${i}`,
      x: C_CHILD_X,
      y: (i + 1) * step,
      w: w - C_CHILD_X,
      h,
      tight: true,
      kindLabel: '',
      // 叶子字段的「0 项」是噪声，改为显示类型；有子节点的才报「N 项」
      typeLabel: countKids(node) ? `${countKids(node)} 项` : String(node.type || ''),
      nameLabel: node.name || '\u2014',
    })
  })
  const centers = boxes.slice(1).map((b) => b.y + h / 2)
  let d = `M${C_BAR_X},${h} V${centers[centers.length - 1]}`
  centers.forEach((cy) => {
    d += ` M${C_BAR_X},${cy} H${C_CHILD_X}`
  })
  edges.push({ key: `${ROOT_KEY}->*`, d })
  return {
    boxes,
    edges,
    width: w + PAD * 2,
    height: list.length * step + h + PAD * 2,
    hint: null,
  }
}

// 无根时的旧两列小卡片布局（其它调用点仍可能这么用）。
function layoutCompactGrid(list) {
  const w = 132
  const h = 30
  const colStep = w + 12
  const rowStep = h + 10
  const cols = Math.min(2, Math.max(1, list.length))
  const boxes = list.map((node, i) => ({
    node,
    uid: node.key || `g${i}`,
    x: (i % 2) * colStep,
    y: Math.floor(i / 2) * rowStep,
    w,
    h,
    typeLabel: `${countKids(node)} 项`,
    kindLabel: KIND_TEXT[node.kind] || '字段',
    nameLabel: node.name || '\u2014',
  }))
  const rows = Math.ceil(list.length / 2)
  return {
    boxes,
    edges: [],
    width: cols * w + Math.max(0, cols - 1) * 12 + PAD * 2,
    height: Math.max(h, rows * rowStep - 10) + PAD * 2,
    hint: null,
  }
}

function layout(nodes) {
  if (props.compact) return layoutCompact(nodes)
  const plain = Array.isArray(nodes) ? nodes.filter(Boolean) : []
  // 没有字段时不显示根节点，只给空态（用户 23:57）
  if (props.withRoot && !plain.length) {
    return {
      boxes: [],
      edges: [],
      width: NODE_W + PAD * 2,
      height: NODE_H * 2 + PAD * 2,
      hint: [
        { x: 8, y: 24, text: '尚未定义结构' },
        { x: 8, y: 42, text: '导入数据后自动生成' },
      ],
    }
  }
  const boxes = []
  const links = []
  let row = 0
  // 边按「结构里的父子关系」生成：遍历时直接记住父子 box，
  // 不经过 node.key 的 map 反查——字段缺 key 或 key 重复时，反查会把边全都指向同一个节点（用户 00:19 截图：tags/col2/col3 没线、col1 重影）。
  const walk = (node, depth, parentBox) => {
    if (!node) return null
    const kids = Array.isArray(node.children) ? node.children.filter(Boolean) : []
    const box = {
      node,
      uid: node.key || `n${boxes.length}`,
      x: depth * (NODE_W + H_GAP),
      y: 0,
      typeLabel: node.type || 'string',
      kindLabel: KIND_TEXT[node.kind] || '字段',
      nameLabel: (node.name || '—').slice(0, 20),
    }
    boxes.push(box)
    if (parentBox) links.push([parentBox, box])
    if (!kids.length) {
      box.y = row * (NODE_H + V_GAP)
      row += 1
    } else {
      const childYs = kids
        .map((kid) => walk(kid, depth + 1, box))
        .filter(Boolean)
        .map((child) => child.y)
      box.y = childYs.length ? (childYs[0] + childYs[childYs.length - 1]) / 2 : 0
    }
    return box
  }
  const roots = props.withRoot ? [rootView(Array.isArray(nodes) ? nodes.filter(Boolean) : [])] : (Array.isArray(nodes) ? nodes : [])
  roots.forEach((node) => walk(node, 0, null))
  const width = boxes.reduce((max, b) => Math.max(max, b.x + NODE_W), 0) + PAD * 2
  const height = Math.max(NODE_H, (row - 1) * (NODE_H + V_GAP) + NODE_H) + PAD * 2
  // 边按「父子 box 对」去重（重开抽屉/重复 walk 时同一条父子边只画一次）
  const edgeMap = new Map()
  const order = new Map(boxes.map((b, i) => [b, i]))
  links.forEach(([from, to]) => {
    const key = `${order.get(from)}->${order.get(to)}`
    if (edgeMap.has(key)) return
    edgeMap.set(key, {
      d: `M${from.x + NODE_W},${from.y + NODE_H / 2} C${from.x + NODE_W + H_GAP / 2},${from.y + NODE_H / 2} ${to.x - H_GAP / 2},${to.y + NODE_H / 2} ${to.x},${to.y + NODE_H / 2}`,
      // 端点 uid 只用于自检（每个非根节点必须恰好有一条入射边），不参与绘制
      from: from.uid,
      to: to.uid,
    })
  })
  const edges = [...edgeMap].map(([key, v]) => ({ key, d: v.d, from: v.from, to: v.to }))
  return { boxes, edges, width, height }
}

const scene = computed(() => layout(props.nodes))
const hintLines = computed(() => {
  const hint = scene.value.hint
  if (!hint) return []
  return Array.isArray(hint) ? hint : [hint]
})
// 带根时画布永远不为空：根 `$` 自己就是可见节点（用户 22:45 第 3 点）
const isEmpty = computed(() => !props.withRoot && (!props.nodes || props.nodes.length === 0))
// 带根且无字段时不再画根（用户 23:57），空态由 SVG 里的两行提示表达

function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value))
}

function fit() {
  const el = boxEl.value
  if (!el || isEmpty.value) return
  // 抽屉关闭时盒子宽高为 0；此时按 0 算出来的位移会把整棵树推到视野外，重开就像「线少了」。
  // 拿不到真实尺寸就先不动视图，等 @opened / ResizeObserver 再排（用户 23:13 第 2 点）。
  if (el.clientWidth < 40 || el.clientHeight < 40) return
  const availW = Math.max(80, el.clientWidth - 8)
  const availH = Math.max(60, el.clientHeight - 8)
  // 缩略图按 1:1 画（136px 里再缩小就只剩色块了）；抽屉里才允许缩到 0.2 看全貌
  // 缩略图按 1:1 画（136px 里再缩小就只剩色块了）；只有根下字段多到超过缩略图高度时才缩到 0.6 以上。
  const scale = props.compact
    ? clamp(Math.min(1, availW / scene.value.width, availH / scene.value.height), 0.6, 1)
    : clamp(Math.min(availW / scene.value.width, availH / scene.value.height), 0.2, 1.4)
  view.value = {
    tx: (availW - scene.value.width * scale) / 2 + 4,
    ty: (availH - scene.value.height * scale) / 2 + 4,
    scale,
  }
  hasFit = true
}

/**
 * 重排后保持「可视中心的世界坐标」不动（用户 23:29 第 1 点）：
 * 增/删/改/拖节点只换布局，不把用户的缩放与平移打回初始比例。
 */
function refitKeepCenter() {
  const el = boxEl.value
  if (!el || el.clientWidth < 40 || el.clientHeight < 40) return
  const prev = view.value
  if (!Number.isFinite(prev.scale) || prev.scale <= 0) return
  const cx = (el.clientWidth / 2 - prev.tx) / prev.scale
  const cy = (el.clientHeight / 2 - prev.ty) / prev.scale
  view.value = {
    scale: prev.scale,
    tx: el.clientWidth / 2 - cx * prev.scale,
    ty: el.clientHeight / 2 - cy * prev.scale,
  }
}

function zoomAt(px, py, factor) {
  const next = clamp(view.value.scale * factor, 0.25, 2.4)
  const ratio = next / view.value.scale
  view.value = {
    scale: next,
    tx: px - (px - view.value.tx) * ratio,
    ty: py - (py - view.value.ty) * ratio,
  }
}

function onWheel(event) {
  if (props.compact) return
  event.preventDefault()
  const rect = svgEl.value?.getBoundingClientRect()
  if (!rect) return
  zoomAt(event.clientX - rect.left, event.clientY - rect.top, event.deltaY < 0 ? 1.12 : 1 / 1.12)
}

function onPointerDown(event) {
  if (props.compact || event.button !== 0) return
  dragging.value = true
  dragFrom = { x: event.clientX, y: event.clientY, tx: view.value.tx, ty: view.value.ty }
}

function onPointerMove(event) {
  if (!dragging.value || !dragFrom) return
  view.value = {
    ...view.value,
    tx: dragFrom.tx + (event.clientX - dragFrom.x),
    ty: dragFrom.ty + (event.clientY - dragFrom.y),
  }
}

function onPointerUp() {
  dragging.value = false
  dragFrom = null
}

function pick(node, box) {
  if (props.compact) {
    // 缩略图里根 $ 是折叠开关，其它节点只读
    if (box && box.tight && node && node.key === ROOT_KEY) rootCollapsed.value = !rootCollapsed.value
    return
  }
  emit('select', node.key)
}

let observer = null

onMounted(() => {
  fit()
  if (typeof ResizeObserver === 'function' && boxEl.value) {
    observer = new ResizeObserver(() => fit())
    observer.observe(boxEl.value)
  }
})

onBeforeUnmount(() => {
  observer?.disconnect()
  observer = null
})

watch(
  () => props.nodes,
  () => (hasFit ? refitKeepCenter() : fit()),
  { deep: true }
)

watch(
  () => props.compact,
  () => fit()
)

watch(
  () => props.withRoot,
  () => fit()
)

// 缩略图折叠根之后高度变了，走同一套重排（用户 23:13 第 2 点：折叠/重开都 relayout）
watch(rootCollapsed, () => fit())

// 暴露 scene 仅为自动化校验（边数=非根节点数）；不改变组件行为
defineExpose({ fit, scene })
</script>

<template>
  <div ref="boxEl" class="ft-canvas" :class="{ 'is-compact': compact, 'is-dragging': dragging }">
    <div v-if="isEmpty" class="ft-canvas-empty">
      <span>暂无字段结构</span>
    </div>
    <svg
      v-else
      ref="svgEl"
      class="ft-canvas-svg"
      :viewBox="null"
      @wheel="onWheel"
      @pointerdown="onPointerDown"
      @pointermove="onPointerMove"
      @pointerup="onPointerUp"
      @pointerleave="onPointerUp"
    >
      <g :transform="`translate(${view.tx},${view.ty}) scale(${view.scale})`">
        <path v-for="edge in scene.edges" :key="edge.key" class="ft-edge" :d="edge.d" />
        <g
          v-for="box in scene.boxes"
          :key="box.uid"
          class="ft-node"
          :class="[`is-${box.node.kind || 'field'}`, { 'is-selected': box.node.key === selectedKey }]"
          :transform="`translate(${box.x},${box.y})`"
          @click.stop="pick(box.node, box)"
        >
          <rect class="ft-node-body" :width="box.w || NODE_W" :height="box.h || NODE_H" :rx="box.tight ? 6 : 7" />
          <text class="ft-node-kind" x="8" :y="box.tight ? 15 : 13">{{ box.kindLabel }}</text>
          <text class="ft-node-type" :x="(box.w || NODE_W) - 8" :y="box.tight ? 15 : 13" text-anchor="end">{{ box.typeLabel }}</text>
          <text class="ft-node-name" :x="box.nameX || 8" :y="box.tight ? 15 : 27">{{ box.nameLabel }}</text>
          <text
            v-if="box.node.business_name && !box.tight"
            class="ft-node-biz"
            :x="NODE_W - 8"
            y="27"
            text-anchor="end"
          >
            {{ String(box.node.business_name).slice(0, 8) }}
          </text>
        </g>
        <text
          v-for="line in hintLines"
          :key="line.text"
          class="ft-empty-hint"
          :x="line.x"
          :y="line.y"
        >{{ line.text }}</text>
      </g>
    </svg>
    <div v-if="!compact" class="ft-canvas-tip">滚轮缩放 · 拖拽平移 · 点击选中节点</div>
  </div>
</template>
