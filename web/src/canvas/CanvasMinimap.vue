<template>
  <div
    ref="el"
    class="mini"
    :class="{ 'is-readonly': readonly }"
    :style="{ width: width + 'px', height: height + 'px' }"
    @pointerdown.stop.prevent="onDown"
    @contextmenu.prevent.stop
  >
    <svg :width="width" :height="height">
      <g :transform="`translate(${tx} ${ty}) scale(${sc})`">
        <rect
          v-for="n in list"
          :key="n.id"
          :x="n.x"
          :y="n.y"
          :width="n.w"
          :height="n.h"
          :fill="n.color || '#94a3b8'"
          fill-opacity="0.5"
          stroke="none"
          rx="6"
        />
        <rect
          :x="view.x"
          :y="view.y"
          :width="view.w"
          :height="view.h"
          fill="rgba(37,99,235,0.10)"
          stroke="#2563eb"
          :stroke-width="1.4 / sc"
          rx="6"
        />
      </g>
    </svg>
    <span class="mini-tip">拖动可移动视口</span>
  </div>
</template>

<script setup>
/**
 * 画布缩略图（minimap）。
 * 用固定 viewBox + 显式缩放（而不是 preserveAspectRatio）以保证点击坐标可精确换算。
 */
import { computed, onBeforeUnmount, ref } from 'vue'

const props = defineProps({
  // [{ id, x, y, w, h, color }]
  nodes: { type: Array, default: () => [] },
  worldW: { type: Number, default: 860 },
  worldH: { type: Number, default: 520 },
  // 世界坐标原点在缩略图里的位置：无限画布有负坐标时，页面传 bbox.min - padding，
  // 缩略图就把这段负区一起画进来。默认 0 = 原点在左上角（旧的有限画布行为）。
  originX: { type: Number, default: 0 },
  originY: { type: Number, default: 0 },
  // 视口（世界坐标矩形）
  view: { type: Object, default: () => ({ x: 0, y: 0, w: 1, h: 1 }) },
  width: { type: Number, default: 160 },
  height: { type: Number, default: 110 },
  readonly: { type: Boolean, default: false },
})

const emit = defineEmits(['nav'])

const list = computed(() => (Array.isArray(props.nodes) ? props.nodes : []))

const sc = computed(() => {
  const w = Math.max(1, Number(props.worldW) || 1)
  const h = Math.max(1, Number(props.worldH) || 1)
  return Math.min(props.width / w, props.height / h) || 1
})
const ox = computed(() => (props.width - (Number(props.worldW) || 1) * sc.value) / 2)
const oy = computed(() => (props.height - (Number(props.worldH) || 1) * sc.value) / 2)
// 平移量要再减去视窗在世界里的左下原点，负坐标的内容才能落进缩略图
const tx = computed(() => ox.value - (Number(props.originX) || 0) * sc.value)
const ty = computed(() => oy.value - (Number(props.originY) || 0) * sc.value)

const dragging = ref(false)
// 根元素必须挂 ref（F15）：window 上的 pointermove 事件里 currentTarget 是 window，
// 没有 getBoundingClientRect，只能靠 el 兜底换算坐标；原来 el 恒为 null，拖动永远不发 nav
const el = ref(null)

function toWorld(ev) {
  const box = ev.currentTarget?.getBoundingClientRect?.() || el.value?.getBoundingClientRect?.()
  if (!box) return null
  const px = ev.clientX - box.left
  const py = ev.clientY - box.top
  return {
    x: (px - tx.value) / sc.value,
    y: (py - ty.value) / sc.value,
  }
}

function onDown(ev) {
  if (props.readonly) return
  const p = toWorld(ev)
  if (!p) return
  dragging.value = true
  emit('nav', p)
  window.addEventListener('pointermove', onMove)
  window.addEventListener('pointerup', onUp)
  window.addEventListener('pointercancel', onUp)
}

function onMove(ev) {
  if (!dragging.value) return
  const p = toWorld(ev)
  if (p) emit('nav', p)
}

function onUp() {
  dragging.value = false
  window.removeEventListener('pointermove', onMove)
  window.removeEventListener('pointerup', onUp)
  window.removeEventListener('pointercancel', onUp)
}

onBeforeUnmount(onUp)
</script>

<style scoped>
.mini {
  position: absolute;
  right: 12px;
  bottom: 12px;
  background: rgba(255, 255, 255, 0.94);
  border: 1px solid #e2e8f0;
  border-radius: 9px;
  box-shadow: 0 6px 18px rgba(15, 23, 42, 0.1);
  overflow: hidden;
  cursor: pointer;
  z-index: 4;
  backdrop-filter: blur(2px);
}

.mini.is-readonly {
  cursor: default;
}

.mini svg {
  display: block;
}

.mini-tip {
  position: absolute;
  left: 0;
  right: 0;
  bottom: 0;
  padding: 1px 6px 2px;
  font-size: 9px;
  color: #94a3b8;
  text-align: center;
  background: linear-gradient(180deg, rgba(255, 255, 255, 0), rgba(255, 255, 255, 0.9));
  pointer-events: none;
}
</style>