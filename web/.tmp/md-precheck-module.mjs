import { ref, computed } from 'vue'
import { normalizeNodeType, graphProblems } from '../src/canvas/canvasKit.js'

const nodes = ref([])
const edges = ref([])
function setGraph(nextNodes, nextEdges) {
  nodes.value = nextNodes
  edges.value = nextEdges
}

// ── 以下为 ModelDetail.vue 原文切片，未改动 ──
// ── 发布前本地预检 ────────────────────────────────────────────────────────
// 形状判据只有一套：直接复用 canvasKit.graphProblems（与后端 model._structure_problems 同源，
// 文案也一致）。这里只补它不报的三条「缺节点」完整性判定——后端在 publish._canvas_problem 里报，
// 用来提前拦掉「空草稿搭 开始 + 算子 + 输出 → 409 model.not_publishable」。
// 前端既不新增更严的规则，也不放宽：服务端的 model.not_publishable 仍是最终权威。
const PUBLISH_REQUIRED_KINDS = [
  ['start', '开始'],
  ['input', '输入'],
  ['end', '结束'],
]
const publishProblems = computed(() => {
  const list = Array.isArray(nodes.value) ? nodes.value : []
  if (!list.length) return ['画布还是空的：至少要有 开始 → 输入 → 虚拟表 → 算子 → 输出 → 结束']
  const missing = []
  for (const [kind, label] of PUBLISH_REQUIRED_KINDS) {
    const count = list.filter((n) => normalizeNodeType(n?.type) === kind).length
    // 「多于 1 个」由 graphProblems 报（文案与后端一致），这里只报「一个都没有」
    if (count === 0) missing.push(`还缺少${label}节点：开始、输入、结束必须各有一个`)
  }
  return missing.concat(graphProblems(nodes.value, edges.value))
})
// 只用来「把第一个出问题的节点选中」（画布已有的 selected 机制），判据仍在 publishProblems 里
const publishProblemNodeId = computed(() => {
  const list = Array.isArray(nodes.value) ? nodes.value : []
  const kindOf = (n) => normalizeNodeType(n?.type) || 'other'
  const firstOf = new Map()
  for (const n of list) {
    const kind = kindOf(n)
    if (!['start', 'input', 'end'].includes(kind)) continue
    if (firstOf.has(kind)) return String(n?.id ?? '')
    firstOf.set(kind, String(n?.id ?? ''))
  }
  const starts = list.filter((n) => kindOf(n) === 'start')
  const resources = list.filter((n) => kindOf(n) === 'resource')
  if (starts.length === 1 && resources.length) {
    const startId = String(starts[0].id)
    const outCount = edges.value.filter((e) => String(e?.from ?? '') === startId).length
    if (outCount !== 1 + resources.length) return startId
  }
  const vtables = new Set(list.filter((n) => kindOf(n) === 'vtable').map((n) => String(n?.id ?? '')))
  for (const r of resources) {
    const id = String(r?.id ?? '')
    if (edges.value.some((e) => String(e?.from ?? '') === id && !vtables.has(String(e?.to ?? '')))) return id
  }
  return ''
})
export { nodes, edges, setGraph, PUBLISH_REQUIRED_KINDS, publishProblems, publishProblemNodeId }
