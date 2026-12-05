import { computed, onMounted, ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import { ElMessage } from 'element-plus'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import GraphCanvas from '@/canvas/GraphCanvas.vue'
// 七类节点闭集与连线规则（与后端 dfc/services/model/model.py 的 NODE_TYPES / _structure_problems 对齐）
import { connectProblem, graphProblems, normalizeNodeType, wouldCreateCycle } from '@/canvas/canvasKit.js'
import { api } from '@/api/client'
import {
  approveModelVersion,
  diffModelHistory,
  getModelHistorySnapshot,
  getPublicationOperation,
  grayscaleModelVersion,
  listModelHistory,
  promoteModelVersion,
  rollbackModelVersion,
} from '@/api/models'
import { arrayOf, errInfo } from '@/utils/prod'
import { useSession } from '@/stores/session'
import { fmtInt, fmtMs, pretty, statusText, statusType } from '@/utils/format'
import { listDatasourceColumns, listDatasourceTables } from '@/api/datasources'

const VERSIONS_PAGE_SIZE = 20
const SAMPLE_MAX_ROWS = 200
const SAMPLE_MAX_BYTES = 256 * 1024

// ── 虚拟 TABLE 引用数据源表结构（可选能力：接口不可用时给可读降级）───────
const OPERATOR_NONE_LABEL = '未分类'

/**
 * GET /operators/categories 的 assignments 摊平成 {op: 分类键}。
 * 契约形状是数组 [{category, items:[{op,kind}]}]；老版本是 map {op: 分类键}，两种都认，
 * 免得两边先后上线时整棵树都掉进「未分类」。
 */
const historySize = 20

export default {
  __name: 'ModelDetail',
  setup(__props, { expose: __expose }) {
  __expose();

const route = useRoute()
const session = useSession()
const id = computed(() => String(route.params.id || ''))
// §9.7 权限坐标：融合模型 / 新建 / 编辑草稿；发布新版本另属独立坐标
const canWrite = computed(() => session.can('model.draft.write', 'maintenance'))
const canPublish = computed(() => session.can('model.publish', 'maintenance'))

const loading = ref(false)
const error = ref(null)
const notice = ref(null)

const model = ref({})
const draftRevision = ref(null)
const nodes = ref([])
const edges = ref([])
const dirty = ref(false)
const selectedId = ref('')
const selectedEdgeId = ref('')
const canvas = ref(null)
const canvasHeight = ref(620)

// 画布上的节点类型：七类闭集，与后端 dfc_model_node.node_type 的 CHECK 一一对应
const NODE_TYPES = [
  { value: 'start', label: '开始' },
  { value: 'input', label: '输入' },
  { value: 'resource', label: '资源' },
  { value: 'vtable', label: '虚拟表' },
  { value: 'operator', label: '算子' },
  { value: 'output', label: '输出' },
  { value: 'end', label: '结束' },
]
function nodeTypeLabel(type) {
  const t = normalizeNodeType(type)
  const hit = NODE_TYPES.find((x) => x.value === t)
  return hit ? hit.label : type || '—'
}

// 参数绑定编辑器的一份可编辑副本：{ name, from_node, output_field }
const bindingRows = ref([])

const saving = ref(false)
const publishing = ref(false)
const publishOpen = ref(false)
const publishNote = ref('')
const publishError = ref(null)

const versions = ref([])
const versionsLoading = ref(false)
const versionsError = ref(null)

const previewLimit = ref(8)
const preview = ref(null)
const previewError = ref(null)
const previewing = ref(false)

// ── 版本历史：抽屉 + 分页（主页面不再把每个版本平铺出来）──────────────────
const versionsDrawerOpen = ref(false)
const versionsPage = ref(1)
const versionsPages = computed(() => Math.max(1, Math.ceil(versions.value.length / VERSIONS_PAGE_SIZE)))
const pagedVersions = computed(() => {
  const start = (versionsPage.value - 1) * VERSIONS_PAGE_SIZE
  return versions.value.slice(start, start + VERSIONS_PAGE_SIZE)
})
watch(versionsPages, (total) => {
  if (versionsPage.value > total) versionsPage.value = total
})

// ── 节点配置面板：几份可编辑副本，真正写回的是节点自己的 spec ──────────────
const startParamDraft = ref('')
const fieldRows = ref([])
const branchPorts = ref([])

const FIELD_TYPES = [
  { value: 'string', label: '文本' },
  { value: 'int', label: '整数' },
  { value: 'float', label: '浮点' },
  { value: 'bool', label: '布尔' },
  { value: 'datetime', label: '时间' },
  { value: 'json', label: '结构化数据' },
  { value: 'any', label: '任意' },
]
const CLEAN_MODES = [
  { value: '', label: '不处理' },
  { value: 'trim', label: '去首尾空格' },
  { value: 'upper', label: '转大写' },
  { value: 'lower', label: '转小写' },
  { value: 'to_number', label: '转数字' },
  { value: 'to_date', label: '转日期' },
  { value: 'drop_empty', label: '空值置空' },
]
const TYPE_HINTS = {
  start: '开始节点是整张图的入口：一个模型只放一个，它的出边 = 1 条主干 + 每个资源节点一条。',
  input: '输入节点是管道入口：只声明第一层结构与一份测试样例，不配数据源、表名或 SQL。主干上只允许一个输入节点。',
  resource:
    '资源节点是旁路：声明引用的资源身份与不可变版本，各接一条边到虚拟表，由虚拟表决定怎么用这些字段。',
  vtable:
    '虚拟表定义一张逻辑表：字段、类型，以及每个字段怎么从上游结果里取值、怎么清洗。输入与资源节点都接到它。',
  operator: '算子节点挂一个已发布的算子，再把算子参数接到上游字段上。',
  output: '输出节点是这张图的终点：它的结构（spec.fields）就是模型最终产出的列。',
  end: '结束节点是整张图的终点：一个模型只放一个，不能再往下连。',
}
function typeHint(type) {
  return TYPE_HINTS[normalizeNodeType(type)] || '这个节点没有额外的配置项。'
}

// ── 输入数据节点的测试样本：只留在浏览器内存里，不写草稿、不进日志 ────────
const sampleRows = ref([])
const sampleColumns = ref([])
const sampleError = ref('')
const dsId = ref('')
const dsOptions = ref([])
const dsLoading = ref(false)
const dsError = ref('')
const dsTable = ref('')
const dsTables = ref([])
const dsTablesLoading = ref(false)
const dsTablesError = ref('')
const dsTablesNotice = ref('')
const dsColumns = ref([])
const dsColumnsLoading = ref(false)
const dsColumnsError = ref('')

// ── 左侧节点选择树：主干（开始 → 输入 → 虚拟表 → 算子 → 输出 → 结束）+ 旁路（资源）──
// 算子分组来自 GET /operators/categories 的中文分类名；分类接口不可用时退化成一组「全部算子」。
// 主干与旁路各自成组，算子按受控分类插在两者之间（算子属于主干）。
const operatorGroups = ref([])
const paletteGroups = computed(() => [
  {
    group: '主干',
    items: [
      { key: 'main_start', label: '开始', type: 'start', hint: '整个模型的入口，一个模型只放一个' },
      { key: 'main_input', label: '输入', type: 'input', hint: '管道入口：声明第一层结构与测试样例，不连数据源；右侧可上传 .json 测试数据' },
      { key: 'main_vtable', label: '虚拟表', type: 'vtable', hint: '定义逻辑表的字段、类型与清洗方式；输入与资源都接到它' },
      { key: 'main_output', label: '输出', type: 'output', hint: '模型的最终产出' },
      { key: 'main_end', label: '结束', type: 'end', hint: '整个模型的终点，一个模型只放一个' },
    ],
  },
  ...operatorGroups.value,
  {
    group: '旁路',
    items: [
      {
        key: 'side_resource',
        label: '资源',
        type: 'resource',
        hint: '声明引用的资源身份与不可变版本，各接一条边到虚拟表',
      },
    ],
  },
])

const selected = computed(() => nodes.value.find((n) => n.id === selectedId.value) || null)
// 面板分支一律走归一化后的类型：旧模型的 source/schema/transform/... 也落到新面板上
const selType = computed(() => normalizeNodeType(selected.value?.type) || '')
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
// 结束节点缺失不自动补，只提示（由人决定终点在哪）
const hasEnd = computed(() => nodes.value.some((n) => normalizeNodeType(n.type) === 'end'))
const previewRows = computed(() =>
  (preview.value?.rows || []).map((r) => {
    const o = {}
    ;(r || []).forEach((v, i) => {
      o[i] = v
    })
    return o
  }),
)

// 上游节点：沿连线反向找，供参数绑定的「来源节点」下拉使用
const upstreamNodes = computed(() => {
  const node = selected.value
  if (!node) return []
  const incoming = {}
  for (const e of edges.value) {
    if (!e || !e.to || !e.from) continue
    if (!incoming[e.to]) incoming[e.to] = []
    incoming[e.to].push(e.from)
  }
  const seen = new Set([node.id])
  const queue = [...(incoming[node.id] || [])]
  const out = []
  while (queue.length) {
    const current = queue.shift()
    if (seen.has(current)) continue
    seen.add(current)
    const hit = nodes.value.find((n) => n.id === current)
    if (hit) out.push(hit)
    queue.push(...(incoming[current] || []))
  }
  return out
})


// 下游节点：沿连线正向找，面板里可直接点选跳过去
const downstreamNodes = computed(() => {
  const node = selected.value
  if (!node) return []
  const outgoing = {}
  for (const e of edges.value) {
    if (!e || !e.to || !e.from) continue
    if (!outgoing[e.from]) outgoing[e.from] = []
    outgoing[e.from].push(e.to)
  }
  const seen = new Set([node.id])
  const queue = [...(outgoing[node.id] || [])]
  const out = []
  while (queue.length) {
    const current = queue.shift()
    if (seen.has(current)) continue
    seen.add(current)
    const hit = nodes.value.find((n) => n.id === current)
    if (hit) out.push(hit)
    queue.push(...(outgoing[current] || []))
  }
  return out
})

function fpText(v) {
  if (!v) return '—'
  return String(v)
}
function cellText(v) {
  if (v === null || v === undefined) return 'NULL'
  if (typeof v === 'object') return JSON.stringify(v)
  return String(v)
}

async function loadAll() {
  loading.value = true
  error.value = null
  notice.value = null
  try {
    const data = await api.get(`/models/${encodeURIComponent(id.value)}`)
    model.value = data && typeof data === 'object' ? data : {}
    draftRevision.value = typeof data?.draft_revision === 'number' ? data.draft_revision : null
    // 老模型可能还是 source/structure/schema/transform/router/sink：读进来就归一化成七类，
    // 这样渲染和保存请求（saveDraft 直接透传 nodes）都不会再出现旧类型名
    nodes.value = Array.isArray(data?.nodes)
      ? data.nodes.map((n) => ({ ...n, type: normalizeNodeType(n?.type) || 'operator' }))
      : []
    edges.value = Array.isArray(data?.edges) ? data.edges.map((e) => ({ ...e })) : []
    dirty.value = false
    if (!nodes.value.some((n) => n.id === selectedId.value)) selectedId.value = nodes.value[0]?.id || ''
    syncBindings()
    syncPanelState()
    const op = currentOp(selected.value)
    if (op) loadOperatorVersions(op)
    else operatorVersions.value = []
    preview.value = null
    previewError.value = null
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    loading.value = false
  }
}

function reload() {
  loadAll()
  loadVersions()
}

function onSelect(nid) {
  selectedId.value = nid || ''
  preview.value = null
  previewError.value = null
}

function onMove({ id: nid, x, y }) {
  const n = nodes.value.find((item) => item.id === nid)
  if (!n) return
  n.x = x
  n.y = y
  dirty.value = true
}

function newId(prefix) {
  return `${prefix}_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 6)}`
}

const NODE_DEFAULT_TITLES = {
  start: '开始',
  input: '输入',
  resource: '资源',
  vtable: '虚拟 TABLE',
  operator: '算子',
  output: '输出',
  end: '结束',
}

// 单点类型：一个模型只允许一个（对齐后端 _structure_problems 的第一条：start/input/end 各至多 1 个）
const SINGLETON_TYPES = { start: '开始', input: '输入', end: '结束' }

// payload 有三种来源：画布自带的「新增节点」（无参数）、空态按钮（传类型字符串）、
// 左侧节点树拖入（传 { type, title, x, y, spec }）。没给坐标就排在现有节点右侧。
function addNode(payload) {
  if (!canWrite.value) return
  let type = 'operator'
  let title = ''
  let spec = {}
  let x = null
  let y = null
  let explicitType = ''
  if (typeof payload === 'string') {
    explicitType = payload
  } else if (payload && typeof payload === 'object') {
    if (typeof payload.type === 'string' && payload.type) explicitType = payload.type
    if (typeof payload.title === 'string' && payload.title) title = payload.title
    if (payload.spec && typeof payload.spec === 'object' && !Array.isArray(payload.spec)) spec = payload.spec
    if (Number.isFinite(payload.x)) x = payload.x
    if (Number.isFinite(payload.y)) y = payload.y
  }
  if (explicitType) {
    const norm = normalizeNodeType(explicitType)
    if (norm) type = norm
    else {
      // 后端节点类型是固定七类，闭集外的一律不落库：提示后按算子放置，别让服务端保存时才报错
      ElMessage.warning(`「${explicitType}」不是可用的节点类型，已经按算子节点放置。`)
    }
  }
  // 开始 / 输入 / 结束是单点类型：已经有了就不再放第二个，省得保存时才被后端拦下
  if (SINGLETON_TYPES[type] && nodes.value.some((n) => normalizeNodeType(n.type) === type)) {
    ElMessage.warning(`「${SINGLETON_TYPES[type]}」节点一个模型只能有一个，用图上已经有的那个就够了`)
    return
  }
  const maxX = nodes.value.reduce((acc, n) => Math.max(acc, (n.x || 0) + (n.w || 190)), 0)
  const nid = newId('n')
  nodes.value.push({
    id: nid,
    type,
    title: title || NODE_DEFAULT_TITLES[type] || '新节点',
    sub: '',
    x: x === null ? (maxX ? maxX + 60 : 40) : x,
    y: y === null ? 80 : y,
    w: 190,
    h: 92,
    spec: { ...spec },
  })
  selectedId.value = nid
  selectedEdgeId.value = ''
  dirty.value = true
  preview.value = null
  previewError.value = null
}

function removeNode(nid) {
  if (!canWrite.value || !nid) return
  const index = nodes.value.findIndex((n) => n.id === nid)
  if (index < 0) return
  nodes.value.splice(index, 1)
  // 节点没了，挂在它身上的线也一起删，免得留下悬空的连边
  edges.value = edges.value.filter((e) => e.from !== nid && e.to !== nid)
  if (selectedId.value === nid) selectedId.value = nodes.value[0]?.id || ''
  if (selectedEdgeId.value && !edges.value.some((e) => e.id === selectedEdgeId.value)) selectedEdgeId.value = ''
  dirty.value = true
  preview.value = null
  previewError.value = null
}

function connectNodes(payload) {
  if (!canWrite.value) return
  const from = payload?.from || ''
  const to = payload?.to || ''
  if (!from || !to || from === to) return
  if (edges.value.some((e) => e.from === from && e.to === to)) {
    ElMessage.warning('这两个节点之间已经有一条线了')
    return
  }
  const fromType = nodes.value.find((n) => n.id === from)?.type
  const toType = nodes.value.find((n) => n.id === to)?.type
  const problem = connectProblem(fromType, toType, from, to)
  if (problem) {
    ElMessage.warning(problem)
    return
  }
  if (wouldCreateCycle(edges.value, from, to)) {
    ElMessage.warning('这条线会让流程绕回去（成环）；模型里不允许回边，请连到下游节点')
    return
  }
  edges.value.push({ id: newId('e'), from, to, label: '' })
  dirty.value = true
}

function disconnectEdge(edgeId) {
  if (!canWrite.value || !edgeId) return
  edges.value = edges.value.filter((e) => e.id !== edgeId)
  if (selectedEdgeId.value === edgeId) selectedEdgeId.value = ''
  dirty.value = true
}

function onSelectEdge(edgeId) {
  selectedEdgeId.value = edgeId || ''
}

function setNodeType(value) {
  const node = selected.value
  if (!canWrite.value || !node) return
  const next = normalizeNodeType(value)
  if (!next) return
  if (SINGLETON_TYPES[next] && nodes.value.some((n) => n.id !== node.id && normalizeNodeType(n.type) === next)) {
    ElMessage.warning(`「${SINGLETON_TYPES[next]}」节点一个模型只能有一个`)
    return
  }
  node.type = next
  // 标题还是默认名（或者还没填）时，跟着类型换一个默认名，免得图上写着旧语义
  if (!node.title || Object.values(NODE_DEFAULT_TITLES).includes(String(node.title))) {
    node.title = NODE_DEFAULT_TITLES[next] || node.title
  }
  syncPanelState()
  dirty.value = true
}

function setNodeTitle(value) {
  const node = selected.value
  if (!canWrite.value || !node) return
  node.title = String(value ?? '')
  dirty.value = true
}

function specOf(node) {
  if (!node) return {}
  if (!node.spec || typeof node.spec !== 'object') node.spec = {}
  return node.spec
}

// 算子选择：从算子库挑一个已发布的算子挂到节点上（D-126）。
// 只列已发布版本——保存草稿与试算都只认已发布的算子版本。
const operatorOptions = ref([])
const operatorVersions = ref([])

function currentOp(node) {
  const spec = node && node.spec ? node.spec : {}
  const ref = spec.operator_ref
  if (ref && typeof ref === 'object' && typeof ref.op === 'string') return ref.op
  return typeof spec.op === 'string' ? spec.op : ''
}

function currentOpVersion(node) {
  const spec = node && node.spec ? node.spec : {}
  const ref = spec.operator_ref
  const raw = ref && typeof ref === 'object' ? ref.version : spec.op_version
  const num = Number(String(raw ?? '').replace(/^v/, ''))
  return Number.isFinite(num) && num > 0 ? num : 0
}

// ── 算子分类 → 画布左侧树的分组（纯函数，便于单独验算）──────────────────────
// #region operator-palette
function flattenOperatorAssignments(taxonomy) {
  const flat = {}
  const raw = taxonomy ? taxonomy.assignments : null
  if (Array.isArray(raw)) {
    for (const group of raw) {
      const key = String(group?.category || '')
      for (const entry of Array.isArray(group?.items) ? group.items : []) {
        if (entry?.op) flat[String(entry.op)] = key
      }
    }
  } else if (raw && typeof raw === 'object') {
    for (const op of Object.keys(raw)) {
      const value = raw[op]
      flat[String(op)] = value === null || value === undefined ? '' : String(value)
    }
  }
  return flat
}

/** 分类键 → 中文标签：空键（服务端给 null）与未知键都落到「未分类」，不回显英文键、也不伪造成「其他」。 */
function operatorCategoryLabel(key, labels) {
  if (!key) return OPERATOR_NONE_LABEL
  return labels[key] || OPERATOR_NONE_LABEL
}

/**
 * 算子列表 → 画布左侧树的分组 [{group, items:[{key,label,type,hint,spec}]}]。
 * 分类键优先取列表项的 category（可能是 null）；缺这个键时按分类树摊平表回退。
 * 分组顺序跟随后端 categories 的顺序，「未分类」排在最后。
 */
function groupOperatorPalette(rows, taxonomy) {
  const labels = {}
  const order = []
  for (const c of Array.isArray(taxonomy?.categories) ? taxonomy.categories : []) {
    if (!c || c.key === undefined || c.key === null) continue
    const key = String(c.key)
    labels[key] = String(c.label || key)
    order.push(key)
  }
  const assignments = flattenOperatorAssignments(taxonomy)
  const buckets = new Map()
  for (const row of Array.isArray(rows) ? rows : []) {
    const op = String(row?.op || '')
    if (!op) continue
    let categoryKey = ''
    if (row.category !== undefined) categoryKey = row.category === null ? '' : String(row.category)
    else categoryKey = assignments[op] || ''
    if (!buckets.has(categoryKey)) buckets.set(categoryKey, [])
    const version = Number(String(row.version ?? '').replace(/^v/, ''))
    buckets.get(categoryKey).push({
      key: `op_${op}`,
      label: String(row.name || op),
      type: 'operator',
      hint: `算子 · ${String(row.rows_effect || 'value')}`,
      spec: { operator_ref: { op, version: Number.isFinite(version) && version > 0 ? version : 1 } },
    })
  }
  // 分类接口不可用（没有任何受控分类）时，整组退化成一组「全部算子」
  if (!order.length) {
    const all = []
    buckets.forEach((items) => all.push(...items))
    return all.length ? [{ group: '全部算子', items: all }] : []
  }
  const sequence = order.slice()
  buckets.forEach((items, key) => {
    if (!sequence.includes(key)) sequence.push(key)
  })
  // 同一个中文标签只出一个组（未知分类键与 null 并进「未分类」）
  const byLabel = new Map()
  for (const key of sequence) {
    const items = buckets.get(key)
    if (!items || !items.length) continue
    const label = operatorCategoryLabel(key, labels)
    if (!byLabel.has(label)) byLabel.set(label, { group: label, items: [] })
    byLabel.get(label).items.push(...items)
  }
  return Array.from(byLabel.values())
}
// #endregion

async function loadOperators() {
  if (!canWrite.value) return
  try {
    const rows = arrayOf(await api.get('/operators')).filter((row) => String(row?.op || ''))
    operatorOptions.value = rows.map((row) => ({
      value: String(row.op),
      label: String(row.name || row.op),
    }))
    // 分类中文名与「op → 分类键」都来自 GET /operators/categories，
    // 但分组的第一来源是列表项自己的 category（契约 9 键之一）；分类接口不可用时整组退化成
    // 一组「全部算子」，不影响拖拽。形状差异与回退规则都收在 groupOperatorPalette 里。
    let taxonomy = null
    try {
      taxonomy = await api.get('/operators/categories')
    } catch (e) {
      taxonomy = null
    }
    operatorGroups.value = groupOperatorPalette(rows, taxonomy)
  } catch (e) {
    operatorOptions.value = []
    operatorGroups.value = []
  }
}

async function loadOperatorVersions(op) {
  operatorVersions.value = []
  if (!op) return []
  try {
    const detail = await api.get(`/operators/${encodeURIComponent(op)}`)
    const rows = Array.isArray(detail?.versions) ? detail.versions : []
    operatorVersions.value = rows
      .filter((row) => row?.status === 'published')
      .map((row) => {
        const num = Number(String(row.version ?? '').replace(/^v/, ''))
        return { value: Number.isFinite(num) ? num : 0, label: String(row.version ?? '') }
      })
      .filter((row) => row.value > 0)
  } catch (e) {
    operatorVersions.value = []
  }
  return operatorVersions.value
}

async function setNodeOperator(op) {
  const node = selected.value
  if (!canWrite.value || !node) return
  const spec = specOf(node)
  const value = String(op || '')
  if (!value) {
    delete spec.operator_ref
    delete spec.op
    delete spec.op_version
    operatorVersions.value = []
    dirty.value = true
    preview.value = null
    previewError.value = null
    return
  }
  const list = await loadOperatorVersions(value)
  const latest = list.reduce((acc, row) => Math.max(acc, row.value), 0)
  spec.operator_ref = { op: value, version: latest || 1 }
  delete spec.op
  delete spec.op_version
  dirty.value = true
  preview.value = null
  previewError.value = null
  syncBindings()
}

function setNodeOperatorVersion(version) {
  const node = selected.value
  if (!canWrite.value || !node) return
  const num = Number(version)
  if (!Number.isFinite(num) || num <= 0) return
  const op = currentOp(node)
  if (!op) return
  const spec = specOf(node)
  spec.operator_ref = { op, version: num }
  delete spec.op
  delete spec.op_version
  dirty.value = true
  preview.value = null
  previewError.value = null
}

// 把当前节点的参数绑定展开成可编辑的行
function syncBindings() {
  const node = selected.value
  const bindings = node?.spec && typeof node.spec.param_bindings === 'object' ? node.spec.param_bindings : null
  if (!bindings) {
    bindingRows.value = []
    return
  }
  bindingRows.value = Object.keys(bindings).map((name) => {
    const b = bindings[name] && typeof bindings[name] === 'object' ? bindings[name] : {}
    return {
      name,
      from_node: String(b.from_node || ''),
      output_field: String(b.output_field || ''),
    }
  })
}

// 编辑行回写成参数绑定；参数名为空的行丢弃
function applyBindings() {
  const node = selected.value
  if (!canWrite.value || !node) return
  const spec = specOf(node)
  const next = {}
  for (const row of bindingRows.value) {
    const name = String(row.name || '').trim()
    if (!name) continue
    next[name] = {
      from_node: String(row.from_node || ''),
      output_field: String(row.output_field || ''),
    }
  }
  if (Object.keys(next).length) spec.param_bindings = next
  else delete spec.param_bindings
  dirty.value = true
}

function addBinding() {
  if (!canWrite.value) return
  bindingRows.value.push({ name: '', from_node: '', output_field: '' })
}

function removeBinding(index) {
  if (!canWrite.value) return
  bindingRows.value.splice(index, 1)
  applyBindings()
}

watch(selectedId, () => {
  syncBindings()
  syncPanelState()
  const op = currentOp(selected.value)
  if (op) loadOperatorVersions(op)
  else operatorVersions.value = []
})

async function saveDraft() {
  saving.value = true
  error.value = null
  notice.value = null
  try {
    const payload = {
      expected_draft_revision: draftRevision.value,
      nodes: nodes.value,
      edges: edges.value,
    }
    const data = await api.put(`/models/${encodeURIComponent(id.value)}`, payload)
    if (typeof data?.draft_revision === 'number') draftRevision.value = data.draft_revision
    if (data && typeof data === 'object') model.value = { ...model.value, ...data, nodes: undefined, edges: undefined }
    dirty.value = false
    ElMessage.success(`草稿已保存，当前版本号 ${draftRevision.value}`)
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    saving.value = false
  }
}

// 发布入口：先在本地预检；不过就把第一个问题节点选中、让画布上方的清单说话，
// 不打开对话框、不发请求（服务端仍会再校验一次）。
function openPublish() {
  const problems = publishProblems.value
  if (problems.length) {
    const bad = publishProblemNodeId.value
    if (bad) selectedId.value = bad
    publishError.value = null
    ElMessage.warning(`画布结构还不满足发布条件（${problems.length} 处），先按画布上方的清单改好再发布`)
    return
  }
  publishError.value = null
  publishOpen.value = true
}

async function doPublish() {
  // 二次预检：对话框打开期间画布可能被改过
  const problems = publishProblems.value
  if (problems.length) {
    const bad = publishProblemNodeId.value
    if (bad) selectedId.value = bad
    publishOpen.value = false
    ElMessage.warning(`画布结构还不满足发布条件（${problems.length} 处），先按画布上方的清单改好再发布`)
    return
  }
  publishing.value = true
  publishError.value = null
  try {
    const res = await api.action(`/models/${encodeURIComponent(id.value)}/publish`, {
      expected_draft_revision: draftRevision.value,
      note: publishNote.value.trim() || undefined,
    })
    publishOpen.value = false
    publishNote.value = ''
    ElMessage.success(res?.message || `已受理构建 ${res?.version || ''}`)
    notice.value = {
      message: `已受理构建：版本 ${res?.version || '—'}。构建结果稍后在版本历史里更新。`,
    }
    loadVersions()
  } catch (e) {
    publishError.value = errInfo(e)
  } finally {
    publishing.value = false
  }
}

async function loadVersions() {
  versionsLoading.value = true
  versionsError.value = null
  try {
    versions.value = arrayOf(await api.get(`/models/${encodeURIComponent(id.value)}/versions`))
  } catch (e) {
    versionsError.value = errInfo(e)
    versions.value = []
  } finally {
    versionsLoading.value = false
  }
}

// ── 发布门禁：构建完成只是「构建完成」，真正上线要依次过 灰度受理 → 人工确认 → 切线上指针 ──
const PHASE_TEXT = {
  building: '构建中',
  awaiting_grayscale: '待受理灰度',
  grayscale: '灰度中',
  awaiting_confirmation: '待人工确认',
  ready: '待上线',
  completed: '已上线',
  failed: '未通过',
  unknown: '待对账',
}

function phaseText(p) {
  if (!p) return '—'
  return PHASE_TEXT[p] || '状态待确认'
}

function snapshotKindText(kind) {
  if (kind === 'build_snapshot') return '构建快照'
  if (kind === 'published') return '发布快照'
  return '—'
}

function changeText(c) {
  if (c === 'added') return '新增'
  if (c === 'removed') return '删除'
  if (c === 'changed') return '变更'
  return '—'
}

function shortId(v) {
  if (!v) return '—'
  if (typeof v === 'object') return shortId(v.snapshot_id || v.id || v.version || '')
  const s = String(v)
  return s.length > 12 ? `${s.slice(0, 12)}…` : s
}

// 客户可见文案：只说「为什么 + 怎么办」，不出现错误码、字段名与状态机英文值
function gateErrorHint(err, fallback) {
  const code = err?.err || ''
  if (code === 'model.version_conflict') return '期间有人改过，请复核后重试。'
  if (code === 'publication.gate_not_ready') {
    return '这一步的前置条件还没满足：灰度没受理、确认的人不是另一个账号，或期间进度被人改过。按上面的清单补齐后再试；清单都通过仍失败，点「重新读取进度」后再操作。'
  }
  if (code === 'publication.not_reconcilable') {
    return '这次发布正在等对账，暂时不能继续推进。请联系发布管理员处理后再来。'
  }
  if (code === 'model.restore_unavailable') {
    return '这个版本没有可恢复的冻结快照，换一个有快照的版本再回滚。'
  }
  return fallback
}

const releaseOpen = ref(false)
const releaseRow = ref(null)
const releaseOp = ref(null)
const releaseLoading = ref(false)
const releaseBusy = ref(false)
const releaseError = ref(null)
const grayscaleLimit = ref(1)
const approveNote = ref('')

const releasePhase = computed(() => String(releaseOp.value?.phase || ''))
const needGrayscale = computed(
  () => releasePhase.value === 'building' || releasePhase.value === 'awaiting_grayscale',
)
const needApprove = computed(
  () => releasePhase.value === 'grayscale' || releasePhase.value === 'awaiting_confirmation',
)
const needPromote = computed(() => releasePhase.value === 'ready')
const phaseHint = computed(() => {
  const p = releasePhase.value
  if (p === 'completed') return '这个版本已经上线，线上指针就指向它。'
  if (p === 'failed') return '这次发布没有通过，不能在这条进度上继续上线；请重新发布一个版本。'
  if (p === 'unknown') return '这次发布的进度对不上，需要先对账；请联系发布管理员处理后再来。'
  if (p === 'building') return '构建还没结束，等构建完成后再受理灰度。'
  return '当前阶段没有可执行的下一步，点「重新读取进度」看最新进度。'
})
const releaseErrorHint = computed(() => {
  if (releaseError.value?.err === 'local.no_operation') {
    return '这个版本没有可跟进的发布记录（也许是更早的构建）。换一个发布过的版本，或在版本列表点「刷新版本」后再试。'
  }
  return gateErrorHint(
    releaseError.value,
    '这一步没有生效。请点「重新读取进度」确认当前阶段后重试；仍失败请联系管理员。',
  )
})

async function loadRelease() {
  const row = releaseRow.value
  releaseError.value = null
  releaseOp.value = null
  if (!row) return
  if (!row.operation_id) {
    releaseError.value = { err: 'local.no_operation', message: '这个版本没有可跟进的发布记录。' }
    return
  }
  releaseLoading.value = true
  try {
    releaseOp.value = await getPublicationOperation(row.operation_id)
  } catch (e) {
    releaseError.value = errInfo(e)
  } finally {
    releaseLoading.value = false
  }
}

async function openRelease(row) {
  releaseRow.value = row || null
  grayscaleLimit.value = 1
  approveNote.value = ''
  releaseOpen.value = true
  await loadRelease()
}

async function doGrayscale() {
  const row = releaseRow.value
  const op = releaseOp.value
  if (!row || !op) return
  releaseBusy.value = true
  releaseError.value = null
  try {
    await grayscaleModelVersion(id.value, row.version, {
      operation_id: op.operation_id || row.operation_id,
      expected_state_revision: op.state_revision,
      block_limit: grayscaleLimit.value,
    })
    ElMessage.success('已受理灰度，发布进入灰度阶段')
    await loadRelease()
    loadVersions()
  } catch (e) {
    releaseError.value = errInfo(e)
  } finally {
    releaseBusy.value = false
  }
}

async function doApprove(decision) {
  const row = releaseRow.value
  const op = releaseOp.value
  if (!row || !op) return
  releaseBusy.value = true
  releaseError.value = null
  try {
    await approveModelVersion(id.value, row.version, {
      operation_id: op.operation_id || row.operation_id,
      expected_state_revision: op.state_revision,
      decision,
      note: approveNote.value.trim() || undefined,
    })
    approveNote.value = ''
    ElMessage.success(decision === 'approve' ? '已确认，这个版本可以上线了' : '已驳回这次发布')
    await loadRelease()
    loadVersions()
  } catch (e) {
    releaseError.value = errInfo(e)
  } finally {
    releaseBusy.value = false
  }
}

async function doPromote() {
  const row = releaseRow.value
  const op = releaseOp.value
  if (!row || !op) return
  releaseBusy.value = true
  releaseError.value = null
  try {
    const res = await promoteModelVersion(id.value, row.version, {
      operation_id: op.operation_id || row.operation_id,
      expected_state_revision: op.state_revision,
    })
    releaseOpen.value = false
    ElMessage.success(`已上线：线上版本切到 ${res?.current_version || row.version}`)
    await loadAll()
    loadVersions()
  } catch (e) {
    releaseError.value = errInfo(e)
  } finally {
    releaseBusy.value = false
  }
}

// ── 回滚：把历史版本的冻结快照恢复成一份新草稿，不动线上指针 ──
const rollbackOpen = ref(false)
const rollbackRow = ref(null)
const rollbackReason = ref('')
const rollbackBusy = ref(false)
const rollbackError = ref(null)
const rollbackErrorHint = computed(() =>
  gateErrorHint(
    rollbackError.value,
    '回滚没有生效。请确认原因已填写、期间没有别人改过草稿；仍失败请联系管理员。',
  ),
)

function openRollback(row) {
  rollbackRow.value = row || null
  rollbackReason.value = ''
  rollbackError.value = null
  rollbackOpen.value = true
}

async function doRollback() {
  const row = rollbackRow.value
  if (!row) return
  rollbackError.value = null
  if (!rollbackReason.value.trim()) {
    rollbackError.value = { message: '请先写清回滚原因，这条原因会记进操作记录。' }
    return
  }
  if (!row.operation_id) {
    rollbackError.value = { message: '这个版本没有可跟进的发布记录，暂时不能回滚到它。' }
    return
  }
  rollbackBusy.value = true
  try {
    const op = await getPublicationOperation(row.operation_id)
    const res = await rollbackModelVersion(id.value, row.version, {
      operation_id: row.operation_id,
      expected_state_revision: op?.state_revision,
      expected_draft_revision: draftRevision.value,
      target_version: row.version,
      reason: rollbackReason.value.trim(),
    })
    rollbackOpen.value = false
    ElMessage.success(
      `已回滚：草稿恢复为第 ${res?.new_draft_revision ?? '—'} 版；重新发布并上线后才会替换线上版本`,
    )
    await loadAll()
    loadVersions()
  } catch (e) {
    rollbackError.value = errInfo(e)
  } finally {
    rollbackBusy.value = false
  }
}

// ── 快照历史：构建成功冻结的构建快照 + 真正上线过的发布快照，可看详情、可两份对比 ──
const historyOpen = ref(false)
const historyRows = ref([])
const historyTotal = ref(0)
const historyPage = ref(1)
const historyLoading = ref(false)
const historyError = ref(null)
const historyPicked = ref([])
const historyTable = ref(null)
const diffResult = ref(null)
const snapshotDetail = ref(null)

const historyPages = computed(() => Math.max(1, Math.ceil((historyTotal.value || 0) / historySize)))

async function loadHistory(page = 1) {
  historyLoading.value = true
  historyError.value = null
  try {
    const data = await listModelHistory(id.value, { page, size: historySize })
    const items = Array.isArray(data?.items) ? data.items : []
    historyRows.value = items
    historyTotal.value = typeof data?.total === 'number' ? data.total : items.length
    historyPage.value = page
    historyPicked.value = []
    diffResult.value = null
  } catch (e) {
    historyError.value = errInfo(e)
    historyRows.value = []
    historyTotal.value = 0
  } finally {
    historyLoading.value = false
  }
}

function openHistory() {
  historyOpen.value = true
  historyPicked.value = []
  diffResult.value = null
  snapshotDetail.value = null
  loadHistory(1)
}

function onHistorySelect(rows) {
  historyPicked.value = Array.isArray(rows) ? rows : []
}

function openDiff(row) {
  if (!row) return
  const table = historyTable.value
  const picked = historyPicked.value
  const already = picked.some((r) => r.snapshot_id === row.snapshot_id)
  if (already) {
    table?.toggleRowSelection(row, false)
    return
  }
  if (picked.length >= 2) {
    picked.forEach((r) => table?.toggleRowSelection(r, false))
    historyPicked.value = []
  }
  table?.toggleRowSelection(row, true)
  if (!historyPicked.value.some((r) => r.snapshot_id === row.snapshot_id)) {
    historyPicked.value = [...historyPicked.value, row]
  }
}

async function comparePicked() {
  if (historyPicked.value.length !== 2) return
  const ordered = [...historyPicked.value].sort((a, b) =>
    String(a.created_at || '').localeCompare(String(b.created_at || '')),
  )
  const [from, to] = ordered
  historyLoading.value = true
  historyError.value = null
  try {
    diffResult.value = await diffModelHistory(id.value, from.snapshot_id, to.snapshot_id)
  } catch (e) {
    historyError.value = errInfo(e)
    diffResult.value = null
  } finally {
    historyLoading.value = false
  }
}

async function showSnapshot(row) {
  if (!row) return
  historyLoading.value = true
  historyError.value = null
  try {
    snapshotDetail.value = await getModelHistorySnapshot(id.value, row.snapshot_id)
  } catch (e) {
    historyError.value = errInfo(e)
    snapshotDetail.value = null
  } finally {
    historyLoading.value = false
  }
}

async function runPreview() {
  if (!selected.value) return
  previewing.value = true
  previewError.value = null
  preview.value = null
  try {
    const body = {
      node_id: selected.value.id,
      limit: previewLimit.value,
    }
    // 上传的测试数据只在这一次请求里带过去：不写草稿、不进日志。
    // 后端字段名是 sample_rows（对象数组），上限 200 行 / 约 256KB，超出会直接被拒。
    if (sampleRows.value.length) body.sample_rows = sampleRows.value
    preview.value = await api.post(`/models/${encodeURIComponent(id.value)}/preview`, body)
  } catch (e) {
    previewError.value = errInfo(e)
  } finally {
    previewing.value = false
  }
}


// ── 右侧面板：按节点类型把 spec 读进可编辑副本 ────────────────────────────
function readSpecFields(spec) {
  const raw = Array.isArray(spec?.fields)
    ? spec.fields
    : Array.isArray(spec?.fields?.fields)
      ? spec.fields.fields
      : []
  return raw
    .filter((f) => f && typeof f === 'object')
    .map((f) => ({
      name: String(f.name || ''),
      type: FIELD_TYPES.some((t) => t.value === f.type) ? f.type : 'any',
      expr: String(f.expr || ''),
      clean: String(f.clean || ''),
    }))
}

function readSpecBranches(spec) {
  const raw = Array.isArray(spec?.branches) ? spec.branches : []
  return raw
    .map((b) => {
      if (typeof b === 'string') return { name: b }
      if (b && typeof b === 'object') return { name: String(b.name || b.label || b.port || b.to || '') }
      return { name: '' }
    })
    .filter((b) => b.name)
}

function syncPanelState() {
  const node = selected.value
  const spec = node && node.spec && typeof node.spec === 'object' ? node.spec : {}
  startParamDraft.value = ''
  if (normalizeNodeType(node?.type) === 'start') {
    const params = spec.params
    if (Array.isArray(params)) startParamDraft.value = params.map((p) => String(p)).join(', ')
    else if (params && typeof params === 'object') startParamDraft.value = Object.keys(params).join(', ')
  }
  fieldRows.value = readSpecFields(spec)
  branchPorts.value = readSpecBranches(spec)
  // 引用表结构是一次性挑选：换节点就重置，免得把上一张表的列带错节点
  dsId.value = ''
  dsOptions.value = []
  dsTable.value = ''
  dsTables.value = []
  dsColumns.value = []
  dsError.value = ''
  dsTablesError.value = ''
  dsTablesNotice.value = ''
  dsColumnsError.value = ''
}

function applyStartParams() {
  const node = selected.value
  if (!canWrite.value || !node) return
  const spec = specOf(node)
  const names = String(startParamDraft.value || '')
    .split(/[,，]/)
    .map((s) => s.trim())
    .filter(Boolean)
  if (names.length) spec.params = names
  else delete spec.params
  dirty.value = true
}

function applyFields() {
  const node = selected.value
  if (!canWrite.value || !node) return
  const spec = specOf(node)
  const fields = fieldRows.value
    .map((f) => {
      const name = String(f.name || '').trim()
      if (!name) return null
      const row = { name, type: String(f.type || 'any') }
      const expr = String(f.expr || '').trim()
      const clean = String(f.clean || '').trim()
      if (expr) row.expr = expr
      if (clean) row.clean = clean
      return row
    })
    .filter(Boolean)
  if (fields.length) spec.fields = fields
  else delete spec.fields
  dirty.value = true
}

function addField() {
  if (!canWrite.value || !selected.value) return
  fieldRows.value.push({ name: '', type: 'string', expr: '', clean: '' })
}

function removeField(index) {
  if (!canWrite.value || !selected.value) return
  fieldRows.value.splice(index, 1)
  applyFields()
}

// 资源节点：spec 里的三个键（形状待后端最终确认；后端 spec 未定时按这三个键实现）
const RESOURCE_KEYS = ['resource_id', 'resource_version', 'alias']
function applyResourceIdentity(key, value) {
  const node = selected.value
  if (!canWrite.value || !node || !RESOURCE_KEYS.includes(key)) return
  const spec = specOf(node)
  const text = String(value ?? '').trim()
  if (text) spec[key] = text
  else delete spec[key]
  dirty.value = true
}

function applyBranches() {
  const node = selected.value
  if (!canWrite.value || !node) return
  const spec = specOf(node)
  const ports = branchPorts.value.map((p) => String(p.name || '').trim()).filter(Boolean)
  if (ports.length) spec.branches = ports.map((name) => ({ name }))
  else delete spec.branches
  dirty.value = true
}

function addBranchPort() {
  if (!canWrite.value || !selected.value) return
  branchPorts.value.push({ name: '' })
}

function removeBranchPort(index) {
  if (!canWrite.value || !selected.value) return
  branchPorts.value.splice(index, 1)
  applyBranches()
}

// ── 输入数据节点：读 .json 测试样本（只在内存里，供试算用）────────────────
async function onSampleFile(event) {
  const input = event && event.target ? event.target : null
  const file = input && input.files && input.files[0] ? input.files[0] : null
  // 让同一个文件改完再选一次也能触发 change
  if (input) input.value = ''
  sampleError.value = ''
  if (!file) return
  const name = String(file.name || '')
  if (!/\.json$/i.test(name) && file.type !== 'application/json') {
    sampleRows.value = []
    sampleColumns.value = []
    sampleError.value = '只支持 .json 文件：请先导出一份对象数组的 JSON 再上传。'
    return
  }
  if (file.size > SAMPLE_MAX_BYTES) {
    sampleRows.value = []
    sampleColumns.value = []
    sampleError.value = `文件约 ${Math.round(file.size / 1024)} KB，超过 256 KB 上限：请只保留前 ${SAMPLE_MAX_ROWS} 行再传。`
    return
  }
  let text = ''
  try {
    text = await file.text()
  } catch (e) {
    sampleRows.value = []
    sampleColumns.value = []
    sampleError.value = '读不到这个文件的内容，换一个文件再试。'
    return
  }
  let data = null
  try {
    data = JSON.parse(text)
  } catch (e) {
    sampleRows.value = []
    sampleColumns.value = []
    sampleError.value = '这个文件不是合法的 JSON 文本（常见原因是末尾多了逗号或用单引号）。'
    return
  }
  if (!Array.isArray(data) || !data.length) {
    sampleRows.value = []
    sampleColumns.value = []
    sampleError.value = '内容必须是非空数组，每行一个对象（列名 → 值），例如 [{"id":1,"name":"a"}]。'
    return
  }
  if (data.length > SAMPLE_MAX_ROWS) {
    sampleRows.value = []
    sampleColumns.value = []
    sampleError.value = `一共 ${data.length} 行，超过 ${SAMPLE_MAX_ROWS} 行上限：请只保留前 ${SAMPLE_MAX_ROWS} 行。`
    return
  }
  const badIndex = data.findIndex((row) => !row || typeof row !== 'object' || Array.isArray(row))
  if (badIndex >= 0) {
    sampleRows.value = []
    sampleColumns.value = []
    sampleError.value = `第 ${badIndex + 1} 行不是对象（列名 → 值）。`
    return
  }
  const columns = []
  data.forEach((row) => {
    Object.keys(row).forEach((key) => {
      if (!columns.includes(key)) columns.push(key)
    })
  })
  sampleRows.value = data
  sampleColumns.value = columns
}

function clearSample() {
  sampleRows.value = []
  sampleColumns.value = []
  sampleError.value = ''
}

// ── 虚拟 TABLE：引用数据源某张表的表结构 ──────────────────────────────────
function nativeFieldType(raw) {
  const t = String(raw || '').toLowerCase()
  if (!t) return 'any'
  if (/bool/.test(t)) return 'bool'
  if (/json/.test(t)) return 'json'
  if (/timestamp|datetime|date|time/.test(t)) return 'datetime'
  if (/int|serial/.test(t)) return 'int'
  if (/numeric|decimal|real|double|float|money/.test(t)) return 'float'
  return 'string'
}

async function loadDatasourceOptions() {
  dsLoading.value = true
  dsError.value = ''
  try {
    const rows = arrayOf(await api.get('/datasources'))
    dsOptions.value = rows
      .map((d) => ({ id: String(d?.id || ''), label: String(d?.name || d?.id || '') }))
      .filter((d) => d.id)
    if (!dsOptions.value.length) dsError.value = '当前没有可引用的数据源；可以手动填写字段名与类型。'
  } catch (e) {
    dsOptions.value = []
    dsError.value = `没能读到数据源列表：${errInfo(e).message}；可以先手动填写字段名与类型。`
  } finally {
    dsLoading.value = false
  }
}

async function pickDatasource(value) {
  dsId.value = String(value || '')
  dsTable.value = ''
  dsTables.value = []
  dsColumns.value = []
  dsTablesError.value = ''
  dsTablesNotice.value = ''
  dsColumnsError.value = ''
  if (!dsId.value) return
  dsTablesLoading.value = true
  try {
    const data = await listDatasourceTables(dsId.value)
    // 三种情况要分开说：不支持列举 ≠ 还没探测过 ≠ 探测过确实没有表
    if (data && data.supported === false) {
      dsTablesError.value = `这个数据源类型还不能列举表结构${data.reason ? `（${data.reason}）` : ''}；可以手动填写字段。`
      return
    }
    if (data && data.probed === false) {
      dsTablesNotice.value = '这个数据源还没探测过结构，先到数据源页做一次结构探测，再回来引用。'
      return
    }
    dsTables.value = arrayOf(data?.tables)
      .map((t) => {
        const name = String(t?.name || '')
        const comment = String(t?.comment || '')
        return { name, label: comment ? `${name} · ${comment}` : name }
      })
      .filter((t) => t.name)
    if (!dsTables.value.length) dsTablesNotice.value = '这个数据源探测过，确实没有可引用的表。'
  } catch (e) {
    dsTablesError.value = `没能读到这个数据源的表清单：${errInfo(e).message}；可以手动填写字段。`
  } finally {
    dsTablesLoading.value = false
  }
}

async function pickDatasourceTable(name) {
  dsTable.value = String(name || '')
  dsColumns.value = []
  dsColumnsError.value = ''
  if (!dsTable.value || !dsId.value) return
  dsColumnsLoading.value = true
  try {
    const data = await listDatasourceColumns(dsId.value, dsTable.value)
    dsColumns.value = arrayOf(data?.columns)
      .map((c) => ({
        name: String(c?.name || ''),
        type: String(c?.type || ''),
        nullable: c?.nullable !== false,
        key: String(c?.key || ''),
      }))
      .filter((c) => c.name)
    if (!dsColumns.value.length) dsColumnsError.value = '这张表没读到字段，先到数据源页重新探测一次结构。'
  } catch (e) {
    const info = errInfo(e)
    dsColumnsError.value =
      info.err === 'datasource.table_not_found'
        ? '这张表不在结构缓存里（可能刚被改动过），先到数据源页重新探测一次再引用。'
        : `没能读到这张表的字段：${info.message}；可以手动填写。`
  } finally {
    dsColumnsLoading.value = false
  }
}

function applyDsColumns() {
  if (!canWrite.value || !selected.value) return
  if (!dsColumns.value.length) {
    ElMessage.warning('先选一张表并读到它的字段，再引用。')
    return
  }
  const incoming = dsColumns.value
    .map((c) => ({ name: c.name, type: nativeFieldType(c.type), expr: '', clean: '' }))
    .filter((c) => c.name)
  const merged = []
  const seen = new Set()
  fieldRows.value.forEach((f) => {
    const name = String(f.name || '').trim()
    if (!name || seen.has(name)) return
    merged.push(f)
    seen.add(name)
  })
  incoming.forEach((c) => {
    if (seen.has(c.name)) return
    merged.push(c)
    seen.add(c.name)
  })
  fieldRows.value = merged
  applyFields()
  ElMessage.success(`已引用 ${incoming.length} 个字段，可以再按需要调整类型与清洗方式。`)
}

// 画布只暴露 fit / zoomBy / autoLayout；老版本画布没有 autoLayout，给可读提示而不是报错
function autoLayoutCanvas() {
  const inst = canvas.value
  if (!inst || typeof inst.autoLayout !== 'function') {
    ElMessage.warning('当前画布版本还不支持自动排版，可以手动拖动节点。')
    return
  }
  inst.autoLayout()
  dirty.value = true
}

onMounted(() => {
  reload()
  loadOperators()
})

const __returned__ = { route, session, id, canWrite, canPublish, loading, error, notice, model, draftRevision, nodes, edges, dirty, selectedId, selectedEdgeId, canvas, canvasHeight, NODE_TYPES, nodeTypeLabel, bindingRows, saving, publishing, publishOpen, publishNote, publishError, versions, versionsLoading, versionsError, previewLimit, preview, previewError, previewing, versionsDrawerOpen, versionsPage, VERSIONS_PAGE_SIZE, versionsPages, pagedVersions, startParamDraft, fieldRows, branchPorts, FIELD_TYPES, CLEAN_MODES, TYPE_HINTS, typeHint, sampleRows, sampleColumns, sampleError, SAMPLE_MAX_ROWS, SAMPLE_MAX_BYTES, dsId, dsOptions, dsLoading, dsError, dsTable, dsTables, dsTablesLoading, dsTablesError, dsTablesNotice, dsColumns, dsColumnsLoading, dsColumnsError, operatorGroups, paletteGroups, selected, selType, PUBLISH_REQUIRED_KINDS, publishProblems, publishProblemNodeId, hasEnd, previewRows, upstreamNodes, downstreamNodes, fpText, cellText, loadAll, reload, onSelect, onMove, newId, NODE_DEFAULT_TITLES, SINGLETON_TYPES, addNode, removeNode, connectNodes, disconnectEdge, onSelectEdge, setNodeType, setNodeTitle, specOf, operatorOptions, operatorVersions, currentOp, currentOpVersion, OPERATOR_NONE_LABEL, flattenOperatorAssignments, operatorCategoryLabel, groupOperatorPalette, loadOperators, loadOperatorVersions, setNodeOperator, setNodeOperatorVersion, syncBindings, applyBindings, addBinding, removeBinding, saveDraft, openPublish, doPublish, loadVersions, PHASE_TEXT, phaseText, snapshotKindText, changeText, shortId, gateErrorHint, releaseOpen, releaseRow, releaseOp, releaseLoading, releaseBusy, releaseError, grayscaleLimit, approveNote, releasePhase, needGrayscale, needApprove, needPromote, phaseHint, releaseErrorHint, loadRelease, openRelease, doGrayscale, doApprove, doPromote, rollbackOpen, rollbackRow, rollbackReason, rollbackBusy, rollbackError, rollbackErrorHint, openRollback, doRollback, historyOpen, historyRows, historyTotal, historyPage, historySize, historyLoading, historyError, historyPicked, historyTable, diffResult, snapshotDetail, historyPages, loadHistory, openHistory, onHistorySelect, openDiff, comparePicked, showSnapshot, runPreview, readSpecFields, readSpecBranches, syncPanelState, applyStartParams, applyFields, addField, removeField, RESOURCE_KEYS, applyResourceIdentity, applyBranches, addBranchPort, removeBranchPort, onSampleFile, clearSample, nativeFieldType, loadDatasourceOptions, pickDatasource, pickDatasourceTable, applyDsColumns, autoLayoutCanvas, computed, onMounted, ref, watch, get useRoute() { return useRoute }, get ElMessage() { return ElMessage }, ErrorAlert, GraphCanvas, get connectProblem() { return connectProblem }, get graphProblems() { return graphProblems }, get normalizeNodeType() { return normalizeNodeType }, get wouldCreateCycle() { return wouldCreateCycle }, get api() { return api }, get approveModelVersion() { return approveModelVersion }, get diffModelHistory() { return diffModelHistory }, get getModelHistorySnapshot() { return getModelHistorySnapshot }, get getPublicationOperation() { return getPublicationOperation }, get grayscaleModelVersion() { return grayscaleModelVersion }, get listModelHistory() { return listModelHistory }, get promoteModelVersion() { return promoteModelVersion }, get rollbackModelVersion() { return rollbackModelVersion }, get arrayOf() { return arrayOf }, get errInfo() { return errInfo }, get useSession() { return useSession }, get fmtInt() { return fmtInt }, get fmtMs() { return fmtMs }, get pretty() { return pretty }, get statusText() { return statusText }, get statusType() { return statusType }, get listDatasourceColumns() { return listDatasourceColumns }, get listDatasourceTables() { return listDatasourceTables } }
Object.defineProperty(__returned__, '__isScriptSetup', { enumerable: false, value: true })
return __returned__
}

}