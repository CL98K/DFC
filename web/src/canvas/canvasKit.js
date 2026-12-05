/**
 * 画布交互用的纯函数工具：网格吸附、对齐辅助线、矩形命中、连线合法性、节点状态。
 *
 * 全部是纯函数（不 import Vue / 不碰 DOM），node 可直接跑自检：
 * 见 ./canvasKit.selftest.mjs。
 */

/** 网格吸附步长（世界坐标 px）。 */
export const GRID_STEP = 10

/** 对齐吸附阈值（屏幕 px，调用方按 1/scale 换算成世界坐标）。 */
export const ALIGN_PX = 6

const n0 = (v) => {
  const n = Number(v)
  return Number.isFinite(n) ? n : 0
}
const num = (v, d = 0) => {
  const n = Number(v)
  return Number.isFinite(n) ? n : d
}

/** 吸附到最近的 step 整数倍；step 无效时四舍五入。 */
export function snapValue(v, step = GRID_STEP) {
  const s = Number(step)
  if (!(s > 0)) return Math.round(n0(v))
  const x = n0(v)
  return Math.round(x / s) * s
}

/** 轴对齐矩形相交（pad > 0 时把 b 向外扩）。 */
export function rectsIntersect(a, b, pad = 0) {
  const ax = num(a?.x)
  const ay = num(a?.y)
  const aw = num(a?.w)
  const ah = num(a?.h)
  const p = num(pad)
  const bx = num(b?.x) - p
  const by = num(b?.y) - p
  const bw = num(b?.w) + p * 2
  const bh = num(b?.h) + p * 2
  if (aw <= 0 || ah <= 0 || bw <= 0 || bh <= 0) return false
  return ax < bx + bw && bx < ax + aw && ay < by + bh && by < ay + ah
}

/** 点是否在矩形内。 */
export function pointInRect(p, r) {
  return (
    num(p?.x) >= num(r?.x) &&
    num(p?.x) <= num(r?.x) + num(r?.w) &&
    num(p?.y) >= num(r?.y) &&
    num(p?.y) <= num(r?.y) + num(r?.h)
  )
}

/**
 * 拖动落点的吸附：先找与其他节点的对齐（左/中/右、上/中/下），
 * 没有对齐就吸附到网格；返回是否命中对齐线，供画布画辅助线。
 *
 * @param {{x:number,y:number,w:number,h:number}} box 正在拖动的框（未吸附）
 * @param {Array<{x:number,y:number,w:number,h:number}>} others 其他节点框
 * @param {{step?:number, threshold?:number}} opts step=网格步长，threshold=对齐阈值（世界坐标）
 * @returns {{x:number, y:number, guides:Array<{axis:'x'|'y', at:number, from:number, to:number}>}}
 */
export function snapBox(box, others = [], opts = {}) {
  const step = num(opts.step, GRID_STEP)
  const threshold = num(opts.threshold, ALIGN_PX)
  const w = num(box?.w)
  const h = num(box?.h)
  let x = num(box?.x)
  let y = num(box?.y)

  const mineX = [x, x + w / 2, x + w]
  const mineY = [y, y + h / 2, y + h]

  let bestX = null
  let bestY = null
  for (const o of Array.isArray(others) ? others : []) {
    const ox = num(o?.x)
    const oy = num(o?.y)
    const ow = num(o?.w)
    const oh = num(o?.h)
    for (const target of [ox, ox + ow / 2, ox + ow]) {
      for (const a of mineX) {
        const d = target - a
        if (Math.abs(d) > threshold) continue
        if (!bestX || Math.abs(d) < Math.abs(bestX.d)) bestX = { d, at: target, ox, oy, ow, oh }
      }
    }
    for (const target of [oy, oy + oh / 2, oy + oh]) {
      for (const a of mineY) {
        const d = target - a
        if (Math.abs(d) > threshold) continue
        if (!bestY || Math.abs(d) < Math.abs(bestY.d)) bestY = { d, at: target, ox, oy, ow, oh }
      }
    }
  }

  if (bestX) x += bestX.d
  else if (step > 0) x = snapValue(x, step)
  if (bestY) y += bestY.d
  else if (step > 0) y = snapValue(y, step)

  const guides = []
  if (bestX) {
    guides.push({
      axis: 'x',
      at: bestX.at,
      from: Math.min(y, bestY ? bestY.oy : bestX.oy),
      to: Math.max(y + h, bestY ? bestY.oy + bestY.oh : bestX.oy + bestX.oh),
    })
  }
  if (bestY) {
    guides.push({
      axis: 'y',
      at: bestY.at,
      from: Math.min(x, bestX ? bestX.ox : bestY.ox),
      to: Math.max(x + w, bestX ? bestX.ox + bestX.ow : bestY.ox + bestY.ow),
    })
  }

  // 无限画布：不做任何「非负」裁剪。世界坐标允许负数（原点左上方），
  // 裁剪会把向左/向上拖动变成「拖不动」，也会让 guides 与落点自相矛盾
  // （节点停在 -50，对齐线却画在 0）。这里原样返回吸附结果。
  return { x, y, guides }
}

/**
 * 七类节点（与后端 `dfc_model_node.node_type` 的 CHECK 一致，
 * 见 dfc/services/model/model.py:32-37）。
 *
 * 主干：start → input → vtable → operator… → output → end
 * 旁路：start → resource → vtable（资源声明字段，落到虚拟表）
 */
export const NODE_TYPES = ['start', 'input', 'resource', 'vtable', 'operator', 'output', 'end']

/**
 * A16/P2 连接矩阵：`resource` 的出边只允许落到 `vtable` 或 `operator`（资源声明字段，
 * 必须落成只读整表 table 依赖），`resource→resource`、`resource→output` 等一律拒绝。
 *
 * 这张允许表与后端 `dfc/services/model/model.py` 的 `RESOURCE_OUT_TARGET_TYPES`
 * 是同一份矩阵：服务端保存命中即 400 `model.invalid_graph`，画布在拖线预览时提前拦。
 */
export const RESOURCE_OUT_TARGET_TYPES = Object.freeze(['vtable', 'operator'])

/** resource 出边连错的统一文案（与后端 `_structure_problems` 逐字一致）。 */
export function resourceOutProblem(nodeId, tail) {
  return `资源节点「${nodeId}」只能连到虚拟表或算子，不能连「${tail}」`
}

/** resource 入边来源错的统一文案（与后端 `_structure_problems` 逐字一致）。 */
export function resourceInProblem(nodeId, head) {
  return `资源节点「${nodeId}」的入边来自「${head}」，只能由开始节点引出`
}

/** 类型只认七类原名；旧类型名（source/structure/schema/virtual/transform/router/sink）不再映射，
 *  用户 2026-12-05 裁决：删掉全部旧兼容，旧数据按新合同校验并显式报错。返回 '' 表示未知。 */
export function normalizeNodeType(type) {
  const t = String(type ?? '')
  return NODE_TYPES.includes(t) ? t : ''
}


/**
 * 连线不合法时返回给用户看的中文原因；合法返回 ''。
 *
 * 与后端结构不变量对齐（dfc/services/model/model.py:1857-1944）：
 *  1. 不能自连；
 *  2. start 是入口，不能有入边；end 是终点，不能有出边；
 *  3. resource 的出边只允许连 `RESOURCE_OUT_TARGET_TYPES`（vtable / operator），
 *     且只能由 start 引出（资源各占一条 start 出边）；
 *  4. 回边由 wouldCreateCycle 单独判定（要看整张图）。
 *
 * 第 3 条与后端 `_structure_problems` 用的是同一张矩阵、同一句文案，前端口径
 * 不再自己造词，避免画布放行而服务端 400。
 */
export function connectProblem(fromType, toType, fromId, toId) {
  if (fromId != null && toId != null && String(fromId) === String(toId)) {
    return '节点不能连到它自己'
  }
  const f = normalizeNodeType(fromType)
  const t = normalizeNodeType(toType)
  // 认不出类型的节点不在这里拦，免得旧数据连不上
  if (!f || !t) return ''
  const fromLabel = fromId == null || String(fromId) === '' ? f : String(fromId)
  const toLabel = toId == null || String(toId) === '' ? t : String(toId)
  if (t === 'start') return '开始节点是整张图的入口，不能再有线指向它'
  if (f === 'end') return '结束节点是整张图的终点，不能再往下连'
  if (f === 'resource' && !RESOURCE_OUT_TARGET_TYPES.includes(t)) {
    return resourceOutProblem(fromLabel, toLabel)
  }
  if (t === 'resource' && f !== 'start') return resourceInProblem(toLabel, fromLabel)
  return ''
}

/** 连线合法性（端口拖线时的实时判定，画布把不合法的端口画成灰色且不允许落点）。 */
export function canConnect(fromType, toType, fromId, toId) {
  return !connectProblem(fromType, toType, fromId, toId)
}

/**
 * 再加一条 from → to 的边会不会形成回边（环）。
 * @param {Array<{from:string,to:string}>} edges 现有边
 */
export function wouldCreateCycle(edges, fromId, toId) {
  const from = String(fromId ?? '')
  const to = String(toId ?? '')
  if (!from || !to) return false
  if (from === to) return true
  const adj = new Map()
  for (const e of Array.isArray(edges) ? edges : []) {
    const a = String(e?.from ?? '')
    const b = String(e?.to ?? '')
    if (!a || !b) continue
    if (!adj.has(a)) adj.set(a, [])
    adj.get(a).push(b)
  }
  // 从 to 出发能否走回 from：能走回去，加这条边就成环
  const seen = new Set([to])
  const queue = [to]
  while (queue.length) {
    const cur = queue.shift()
    if (cur === from) return true
    for (const next of adj.get(cur) || []) {
      if (seen.has(next)) continue
      seen.add(next)
      queue.push(next)
    }
  }
  return false
}

/** 图里有没有环（画布侧保存前自查，后端命中同样以 model.invalid_graph 拒绝）。 */
export function hasCycle(nodes, edges) {
  const list = Array.isArray(nodes) ? nodes : []
  const adj = new Map(list.map((n) => [String(n?.id ?? ''), []]))
  for (const e of Array.isArray(edges) ? edges : []) {
    const a = String(e?.from ?? '')
    const b = String(e?.to ?? '')
    if (!adj.has(a) || !adj.has(b)) continue
    adj.get(a).push(b)
  }
  const state = new Map() // 1 = 在栈上，2 = 已完成
  const walk = (id) => {
    const s = state.get(id)
    if (s === 1) return true
    if (s === 2) return false
    state.set(id, 1)
    for (const next of adj.get(id) || []) if (walk(next)) return true
    state.set(id, 2)
    return false
  }
  for (const id of adj.keys()) if (walk(id)) return true
  return false
}

/**
 * 画布结构自查：返回中文问题清单（空数组＝没有发现问题）。
 *
 * 判定规则与后端 `_structure_problems` 逐条对齐，先把问题拦在保存之前；
 * 文案按界面上限压短（后端仍返回它自己的整句），两层用词不同、说的是同一批问题。
 */
export function graphProblems(nodes, edges) {
  const list = Array.isArray(nodes) ? nodes : []
  const kinds = new Map()
  for (const n of list) kinds.set(String(n?.id ?? ''), normalizeNodeType(n?.type) || 'other')
  const problems = []

  for (const [kind, label] of [
    ['start', '开始'],
    ['input', '输入'],
    ['end', '结束'],
  ]) {
    const count = [...kinds.values()].filter((k) => k === kind).length
    if (count > 1) problems.push(`画布里有 ${count} 个${label}节点，只允许 1 个`)
  }

  const out = new Map()
  for (const e of Array.isArray(edges) ? edges : []) {
    const a = String(e?.from ?? '')
    const b = String(e?.to ?? '')
    if (!a || !b) continue
    if (!out.has(a)) out.set(a, [])
    out.get(a).push(b)
  }

  const resources = [...kinds].filter(([, k]) => k === 'resource').map(([id]) => id)
  const starts = [...kinds].filter(([, k]) => k === 'start').map(([id]) => id)
  if (starts.length) {
    const expected = 1 + resources.length
    const actual = (out.get(starts[0]) || []).length
    if (actual !== expected) {
      problems.push(
        `开始节点「${starts[0]}」出边应为 ${expected} 条，现有 ${actual} 条；` +
          '资源各连一条到虚拟表或算子',
      )
    }
  }
  for (const id of resources) {
    for (const tail of out.get(id) || []) {
      const kind = kinds.get(tail) || '未知节点'
      if (!RESOURCE_OUT_TARGET_TYPES.includes(kind)) {
        problems.push(resourceOutProblem(id, tail))
      }
    }
  }
  if (hasCycle(list, edges)) problems.push('存在环，请把这条线移到下游')
  return problems
}

const STATUS_OK = ['ok', 'success', 'done', 'ready', 'healthy', 'pass']
const STATUS_WARN = ['warn', 'warning', 'error', 'fail', 'failed', 'invalid', 'broken']
const STATUS_IDLE = ['idle', 'draft', 'unset', 'empty', 'none', 'new']

/**
 * 节点状态点三态：ok（成功）/ warn（告警）/ idle（未配置）。
 * 优先用节点自带的 status；没有就按 invalid/error/spec 推断。
 */
export function nodeStatus(n) {
  const s = String(n?.status ?? '').toLowerCase()
  if (STATUS_OK.includes(s)) return 'ok'
  if (STATUS_WARN.includes(s)) return 'warn'
  if (STATUS_IDLE.includes(s)) return 'idle'
  if (n?.invalid === true || n?.error) return 'warn'
  const spec = n?.spec
  if (spec && typeof spec === 'object' && !Array.isArray(spec)) {
    return Object.keys(spec).length ? 'ok' : 'idle'
  }
  if (Array.isArray(spec)) return spec.length ? 'ok' : 'idle'
  if (Array.isArray(n?.inputs) && n.inputs.length) return 'ok'
  return 'idle'
}

export const STATUS_TEXT = { ok: '已配置', warn: '有告警', idle: '未配置' }