/**
 * 画布排版工具：DAG 分层自动排版 + 落点避让。
 * 纯函数，不依赖 Vue/DOM。
 */

export const LAYOUT_DEFAULTS = {
  colGap: 92, // 列间距
  rowGap: 36, // 同层节点纵向间距
  padX: 64,
  padY: 48,
  nodeW: 190,
  nodeH: 92,
}

import { normalizeNodeType } from './canvasKit.js'

/**
 * 节点类型 → 列序（用作无边节点、以及同层排序的兜底）。
 *
 * 七类闭集：主干 start(0) → input(1) → vtable(2) → operator(3) → output(4) → end(5)；
 * 旁路 resource 与 input 同列（由 start 引出、再连到虚拟表），
 * 同层排序时排在主干节点之后，视觉上贴在主干下方（见 SIDE_RANK）。
 */
export const TYPE_BASE_LAYER = {
  start: 0,
  input: 1,
  resource: 1,
  vtable: 2,
  operator: 3,
  output: 4,
  end: 5,
  other: 2,
}

/** 同层内的排序权重：旁路（resource）排在主干之后，主干之间按 TYPE_BASE_LAYER。 */
const SIDE_RANK = { resource: 1 }

const boxOf = (n, o) => ({
  id: String(n?.id ?? ''),
  w: Number(n?.w) || o.nodeW,
  h: Number(n?.h) || o.nodeH,
  x: Number(n?.x) || 0,
  y: Number(n?.y) || 0,
  // 旧模型的 source/structure/... 在这里就归一化，排版按七类走
  type: normalizeNodeType(n?.type) || 'other',
})

/**
 * 按依赖分层排版。
 * - 层号 = 从入度为 0 的节点出发的最长路径（Kahn 拓扑序），比按类型猜更可靠；
 * - 没有任何连线的节点按类型落到固定列；
 * - 同层用父节点重心的平均值排序（两轮），再纵向均分、整层垂直居中，减少交叉；
 * - 返回 { positions: {id: {x, y}}, columns, columnX }，不修改入参。
 */
export function autoLayout(nodes, edges, opts = {}) {
  const o = { ...LAYOUT_DEFAULTS, ...opts }
  const list = (Array.isArray(nodes) ? nodes : []).map((n) => boxOf(n, o))
  if (!list.length) return { positions: {}, columns: 0, columnX: [] }

  const ids = new Set(list.map((n) => n.id))
  const parents = new Map(list.map((n) => [n.id, []]))
  const children = new Map(list.map((n) => [n.id, []]))
  for (const e of Array.isArray(edges) ? edges : []) {
    const from = String(e?.from ?? '')
    const to = String(e?.to ?? '')
    if (!ids.has(from) || !ids.has(to) || from === to) continue
    if (parents.get(to).includes(from)) continue
    parents.get(to).push(from)
    children.get(from).push(to)
  }

  // Kahn 拓扑序
  const indeg = new Map(list.map((n) => [n.id, parents.get(n.id).length]))
  const queue = list.filter((n) => indeg.get(n.id) === 0).map((n) => n.id)
  const topo = []
  while (queue.length) {
    const id = queue.shift()
    topo.push(id)
    for (const c of children.get(id)) {
      indeg.set(c, indeg.get(c) - 1)
      if (indeg.get(c) === 0) queue.push(c)
    }
  }
  // 有环时剩下的节点按 id 顺序补在末尾，保证一定能出结果
  for (const n of list) if (!topo.includes(n.id)) topo.push(n.id)

  // 最长路径分层
  const layer = new Map()
  for (const id of topo) {
    let L = 0
    for (const p of parents.get(id)) L = Math.max(L, (layer.get(p) ?? 0) + 1)
    const node = list.find((n) => n.id === id)
    const isolated = !parents.get(id).length && !children.get(id).length
    if (isolated) L = Math.max(L, TYPE_BASE_LAYER[node?.type] ?? 0)
    layer.set(id, L)
  }

  // 分列
  const byLayer = new Map()
  for (const n of list) {
    const L = layer.get(n.id) ?? 0
    if (!byLayer.has(L)) byLayer.set(L, [])
    byLayer.get(L).push(n)
  }
  const layerKeys = [...byLayer.keys()].sort((a, b) => a - b)

  // 列宽 / 列 x
  const columnX = []
  const colW = []
  let cursor = o.padX
  for (const L of layerKeys) {
    const col = byLayer.get(L)
    const w = col.reduce((m, n) => Math.max(m, n.w), 0)
    colW.push(w)
    columnX.push(cursor)
    cursor += w + o.colGap
  }

  // 同层高度
  const colHeight = layerKeys.map((L) => {
    const col = byLayer.get(L)
    return col.reduce((s, n) => s + n.h, 0) + o.rowGap * (col.length - 1)
  })
  const maxH = Math.max(...colHeight)

  const positions = {}
  const placedY = new Map()
  for (let ci = 0; ci < layerKeys.length; ci++) {
    const L = layerKeys[ci]
    const col = byLayer.get(L).slice()
    if (o.sortBy === 'y') {
      // 一键美化按用户拖拽后的原始纵坐标排序，尽量保留用户心里的上下关系
      col.sort((a, b) => {
        if (Math.abs(a.y - b.y) > 0.5) return a.y - b.y
        return (SIDE_RANK[a.type] ?? 0) - (SIDE_RANK[b.type] ?? 0) || a.id.localeCompare(b.id)
      })
      col.forEach((n, i) => placedY.set(n.id, i))
    } else {
      // 两轮按父节点重心排序，减少交叉
      for (let pass = 0; pass < 2; pass++) {
        col.sort((a, b) => {
          const ba = barycenter(a, parents, placedY)
          const bb = barycenter(b, parents, placedY)
          if (Math.abs(ba - bb) > 0.5) return ba - bb
          // 同一列里旁路（resource）排在主干节点之后 → 资源贴着主干下方走
          const sa = SIDE_RANK[a.type] ?? 0
          const sb = SIDE_RANK[b.type] ?? 0
          if (sa !== sb) return sa - sb
          const ta = TYPE_BASE_LAYER[a.type] ?? 0
          const tb = TYPE_BASE_LAYER[b.type] ?? 0
          if (ta !== tb) return ta - tb
          if (Math.abs(a.y - b.y) > 0.5) return a.y - b.y
          return a.id.localeCompare(b.id)
        })
        col.forEach((n, i) => placedY.set(n.id, i))
      }
    }
    let y = o.padY + Math.max(0, (maxH - colHeight[ci]) / 2)
    for (const n of col) {
      // align:'left' 时同层左缘严格对齐（卡片宽度统一后视觉最整齐）
      const x = o.align === 'left' ? columnX[ci] : columnX[ci] + Math.round((colW[ci] - n.w) / 2)
      positions[n.id] = { x: Math.round(x), y: Math.round(y) }
      placedY.set(n.id, y + n.h / 2)
      y += n.h + o.rowGap
    }
  }

  return { positions, columns: layerKeys.length, columnX }
}

function barycenter(n, parents, placedY) {
  const ps = parents.get(n.id) || []
  if (!ps.length) return n.y
  let sum = 0
  let cnt = 0
  for (const p of ps) {
    const y = placedY.get(p)
    if (Number.isFinite(y)) {
      sum += y
      cnt += 1
    }
  }
  return cnt ? sum / cnt : n.y
}

const overlaps = (a, b, gapX = 0, gapY = 0) =>
  a.x < b.x + b.w + gapX &&
  a.x + a.w + gapX > b.x &&
  a.y < b.y + b.h + gapY &&
  a.y + a.h + gapY > b.y

/**
 * 在已有节点之间找一个不与任何节点重叠的落点：先原位，再向右、向下、向右下按格推。
 * @param {Array<{x:number,y:number,w?:number,h?:number}>} boxes 已有节点框
 * @returns {{x:number, y:number}}
 */
export function findFreeSpot(boxes, x, y, w, h, opts = {}) {
  const gap = opts.gap ?? 20
  const list = (Array.isArray(boxes) ? boxes : [])
    .filter(Boolean)
    .map((b) => ({
      x: Number(b.x) || 0,
      y: Number(b.y) || 0,
      w: Number(b.w) || LAYOUT_DEFAULTS.nodeW,
      h: Number(b.h) || LAYOUT_DEFAULTS.nodeH,
    }))
  // 画布世界坐标不允许为负：负坐标的节点在左下角之外，用户看不到
  const baseX = Math.max(0, Math.round(Number(x) || 0))
  const baseY = Math.max(0, Math.round(Number(y) || 0))
  const box = { x: baseX, y: baseY, w, h }
  if (!list.some((b) => overlaps(box, b, gap / 2, gap / 2))) return { x: baseX, y: baseY }
  for (let k = 1; k <= 60; k++) {
    const candidates = [
      { x: baseX + k * (w + gap), y: baseY },
      { x: baseX, y: baseY + k * (h + gap) },
      { x: baseX + k * (w + gap), y: baseY + k * (h + gap) },
      { x: baseX - k * (w + gap), y: baseY },
    ]
    for (const c of candidates) {
      if (c.x < 0 || c.y < 0) continue // 左侧回退不允许越过原点
      const cand = { x: c.x, y: c.y, w, h }
      if (!list.some((b) => overlaps(cand, b, gap / 2, gap / 2))) {
        return { x: Math.round(c.x), y: Math.round(c.y) }
      }
    }
  }
  // 兜底：整列右移到最右侧节点之后
  const farX = list.reduce((acc, b) => Math.max(acc, b.x + b.w), 0) + gap
  return { x: Math.round(farX), y: baseY }
}
