/**
 * 正交折线（横平竖直）连线路径生成。
 *
 * 约定：连线从 from 的**右侧中点**出，先水平，再垂直，最后水平进入 to 的**左侧中点**；
 * to 在 from 左侧（或两者水平间距过窄）时改为绕行折线，多走一段纵向车道，不穿过两个节点。
 *
 * 本文件是纯函数模块（不 import Vue / 不碰 DOM），node 可直接跑自检：
 * 见 ./edgePath.selftest.mjs。
 */

const DEFAULTS = {
  stub: 40, // 绕行时横向探出的距离
  lane: 28, // 绕行车道与节点外沿的间距
  minGap: 24, // 小于这个水平间距就不走 S 形，改绕行
  radius: 8, // 拐角圆角（arc 半径）
}

const num = (v, d = 0) => (Number.isFinite(Number(v)) ? Number(v) : d)

/** 输出稳定、无指数记法、无 -0 的坐标字符串。 */
export function fmt(v) {
  const r = Math.round(num(v) * 100) / 100
  return Object.is(r, -0) ? '0' : String(r)
}

const same = (a, b) => Math.abs(a.x - b.x) < 0.01 && Math.abs(a.y - b.y) < 0.01

/** 去掉重复点与共线的中间点，保证折点都是真正的拐角。 */
export function collapsePoints(points) {
  const out = []
  for (const p of points || []) {
    const q = { x: num(p.x), y: num(p.y) }
    if (!out.length || !same(out[out.length - 1], q)) out.push(q)
  }
  if (out.length < 3) return out
  const keep = [out[0]]
  for (let i = 1; i < out.length - 1; i++) {
    const a = keep[keep.length - 1]
    const b = out[i]
    const c = out[i + 1]
    const cross = (b.x - a.x) * (c.y - b.y) - (b.y - a.y) * (c.x - b.x)
    if (Math.abs(cross) < 0.01) continue // b 在 a→c 的直线上，丢掉
    keep.push(b)
  }
  keep.push(out[out.length - 1])
  return keep
}

/**
 * 折线 → SVG path：直线段用 L，拐角用 A 小圆角（配合 stroke-linejoin="round"）。
 * 全程只有 M/L/A 三种命令，不出现 C/Q 曲线。
 */
export function pointsToPath(points, radius = DEFAULTS.radius) {
  const pts = collapsePoints(points)
  if (pts.length < 2) return ''
  let d = `M ${fmt(pts[0].x)} ${fmt(pts[0].y)}`
  for (let i = 1; i < pts.length - 1; i++) {
    const a = pts[i - 1]
    const p = pts[i]
    const b = pts[i + 1]
    const lenIn = Math.hypot(p.x - a.x, p.y - a.y)
    const lenOut = Math.hypot(b.x - p.x, b.y - p.y)
    const r = Math.min(radius, lenIn / 2, lenOut / 2)
    if (!(r > 0.6)) {
      d += ` L ${fmt(p.x)} ${fmt(p.y)}`
      continue
    }
    const inX = (p.x - a.x) / lenIn
    const inY = (p.y - a.y) / lenIn
    const outX = (b.x - p.x) / lenOut
    const outY = (b.y - p.y) / lenOut
    const fromX = p.x - inX * r
    const fromY = p.y - inY * r
    const toX = p.x + outX * r
    const toY = p.y + outY * r
    // SVG 的 y 轴朝下：cross > 0 表示顺时针，sweep-flag 取 1
    const cross = inX * outY - inY * outX
    d += ` L ${fmt(fromX)} ${fmt(fromY)}`
    d += ` A ${fmt(r)} ${fmt(r)} 0 0 ${cross > 0 ? 1 : 0} ${fmt(toX)} ${fmt(toY)}`
  }
  const last = pts[pts.length - 1]
  d += ` L ${fmt(last.x)} ${fmt(last.y)}`
  return d
}

/** 标签落点：取最长的那一段，横向段放在线的上方，纵向段放在线的中点。 */
export function labelSpot(points) {
  const pts = collapsePoints(points)
  let best = null
  for (let i = 1; i < pts.length; i++) {
    const a = pts[i - 1]
    const b = pts[i]
    const len = Math.abs(b.x - a.x) + Math.abs(b.y - a.y)
    if (!best || len > best.len) best = { len, a, b }
  }
  if (!best) return { x: 0, y: 0, horizontal: true }
  const x = (best.a.x + best.b.x) / 2
  const y = (best.a.y + best.b.y) / 2
  const horizontal = Math.abs(best.b.y - best.a.y) < 0.5
  return { x, y: horizontal ? y - 10 : y, horizontal }
}

/**
 * 节点框之间的连线折线。
 * @param {{x:number,y:number,w?:number,h?:number}} from 起点节点框
 * @param {{x:number,y:number,w?:number,h?:number}} to 终点节点框
 * @returns {{d:string, points:Array<{x:number,y:number}>, label:{x:number,y:number,horizontal:boolean}, backward:boolean, x1:number, y1:number, x2:number, y2:number}}
 */
export function orthogonalRoute(from, to, opts = {}) {
  const o = { ...DEFAULTS, ...opts }
  const fx = num(from?.x)
  const fy = num(from?.y)
  const fw = num(from?.w)
  const fh = num(from?.h)
  const tx = num(to?.x)
  const ty = num(to?.y)
  const tw = num(to?.w)
  const th = num(to?.h)

  const x1 = fx + fw
  const y1 = fy + fh / 2
  const x2 = tx
  const y2 = ty + th / 2

  let points
  let backward = false
  if (x2 - x1 >= o.minGap) {
    // 标准 S 形：右出 → 水平到中点 → 垂直 → 水平进左侧
    if (Math.abs(y2 - y1) < 0.5) {
      points = [
        { x: x1, y: y1 },
        { x: x2, y: y2 },
      ]
    } else {
      const midX = Math.round((x1 + x2) / 2)
      points = [
        { x: x1, y: y1 },
        { x: midX, y: y1 },
        { x: midX, y: y2 },
        { x: x2, y: y2 },
      ]
    }
  } else {
    // 回环：往右探出 → 绕到两个节点之外的车道 → 从左侧倒数第二个折点回来 → 进目标左侧
    backward = true
    const laneY =
      y2 >= y1
        ? Math.max(fy + fh, ty + th) + o.lane
        : Math.min(fy, ty) - o.lane
    const xRight = Math.max(x1, tx + tw) + o.stub
    const xLeft = Math.min(fx, tx) - o.stub
    points = [
      { x: x1, y: y1 },
      { x: xRight, y: y1 },
      { x: xRight, y: laneY },
      { x: xLeft, y: laneY },
      { x: xLeft, y: y2 },
      { x: x2, y: y2 },
    ]
  }

  const pts = collapsePoints(points)
  return {
    d: pointsToPath(pts, o.radius),
    points: pts,
    label: labelSpot(pts),
    backward,
    x1,
    y1,
    x2,
    y2,
  }
}

/** 拖拽建立连线时的预览折线（只有起点和指针两个点）。 */
export function previewRoute(x1, y1, x2, y2, opts = {}) {
  const o = { ...DEFAULTS, ...opts }
  const ax = num(x1)
  const ay = num(y1)
  const bx = num(x2)
  const by = num(y2)
  let points
  if (bx - ax >= o.minGap) {
    if (Math.abs(by - ay) < 0.5) {
      points = [
        { x: ax, y: ay },
        { x: bx, y: by },
      ]
    } else {
      const midX = Math.round((ax + bx) / 2)
      points = [
        { x: ax, y: ay },
        { x: midX, y: ay },
        { x: midX, y: by },
        { x: bx, y: by },
      ]
    }
  } else {
    const stubX = ax + 44
    points = [
      { x: ax, y: ay },
      { x: stubX, y: ay },
      { x: stubX, y: by },
      { x: bx, y: by },
    ]
  }
  const pts = collapsePoints(points)
  return pointsToPath(pts, o.radius)
}

/** 只做几何自检用：每段是否都横平竖直。 */
export function isOrthogonal(points) {
  const pts = collapsePoints(points)
  for (let i = 1; i < pts.length; i++) {
    const a = pts[i - 1]
    const b = pts[i]
    if (Math.abs(a.x - b.x) > 0.01 && Math.abs(a.y - b.y) > 0.01) return false
  }
  return true
}
