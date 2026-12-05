/**
 * EdgePath 正交折线自检（node 直接跑，不依赖浏览器/构建）：
 *   node web/src/canvas/edgePath.selftest.mjs
 *
 * 断言：
 *  1) 所有路段的 d 只含 M/L/A，不含 C/Q（不是贝塞尔）
 *  2) 每段都横平竖直，且坐标无 NaN
 *  3) 起点在 from 右沿中点、终点在 to 左沿中点
 *  4) from 在 to 右侧（回环）时走绕行车道，且不穿过任一个节点框
 *  5) 折线拐角有圆角弧（A 命令）
 */
import {
  orthogonalRoute,
  previewRoute,
  pointsToPath,
  isOrthogonal,
  collapsePoints,
  labelSpot,
} from './EdgePath.js'

let pass = 0
const fails = []
function ok(cond, name, extra) {
  if (cond) pass += 1
  else fails.push(`${name}${extra ? ' — ' + extra : ''}`)
}

const nan = (d) => /NaN|Infinity|undefined/.test(d)

function segmentsOf(pts) {
  const out = []
  for (let i = 1; i < pts.length; i++) out.push([pts[i - 1], pts[i]])
  return out
}

/** 线段是否与矩形内部相交（含边框穿入），用于「连线不穿过节点」检查 */
function crossesBox(a, b, box, shrink = 0.6) {
  const x0 = Math.min(a.x, b.x)
  const x1 = Math.max(a.x, b.x)
  const y0 = Math.min(a.y, b.y)
  const y1 = Math.max(a.y, b.y)
  const bx0 = box.x + shrink
  const bx1 = box.x + box.w - shrink
  const by0 = box.y + shrink
  const by1 = box.y + box.h - shrink
  return x1 > bx0 && x0 < bx1 && y1 > by0 && y0 < by1
}

const boxes = {
  a: { x: 100, y: 100, w: 190, h: 92 },
  b: { x: 420, y: 160, w: 190, h: 92 },
  c: { x: 420, y: 340, w: 190, h: 92 },
  // 反向：c 在 a 的左边
  d: { x: -60, y: 150, w: 190, h: 92 },
  // 同一水平线
  e: { x: 420, y: 100, w: 190, h: 92 },
  // 垂直重叠（to 的纵向中线落在 from 范围内，必经绕行）
  f: { x: 90, y: 240, w: 190, h: 92 },
}

const cases = [
  ['标准向右', boxes.a, boxes.b],
  ['向下大落差', boxes.a, boxes.c],
  ['同水平线', boxes.a, boxes.e],
  ['回环（to 在 from 左侧）', boxes.a, boxes.d],
  ['正下方重叠', boxes.a, boxes.f],
  ['大坐标', { x: 2400, y: 1800, w: 190, h: 92 }, { x: 3000, y: 2200, w: 190, h: 92 }],
  ['零尺寸节点', { x: 0, y: 0, w: 0, h: 0 }, { x: 300, y: 200, w: 0, h: 0 }],
]

for (const [name, from, to] of cases) {
  const r = orthogonalRoute(from, to)
  const pts = collapsePoints(r.points)
  ok(!nan(r.d), `${name}: path 无 NaN`, r.d)
  ok(/^M /.test(r.d), `${name}: path 以 M 开头`)
  ok(!/[CQScq]/.test(r.d), `${name}: 不含贝塞尔/平滑曲线命令`, r.d)
  // 同水平直连没有拐角，自然没有圆角弧；有拐角才必须有 A
  if (pts.length > 2) ok(/ A /.test(r.d), `${name}: 拐角有圆角弧`, r.d)
  else ok(pts.length === 2, `${name}: 直线时只有两个端点`, JSON.stringify(pts))
  ok(isOrthogonal(pts), `${name}: 每段横平竖直`, JSON.stringify(pts))
  ok(r.x1 === from.x + from.w && r.y1 === from.y + from.h / 2, `${name}: 起点在 from 右沿中点`)
  ok(r.x2 === to.x && r.y2 === to.y + to.h / 2, `${name}: 终点在 to 左沿中点`)
  // 首尾点必须严格等于端口坐标（箭头才能贴住节点）
  ok(pts[0].x === r.x1 && pts[0].y === r.y1, `${name}: 折线首点 = 出点`)
  ok(
    pts[pts.length - 1].x === r.x2 && pts[pts.length - 1].y === r.y2,
    `${name}: 折线末点 = 入点`,
  )
  ok(Number.isFinite(r.label.x) && Number.isFinite(r.label.y), `${name}: 标签坐标可用`)

  // 不允许穿过两个端点节点自身内部（端点贴着边框不算穿越）
  if (from.w && from.h) {
    const hit = segmentsOf(pts).some(([p, q]) => crossesBox(p, q, from, 2))
    ok(!hit, `${name}: 不穿出节点框`)
  }
  if (to.w && to.h) {
    const hit = segmentsOf(pts).some(([p, q]) => crossesBox(p, q, to, 2))
    ok(!hit, `${name}: 不穿入节点框`)
  }
}

// 回环必须绕行：要走到两个节点之外
{
  const from = boxes.a
  const to = boxes.d
  const r = orthogonalRoute(from, to)
  const minX = Math.min(...r.points.map((p) => p.x))
  const maxX = Math.max(...r.points.map((p) => p.x))
  ok(r.backward === true, '回环: 标记 backward')
  ok(minX < Math.min(from.x, to.x), '回环: 横段探到两个节点左边之外', `minX=${minX}`)
  ok(maxX > from.x + from.w, '回环: 从 from 右侧探出', `maxX=${maxX}`)
  const laneY = Math.max(...r.points.map((p) => p.y))
  const bottom = Math.max(from.y + from.h, to.y + to.h)
  ok(laneY > bottom, '回环: 纵向车道在两个节点下方之外', `laneY=${laneY} bottom=${bottom}`)
}

// 标准情况中间必须有一段竖直段
{
  const r = orthogonalRoute(boxes.a, boxes.b)
  const vertical = segmentsOf(r.points).filter(
    ([p, q]) => Math.abs(p.x - q.x) < 0.01 && Math.abs(p.y - q.y) > 1,
  )
  ok(vertical.length === 1, '标准: 恰好一段竖直段', `n=${vertical.length}`)

  const r2 = orthogonalRoute(boxes.a, boxes.e) // 同水平
  const vertical2 = segmentsOf(r2.points).filter(
    ([p, q]) => Math.abs(p.x - q.x) < 0.01 && Math.abs(p.y - q.y) > 1,
  )
  ok(vertical2.length === 0, '同水平: 一条直线，无竖直段', `n=${vertical2.length}`)
}

// 拖拽预览
{
  const d = previewRoute(100, 100, 500, 300)
  ok(!nan(d) && !/[CQ]/.test(d), '预览: 正交无曲线', d)
  ok(/ A /.test(d), '预览: 有圆角')
  // 预览只有 4 个折点：右出 → 竖 → 进入指针点
  const back = previewRoute(500, 300, 100, 100) // 指针在左：仍要横平竖直
  ok(!nan(back) && !/[CQ]/.test(back), '预览(反向): 正交无曲线', back)
  ok(isOrthogonal(collapsePoints(previewPoints())), 'previewPoints: 横平竖直样本')
}

// collapsePoints / labelSpot 单测
{
  const pts = collapsePoints([
    { x: 0, y: 0 },
    { x: 0, y: 0 },
    { x: 50, y: 0 },
    { x: 100, y: 0 },
    { x: 100, y: 40 },
  ])
  ok(pts.length === 3, 'collapsePoints: 去重且去掉共线中间点', JSON.stringify(pts))
  const l = labelSpot(pts)
  ok(Number.isFinite(l.x) && Number.isFinite(l.y), 'labelSpot: 坐标有限')
}

function previewPoints() {
  return [
    { x: 0, y: 0 },
    { x: 100, y: 0 },
    { x: 100, y: 100 },
  ]
}

const total = pass + fails.length
console.log(`EdgePath 自检: ${pass}/${total} 通过`)
if (fails.length) {
  console.log('失败项:')
  for (const f of fails) console.log(' - ' + f)
  process.exitCode = 1
}