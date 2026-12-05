// 自动排版自检：node web/src/canvas/layout.selftest.mjs
import { autoLayout, findFreeSpot, LAYOUT_DEFAULTS } from './useLayout.js'

let pass = 0
const fails = []
const ok = (c, name, extra) => (c ? pass++ : fails.push(`${name}${extra ? ' — ' + extra : ''}`))

const N = (id, type, x = 0, y = 0) => ({ id, type, x, y, w: 190, h: 92 })
const E = (from, to) => ({ from, to })

// 1) 线性链：start → source → transform → sink
{
  const nodes = [N('a', 'start'), N('b', 'source'), N('c', 'transform'), N('d', 'sink')]
  const edges = [E('a', 'b'), E('b', 'c'), E('c', 'd')]
  const { positions, columns } = autoLayout(nodes, edges)
  const xs = ['a', 'b', 'c', 'd'].map((id) => positions[id].x)
  ok(xs.every(Number.isFinite), '线性链: 坐标有限')
  ok(xs[0] < xs[1] && xs[1] < xs[2] && xs[2] < xs[3], '线性链: 逐层向右', xs.join(','))
  ok(columns === 4, '线性链: 4 层', String(columns))
  const gaps = [xs[1] - xs[0], xs[2] - xs[1], xs[3] - xs[2]]
  ok(gaps.every((g) => g - 190 >= LAYOUT_DEFAULTS.colGap), '线性链: 列间距不小于 colGap', gaps.join(','))
}

// 2) 同层兄弟：a → b, a → c 必须同一列、纵向不重叠
{
  const nodes = [N('a', 'start'), N('b', 'transform'), N('c', 'transform')]
  const { positions } = autoLayout(nodes, [E('a', 'b'), E('a', 'c')])
  ok(positions.b.x === positions.c.x, '同层: b/c 同一列')
  ok(Math.abs(positions.b.y - positions.c.y) >= 92, '同层: 纵向不重叠', `${positions.b.y}/${positions.c.y}`)
  ok(positions.a.x < positions.b.x, '同层: a 在左')
}

// 3) 菱形依赖：a→b, a→c, b→d, c→d → d 在第 3 层，唯一
{
  const nodes = [N('a', 'start'), N('b', 'transform'), N('c', 'transform'), N('d', 'sink')]
  const edges = [E('a', 'b'), E('a', 'c'), E('b', 'd'), E('c', 'd')]
  const { positions, columns } = autoLayout(nodes, edges)
  ok(positions.b.x === positions.c.x, '菱形: b/c 同层')
  ok(positions.d.x > positions.b.x, '菱形: d 在 b 右侧')
  ok(columns === 3, '菱形: 3 层', String(columns))
}

// 4) 环（a→b→a）不能死循环、坐标仍有限
{
  const nodes = [N('a', 'transform'), N('b', 'transform')]
  const { positions } = autoLayout(nodes, [E('a', 'b'), E('b', 'a')])
  ok(
    Number.isFinite(positions.a.x) && Number.isFinite(positions.b.x),
    '环: 不死循环且坐标有限',
  )
}

// 5) 孤立节点按类型兜底层
{
  const nodes = [N('a', 'start'), N('s', 'schema'), N('z', 'sink')]
  const { positions } = autoLayout(nodes, [])
  ok(positions.a.x < positions.s.x && positions.s.x < positions.z.x, '孤立: 按类型分层从左到右')
}

// 6) 自定义间距生效
{
  const nodes = [N('a', 'start'), N('b', 'sink')]
  const wide = autoLayout(nodes, [E('a', 'b')], { colGap: 300 }).positions
  const narrow = autoLayout(nodes, [E('a', 'b')], { colGap: 40 }).positions
  ok(wide.b.x - wide.a.x > narrow.b.x - narrow.a.x, '参数: colGap 生效')
}

// 7) findFreeSpot 不落在已有节点上
{
  const boxes = [
    { x: 64, y: 48, w: 190, h: 92 },
    { x: 346, y: 48, w: 190, h: 92 },
  ]
  for (const [dx, dy] of [
    [0, 0],
    [64, 48],
    [-30, -10],
    [346, 48],
  ]) {
    const p = findFreeSpot(boxes, dx, dy, 190, 92)
    const hit = boxes.some(
      (b) => p.x < b.x + b.w && p.x + 190 > b.x && p.y < b.y + b.h && p.y + 92 > b.y,
    )
    ok(!hit, `findFreeSpot(${dx},${dy}): 不与已有节点重叠`, JSON.stringify(p))
    ok(p.x >= 0 && p.y >= 0, `findFreeSpot(${dx},${dy}): 坐标非负`)
  }
}

// 8) 空输入安全
{
  const r = autoLayout([], [])
  ok(r.positions && typeof r.positions === 'object', '空输入: 返回空 positions')
}

console.log(`useLayout 自检: ${pass}/${pass + fails.length} 通过`)
if (fails.length) {
  console.log('失败项:')
  for (const f of fails) console.log(' - ' + f)
  process.exitCode = 1
}