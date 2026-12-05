/**
 * canvasKit 纯函数自检（node 直接跑，不依赖浏览器/构建）：
 *   node src/canvas/canvasKit.selftest.mjs
 *
 * 断言覆盖：
 *  1) snapValue 网格吸附（10px 步长、非法 step 回退四舍五入）
 *  2) rectsIntersect 轴对齐矩形相交（含 pad 外扩、零尺寸不算相交）
 *  3) pointInRect 闭区间包含
 *  4) snapBox 对齐优先（左/中/右、上/中/下）+ 辅助线 at 值正确
 *  5) snapBox 无对齐时回退网格；负坐标<b>原样保留</b>（无限画布，不再钳到 >= 0）
 *  5b) snapBox 负区：四角吸附、正负混合 others、guides 的 at/from/to 为负区世界坐标
 *  6) canConnect 七类连线规则（单起点/单终点、资源只能 start→resource→vtable）+ 自连
 *  6b) A16 连接矩阵：resource 出边只允许 vtable，文案与后端逐字一致
 *  7) nodeStatus 三态（显式 status / invalid / spec / inputs / 默认 idle）
 *  7b) graphProblems 上屏文案（短句、不带内部类型名，2026-11-29 文案整改）
 */
import {
  GRID_STEP,
  ALIGN_PX,
  NODE_TYPES,
  RESOURCE_OUT_TARGET_TYPES,
  STATUS_TEXT,
  canConnect,
  connectProblem,
  graphProblems,
  nodeStatus,
  pointInRect,
  rectsIntersect,
  snapBox,
  snapValue,
} from './canvasKit.js'

let pass = 0
const fails = []
function ok(cond, name, extra) {
  if (cond) pass += 1
  else fails.push(`${name}${extra ? ' — ' + extra : ''}`)
}

/* ---------- 1) snapValue ---------- */
ok(GRID_STEP === 10, 'GRID_STEP 默认 10')
ok(ALIGN_PX === 6, 'ALIGN_PX 默认 6')
ok(snapValue(0) === 0, 'snapValue(0) = 0')
ok(snapValue(13) === 10, 'snapValue(13) = 10', String(snapValue(13)))
ok(snapValue(16) === 20, 'snapValue(16) = 20', String(snapValue(16)))
ok(snapValue(-7) === -10, 'snapValue(-7) = -10（纯函数保持符号）')
ok(snapValue(7, 5) === 5, 'snapValue(7,5) = 5')
ok(snapValue(7, 0) === 7, 'snapValue(7,0) 非法 step 退化为取整')
ok(snapValue('12') === 10, 'snapValue 接受字符串数字')
ok(Number.isFinite(snapValue(NaN)), 'snapValue(NaN) 不返回 NaN')
ok(snapValue(undefined) === 0, 'snapValue(undefined) = 0')

/* ---------- 2) rectsIntersect ---------- */
const A = { x: 0, y: 0, w: 100, h: 50 }
ok(rectsIntersect(A, { x: 50, y: 20, w: 100, h: 50 }) === true, '矩形部分重叠 → 相交')
ok(rectsIntersect(A, { x: 100, y: 0, w: 10, h: 10 }) === false, '贴边不算相交（半开区间）')
ok(rectsIntersect(A, { x: 200, y: 0, w: 10, h: 10 }) === false, '完全分离 → 不相交')
ok(rectsIntersect(A, { x: 104, y: 52, w: 10, h: 10 }) === false, '分离时 pad=0 不相交')
ok(rectsIntersect(A, { x: 104, y: 52, w: 10, h: 10 }, 6) === true, 'pad=6 外扩后相交，pad=0 不相交')
ok(rectsIntersect(A, { x: 0, y: 0, w: 0, h: 0 }) === false, '零尺寸不算相交')
ok(rectsIntersect(A, null) === false, 'b 为空安全返回 false')
ok(rectsIntersect(A, A) === true, '与自身相交')

/* ---------- 3) pointInRect ---------- */
ok(pointInRect({ x: 10, y: 10 }, A) === true, '点在矩形内')
ok(pointInRect({ x: 0, y: 0 }, A) === true, '点在左上角（闭区间）')
ok(pointInRect({ x: 100, y: 50 }, A) === true, '点在右下角（闭区间）')
ok(pointInRect({ x: 100.5, y: 10 }, A) === false, '点在右外侧')
ok(pointInRect({ x: 10, y: -1 }, A) === false, '点在上外侧')

/* ---------- 4) snapBox 对齐优先 + 辅助线 ---------- */
// 已在 100 处的节点；把 103 的框吸附到 100（左对齐，阈值 6 内）
const r1 = snapBox({ x: 103, y: 200, w: 190, h: 92 }, [{ x: 100, y: 40, w: 190, h: 92 }], {
  step: 10,
  threshold: 6,
})
ok(r1.x === 100, 'snapBox 左对齐吸附到 100', 'x=' + r1.x)
ok(r1.guides.length === 1, 'snapBox 只命中 x 轴一条辅助线', 'guides=' + JSON.stringify(r1.guides))
ok(r1.guides[0] && r1.guides[0].axis === 'x', 'snapBox 辅助线 axis = x')
ok(r1.guides[0] && r1.guides[0].at === 100, 'snapBox 辅助线 at = 100', String(r1.guides[0]?.at))
ok(
  r1.guides[0] && r1.guides[0].from <= 200 && r1.guides[0].to >= 292,
  'snapBox 辅助线覆盖两个框的纵向范围',
  JSON.stringify(r1.guides[0]),
)

// 中心对齐：对方 100..290 中心 195；我的框 195-95=100 起 → 若 x=97 则中心 192，吸附到 195
const r2 = snapBox({ x: 97, y: 300, w: 190, h: 92 }, [{ x: 100, y: 40, w: 190, h: 92 }], {
  step: 10,
  threshold: 6,
})
ok(r2.x === 100, 'snapBox 中心/左对齐取最近命中（97→100）', 'x=' + r2.x)

// 右对齐：对方右沿 290；我的框右沿 287 → x=97
const r3 = snapBox({ x: 97, y: 300, w: 190, h: 92 }, [{ x: 100, y: 300, w: 190, h: 92 }], {
  step: 10,
  threshold: 6,
})
ok(r3.y === 300, 'snapBox 上对齐吸附到 300', 'y=' + r3.y)

/* ---------- 5) snapBox 网格回退（结果可以落在负区） ---------- */
const r4 = snapBox({ x: 203, y: 307, w: 190, h: 92 }, [], { step: 10, threshold: 6 })
ok(r4.x === 200, '无对齐时 x 吸网格 203→200', 'x=' + r4.x)
ok(r4.y === 310, '无对齐时 y 吸网格 307→310', 'y=' + r4.y)
ok(r4.guides.length === 0, '无对齐时没有辅助线')

// 无限画布：原点左上方是合法世界坐标。-30 已是 10 的倍数不动，-12 吸到 -10；
// 一旦被钳到 >= 0，向左/向上拖动就会变成「拖不动」。
const r5 = snapBox({ x: -30, y: -12, w: 190, h: 92 }, [], { step: 10, threshold: 6 })
ok(r5.x === -30, '负坐标保留：x = -30 原样不动', 'x=' + r5.x)
ok(r5.y === -10, '负坐标保留：y = -12 吸网格 → -10', 'y=' + r5.y)
ok(r5.guides.length === 0, '负区无对齐时同样没有辅助线')

const r6 = snapBox({ x: 103, y: -13, w: 190, h: 92 }, [{ x: 100, y: -200, w: 190, h: 92 }], {
  step: 10,
  threshold: 6,
})
ok(r6.x === 100, '对齐命中时该项不受网格影响', 'x=' + r6.x)
ok(r6.y === -10, '对齐未命中时 y 在负区走网格 → -10', 'y=' + r6.y)

/* ---------- 5b) snapBox 负区（无限画布） ---------- */
// ① 负区四角拖动：拖动框的左沿 -98 追对齐到对方左沿 -100；
//    纵向无对齐 → -104 吸网格到 -100。辅助线 at 必须是 -100，不能偷偷画到 0。
const n1 = snapBox({ x: -98, y: -104, w: 190, h: 92 }, [{ x: -100, y: -300, w: 190, h: 92 }], {
  step: 10,
  threshold: 6,
})
ok(n1.x === -100, '负区左对齐吸附到 -100（不被钳成 0）', 'x=' + n1.x)
ok(n1.y === -100, '负区纵向无对齐时吸网格 -104 → -100', 'y=' + n1.y)
ok(n1.guides.length === 1 && n1.guides[0].axis === 'x', '负区只命中一条 x 辅助线', JSON.stringify(n1.guides))
ok(n1.guides[0] && n1.guides[0].at === -100, '负区辅助线 at = -100', String(n1.guides[0]?.at))
ok(
  n1.guides[0] && n1.guides[0].from === -300 && n1.guides[0].to === -8,
  '负区辅助线 from/to 是真实世界坐标（-300 → -8）',
  JSON.stringify(n1.guides[0]),
)

// ② 正负混合的 others：一个节点在负区、一个在正区，取最近命中后落点仍在负区。
const n2 = snapBox(
  { x: -98, y: 500, w: 190, h: 92 },
  [
    { x: -100, y: -300, w: 190, h: 92 },
    { x: 100, y: 600, w: 190, h: 92 },
  ],
  { step: 10, threshold: 6 },
)
ok(n2.x === -100, '正负混合 others：取负区最近命中 -100', 'x=' + n2.x)
ok(n2.y === 500, '正负混合 others：y 无命中保持 500', 'y=' + n2.y)
ok(n2.guides[0] && n2.guides[0].at === -100, '正负混合 others：辅助线 at = -100', String(n2.guides[0]?.at))

// ③ guides 的 at 在负区、from/to 跨正负：纵向吸附到 -100，横向范围 40 → 490。
const n3 = snapBox({ x: 40, y: -96, w: 190, h: 92 }, [{ x: 300, y: -100, w: 190, h: 92 }], {
  step: 10,
  threshold: 6,
})
ok(n3.y === -100, '负区上对齐吸附到 -100', 'y=' + n3.y)
ok(n3.guides.length === 1 && n3.guides[0].axis === 'y', '负区命中一条 y 辅助线', JSON.stringify(n3.guides))
ok(n3.guides[0] && n3.guides[0].at === -100, '负区 y 辅助线 at = -100', String(n3.guides[0]?.at))
ok(
  n3.guides[0] && n3.guides[0].from === 40 && n3.guides[0].to === 490,
  '负区 y 辅助线 from/to 覆盖两框横向范围（40 → 490）',
  JSON.stringify(n3.guides[0]),
)

/* ---------- 6) canConnect ---------- */
ok(canConnect('source', 'transform', 'a', 'b') === true, 'source→transform 允许')
ok(canConnect('transform', 'sink', 'a', 'b') === true, 'transform→sink 允许')
ok(canConnect('start', 'source', 'a', 'b') === true, 'start→source 允许')
ok(canConnect('input', 'start', 'a', 'b') === false, '不能连入 start')
// 旧类型名 'source' 已不在七类闭集：normalize 返回 ''，按「类型缺失」放行（不误伤旧草稿）
ok(canConnect('source', 'start', 'a', 'b') === true, '旧类型名认不出时放行')
// 七类闭集（start/input/resource/vtable/operator/output/end）之后：output(=sink) 与 vtable(=schema)
// 都允许继续往下连，只有 end 是真正的终点；旧断言「sink/schema 不能连出」已随迁移失效。
ok(canConnect('output', 'end', 'a', 'b') === true, 'output 可以接到 end')
ok(canConnect('vtable', 'operator', 'a', 'b') === true, 'vtable 可以连出到算子')
ok(canConnect('end', 'operator', 'a', 'b') === false, 'end 不能连出')
ok(canConnect('resource', 'vtable', 'a', 'b') === true, 'resource→vtable 允许')
ok(canConnect('resource', 'operator', 'a', 'b') === false, 'resource 只能连到 vtable')
ok(canConnect('operator', 'resource', 'a', 'b') === false, 'resource 只能由 start 引出')
ok(canConnect('start', 'resource', 'a', 'b') === true, 'start→resource 允许')
ok(canConnect('transform', 'transform', 'a', 'a') === false, '不能自连')
ok(canConnect('transform', 'transform', 'a', 'b') === true, '同类型不同 id 允许')
ok(canConnect('', '', 'a', 'b') === true, '类型缺失时默认放行')
ok(canConnect('transform', 'schema', 'a', 'b') === true, '允许连入 schema')

/* ---------- 6b) A16 连接矩阵：resource 出边只有 vtable ---------- */
ok(
  RESOURCE_OUT_TARGET_TYPES.length === 1 && RESOURCE_OUT_TARGET_TYPES[0] === 'vtable',
  '矩阵：resource 出边允许表只有 vtable',
  JSON.stringify(RESOURCE_OUT_TARGET_TYPES),
)
for (const target of NODE_TYPES) {
  if (target === 'vtable') continue
  ok(
    canConnect('resource', target, 'r1', 'x1') === false,
    `矩阵：resource→${target} 被拒`,
  )
}
ok(
  connectProblem('resource', 'operator', 'r1', 'op1') ===
    '资源节点「r1」只能连到虚拟表，不能连「op1」',
  '文案：resource 连错与后端同句（带节点 id）',
  connectProblem('resource', 'operator', 'r1', 'op1'),
)
ok(
  connectProblem('operator', 'resource', 'op1', 'r1') ===
    '资源节点「r1」的入边来自「op1」，只能由开始节点引出',
  '文案：resource 入边来源与后端同句',
  connectProblem('operator', 'resource', 'op1', 'r1'),
)

/* ---------- 7) nodeStatus ---------- */
ok(nodeStatus({ status: 'ok' }) === 'ok', 'status=ok → ok')
ok(nodeStatus({ status: 'SUCCESS' }) === 'ok', 'status 大小写不敏感')
ok(nodeStatus({ status: 'warning' }) === 'warn', 'status=warning → warn')
ok(nodeStatus({ status: 'error' }) === 'warn', 'status=error → warn')
ok(nodeStatus({ status: 'draft' }) === 'idle', 'status=draft → idle')
ok(nodeStatus({ invalid: true }) === 'warn', 'invalid=true → warn')
ok(nodeStatus({ error: 'boom' }) === 'warn', 'error 有值 → warn')
ok(nodeStatus({ spec: { table: 't1' } }) === 'ok', 'spec 有键 → ok')
ok(nodeStatus({ spec: {} }) === 'idle', '空 spec → idle')
ok(nodeStatus({ spec: ['a'] }) === 'ok', 'spec 数组非空 → ok')
ok(nodeStatus({ spec: [] }) === 'idle', 'spec 空数组 → idle')
ok(nodeStatus({ inputs: [{ name: 'x' }] }) === 'ok', 'inputs 非空 → ok')
ok(nodeStatus({}) === 'idle', '什么信息都没有 → idle')
ok(nodeStatus(null) === 'idle', 'null 安全返回 idle')
ok(nodeStatus({ status: 'unknown', spec: { a: 1 } }) === 'ok', '未知 status 回退到 spec 推断')
ok(
  STATUS_TEXT.ok === '已配置' && STATUS_TEXT.warn === '有告警' && STATUS_TEXT.idle === '未配置',
  'STATUS_TEXT 文案齐全',
)

/* ---------- 7b) graphProblems 上屏文案（短句、不带内部类型名） ---------- */
const pDupStart = graphProblems(
  [
    { id: 's1', type: 'start' },
    { id: 's2', type: 'start' },
  ],
  [],
)
ok(
  pDupStart[0] === '画布里有 2 个开始节点，只允许 1 个',
  '文案：重复开始节点为短句、无（start）',
  pDupStart[0],
)

const pOutEdge = graphProblems(
  [
    { id: 's1', type: 'start' },
    { id: 'r1', type: 'resource' },
    { id: 'v1', type: 'vtable' },
  ],
  [{ from: 's1', to: 'v1' }],
)
ok(pOutEdge.length === 1, '开子句：出边不匹配只报 1 条', JSON.stringify(pOutEdge))
ok(
  (pOutEdge[0] || '').includes('出边应为 2 条，现有 1 条'),
  '文案：开始节点出边给目标/现有条数',
  pOutEdge[0],
)
ok(
  (pOutEdge[0] || '').includes('资源各连一条到虚拟表'),
  '文案：保留「资源各连一条到虚拟表」这层动作',
  pOutEdge[0],
)

const pRes = graphProblems(
  [
    { id: 's1', type: 'start' },
    { id: 'r1', type: 'resource' },
    { id: 'v1', type: 'vtable' },
    { id: 'o1', type: 'operator' },
  ],
  [
    { from: 's1', to: 'r1' },
    { from: 's1', to: 'v1' },
    { from: 'r1', to: 'o1' },
  ],
)
ok(
  pRes.length === 1 && pRes[0] === '资源节点「r1」只能连到虚拟表，不能连「o1」',
  '文案：资源连错只报一句、指出连到了谁',
  JSON.stringify(pRes),
)

const pCycle = graphProblems(
  [
    { id: 'a', type: 'operator' },
    { id: 'b', type: 'operator' },
  ],
  [
    { from: 'a', to: 'b' },
    { from: 'b', to: 'a' },
  ],
)
ok(
  pCycle.length === 1 && pCycle[0] === '存在环，请把这条线移到下游',
  '文案：成环说清「成环 + 怎么改」',
  JSON.stringify(pCycle),
)

const allProblemText = [...pDupStart, ...pOutEdge, ...pRes, ...pCycle].join(' ')
ok(
  !/（start）|（input）|（end）|vtable|未知类型/.test(allProblemText),
  '文案：问题清单不带内部类型名（vtable / （start） / 未知类型）',
  allProblemText,
)

/* ---------- 汇总 ---------- */
const total = pass + fails.length
if (fails.length) {
  console.log(`canvasKit 自检: ${pass}/${total} 通过，${fails.length} 失败`)
  for (const f of fails) console.log('  ✗ ' + f)
  process.exitCode = 1
} else {
  console.log(`canvasKit 自检: ${pass}/${total} 通过`)
}
