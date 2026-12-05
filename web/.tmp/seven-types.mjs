// 七类节点迁移夹具：纯函数断言，不碰 DOM、不起服务。
// 用法：cd web && node .tmp/seven-types.mjs
import {
  NODE_TYPES, LEGACY_TYPE_MAP, normalizeNodeType, connectProblem, canConnect,
  wouldCreateCycle, hasCycle, graphProblems,
} from '../src/canvas/canvasKit.js'
import { autoLayout } from '../src/canvas/useLayout.js'

let pass = 0
const fails = []
function ok(name, cond, extra) {
  if (cond) { pass++; return }
  fails.push(name + (extra === undefined ? '' : ' :: ' + JSON.stringify(extra)))
}
function eq(name, got, want) { ok(name, JSON.stringify(got) === JSON.stringify(want), { got, want }) }

// ── 1. 归一化：旧七类逐条映射，新七类原样通过，未知类型返回空 ──────────
const legacy = { source: 'input', structure: 'vtable', schema: 'vtable', transform: 'operator', router: 'operator', sink: 'output' }
let mapOk = 0
for (const [old, want] of Object.entries(legacy)) {
  if (normalizeNodeType(old) === want) mapOk++
  else fails.push(`legacy ${old} -> ${want} (got ${normalizeNodeType(old)})`)
}
eq('legacy map size', Object.keys(LEGACY_TYPE_MAP).length, 6)
let newOk = 0
for (const t of NODE_TYPES) if (normalizeNodeType(t) === t) newOk++
eq('new types passthrough', newOk, 7)
eq('unknown -> empty', normalizeNodeType('nonsense'), '')
eq('undefined -> empty', normalizeNodeType(undefined), '')

// ── 2. 连线合法性：资源只能 start→resource→vtable ────────────────────
ok('resource -> operator 被拒', connectProblem('resource', 'operator', 'r1', 'o1') !== '', connectProblem('resource', 'operator', 'r1', 'o1'))
ok('resource -> operator 原因含「虚拟表」', /虚拟表/.test(connectProblem('resource', 'operator', 'r1', 'o1')))
eq('start -> resource 放行', connectProblem('start', 'resource', 's1', 'r1'), '')
eq('resource -> vtable 放行', connectProblem('resource', 'vtable', 'r1', 'v1'), '')
eq('operator -> resource 被拒(非 start 来源)', connectProblem('operator', 'resource', 'o1', 'r1') !== '', true)
ok('自连被拒', connectProblem('operator', 'operator', 'o1', 'o1') !== '')
ok('指向 start 被拒', connectProblem('operator', 'start', 'o1', 's1') !== '')
ok('从 end 出边被拒', connectProblem('end', 'operator', 'e1', 'o1') !== '')
eq('旧名也走同一套规则(transform->sink 放行)', connectProblem('transform', 'sink', 'a', 'b'), '')
eq('canConnect 与 connectProblem 互补', canConnect('resource', 'operator', 'r1', 'o1'), false)
ok('旧名 sink(target) 作为资源目标被拒', connectProblem('resource', 'sink', 'r1', 'x1') !== '', connectProblem('resource', 'sink', 'r1', 'x1'))

// ── 3. 回边检测 ───────────────────────────────────────────────────────
const chain = [{ id: 'e1', from: 'a', to: 'b' }, { id: 'e2', from: 'b', to: 'c' }]
eq('c -> a 成环', wouldCreateCycle(chain, 'c', 'a'), true)
eq('a -> c 不成环', wouldCreateCycle(chain, 'a', 'c'), false)
eq('a -> a 自连视为环', wouldCreateCycle(chain, 'a', 'a'), true)
eq('hasCycle 无环 false', hasCycle([{ id: 'a' }, { id: 'b' }], chain), false)
eq('hasCycle 有环 true', hasCycle([{ id: 'a' }], [{ id: 'e1', from: 'a', to: 'a' }]), true)

// ── 4. 结构自查：对齐后端 _structure_problems ────────────────────────
const n = (id, type) => ({ id, type, title: id })
const twoStarts = graphProblems([n('s1', 'start'), n('s2', 'start'), n('i1', 'input')], [])
ok('两个 start 被报', twoStarts.some((p) => /开始/.test(p)), twoStarts)
const twoEnds = graphProblems([n('e1', 'end'), n('e2', 'end')], [])
ok('两个 end 被报', twoEnds.some((p) => /结束/.test(p)), twoEnds)
const twoInputs = graphProblems([n('i1', 'input'), n('i2', 'input')], [])
ok('两个 input 被报', twoInputs.some((p) => /输入/.test(p)), twoInputs)

// start 出边数 = 1 + 资源数
const s1 = [n('s1', 'start'), n('i1', 'input'), n('r1', 'resource'), n('v1', 'vtable')]
const badOut = graphProblems(s1, [{ id: 'e1', from: 's1', to: 'i1' }])
ok('start 出边数少一条被报', badOut.some((p) => /出边/.test(p)), badOut)
const goodOut = graphProblems(s1, [
  { id: 'e1', from: 's1', to: 'i1' },
  { id: 'e2', from: 's1', to: 'r1' },
  { id: 'e3', from: 'i1', to: 'v1' },
  { id: 'e4', from: 'r1', to: 'v1' },
])
eq('1 主干 + 1 资源 = 2 条出边合规', goodOut, [])
const noResource = graphProblems([n('s1', 'start'), n('i1', 'input'), n('o1', 'output')], [
  { id: 'e1', from: 's1', to: 'i1' },
  { id: 'e2', from: 'i1', to: 'o1' },
  { id: 'e3', from: 'o1', to: 'i1' },
])
ok('回边被报', noResource.some((p) => /回边|成环/.test(p)), noResource)

// ── 5. 自动排版：无资源节点时落在主干列上，且结果稳定 ─────────────────
const mainNodes = [
  n('s1', 'start'), n('i1', 'input'), n('v1', 'vtable'),
  n('op1', 'operator'), n('o1', 'output'), n('e1', 'end'),
]
const mainEdges = [
  { id: 'e1', from: 's1', to: 'i1' }, { id: 'e2', from: 'i1', to: 'v1' },
  { id: 'e3', from: 'v1', to: 'op1' }, { id: 'e4', from: 'op1', to: 'o1' },
  { id: 'e5', from: 'o1', to: 'e1' },
]
const L1 = autoLayout(mainNodes, mainEdges)
const L2 = autoLayout(mainNodes, mainEdges)
eq('排版结果可复现', L1.positions, L2.positions)
const xa = (id) => L1.positions[id].x
ok('start 在最左', xa('s1') < xa('i1'), L1.positions)
ok('主干 x 单调递增', xa('i1') < xa('v1') && xa('v1') < xa('op1') && xa('op1') < xa('o1') && xa('o1') < xa('e1'), {
  i1: xa('i1'), v1: xa('v1'), op1: xa('op1'), o1: xa('o1'), e1: xa('e1'),
})

// 带资源节点：资源不能抢主干的列（落在主干之后、贴同列/近旁）
const resNodes = [n('s1', 'start'), n('i1', 'input'), n('r1', 'resource'), n('v1', 'vtable'), n('o1', 'output')]
const resEdges = [
  { id: 'e1', from: 's1', to: 'i1' }, { id: 'e2', from: 's1', to: 'r1' },
  { id: 'e3', from: 'i1', to: 'v1' }, { id: 'e4', from: 'r1', to: 'v1' }, { id: 'e5', from: 'v1', to: 'o1' },
]
const LR = autoLayout(resNodes, resEdges)
ok('资源节点在主干的右侧(不左于 input)', LR.positions.r1.x >= LR.positions.i1.x, LR.positions)
ok('资源节点不与 input 完全重叠', !(LR.positions.r1.x === LR.positions.i1.x && LR.positions.r1.y === LR.positions.i1.y), LR.positions)

console.log(`assertions passed: ${pass}`)
if (fails.length) {
  console.log(`FAILED ${fails.length}:`)
  for (const f of fails) console.log('  - ' + f)
  process.exit(1)
}
console.log('ALL SEVEN-TYPE CHECKS OK')
