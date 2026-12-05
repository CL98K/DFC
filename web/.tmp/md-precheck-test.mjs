// 发布前本地预检的行为夹具：直接 import 从 ModelDetail.vue 切出的原文模块
import { setGraph, publishProblems, publishProblemNodeId, PUBLISH_REQUIRED_KINDS } from './md-precheck-module.mjs'

let failed = 0
function check(name, cond, extra = '') {
  if (cond) {
    console.log(`ok ${name}`)
  } else {
    failed += 1
    console.log(`FAIL ${name} ${extra}`)
  }
}

const n = (id, type) => ({ id, type, title: id })
const e = (from, to) => ({ id: `${from}->${to}`, from, to })

// 0) 常量口径
check(
  'PUBLISH_REQUIRED_KINDS = start/input/end',
  JSON.stringify(PUBLISH_REQUIRED_KINDS) === JSON.stringify([['start', '开始'], ['input', '输入'], ['end', '结束']]),
  JSON.stringify(PUBLISH_REQUIRED_KINDS),
)

// 1) 空画布
setGraph([], [])
check('空画布 → 1 条「画布还是空的」', publishProblems.value.length === 1 && publishProblems.value[0].includes('画布还是空的'), JSON.stringify(publishProblems.value))
check('空画布 → 无高亮节点', publishProblemNodeId.value === '', publishProblemNodeId.value)

// 2) 空草稿常见的 start + operator + output（缺 input、end）——就是 lead 说的必踩 409 那种
setGraph([n('s', 'start'), n('o', 'operator'), n('t', 'output')], [e('s', 'o'), e('o', 't')])
check(
  'start+operator+output → 报缺 输入/结束 共 2 条',
  publishProblems.value.length === 2 &&
    publishProblems.value.some((p) => p.includes('输入')) &&
    publishProblems.value.some((p) => p.includes('结束')),
  JSON.stringify(publishProblems.value),
)
check('start+operator+output → 高亮为空（缺节点无单一嫌疑节点）', publishProblemNodeId.value === '', publishProblemNodeId.value)

// 3) 完整合法主干 start → input → vtable → operator → output → end
const GOOD = [n('s', 'start'), n('i', 'input'), n('v', 'vtable'), n('o', 'operator'), n('t', 'output'), n('x', 'end')]
const GOOD_E = [e('s', 'i'), e('i', 'v'), e('v', 'o'), e('o', 't'), e('t', 'x')]
setGraph(GOOD, GOOD_E)
check('完整主干 → 0 条问题', publishProblems.value.length === 0, JSON.stringify(publishProblems.value))
check('完整主干 → 无高亮', publishProblemNodeId.value === '', publishProblemNodeId.value)

// 4) 两个 input：重复由 graphProblems 报，高亮指向后出现的那个
setGraph([n('s', 'start'), n('i1', 'input'), n('i2', 'input'), n('v', 'vtable'), n('o', 'operator'), n('t', 'output'), n('x', 'end')], [
  e('s', 'i1'),
  e('i1', 'v'),
  e('v', 'o'),
  e('o', 't'),
  e('t', 'x'),
])
check(
  '两个 input → graphProblems 报「只允许 1 个」且总数仍 1 条',
  publishProblems.value.length === 1 && publishProblems.value[0].includes('只允许 1 个'),
  JSON.stringify(publishProblems.value),
)
check('两个 input → 高亮第二个 input', publishProblemNodeId.value === 'i2', publishProblemNodeId.value)

// 5) resource 只能连 vtable：start 出边 = 1 + 资源数
setGraph(
  [n('s', 'start'), n('r', 'resource'), n('i', 'input'), n('v', 'vtable'), n('o', 'operator'), n('t', 'output'), n('x', 'end')],
  [e('s', 'i'), e('s', 'r'), e('r', 'o'), e('i', 'v'), e('v', 'o'), e('o', 't'), e('t', 'x')],
)
check(
  'resource 连到 operator → 报「只能连到虚拟表」',
  publishProblems.value.some((p) => p.includes('虚拟表')),
  JSON.stringify(publishProblems.value),
)
check('resource 连错 → 高亮该 resource', publishProblemNodeId.value === 'r', publishProblemNodeId.value)

// 5b) start 出边数不对（有 resource 但没给 start 加边）
setGraph([n('s', 'start'), n('r', 'resource'), n('i', 'input'), n('v', 'vtable'), n('t', 'output'), n('x', 'end')], [
  e('s', 'i'),
  e('r', 'v'),
  e('i', 'v'),
  e('v', 't'),
  e('t', 'x'),
])
check(
  'start 出边数 ≠ 1+资源数 → 报开始节点出边',
  publishProblems.value.some((p) => p.includes('出边')),
  JSON.stringify(publishProblems.value),
)
check('start 出边数不对 → 高亮 start', publishProblemNodeId.value === 's', publishProblemNodeId.value)

// 6) 回边（成环）
setGraph(GOOD, [...GOOD_E, e('x', 'v')])
check('存在回边 → 报成环', publishProblems.value.some((p) => p.includes('回边') || p.includes('环')), JSON.stringify(publishProblems.value))

// 7) 旧类型（source/transform/sink）归一化后不误报（迁移 0069 的历史模型）
setGraph([n('s', 'start'), n('i', 'source'), n('v', 'schema'), n('o', 'transform'), n('t', 'sink'), n('x', 'end')], [
  e('s', 'i'),
  e('i', 'v'),
  e('v', 'o'),
  e('o', 't'),
  e('t', 'x'),
])
check('旧类型 source/schema/transform/sink → 归一化后 0 条问题', publishProblems.value.length === 0, JSON.stringify(publishProblems.value))

if (failed) {
  console.log(`FAILED: ${failed} 条断言不通过`)
  process.exit(1)
}
console.log('PASSED: 发布前本地预检 15 条断言全部通过（原文切片直接 import，未改写逻辑）')
