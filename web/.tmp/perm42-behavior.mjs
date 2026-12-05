// task-42 行为夹具：把 web/src/stores/session.js 里真实的 judge/levelFromMatrix/levelOf/can
// 抽出来跑，矩阵用后端 dfc/services/auth/perm.py 的 default_levels 真值（.tmp/perm-fixture.json）。
import { readFileSync } from 'node:fs'

const src = readFileSync('src/stores/session.js', 'utf8')
const start = src.indexOf('  function judge(')
const end = src.indexOf('\n  return {', start)
if (start < 0 || end < 0 || end <= start) {
  console.error('FAIL: 抽不到 judge..can 区段')
  process.exit(1)
}
const code = src.slice(start, end)

const normalizeLevel = (v) => {
  const t = typeof v === 'string' ? v.trim().toLowerCase() : ''
  return t === 'full' || t === 'read' ? t : 'none'
}

function makeStore(role, matrix) {
  const user = { value: role ? { role } : null }
  const permMatrix = { value: matrix }
  // eslint-disable-next-line no-new-func
  const factory = new Function('user', 'permMatrix', 'normalizeLevel', code + '\nreturn { can, levelOf }')
  return factory(user, permMatrix, normalizeLevel)
}

const fixture = JSON.parse(readFileSync('.tmp/perm-fixture.json', 'utf8'))
const actions = fixture.actions
if (actions.length !== 33) {
  console.error(`FAIL: 期望 33 个动作，实际 ${actions.length}`)
  process.exit(1)
}

const ROLES = ['super', 'auditor', 'normal']
// 17 处调用点：文件:行 → [action_id, intent]
const CALLS = [
  ['src/views/prod/Alerts.vue:292', 'execution.control', 'maintenance'],
  ['src/views/prod/Datasources.vue:546', 'datasource.connection.manage', 'maintenance'],
  ['src/views/prod/ExecutionDetail.vue:501', 'execution.control', 'maintenance'],
  ['src/views/prod/Executions.vue:181', 'execution.control', 'maintenance'],
  ['src/views/prod/FlowDetail.vue:490', 'flow.draft.write', 'maintenance'],
  ['src/views/prod/FlowDetail.vue:491', 'flow.publish', 'maintenance'],
  ['src/views/prod/FlowDetail.vue:492', 'execution.control', 'maintenance'],
  ['src/views/prod/Lineage.vue:498', 'lineage.correct', 'maintenance'],
  ['src/views/prod/ModelDetail.vue:793', 'model.draft.write', 'maintenance'],
  ['src/views/prod/ModelDetail.vue:794', 'model.publish', 'maintenance'],
  ['src/views/prod/Models.vue:313', 'model.draft.write', 'maintenance'],
  ['src/views/prod/Nodes.vue:811', 'node.operate', 'maintenance'],
  ['src/views/prod/Permissions.vue:550', 'identity.manage', 'maintenance'],
  ['src/views/prod/Resources.vue:877', 'datasource.connection.manage', 'maintenance'],
  ['src/views/prod/Settings.vue:228', 'identity.manage', 'maintenance'],
  ['src/views/prod/Workspaces.vue:385', 'identity.manage', 'maintenance'],
  ['src/views/prod/Workspaces.vue:387', 'identity.read', 'read'],
]

const judgeBackend = (level, intent) =>
  intent === 'read' ? level === 'read' || level === 'full' : level === 'full'

let fails = 0
const rows = []
for (const [where, action, intent] of CALLS) {
  const cells = []
  for (const role of ROLES) {
    const matrix = {}
    for (const a of actions) matrix[a] = { ...fixture.matrix[a] }
    const store = makeStore(role, matrix)
    const got = store.can(action, intent)
    // 期望：super 短路为 true；其余按后端真实等级 + 同一判定口径
    const expected = role === 'super' ? true : judgeBackend(fixture.matrix[action][role], intent)
    if (got !== expected) {
      fails += 1
      cells.push(`${role}:${got}!=${expected}`)
    } else {
      cells.push(`${role}:${got ? 'T' : 'F'}`)
    }
  }
  rows.push(`  ${where.padEnd(42)} ${action.padEnd(30)} ${intent.padEnd(12)} ${cells.join(' ')}`)
}
console.log(`17 处调用点 × super/auditor/normal（T=有权限 F=无权限）：`)
console.log(rows.join('\n'))

// 负数用例：非 super 下历史中文坐标、单参别名、组名不一致 一律 false 且不抛异常
const negatives = []
for (const role of ['auditor', 'normal']) {
  const matrix = {}
  for (const a of actions) matrix[a] = { ...fixture.matrix[a] }
  const store = makeStore(role, matrix)
  const cases = [
    ['历史中文坐标', () => store.can('融合模型', '发布模型包', 'maintenance')],
    ['历史中文坐标(读取)', () => store.can('融合模型', '新建 / 编辑草稿', 'read')],
    ['单参别名 run', () => store.can('run')],
    ['单参别名 edit_model', () => store.can('edit_model', 'maintenance')],
    ['组名与动作不一致', () => store.can('flow', 'model.publish', 'maintenance')],
    ['未知动作', () => store.can('model.publishhh', 'maintenance')],
    ['空动作', () => store.can('', 'maintenance')],
  ]
  for (const [label, fn] of cases) {
    let got
    try {
      got = fn()
    } catch (e) {
      got = `THROW(${e && e.message})`
    }
    if (got !== false) {
      fails += 1
      negatives.push(`  ${role.padEnd(8)} ${label.padEnd(20)} ${got}  << 期望 false`)
    } else {
      negatives.push(`  ${role.padEnd(8)} ${label.padEnd(20)} false`)
    }
  }
}
// 未登录
{
  const store = makeStore(null, {})
  const got = store.can('model.publish', 'maintenance')
  if (got !== false) {
    fails += 1
    negatives.push(`  anonymous model.publish       ${got}  << 期望 false`)
  } else {
    negatives.push(`  anonymous model.publish       false`)
  }
}
console.log('负数用例（期望一律 false，不抛异常）：')
console.log(negatives.join('\n'))

// 正确写法三形态
const shape = []
{
  const matrix = {}
  for (const a of actions) matrix[a] = { ...fixture.matrix[a] }
  const store = makeStore('normal', matrix)
  const checks = [
    [`can('model.draft.write')`, store.can('model.draft.write'), true],
    [`can('model.draft.write','maintenance')`, store.can('model.draft.write', 'maintenance'), true],
    [`can('model.draft.write','read')`, store.can('model.draft.write', 'read'), true],
    [`can('model','model.draft.write','read')`, store.can('model', 'model.draft.write', 'read'), true],
    [`can('model.publish')`, store.can('model.publish'), false],
    [`can('identity.read','read')`, store.can('identity.read', 'read'), false],
  ]
  for (const [label, got, want] of checks) {
    if (got !== want) {
      fails += 1
      shape.push(`  ${label.padEnd(42)} ${got} != ${want}  <<`)
    } else {
      shape.push(`  ${label.padEnd(42)} ${got}`)
    }
  }
}
console.log('正常写法三形态（normal 角色）：')
console.log(shape.join('\n'))

if (fails) {
  console.log(`FAILED: ${fails} 个断言不通过`)
  process.exit(1)
}
console.log(
  `PASSED: ${CALLS.length} 处调用点 × ${ROLES.length} 角色 = ${CALLS.length * ROLES.length} 条断言；负数用例 ${negatives.length} 条；正常写法 ${shape.length} 条`,
)
