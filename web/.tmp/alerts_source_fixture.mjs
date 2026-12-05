import fs from 'node:fs'

const src = fs.readFileSync('src/views/prod/Alerts.vue', 'utf8').replace(/\r\n/g, '\n')
const start = src.indexOf('const NUMERIC_ONLY')
const tail = src.indexOf('\n}\n', src.indexOf('function sourceOf(row)'))
const block = src.slice(start, tail + 3)
const factory = new Function(block + '\nreturn { executionRefOf, sourceOf, NUMERIC_ONLY }')
const { executionRefOf, sourceOf, NUMERIC_ONLY } = factory()

let n = 0
function eq(name, got, want) {
  const g = JSON.stringify(got)
  const w = JSON.stringify(want)
  n += 1
  if (g !== w) { console.log('FAIL ' + name + ': got ' + g + ' want ' + w); process.exitCode = 1 }
  else console.log('ok ' + n + ' ' + name + ' -> ' + g)
}

// 1 执行失败：显式 execution_id
eq('执行失败(execution_id)', sourceOf({ execution_id: 'exec_abc123', type: 'exec.step_failed', state_domain: 'execution' }),
  { kind: 'execution', id: 'exec_abc123', text: 'exec_abc123' })
// 2 存量兼容：无 execution_id，target 是执行 id（后端 _execution_ref 语义）
eq('存量 target 当执行 id', sourceOf({ target: 'exec_789', type: 'source.no_data', state_domain: 'execution', resource_kind: 'flow_source' }),
  { kind: 'execution', id: 'exec_789', text: 'exec_789' })
// 3 纯数字 target 不当执行 id
eq('纯数字 target 不链执行', sourceOf({ target: '42', type: 'exec.step_failed', state_domain: 'execution' }).kind, 'none')
eq('纯数字 target 文本保留', sourceOf({ target: '42', type: 'exec.step_failed', state_domain: 'execution' }).text, '42')
// 4 节点类：node_id 优先
eq('节点失联(node_id)', sourceOf({ node_id: 'node_83b6', type: 'node.heartbeat_lost', state_domain: 'execution', target: 'node_83b6' }),
  { kind: 'node', id: 'node_83b6', text: 'node_83b6' })
// 5 节点运维：resource_kind=node_operation 且只有 target，不能被当成执行 id
eq('节点运维(node_operation)', sourceOf({ resource_kind: 'node_operation', target: 'wsl-ubuntu2004', type: 'node_op.stop_failed', state_domain: 'execution' }),
  { kind: 'node', id: 'wsl-ubuntu2004', text: 'wsl-ubuntu2004' })
eq('节点运维不进 executionRef', executionRefOf({ resource_kind: 'node_operation', target: 'wsl-ubuntu2004', state_domain: 'execution' }), '')
// 6 业务空间类
eq('业务空间', sourceOf({ workspace_id: 'ws_42', type: 'workspace.quota_exceeded', state_domain: 'metrics' }),
  { kind: 'workspace', id: 'ws_42', text: 'ws_42' })
// 7 流程类
eq('流程', sourceOf({ flow_id: 'flow_9', type: 'publication.failed', resource_kind: 'flow', state_domain: 'publication' }),
  { kind: 'flow', id: 'flow_9', text: 'flow_9' })
// 8 数据源类（后端目前不写这个 kind；若将来写了要能点）
eq('数据源(将来)', sourceOf({ resource_kind: 'datasource', resource_id: 'ds_7', type: 'datasource.unreachable', state_domain: 'metrics' }),
  { kind: 'datasource', id: 'ds_7', text: 'ds_7' })
// 9 无源可跳：retention 组件名 target
eq('retention 无源', sourceOf({ scope: 'platform', target: 'dfc-sched/retention', type: 'retention.failed', state_domain: 'metrics' }),
  { kind: 'none', id: '', text: 'dfc-sched/retention' })
// 10 空行
eq('空 row', sourceOf(null), { kind: 'none', id: '', text: '' })
// 11 正则本身
eq('NUMERIC_ONLY 匹配', NUMERIC_ONLY.test('123'), true)
eq('NUMERIC_ONLY 不匹配 exec', NUMERIC_ONLY.test('exec_1'), false)
// 12 节点类 target 优先于 workspace
eq('节点优先于业务空间', sourceOf({ node_id: 'node_1', workspace_id: 'default' }).kind, 'node')

console.log(process.exitCode ? 'FAILURES at assertion count ' + n : 'assertions passed: ' + n)
console.log(process.exitCode ? 'ALERTS SOURCE CHECKS FAILED' : 'ALL ALERTS SOURCE CHECKS OK')
