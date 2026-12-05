// task-244 夹具：nodes 订阅页参数透传 + resync 兜底复用 loadNodePage。
//
// 做法沿用 t241：读**真实源码**，只把 import 换成桩，写到同目录临时文件后动态 import，
// 断言跑在真实现上，而不是重写一份假实现。
//
// 配置：
//   T244_MUTATE=nopage        → 反证 a：client 的 _flushSubscribe 不合并页参数
//   T244_MUTATE=resyncpage1   → 反证 c：页面 resync 兜底丢掉冻结页身份、退回第一页
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'

const HERE = path.dirname(fileURLToPath(import.meta.url))
const WEB = path.resolve(HERE, '..', '..')
const MUTATE = process.env.T244_MUTATE || ''

let passed = 0
const failures = []
function ok(name, cond, extra) {
  if (cond) {
    passed += 1
    console.log('· ' + name)
  } else {
    failures.push(name + (extra === undefined ? '' : ' → ' + JSON.stringify(extra)))
    console.log('· FAIL ' + name + (extra === undefined ? '' : ' → ' + JSON.stringify(extra)))
  }
}

// ---------------------------------------------------------------- A. client.js
const clientSrc = fs.readFileSync(path.join(WEB, 'src', 'realtime', 'client.js'), 'utf8')
let clientCode = clientSrc.replace(
  "import { getToken } from '@/api/client'",
  "const getToken = () => 'stub-token'",
)
if (clientCode === clientSrc) throw new Error('client.js import 替换失败')
if (MUTATE === 'resyncsnapshot') {
  // 反证：subscribed 的 replay='resync' 又改回当整页快照喂 onSnapshot
  const before = clientCode
  clientCode = clientCode.replace(
    'this._deliverResync(topic, info.payload, resyncSeq, info.payload)',
    'if (this.handlers.onSnapshot) this.handlers.onSnapshot(topic, info.payload, resyncSeq)',
  )
  if (clientCode === before) throw new Error('MUTATE=resyncsnapshot 未命中 subscribed 的 replay=resync 分支')
}
if (MUTATE === 'nopage') {
  const before = clientCode
  clientCode = clientCode.replace(
    /      const options = this\.topicOptions\.get\(name\)[\s\S]*?\r?\n      \}\r?\n/,
    '',
  )
  if (clientCode === before) throw new Error('MUTATE=nopage 未命中 _flushSubscribe 选项合并段')
}

// ---------------------------------------------------------------- 桩 WebSocket
const sockets = []
class StubSocket {
  constructor(url) {
    this.url = url
    this.readyState = 0
    this.sent = []
    sockets.push(this)
  }
  send(text) {
    this.sent.push(JSON.parse(text))
  }
  close(code, reason) {
    this.readyState = 3
    if (this.onclose) this.onclose({ code, reason })
  }
  _open() {
    this.readyState = 1
    if (this.onopen) this.onopen({})
  }
  _msg(obj) {
    if (this.onmessage) this.onmessage({ data: JSON.stringify(obj) })
  }
  _frames(type) {
    return this.sent.filter((f) => f.type === type)
  }
}
globalThis.WebSocket = StubSocket
globalThis.location = { protocol: 'http:', host: '127.0.0.1:8899' }

const clientPath = path.join(HERE, '_t244_client_under_test.mjs')
fs.writeFileSync(clientPath, clientCode)
const { RealtimeClient } = await import(pathToFileURL(clientPath).href + '?v=' + Date.now())

const client = new RealtimeClient({
  onSnapshot() {},
  onResync() {},
  onClose() {},
})
client.start()
const sock = sockets[sockets.length - 1]
sock._open() // auth 首帧在 onopen 里发，不是构造时
ok('A0 建连后发出 auth 首帧', sock.sent[0]?.type === 'auth' && sock.sent[0]?.data?.token === 'stub-token', sock.sent[0])
sock._msg({ type: 'ready' })

client.subscribe([
  { topic: 'nodes', page: 1, size: 200, include_deleted: true, snapshot_id: 'snp_a' },
])
const item1 = sock._frames('subscribe').pop()?.data?.topics?.[0]
ok('A1 subscribe 帧带 page', item1?.page === 1, item1)
ok('A2 subscribe 帧带 size', item1?.size === 200, item1)
ok('A3 subscribe 帧带 include_deleted', item1?.include_deleted === true, item1)
ok('A4 subscribe 帧带 snapshot_id', item1?.snapshot_id === 'snp_a', item1)
ok('A5 未传的 status 不出现在帧里', item1 && !('status' in item1), item1)

// 页身份失效后页面只会「删键」：空串必须被丢弃，而不是把 "" 发给服务端（服务端判 common.bad_param）
client.setTopicOptions('nodes', { snapshot_id: '', status: '', page: 1, size: 200 })
client.subscribe([{ topic: 'nodes', page: 1, size: 200 }])
const item2 = sock._frames('subscribe').pop()?.data?.topics?.[0]
ok('A6 空串 snapshot_id 被删掉而不是发空串', item2 && !('snapshot_id' in item2), item2)
ok('A7 空串 status 被删掉而不是发空串', item2 && !('status' in item2), item2)
ok('A8 删键后 page/size 仍在', item2?.page === 1 && item2?.size === 200, item2)

// resync 帧必须把 snapshot_id / reason 交给 onResync（而不是只有 undefined payload）
let gotResync = null
client.handlers.onResync = (topic, info, seq) => {
  gotResync = { topic, info, seq }
}
sock._msg({
  type: 'resync',
  data: { topic: 'nodes', kind: 'nodes.resync', reason: 'frame too big', snapshot_id: 'snp_b', seq: 9 },
})
ok('A9 resync 帧把 snapshot_id 透传给 onResync', gotResync?.info?.snapshot_id === 'snp_b', gotResync)
ok('A10 resync 帧把 reason 透传给 onResync', gotResync?.info?.reason === 'frame too big', gotResync)
ok('A11 resync 帧把 kind 透传给 onResync', gotResync?.info?.kind === 'nodes.resync', gotResync)

let gotClose = null
client.handlers.onClose = (code, reason) => {
  gotClose = { code, reason }
}
sock.close(1013, 'server busy')
ok('A12 连接关闭时回调 onClose(code)', gotClose?.code === 1013, gotClose)

// ---------------------------------------------------------------- task-245：subscribed 应答里的 replay=resync
// 后端在整页超 64 KiB 时把订阅应答写成 {seq, replay:'resync', payload:{snapshot_id, reason}}，
// 它不是整页快照：必须走 onResync，绝不能被页面当成一页数据接管（否则 rows 清空白闪）。
let resyncFromSubscribed = null
let snapshotCalls = []
client.handlers.onSnapshot = (topic, payload, seq) => {
  snapshotCalls.push({ topic, payload, seq })
}
client.handlers.onResync = (topic, info, seq) => {
  resyncFromSubscribed = { topic, info, seq }
}
sock._msg({
  type: 'subscribed',
  data: {
    topics: {
      nodes: { seq: 12, replay: 'resync', payload: { snapshot_id: 'snp_c', reason: 'frame too big' } },
    },
  },
})
ok('A13 replay=resync 应答交给 onResync', resyncFromSubscribed?.info?.snapshot_id === 'snp_c', resyncFromSubscribed)
ok('A14 replay=resync 应答带出 reason', resyncFromSubscribed?.info?.reason === 'frame too big', resyncFromSubscribed)
ok('A15 replay=resync 应答带出 seq', resyncFromSubscribed?.seq === 12, resyncFromSubscribed)
ok('A16 replay=resync 应答**没有**喂给 onSnapshot', snapshotCalls.length === 0, snapshotCalls)

// c) 既有 replay='snapshot' 路径保持原样：整页快照仍走 onSnapshot
sock._msg({
  type: 'subscribed',
  data: { topics: { nodes: { seq: 13, replay: 'snapshot', payload: { snapshot_id: 'snp_d', items: [{ id: 'n1' }] } } } },
})
ok(
  'A17 replay=snapshot 仍走 onSnapshot 拿整页',
  snapshotCalls.length === 1 && snapshotCalls[0].payload?.snapshot_id === 'snp_d',
  snapshotCalls,
)
ok('A18 replay=snapshot 不触发 onResync', resyncFromSubscribed?.seq === 12, resyncFromSubscribed?.seq)

// c) 既有 replay='delta' 路径保持原样：逐条事件走 onEvent，不喂 onSnapshot
const deltaEvents = []
client.handlers.onEvent = (topic, kind, payload, seq) => {
  deltaEvents.push({ topic, kind, seq })
}
sock._msg({
  type: 'subscribed',
  data: {
    topics: {
      nodes: {
        seq: 30,
        replay: 'delta',
        events: [
          { seq: 29, kind: 'node.updated', payload: { id: 'n1' } },
          { seq: 30, kind: 'node.updated', payload: { id: 'n2' } },
        ],
      },
    },
  },
})
ok('A19 replay=delta 逐条走 onEvent', deltaEvents.length === 2, deltaEvents.length)
ok('A20 replay=delta 不喂 onSnapshot', snapshotCalls.length === 1, snapshotCalls.length)

// b) 没有 onResync 的老页面仍回退到 onSnapshot（行为不变）
const fallbackCalls = []
const legacy = new RealtimeClient({
  onSnapshot(topic, payload, seq) {
    fallbackCalls.push({ topic, payload, seq })
  },
})
legacy.start()
const legacySock = sockets[sockets.length - 1]
legacySock._open()
legacySock._msg({ type: 'ready' })
legacySock._msg({
  type: 'subscribed',
  data: {
    topics: { nodes: { seq: 21, replay: 'resync', payload: { snapshot_id: 'snp_e', reason: 'frame too big' } } },
  },
})
ok('A21 无 onResync 时 replay=resync 回退到 onSnapshot', fallbackCalls.length === 1, fallbackCalls.length)
ok('A22 回退时把 payload 原样交给 onSnapshot', fallbackCalls[0]?.payload?.snapshot_id === 'snp_e', fallbackCalls[0])
legacy.stop()

client.stop()

// ---------------------------------------------------------------- B. Nodes.vue
const vueSrc = fs.readFileSync(path.join(WEB, 'src', 'views', 'prod', 'Nodes.vue'), 'utf8')
const tagOpen = vueSrc.indexOf('<script setup>')
const tagClose = vueSrc.indexOf('</script>')
if (tagOpen < 0 || tagClose < 0) throw new Error('Nodes.vue 找不到 <script setup>')
let code = vueSrc.slice(tagOpen + '<script setup>'.length, tagClose)
if (MUTATE === 'resyncpage1') {
  const before = code
  code = code.replace('snapshotId: targetSnapshotId || ', 'snapshotId: ')
  if (code === before) throw new Error('MUTATE=resyncpage1 未命中 refreshPage 的冻结页身份')
}

const messages = []
const calls = { subscribe: [], unsubscribe: [], setTopicOptions: [], start: 0, stop: 0 }
const prod = {
  arrayOf: (v) => (Array.isArray(v) ? v : []),
  copyText: async () => true,
  errInfo: (e) => ({ message: String(e && e.message ? e.message : e), code: e && e.code ? e.code : null }),
  pageOf: (data, fallbackSize = 10) => ({
    items: Array.isArray(data && data.items) ? data.items : [],
    total: Number(data && data.total) || 0,
    page: Number(data && data.page) || 1,
    size: Number(data && data.size) || fallbackSize,
  }),
}
const session = { useSession: () => ({ user: { role: 'super', username: 'stub' }, can: () => true }) }
const format = {
  dash: (v) => (v === null || v === undefined || v === '' ? '—' : String(v)),
  fmtBytes: (v) => String(v),
  fmtInt: (v) => String(v),
  numOrUnknown: (v) => (v === null || v === undefined ? '—' : String(v)),
  parseTs: () => null,
  shortTime: (v) => String(v ?? '—'),
  sinceText: () => '—',
  statusText: (v) => String(v ?? '—'),
}
class StubRealtimeClient {
  constructor(handlers) {
    this.handlers = handlers
    globalThis.__T244_RTC__ = this
  }
  start() {
    calls.start += 1
  }
  stop() {
    calls.stop += 1
  }
  subscribe(topics) {
    calls.subscribe.push(topics)
  }
  unsubscribe(topics) {
    calls.unsubscribe.push(topics)
  }
  setTopicOptions(topic, options) {
    calls.setTopicOptions.push({ topic, options })
  }
}

// loadPage 通过 __T244__.loadPage 中转，测试里可以随时换实现（模块 import 时已解构，直接换属性无效）
globalThis.__T244__ = {
  messages: { warning: (m) => messages.push({ level: 'warning', message: m }), info() {}, success() {}, error() {} },
  nodes: {
    loadNodePage: (...args) => globalThis.__T244__.loadPage(...args),
    createNode: async () => ({}),
    deleteNode: async () => ({}),
    getNodeBootstrap: async () => ({}),
    getNodeLogs: async () => ({}),
    getNodeProcesses: async () => ({}),
    issueNodeToken: async () => ({}),
    listNodeIdentities: async () => ({}),
    putNodeQuota: async () => ({}),
    registerNodeOperation: async () => ({}),
    replaceNodeCredentials: async () => ({}),
  },
  loadPage: async () => ({ data: { items: [] }, snapshotId: '', refetched: false, clearedSnapshot: false, revoked: false }),
  prod,
  session,
  format,
  realtime: { RealtimeClient: StubRealtimeClient },
}

const replaceOnce = (from, to) => {
  const before = code
  code = code.replace(from, to)
  if (code === before) throw new Error('Nodes.vue 片段替换失败：' + String(from).slice(0, 50))
}

replaceOnce(
  "import { computed, onBeforeUnmount, onMounted, reactive, ref } from 'vue'",
  "import { computed, reactive, ref } from 'vue'\n" +
    'const onMounted = (fn) => { __hooks.mounted.push(fn) }\n' +
    'const onBeforeUnmount = (fn) => { __hooks.beforeUnmount.push(fn) }',
)
replaceOnce("import { ElMessage } from 'element-plus'", 'const ElMessage = __stub.messages')
replaceOnce("import ErrorAlert from '@/components/prod/ErrorAlert.vue'", '')
replaceOnce("import NodeOperations from '@/components/prod/NodeOperations.vue'", '')
replaceOnce("import NodeTerminal from '@/components/prod/NodeTerminal.vue'", '')
replaceOnce(
  /import \{\n(?:.|\n)*?\n\} from '@\/api\/nodes'/,
  'const { createNode, deleteNode, getNodeBootstrap, getNodeLogs, getNodeProcesses, issueNodeToken, listNodeIdentities, loadNodePage, putNodeQuota, registerNodeOperation, replaceNodeCredentials } = __stub.nodes',
)
replaceOnce("import { newIdempotencyKey } from '@/api/client'", 'const newIdempotencyKey = () => "idem"')
replaceOnce(
  "import { arrayOf, copyText, errInfo, pageOf } from '@/utils/prod'",
  'const { arrayOf, copyText, errInfo, pageOf } = __stub.prod',
)
replaceOnce("import { useSession } from '@/stores/session'", 'const { useSession } = __stub.session')
replaceOnce("import { RealtimeClient } from '@/realtime/client'", 'const { RealtimeClient } = __stub.realtime')
replaceOnce(
  /import \{\n(?:.|\n)*?\n\} from '@\/utils\/format'/,
  'const { dash, fmtBytes, fmtInt, numOrUnknown, parseTs, shortTime, sinceText, statusText } = __stub.format',
)

const preamble = `
const __hooks = { mounted: [], beforeUnmount: [] }
const __stub = globalThis.__T244__
`
const tail = `
export {
  load, onSnapshot, onEvent, onResync, onClose, onAuthLost, ensureClient,
  subscribeParams, syncSubscription, adoptPage, applyResult, resetPage, refreshPage,
  rows, listTotal, listOnline, snapshotId, snapshotNote, totalShown, onlineShown, __hooks,
}
`

const nodesPath = path.join(HERE, '_t244_nodes_under_test.mjs')
fs.writeFileSync(nodesPath, preamble + code + tail)
const mod = await import(pathToFileURL(nodesPath).href + '?v=' + Date.now())

// 挂载：load() → ensureClient() → subscribe(同一 page/size/filter)
await mod.__hooks.mounted[0]()
await new Promise((r) => setTimeout(r, 0))
const mountSub = calls.subscribe[0]?.[0]
ok('E1 挂载后订阅 nodes', mountSub?.topic === 'nodes', mountSub)
ok('E2 订阅 page=1', mountSub?.page === 1, mountSub)
ok('E3 订阅 size=200（与 HTTP 同页）', mountSub?.size === 200, mountSub)
ok('E4 订阅不带空串 status', mountSub && !('status' in mountSub), mountSub)
ok('E5 挂载建了连接', calls.start === 1, calls.start)

// b) 整页快照接管 rows / total / online_count（服务端口径覆盖整份过滤后清单）
mod.onSnapshot(
  'nodes',
  {
    snapshot_id: 'snp_x',
    page: 1,
    size: 200,
    total: 7,
    online_count: 5,
    items: [
      { id: 'n1', name: 'n1' },
      { id: 'n2', name: 'n2' },
    ],
  },
  4,
)
ok('B1 onSnapshot 接管 items 到 rows', mod.rows.value.length === 2, mod.rows.value.length)
ok('B2 onSnapshot 写回服务端 total', mod.listTotal.value === 7, mod.listTotal.value)
ok('B3 onSnapshot 写回服务端 online_count', mod.listOnline.value === 5, mod.listOnline.value)
ok('B4 onSnapshot 写回页身份', mod.snapshotId.value === 'snp_x', mod.snapshotId.value)
ok(
  'B5 概览用服务端口径（不是本页条数）',
  mod.totalShown.value === 7 && mod.onlineShown.value === 5,
  [mod.totalShown.value, mod.onlineShown.value],
)
ok(
  'B6 拿到的页身份同步进订阅选项',
  calls.setTopicOptions.some((c) => c.topic === 'nodes' && c.options.snapshot_id === 'snp_x'),
  calls.setTopicOptions,
)

// 另一页的快照不许接管（页身份不一致）
mod.onSnapshot('nodes', { snapshot_id: 'snp_other', total: 99, online_count: 99, items: [{ id: 'x' }] }, 5)
ok(
  'B7 页身份不一致的快照不接管',
  mod.rows.value.length === 2 && mod.listTotal.value === 7 && mod.snapshotId.value === 'snp_x',
  [mod.rows.value.length, mod.listTotal.value, mod.snapshotId.value],
)

// c) resync(带冻结页身份) → 用同一 page/size 走 HTTP，且不发新订阅
const pageCalls = []
globalThis.__T244__.loadPage = async (params) => {
  pageCalls.push(params)
  return {
    data: { snapshot_id: 'snp_y', total: 3, online_count: 1, items: [{ id: 'n9' }] },
    snapshotId: 'snp_y',
    refetched: true,
    clearedSnapshot: false,
    revoked: false,
  }
}
const subscribeBefore = calls.subscribe.length
await mod.onResync('nodes', { snapshot_id: 'snp_y', reason: 'frame too big' })
ok('C1 resync 走了一次 HTTP 取页', pageCalls.length === 1, pageCalls.length)
ok('C2 resync 带的 page 与页面一致', pageCalls[0]?.page === 1, pageCalls[0])
ok('C3 resync 带的 size 与页面一致（200）', pageCalls[0]?.size === 200, pageCalls[0])
ok('C4 resync 用的是服务端给的冻结页身份', pageCalls[0]?.snapshotId === 'snp_y', pageCalls[0])
ok('C5 resync 没有发新订阅', calls.subscribe.length === subscribeBefore, [subscribeBefore, calls.subscribe.length])
ok('C6 resync 后的页身份就是冻结页', mod.snapshotId.value === 'snp_y', mod.snapshotId.value)

// 无 snapshot_id 的 resync（老后端 page membership changed）→ 重新取第一页
pageCalls.length = 0
await mod.onResync('nodes', { snapshot_id: '', reason: 'page membership changed' })
ok('C7 无页身份的 resync 退回第一页（不带 snapshotId）', pageCalls.length === 1 && !pageCalls[0]?.snapshotId, pageCalls[0])

// d) 权限失效 → 清空本地页 + 退订
globalThis.__T244__.loadPage = async () =>
  ({
    data: null,
    snapshotId: '',
    refetched: false,
    clearedSnapshot: true,
    revoked: true,
    error: Object.assign(new Error('forbidden'), { status: 403, code: 403, err: 'node.forbidden' }),
  })
await mod.load()
ok('D1 撤权后 rows 清空', mod.rows.value.length === 0, mod.rows.value.length)
ok('D2 撤权后 total/online 归零', mod.listTotal.value === 0 && mod.listOnline.value === null, [mod.listTotal.value, mod.listOnline.value])
ok('D3 撤权后页身份清空', mod.snapshotId.value === '', mod.snapshotId.value)
ok('D4 撤权后发出退订', calls.unsubscribe.some((t) => Array.isArray(t) && t.includes('nodes')), calls.unsubscribe)
ok('D5 撤权后提示用户列表已清空', messages.some((m) => /权限已失效/.test(m.message)), messages)

// 卸载
ok('D6 注册了卸载钩子', typeof mod.__hooks.beforeUnmount[0] === 'function', typeof mod.__hooks.beforeUnmount[0])
mod.__hooks.beforeUnmount[0]()
ok('D7 卸载调用了 client.stop()', calls.stop === 1, calls.stop)

// ---------------------------------------------------------------- 汇总
console.log('')
console.log('assertions passed: ' + passed + ' / ' + (passed + failures.length))
if (failures.length) {
  console.log('FAILURES:')
  for (const f of failures) console.log('  - ' + f)
  if (MUTATE) {
    console.log('MUTATION ' + MUTATE + ': RED as expected，' + failures.length + ' 条断言失败')
    process.exit(0)
  }
  console.log('T244 CHECKS FAILED')
  process.exit(1)
}
if (MUTATE) {
  console.log('MUTATION ' + MUTATE + ': 仍然全绿 —— 反证无效（夹具没测到该分支）')
  process.exit(1)
}
console.log('ALL T244 CHECKS OK')