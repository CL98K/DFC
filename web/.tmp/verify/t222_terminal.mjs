// task-222 夹具：从 NodeTerminal.vue 原文里抠出 toBase64 / fromBase64 / pick 三个纯函数执行，
// 并对发送路径做静态断言（seq 自增时机、单帧字节上限、认证与帧形状）。
// 运行：node .tmp/verify/t222_terminal.mjs
import fs from 'node:fs'
import path from 'node:path'

const FILE = 'src/components/prod/NodeTerminal.vue'
const text = fs.readFileSync(path.resolve(FILE), 'utf8').replace(/\r\n/g, '\n')

let passed = 0
function ok(name, cond, extra) {
  if (!cond) {
    console.error('FAIL: ' + name + (extra === undefined ? '' : ' :: ' + extra))
    process.exitCode = 1
    return
  }
  passed += 1
  console.log('ok  ' + name)
}

function cutFunction(name) {
  const start = text.indexOf('function ' + name + '(')
  if (start < 0) throw new Error('function not found: ' + name)
  const brace = text.indexOf('{', start)
  let depth = 0
  for (let i = brace; i < text.length; i += 1) {
    const ch = text[i]
    if (ch === '{') depth += 1
    else if (ch === '}') {
      depth -= 1
      if (depth === 0) return text.slice(start, i + 1)
    }
  }
  throw new Error('unbalanced braces: ' + name)
}

const srcToBase64 = cutFunction('toBase64')
const srcFromBase64 = cutFunction('fromBase64')
const srcPick = cutFunction('pick')

const factory = new Function(
  'btoa',
  'atob',
  'Uint8Array',
  `${srcToBase64}\n${srcFromBase64}\n${srcPick}\nreturn { toBase64, fromBase64, pick }`,
)
const { toBase64, fromBase64, pick } = factory(btoa, atob, Uint8Array)

// ---- 1. 客户端 input 必须是严格 RFC 4648（规范 padding、非 URL-safe）
const payload = '中文abc\u0007'
const bytes = new TextEncoder().encode(payload)
const b64 = toBase64(bytes)
ok('base64 与 Node Buffer 完全一致（严格 RFC 4648）', b64 === Buffer.from(payload, 'utf8').toString('base64'), b64)
ok('base64 只含标准字母表且带规范 padding', /^[A-Za-z0-9+/]*={0,2}$/.test(b64) && b64.length % 4 === 0, b64)
ok('base64 可被严格解码器还原为同一 UTF-8 串', Buffer.from(b64, 'base64').toString('utf8') === payload)

// ---- 2. fromBase64 还原字节
const back = fromBase64(b64)
ok('fromBase64 还原字节长度一致', back.length === bytes.length, `${back.length} vs ${bytes.length}`)
ok('fromBase64 还原字节内容一致', Array.from(back).every((v, i) => v === bytes[i]))

// ---- 3. 跨帧半个汉字：服务端若改发 base64，stream 解码能拼回整字
const han = '中'
const hanBytes = new TextEncoder().encode(han)
const head = toBase64(hanBytes.subarray(0, 2))
const tail = toBase64(hanBytes.subarray(2))
const dec = new TextDecoder('utf-8')
const part1 = dec.decode(fromBase64(head), { stream: true })
const part2 = dec.decode(fromBase64(tail), { stream: true })
ok('半个汉字跨两帧流式解码拼回整字', part1 + part2 === han, JSON.stringify(part1 + part2))

// ---- 4. pick 同时认契约嵌套形状与 handler 扁平形状
ok('pick 读契约嵌套 data.session_id', pick({ type: 'ready', data: { session_id: 's1' } }, 'session_id') === 's1')
ok('pick 读扁平 session_id', pick({ type: 'ready', session_id: 's2' }, 'session_id') === 's2')
ok('pick 嵌套优先于扁平', pick({ data: { reason: 'a' }, reason: 'b' }, 'reason') === 'a')
ok('pick 缺字段返回 undefined', pick({ type: 'ack' }, 'reason') === undefined)
ok('pick 对 null 帧不抛', pick(null, 'x') === undefined)

// ---- 5. 发送路径静态断言
const sendFn = cutFunction('sendFrame')
ok('sendFrame 要求会话处于 active 且 readyState===1',
  sendFn.includes("if (phase.value !== 'active' || !socket || socket.readyState !== 1)"))
ok('sendFrame 单帧上限 4000 字节', text.includes('const MAX_FRAME_BYTES = 4000') && sendFn.includes('bytes.length > MAX_FRAME_BYTES'))
ok('sendFrame 检查 seq 上限 9007199254740991',
  text.includes('const MAX_SEQ = 9007199254740991') && sendFn.includes('lastSeq.value >= MAX_SEQ'))
const sendAt = sendFn.indexOf("socket.send(JSON.stringify({ type: 'input', seq, data: toBase64(bytes) }))")
const bumpAt = sendFn.indexOf('lastSeq.value = seq')
ok('input 帧形如 {type:"input",seq,data:<base64>}', sendAt > 0)
ok('seq 只在 send 成功之后才自增（失败不补发、不跳号）', bumpAt > sendAt, `send@${sendAt} bump@${bumpAt}`)
ok('input 的 seq 从 1 起自增', sendFn.includes('const seq = lastSeq.value + 1') && text.includes('const lastSeq = ref(0)'))
ok('回车用字符码 13（不写裸 \\r 转义）', text.includes('const ENTER = String.fromCharCode(13)') && !text.includes("'\\r'"))
ok('首帧是 auth 且 token 走帧体不放 URL',
  text.includes("ws.send(JSON.stringify({ type: 'auth', data: { token: getToken() } }))") &&
  !/node-terminal\/[^'"]*\?token=/.test(text))
ok('output 兼容纯文本与 base64 两种帧', text.includes('typeof frame.data_b64') && text.includes("frame.encoding === 'base64'") && text.includes("typeof data === 'string'"))
ok('输出上限 20 万字符并提示已裁剪', text.includes('const MAX_OUTPUT_CHARS = 200000') && text.includes('trimmed'))
ok('关闭原因来自服务端而不是自造成功态', text.includes("closedReason.value = shortReason(reason) || '服务端关闭了会话'"))
ok('卸载时断开会话（不自动重连）',
  text.includes('onBeforeUnmount(() => {') &&
  text.includes('teardownSocket()') &&
  text.includes('watch(\n  () => props.node?.id,') &&
  !/reconnect/.test(text))

console.log('\nassertions passed: ' + passed)
if (process.exitCode) {
  console.error('T222 TERMINAL CHECKS FAILED')
} else {
  console.log('ALL TERMINAL CHECKS OK')
}
