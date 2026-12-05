// task-237 夹具：NodeTerminal.vue 消费后端 ack 帧 + resize 改嵌套 data 形状。
// 运行：node .tmp/verify/t237_ack_resize.mjs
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

// ---- 1. clampSize 把 cols/rows 夹进 1..1000（越界服务端会关会话） ----
const clampSize = new Function(`${cutFunction('clampSize')}\nreturn clampSize`)()
ok('clampSize 小于下限取下限', clampSize(0, 20, 1000) === 20)
ok('clampSize 大于上限取上限', clampSize(5000, 20, 1000) === 1000)
ok('clampSize 小数四舍五入', clampSize(80.6, 20, 1000) === 81)
ok('clampSize 非法值回落下限', clampSize('x', 5, 1000) === 5)
ok('clampSize 结果永远是 1..1000 内整数', [0, 1, 999, 1000, 1001, 1e9, -5, NaN].every((v) => {
  const r = clampSize(v, 1, 1000)
  return Number.isInteger(r) && r >= 1 && r <= 1000
}))

// ---- 2. resize 发嵌套 data:{cols,rows}，不再发扁平 ----
const sendResize = cutFunction('sendResize')
ok('resize 帧是嵌套 data:{cols,rows}', /socket\.send\(JSON\.stringify\(\{ type: 'resize', data: \{ cols: .*rows: /.test(sendResize), sendResize.slice(0, 200))
ok('resize 不再发扁平 cols/rows', !/type: 'resize', cols:/.test(text))
ok('resize 只在 active 且 readyState===1 时发', sendResize.includes("phase.value !== 'active' || !socket || socket.readyState !== 1"))
ok('resize 用 clampSize 夹取 cols/rows', sendResize.includes('colsForWidth(') && sendResize.includes('rowsForHeight('))
ok('ready 之后发一次真实尺寸（nextTick(sendResize)）', text.includes('nextTick(sendResize)'))

// ---- 3. ack 帧只做显示：单调取大，不驱动渲染、不阻塞发送 ----
const onFrame = cutFunction('onFrame')
ok("onFrame 消费 ack 且单调取大", /type === 'ack'/.test(onFrame) && onFrame.includes('seq > lastAckSeq.value'))
ok('ack 记的是 pick(frame,"seq") 而非 last_acked_seq（ack 帧只有 seq）', onFrame.includes("Number(pick(frame, 'seq'))"))
const sendFrame = cutFunction('sendFrame')
ok('发送不等 ack（sendFrame 完全不看 lastAckSeq）', !sendFrame.includes('lastAckSeq'))
ok('ack 状态栏文案「已确认到帧 N」无 ack 显示 —', text.includes("已确认到帧 {{ lastAckSeq || '—' }}"))
ok('ack 不替代 output 渲染（onOutput 单独存在且不含 lastAckSeq）', text.includes('function onOutput(') && !cutFunction('onOutput').includes('lastAckSeq'))

// ---- 4. 既有硬约束未回退 ----
ok('单帧 ≤4000B 仍在', text.includes('const MAX_FRAME_BYTES = 4000') && sendFrame.includes('bytes.length > MAX_FRAME_BYTES'))
const sendAt = sendFrame.indexOf("socket.send(JSON.stringify({ type: 'input', seq, data: toBase64(bytes) }))")
const bumpAt = sendFrame.indexOf('lastSeq.value = seq')
ok('seq 仍只在 send 成功后自增', sendAt > 0 && bumpAt > sendAt, `send@${sendAt} bump@${bumpAt}`)
ok('断线不重连（无 reconnect）', !/reconnect/i.test(text))
ok('卸载拆 socket', text.includes('onBeforeUnmount(() => {') && text.includes('teardownSocket()'))
ok('常驻审计警示仍在', text.includes('按原始输入帧完整记入审计'))
ok('无 xterm 依赖', !/from ['"]xterm/.test(text) && !/@xterm/.test(text))

console.log('\nassertions passed: ' + passed)
if (process.exitCode) console.error('T237 CHECKS FAILED')
else console.log('ALL T237 CHECKS OK')
