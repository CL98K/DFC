<!--
  节点 · 交互终端（组件）

  契约：docs/design/接口契约.md §9.13.2（端点 700-702 行；帧协议 1864-1882 行）
  · POST /api/v1/nodes/{id}/terminal-sessions        建会话（I；super + node.operate）
  · WS   /api/v1/node-terminal/{session_id}          首帧 {type:"auth",data:{token}}，5 秒内必须到
  · GET  /api/v1/nodes/{id}/terminal-sessions/{sid}  会话元数据（只回状态与关闭原因）

  设计约束（照契约执行，不要"顺手优化"掉）：
  · 一次会话一个 PTY，断线即关闭：不自动重连、不回放、输出不落盘。关窗就是结束会话。
  · 会话命令按原始输入帧完整记入审计，可能含口令/私钥 —— 组件顶部必须常驻这条预警。
  · 客户端 input 的 data 是严格 RFC 4648 base64（解码后须合法 UTF-8），seq 在同一会话内
    严格递增、重复或倒退会被服务端直接关会话，所以这里只在 send 成功之后自增，绝不补发。
  · 服务端 output 帧的 data 是已解码文本（dfc/services/node/terminal.py:626 每 chunk 独立
    decode，跨 chunk 的半个汉字服务端已替换）；若将来改成 base64（帧带 data_b64 或
    encoding:"base64"），这里同样按增量 UTF-8 复原，不用改协议。
  · 服务端每处理一帧 input 就回一帧 {"type":"ack","seq":n}（dfc/services/node/terminal.py:801）。
    这里只把它记成 lastAckedSeq、在状态栏显示「已确认到帧 N」（没有 ack 显示 —）；既不用它
    驱动 output 渲染，也不在收到 ack 前阻塞发送 —— 后端没有流控窗口，别自造一个。
  · resize 帧按契约发嵌套 {"type":"resize","data":{"cols":n,"rows":n}}（后端 _frame_resize
    两种形状都收：先读 payload["data"]，再回落扁平 cols/rows）。cols/rows 须为非布尔整数
    1..1000，越界服务端会直接关会话，所以这里先夹到范围内再发。
-->
<template>
  <div class="term">
    <div class="term-bar">
      <span class="term-node">{{ nodeTitle }}</span>
      <span class="term-sep">·</span>
      <span>{{ phaseText }}</span>
      <template v-if="sessionId">
        <span class="term-sep">·</span>
        <span>会话 <span class="mono">{{ sessionId }}</span></span>
      </template>
      <template v-if="expiresText">
        <span class="term-sep">·</span>
        <span>到期 {{ expiresText }}</span>
      </template>
      <template v-if="lastSeq">
        <span class="term-sep">·</span>
        <span>
          已发 {{ lastSeq }} 帧 · 已确认到帧 {{ lastAckSeq || '—' }}
        </span>
      </template>
    </div>

    <div v-if="notice" class="term-notice">{{ notice }}</div>

    <div
      ref="termBox"
      class="term-box"
      :class="{ focused }"
      tabindex="0"
      role="application"
      aria-label="交互终端：键盘输入直接发送到远端"
      @keydown="onKeydown"
      @paste.prevent="onPaste"
      @focus="focused = true"
      @blur="focused = false"
      @click="onBoxClick"
    >
      <pre ref="screenEl" class="term-screen" :class="{ empty: !screenText, showcursor: live && focused }">{{ screenText || screenHint }}</pre>
      <div v-if="!live" class="term-offbar">
        <span class="term-off">{{ creating ? '正在建立会话…' : '会话已断开' }}</span>
        <el-button
          v-if="!creating"
          text
          size="small"
          class="term-reconnect"
          :loading="phase === 'creating'"
          @click.stop="start"
        >
          重连
        </el-button>
      </div>
    </div>


    <ErrorAlert v-if="error" :error="error" class="mt12">
      <template #hint><span class="hint-warn">{{ errorHint }}</span></template>
    </ErrorAlert>
  </div>
</template>

<script setup>
import { computed, nextTick, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import { getToken } from '@/api/client'
import { createNodeTerminalSession, getNodeTerminalSession, nodeTerminalWsUrl } from '@/api/nodes'
import { errInfo } from '@/utils/prod'

const props = defineProps({
  /** 节点行（至少 id；control_revision 有值会一起提交做乐观校验） */
  node: { type: Object, default: null },
})

const MAX_SEQ = 9007199254740991
const MAX_OUTPUT_CHARS = 200000
const MAX_FRAME_BYTES = 4000
const AUTH_TIMEOUT_MS = 8000
const ENTER = String.fromCharCode(13)

const PHASE_TEXT = {
  idle: '尚未建立会话',
  creating: '正在登记会话…',
  connecting: '正在建立帧通道…',
  active: '会话进行中',
  closed: '会话已结束',
  failed: '会话没建立起来',
}

const phase = ref('idle')
const session = ref(null)
const screenEl = ref(null)
const termBox = ref(null)
const focused = ref(false)
const chunks = ref([])
const totalChars = ref(0)
const trimmed = ref(false)
const lastSeq = ref(0)
const lastAckSeq = ref(0)
const closedReason = ref('')
const notice = ref('')
const sendHint = ref('')
const error = ref(null)
const wsOpen = ref(false)

let socket = null
let authTimer = 0
let decoder = new TextDecoder('utf-8')
const encoder = new TextEncoder()

const live = computed(() => phase.value === 'active' && wsOpen.value)
const creating = computed(() => phase.value === 'creating' || phase.value === 'connecting')
const phaseText = computed(() => PHASE_TEXT[phase.value] || phase.value)
const screenText = computed(() => chunks.value.join(''))
const screenHint = computed(() =>
  phase.value === 'active'
    ? '会话已连上，等远端输出…'
    : '会话建立后这里显示远端输出。输出不落盘，关窗即消失。',
)
const sessionId = computed(() => String(session.value?.session_id || ''))
const expiresText = computed(() => stamp(session.value?.expires_at))
const nodeTitle = computed(() => {
  const n = props.node
  if (!n) return '节点'
  return n.name ? `${n.name}（${n.id}）` : String(n.id || '')
})
const errorHint = computed(() => {
  if (error.value?.code === 403) {
    return '交互终端只对超级管理员开放，并且需要节点维护权限（node.operate）。'
  }
  const kind = String(error.value?.kind || '')
  if (kind === 'network') return '帧通道或接口不可达；确认服务端与网络后再重新建立会话。'
  return '会话关闭后不能恢复；需要继续操作请重新建立会话。'
})

function stamp(value) {
  if (!value) return ''
  const d = new Date(value)
  if (Number.isNaN(d.getTime())) return String(value)
  const p = (n) => String(n).padStart(2, '0')
  return (
    `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ` +
    `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`
  )
}

function shortReason(text) {
  const s = String(text || '').trim()
  return s.length > 60 ? `${s.slice(0, 60)}…` : s
}

function scrollToEnd() {
  nextTick(() => {
    const el = screenEl.value
    if (el) el.scrollTop = el.scrollHeight
  })
}

function pushText(text) {
  if (!text) return
  chunks.value.push(text)
  totalChars.value += text.length
  while (totalChars.value > MAX_OUTPUT_CHARS && chunks.value.length > 1) {
    const dropped = chunks.value.shift()
    totalChars.value -= String(dropped).length
    trimmed.value = true
  }
  scrollToEnd()
}

function resetScreen() {
  chunks.value = []
  totalChars.value = 0
  trimmed.value = false
}

function toBase64(bytes) {
  let bin = ''
  const step = 0x8000
  for (let i = 0; i < bytes.length; i += step) {
    bin += String.fromCharCode.apply(null, bytes.subarray(i, i + step))
  }
  return btoa(bin)
}

function fromBase64(text) {
  const bin = atob(text)
  const out = new Uint8Array(bin.length)
  for (let i = 0; i < bin.length; i += 1) out[i] = bin.charCodeAt(i)
  return out
}

/** 帧既可能是契约的 {type,data:{...}}，也可能是 handler 的扁平形状，两处都认 */
function pick(frame, key) {
  const data = frame && typeof frame.data === 'object' && frame.data !== null ? frame.data : null
  if (data && data[key] !== undefined && data[key] !== null) return data[key]
  return frame ? frame[key] : undefined
}

function onReady(frame) {
  window.clearTimeout(authTimer)
  phase.value = 'active'
  session.value = {
    ...(session.value || {}),
    session_id: pick(frame, 'session_id') || session.value?.session_id,
    node_id: pick(frame, 'node_id') || session.value?.node_id,
    expires_at: pick(frame, 'expires_at') || session.value?.expires_at,
    transport: pick(frame, 'transport') || session.value?.transport,
  }
  const text = pick(frame, 'notice')
  if (text) notice.value = String(text)
  // 会话刚 active，此时 <pre> 已有布局尺寸，发一次真实大小给 PTY。
  nextTick(sendResize)
  focusTerm()
}

function onOutput(frame) {
  const encoded =
    typeof frame.data_b64 === 'string'
      ? frame.data_b64
      : frame.encoding === 'base64' && typeof frame.data === 'string'
        ? frame.data
        : ''
  if (encoded) {
    try {
      pushText(decoder.decode(fromBase64(encoded), { stream: true }))
    } catch (e) {
      notice.value = '收到无法解码的输出帧，这一段已忽略。'
    }
    return
  }
  const data = frame.data
  if (typeof data === 'string') pushText(data)
  else if (data && typeof data.text === 'string') pushText(data.text)
}

function onClosed(frame) {
  const reason = pick(frame, 'reason')
  closedReason.value = shortReason(reason) || '服务端关闭了会话'
  const ack = Number(pick(frame, 'last_acked_seq'))
  if (Number.isFinite(ack) && ack > lastAckSeq.value) lastAckSeq.value = ack
  phase.value = 'closed'
  teardownSocket()
}

function onFrame(raw) {
  let frame = null
  try {
    frame = JSON.parse(String(raw))
  } catch (e) {
    notice.value = '收到无法解析的帧，已忽略；若一直出现请重新建立会话。'
    return
  }
  if (!frame || typeof frame !== 'object') return
  const type = String(frame.type || '')
  if (type === 'ready') onReady(frame)
  else if (type === 'output') onOutput(frame)
  else if (type === 'closed') onClosed(frame)
  else if (type === 'ack') {
    // 只为显示：单调取大（重复/乱序的 ack 不把「已确认到帧 N」打回去），
    // 不参与发送流程 —— 后端没有流控窗口，发送不等 ack。
    const seq = Number(pick(frame, 'seq'))
    if (Number.isFinite(seq) && seq >= 1 && seq > lastAckSeq.value) lastAckSeq.value = seq
  }
}

function closeText(evt) {
  const code = Number(evt && evt.code)
  if (code === 1000) return '连接已正常关闭'
  if (code === 1008) return '服务端按策略关闭（未通过认证、会话失效或权限已变化）'
  if (code === 1011) return '服务端内部错误，会话已终止'
  if (code === 1006) return '连接被中断（网络断开或服务端没回关闭帧）'
  return code ? `连接已关闭（${code}）` : '连接已关闭'
}

async function syncMeta() {
  const id = props.node?.id
  const sid = session.value?.session_id
  if (!id || !sid) return
  try {
    const meta = await getNodeTerminalSession(id, sid)
    if (!meta) return
    if (meta.close_reason && !closedReason.value) closedReason.value = shortReason(meta.close_reason)
    const ack = Number(meta.last_acked_seq)
    if (Number.isFinite(ack) && ack > lastAckSeq.value) lastAckSeq.value = ack
  } catch (e) {
    // 会话过期/已清理后查询会 404，属正常收尾，不打扰用户
  }
}

/** 会话代际（F18）：切节点/收尾时自增，作废在途的建会话请求 */
let startGen = 0

function teardownSocket() {
  // 旧节点的 createNodeTerminalSession 可能还没返回：代际一变，它的响应就不许再开 socket
  startGen++
  window.clearTimeout(authTimer)
  const ws = socket
  socket = null
  wsOpen.value = false
  if (!ws) return
  ws.onopen = null
  ws.onmessage = null
  ws.onerror = null
  ws.onclose = null
  try {
    ws.close(1000, 'client done')
  } catch (e) {
    // 已经关闭
  }
}

function openSocket(url) {
  phase.value = 'connecting'
  decoder = new TextDecoder('utf-8')
  let ws = null
  try {
    ws = new WebSocket(url)
  } catch (e) {
    error.value = errInfo({ message: '浏览器拒绝了帧通道连接' })
    phase.value = 'failed'
    return
  }
  socket = ws
  ws.onopen = () => {
    wsOpen.value = true
    try {
      ws.send(JSON.stringify({ type: 'auth', data: { token: getToken() } }))
    } catch (e) {
      error.value = errInfo({ message: '认证帧发送失败' })
      phase.value = 'failed'
      teardownSocket()
      return
    }
    authTimer = window.setTimeout(() => {
      if (phase.value === 'connecting') {
        error.value = errInfo({ message: '帧通道认证超时，会话没有建立起来' })
        phase.value = 'failed'
        teardownSocket()
      }
    }, AUTH_TIMEOUT_MS)
  }
  ws.onmessage = (evt) => {
    const data = evt && evt.data
    if (typeof data === 'string') onFrame(data)
    else if (data && typeof data.text === 'function') data.text().then(onFrame).catch(() => {})
    else if (data instanceof ArrayBuffer) onFrame(new TextDecoder('utf-8').decode(data))
  }
  ws.onerror = () => {
    if (phase.value === 'connecting' || phase.value === 'active') {
      sendHint.value = '帧通道异常，会话可能已中断。'
    }
  }
  ws.onclose = (evt) => {
    wsOpen.value = false
    window.clearTimeout(authTimer)
    if (phase.value !== 'closed') {
      phase.value = 'closed'
      closedReason.value = closedReason.value || closeText(evt)
    }
    try {
      const rest = decoder.decode()
      if (rest) pushText(rest)
    } catch (e) {
      // 没有待补的半个字符
    }
    syncMeta()
  }
}

async function start() {
  if (phase.value === 'creating' || phase.value === 'connecting') return
  const id = props.node?.id
  if (!id) {
    error.value = errInfo({ message: '没有选中节点' })
    return
  }
  teardownSocket()
  resetScreen()
  error.value = null
  sendHint.value = ''
  closedReason.value = ''
  notice.value = ''
  session.value = null
  lastSeq.value = 0
  lastAckSeq.value = 0
  phase.value = 'creating'
  const gen = ++startGen
  let created = null
  try {
    created = await createNodeTerminalSession(id, {
      expectedControlRevision: props.node?.control_revision,
    })
  } catch (e) {
    if (gen !== startGen) return
    error.value = errInfo(e)
    phase.value = 'failed'
    return
  }
  if (gen !== startGen) return
  if (!created || !created.session_id) {
    error.value = errInfo({ message: '服务端没有返回会话编号' })
    phase.value = 'failed'
    return
  }
  session.value = created
  if (created.notice) notice.value = String(created.notice)
  const url = nodeTerminalWsUrl(created.ws_path || `/api/v1/node-terminal/${created.session_id}`)
  if (gen !== startGen) return
  if (!url) {
    error.value = errInfo({ message: '无法推导帧通道地址' })
    phase.value = 'failed'
    return
  }
  openSocket(url)
}

function sendFrame(text) {
  sendHint.value = ''
  if (phase.value !== 'active' || !socket || socket.readyState !== 1) {
    sendHint.value = '会话没有连上，这一段没有发出去。'
    return false
  }
  const bytes = encoder.encode(text)
  if (bytes.length > MAX_FRAME_BYTES) {
    sendHint.value = `单帧最多 ${MAX_FRAME_BYTES} 字节，这段内容超长了，没有发出去（可以拆成几条）。`
    return false
  }
  if (lastSeq.value >= MAX_SEQ) {
    sendHint.value = '会话输入序号已到上限，请重新建立会话。'
    return false
  }
  const seq = lastSeq.value + 1
  try {
    socket.send(JSON.stringify({ type: 'input', seq, data: toBase64(bytes) }))
  } catch (e) {
    sendHint.value = '发送失败：连接可能已经断开。'
    return false
  }
  lastSeq.value = seq
  return true
}

function clampSize(n, lo, hi) {
  const v = Math.round(Number(n))
  if (!Number.isFinite(v)) return lo
  return Math.min(hi, Math.max(lo, v))
}

// 没有 xterm，字符栅格由 <pre> 的等宽字体近似：12.5px / line-height 1.55 ≈ 19.4px，
// 等宽字符前进约 0.6em ≈ 7.5px；内边距 12/14px 要扣掉。只为让远端 PTY 的 cols/rows
// 大致等于可视区，不做逐字测量。
const CHAR_W = 7.5
const LINE_H = 19.375

function colsForWidth(px) {
  return clampSize((Number(px) - 28) / CHAR_W, 20, 1000)
}

function rowsForHeight(px) {
  return clampSize((Number(px) - 24) / LINE_H, 5, 1000)
}

function sendResize() {
  if (phase.value !== 'active' || !socket || socket.readyState !== 1) return
  const el = screenEl.value
  const width = el ? el.clientWidth : 0
  const height = el ? el.clientHeight : 0
  if (!width || !height) return
  try {
    // 契约 §9.13.2：resize 是嵌套形状 data:{cols,rows}（后端也兼容扁平）。
    socket.send(JSON.stringify({ type: 'resize', data: { cols: colsForWidth(width), rows: rowsForHeight(height) } }))
  } catch (e) {
    // resize 只是尽力而为，失败不影响会话
  }
}

/** 键盘事件 → 发往 PTY 的字节串；空串表示这个按键不发送 */
function keyBytes(evt) {
  const key = String(evt.key || '')
  if (evt.ctrlKey && !evt.altKey && !evt.metaKey) {
    const lower = key.toLowerCase()
    if (lower === 'c') return '\x03'
    if (lower === 'd') return '\x04'
    if (lower === 'l') return '\x0c'
    if (lower === 'z') return '\x1a'
    if (/^[a-z]$/.test(lower)) return String.fromCharCode(lower.charCodeAt(0) & 0x1f)
    return ''
  }
  if (key === 'Enter') return '\r'
  if (key === 'Backspace') return '\x7f'
  if (key === 'Tab') return '\t'
  if (key === 'Escape') return '\x1b'
  if (key === 'ArrowUp') return '\x1b[A'
  if (key === 'ArrowDown') return '\x1b[B'
  if (key === 'ArrowRight') return '\x1b[C'
  if (key === 'ArrowLeft') return '\x1b[D'
  if (key === ' ') return ' '
  if (key.length === 1) return key
  return ''
}

// 终端容器不是可编辑元素，浏览器不会把 Ctrl+V 变成 paste 事件，这里主动读剪贴板。
async function pasteFromClipboard() {
  try {
    if (!navigator.clipboard || typeof navigator.clipboard.readText !== 'function') {
      sendHint.value = '浏览器不支持读取剪贴板，请逐字输入。'
      return
    }
    const text = await navigator.clipboard.readText()
    if (text) sendFrame(String(text))
  } catch (e) {
    sendHint.value = '浏览器未授权读取剪贴板，请在地址栏放行剪贴板权限后重试。'
  }
}

function onKeydown(evt) {
  if ((evt.ctrlKey || evt.metaKey) && !evt.altKey && !evt.shiftKey && String(evt.key || '').toLowerCase() === 'v') {
    evt.preventDefault()
    if (live.value) pasteFromClipboard()
    return
  }
  if (evt.shiftKey && evt.key === 'Insert') {
    evt.preventDefault()
    if (live.value) pasteFromClipboard()
    return
  }
  if (evt.ctrlKey && evt.shiftKey) return
  const text = keyBytes(evt)
  const scrollKeys = [' ', 'Enter', 'ArrowUp', 'ArrowDown', 'PageUp', 'PageDown', 'Home', 'End', 'Tab']
  if (!text) {
    if (scrollKeys.includes(evt.key)) evt.preventDefault()
    return
  }
  evt.preventDefault()
  if (!live.value) return
  sendFrame(text)
}

function onPaste(evt) {
  const text = String((evt.clipboardData && evt.clipboardData.getData('text')) || '')
  if (!text || !live.value) return
  sendFrame(text)
}

function focusTerm() {
  nextTick(() => {
    if (termBox.value) termBox.value.focus({ preventScroll: true })
  })
}

// 双击选词时不要把焦点/选区抢回去：多击（detail>1）和已有选区都直接跳过重新聚焦；
// 首击已经把焦点落在终端容器上，选区反而能留住，键盘输入仍可用。
function onBoxClick(evt) {
  if (evt && evt.detail > 1) return
  const sel = typeof window.getSelection === 'function' ? window.getSelection() : null
  if (sel && String(sel).length) return
  focusTerm()
}

function closeSession() {
  if (phase.value === 'active' && socket && socket.readyState === 1) {
    try {
      socket.send(JSON.stringify({ type: 'close' }))
    } catch (e) {
      // 连接已断开，直接走收尾
    }
  }
  closedReason.value = '你结束了会话'
  phase.value = 'closed'
  teardownSocket()
}

watch(
  () => props.node?.id,
  () => {
    teardownSocket()
    resetScreen()
    session.value = null
    phase.value = 'idle'
    closedReason.value = ''
    notice.value = ''
    sendHint.value = ''
    error.value = null
    lastSeq.value = 0
    lastAckSeq.value = 0
    start()
  },
)

onMounted(() => {
  start()
  focusTerm()
})

// 组件卸载 = 弹窗关闭：服务端 on_close 会以「终端通道不可用」关闭会话，这里只负责断开
onBeforeUnmount(() => {
  teardownSocket()
})
</script>

<style scoped>
.term {
  display: flex;
  flex-direction: column;
  gap: 10px;
}

.term-alert-text {
  font-size: 12px;
  line-height: 1.6;
}

.term-bar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
  font-size: 12.5px;
  color: var(--dfc-text-2, #475569);
}

.term-node {
  font-weight: 600;
  color: var(--dfc-text-1, #1f2937);
}

.term-sep {
  color: var(--dfc-text-3, #8b9ab1);
}

.term-notice {
  padding: 8px 10px;
  border-radius: 6px;
  background: #f8fafc;
  color: #475569;
  font-size: 12px;
  line-height: 1.6;
}

.term-screen {
  margin: 0;
  height: 380px;
  padding: 12px 14px;
  overflow: auto;
  border-radius: 8px;
  background: #0f172a;
  color: #e2e8f0;
  font-family: 'Cascadia Mono', 'Cascadia Code', Consolas, 'Noto Sans Mono CJK SC', 'Microsoft YaHei Mono', 'Microsoft YaHei', monospace;
  font-size: 12.5px;
  line-height: 1.55;
  white-space: pre-wrap;
  word-break: break-word;
}

.term-screen.empty {
  color: #94a3b8;
}

.term-box {
  position: relative;
  border-radius: 8px;
  outline: none;
}

.term-box.focused {
  box-shadow: 0 0 0 2px var(--el-color-primary, #409eff);
}

.term-offbar {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 6px 12px;
  border-radius: 0 0 8px 8px;
  background: #eef2f7;
}

.term-off {
  color: var(--dfc-text-3, #8b9ab1);
  font-size: 12px;
}

.term-reconnect {
  color: var(--el-color-primary, #409eff);
  padding: 2px 6px;
}



.term-screen.showcursor::after {
  content: '';
  display: inline-block;
  width: 7px;
  height: 1.05em;
  margin-left: 1px;
  vertical-align: -0.15em;
  background: #cbd5e1;
  animation: term-cursor-blink 1s steps(1) infinite;
}

@keyframes term-cursor-blink {
  0%, 50% { opacity: 1; }
  50.01%, 100% { opacity: 0; }
}
</style>
