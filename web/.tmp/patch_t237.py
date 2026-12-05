import io, sys

NODES = 'web/src/components/prod/NodeTerminal.vue'
SUPPORT = 'tests/support.py'
edits = []


def rep(path, old, new, expect=1, tag=''):
    edits.append((path, old, new, expect, tag))


# ---------------- A. NodeTerminal.vue ----------------
rep(
    NODES,
    """  · 服务端 output 帧的 data 是已解码文本（dfc/services/node/terminal.py:626 每 chunk 独立
    decode，跨 chunk 的半个汉字服务端已替换）；若将来改成 base64（帧带 data_b64 或
    encoding:"base64"），这里同样按增量 UTF-8 复原，不用改协议。
-->""",
    """  · 服务端 output 帧的 data 是已解码文本（dfc/services/node/terminal.py:626 每 chunk 独立
    decode，跨 chunk 的半个汉字服务端已替换）；若将来改成 base64（帧带 data_b64 或
    encoding:"base64"），这里同样按增量 UTF-8 复原，不用改协议。
  · 服务端每处理一帧 input 就回一帧 {"type":"ack","seq":n}（dfc/services/node/terminal.py:801）。
    这里只把它记成 lastAckedSeq、在状态栏显示「已确认到帧 N」（没有 ack 显示 —）；既不用它
    驱动 output 渲染，也不在收到 ack 前阻塞发送 —— 后端没有流控窗口，别自造一个。
  · resize 帧按契约发嵌套 {"type":"resize","data":{"cols":n,"rows":n}}（后端 _frame_resize
    两种形状都收：先读 payload["data"]，再回落扁平 cols/rows）。cols/rows 须为非布尔整数
    1..1000，越界服务端会直接关会话，所以这里先夹到范围内再发。
-->""",
    tag='header-comment',
)

rep(
    NODES,
    """          已发 {{ lastSeq }} 帧<template v-if="lastAckSeq">（服务端确认到 {{ lastAckSeq }}）</template>""",
    """          已发 {{ lastSeq }} 帧 · 已确认到帧 {{ lastAckSeq || '—' }}""",
    tag='statusbar-ack',
)

# ack 帧：单调取大，避免乱序/重复 ack 把显示值打回去
rep(
    NODES,
    """  else if (type === 'ack') {
    const seq = Number(frame.seq)
    if (Number.isFinite(seq)) lastAckSeq.value = seq
  }""",
    """  else if (type === 'ack') {
    // 只为显示：单调取大（重复/乱序的 ack 不把「已确认到帧 N」打回去），
    // 不参与发送流程 —— 后端没有流控窗口，发送不等 ack。
    const seq = Number(pick(frame, 'seq'))
    if (Number.isFinite(seq) && seq >= 1 && seq > lastAckSeq.value) lastAckSeq.value = seq
  }""",
    tag='ack-branch',
)

# resize 发送：嵌套 data 形状 + 1..1000 夹取
rep(
    NODES,
    """function submitLine() {""",
    """function clampSize(n, lo, hi) {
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

function submitLine() {""",
    tag='resize-sender',
)

# ready 之后发一次 resize（此时已有真实布局尺寸）
rep(
    NODES,
    """  const text = pick(frame, 'notice')
  if (text) notice.value = String(text)
}""",
    """  const text = pick(frame, 'notice')
  if (text) notice.value = String(text)
  // 会话刚 active，此时 <pre> 已有布局尺寸，发一次真实大小给 PTY。
  nextTick(sendResize)
}""",
    tag='onready-resize',
)

# ---------------- B. tests/support.py ----------------
rep(
    SUPPORT,
    "from dfc.app import make_app",
    "from dfc.app import HTTP_SERVER_KWARGS, make_app",
    tag='support-import',
)
rep(
    SUPPORT,
    "    server = HTTPServer(make_app(AppContext(db=db, keyring=keyring)))",
    "    server = HTTPServer(make_app(AppContext(db=db, keyring=keyring)), **HTTP_SERVER_KWARGS)",
    tag='support-kwargs',
)

bufs = {}
for path, old, new, expect, tag in edits:
    if path not in bufs:
        bufs[path] = io.open(path, encoding='utf-8', newline='').read()
    got = bufs[path].count(old)
    if got != expect:
        sys.stderr.write('MISMATCH %s [%s]: expect %d got %d\n' % (path, tag, expect, got))
        sys.exit(1)
    bufs[path] = bufs[path].replace(old, new, expect)

for path, text in bufs.items():
    io.open(path, 'w', encoding='utf-8', newline='').write(text)
    print('applied %s (%d bytes)' % (path, len(text.encode('utf-8'))))
print('ALL EDITS APPLIED')
