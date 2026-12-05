# -*- coding: utf-8 -*-
"""task-222：web/src/api/nodes.js 增加交互终端（§9.13.2）接口层。

两段改动：
  1) 头注释补三条端点 + 契约引用补 §9.13.2
  2) 文件尾追加 createNodeTerminalSession / getNodeTerminalSession / nodeTerminalWsUrl

全部先 assert 出现次数，任一 MISMATCH 直接退出且不写文件。
"""
import io
import sys

P = 'src/api/nodes.js'

src = io.open(P, encoding='utf-8').read()
orig = src


def rep(old, new, expect=1):
    global src
    got = src.count(old)
    if got != expect:
        sys.stderr.write('MISMATCH expect %d got %d for OLD starting %r\n' % (expect, got, old[:60]))
        sys.exit(1)
    src = src.replace(old, new, expect)


# 1) 契约引用：补 §9.13.2（现在是交互终端）
rep(
    u' * 契约：docs/design/接口契约.md §9.6（节点）/ §9.6（bootstrap）/ §9.13.1（维护操作）\n',
    u' * 契约：docs/design/接口契约.md §9.6（节点）/ §9.6（bootstrap）/ §9.13.1（维护操作）/\n'
    u' *       §9.13.2（交互终端，700-702 行端点、1864-1882 行帧协议）\n',
)

# 2) 端点清单：接在维护操作那行之后
rep(
    u' *  · GET|POST /nodes/{id}/operations           维护操作登记与进度（另见 §9.13.1）\n',
    u' *  · GET|POST /nodes/{id}/operations           维护操作登记与进度（另见 §9.13.1）\n'
    u' *  · POST   /nodes/{id}/terminal-sessions      交互终端建会话（I；只登记会话与配额，不传主机/账号/口令）\n'
    u' *  · WS     /api/v1/node-terminal/{session_id} 交互终端帧通道（首帧认证；帧协议见 §9.13.2）\n'
    u' *  · GET    /nodes/{id}/terminal-sessions/{sid} 会话元数据（只读，只回状态与关闭原因）\n',
)

APPEND = u'''
// ---- 交互终端（§9.13.2）：一次会话一个 PTY，断线即关闭；不重连、不回放、输出不留存 ----

/**
 * 登记一个交互终端会话（标 `I`）。只登记会话与配额预留，
 * 主机/账号/口令一律不从浏览器传（服务端按节点登记信息自行连接）。
 * 返回 `{session_id,node_id,state,created_at,expires_at,ws_path,transport,audit_is_not_isolation,notice}`。
 */
export function createNodeTerminalSession(nodeId, { expectedControlRevision, idempotencyKey } = {}) {
  const body = {}
  if (expectedControlRevision !== undefined && expectedControlRevision !== null) {
    body.expected_control_revision = expectedControlRevision
  }
  return api.idempotentPost(`${base(nodeId)}/terminal-sessions`, body, { idempotencyKey })
}

/** 会话元数据（只读：状态、关闭码与原因、最后确认序号；不回显任何命令正文） */
export const getNodeTerminalSession = (nodeId, sessionId) =>
  api.get(`${base(nodeId)}/terminal-sessions/${encodeURIComponent(sessionId)}`)

/**
 * 帧通道地址：`wsPath` 由建会话回执给出（已含 `/api/v1` 前缀）。
 * 页面走 https 时用 wss；已经是绝对地址就原样返回；取不到路径返回 ''（调用方按空处理）。
 */
export function nodeTerminalWsUrl(wsPath) {
  const path = String(wsPath || '')
  if (!path) return ''
  if (/^wss?:\\/\\//i.test(path)) return path
  const proto = typeof location !== 'undefined' ? location.protocol : 'http:'
  const host = typeof location !== 'undefined' ? location.host : ''
  const scheme = proto === 'https:' ? 'wss' : 'ws'
  return `${scheme}://${host}${path.charAt(0) === '/' ? path : `/${path}`}`
}
'''

if not src.endswith('\n'):
    src += '\n'
src = src.rstrip('\n') + '\n' + APPEND

io.open(P, 'w', encoding='utf-8', newline='\n').write(src)

print('patched %s: %d -> %d bytes, lines %d -> %d' % (
    P, len(orig.encode('utf-8')), len(src.encode('utf-8')),
    orig.count('\n') + 1, src.count('\n') + 1,
))
