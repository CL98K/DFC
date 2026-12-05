# -*- coding: utf-8 -*-
"""task-244 A 段：web/src/realtime/client.js —— 订阅项透传页参数 + onResync/onClose。

改前文件是 CRLF（461 行），用 universal newline 读成 \n，写回 newline='\r\n' 保持原样。
每处替换先断言出现次数，任一不符即 exit 1 且不写文件。
"""
import io
import sys

PATH = 'src/realtime/client.js'


def rep(text, old, new, expect=1, tag=''):
    got = text.count(old)
    if got != expect:
        sys.stderr.write('MISMATCH %s expect=%d got=%d\n' % (tag, expect, got))
        sys.stderr.write('---- OLD ----\n%s\n-------------\n' % old)
        sys.exit(1)
    return text.replace(old, new)


text = io.open(PATH, encoding='utf-8').read()
orig_len = len(text)

# 1) typedef 补 onResync / onClose
text = rep(
    text,
    " * @property {(reason: string) => void} [onAuthLost] 4001/4002：会话没了，页面该跳登录\n */\n",
    " * @property {(reason: string) => void} [onAuthLost] 4001/4002：会话没了，页面该跳登录\n"
    " * @property {(topic: string, info: {kind?: string, reason?: string, snapshot_id?: string}, seq: number) => void} [onResync]\n"
    " *   服务端要求重取：整页快照超出单帧预算、页成员变化、快照页失效。`info.snapshot_id` 是**可复用的冻结页身份**，\n"
    " *   页面应用它走一次同参 HTTP（不许自己拼页）；为空表示该页身份已作废，只能重新取第一页。\n"
    " * @property {(code: number, reason: string) => void} [onClose] 连接关闭（含 1009/1013）：页面据此决定是否丢弃页身份\n"
    " */\n",
    tag='typedef',
)

# 2) 常量：订阅项允许透传的页参数字段
text = rep(
    text,
    "export const MAX_FRAME_BYTES = 64 * 1024\n",
    "export const MAX_FRAME_BYTES = 64 * 1024\n"
    "\n"
    "/**\n"
    " * 订阅项里允许透传给服务端的页参数字段（`dfc/services/realtime/protocol.py` `_node_page_args`）。\n"
    " *\n"
    " * 只有 `nodes` 这类带分页的 topic 会读它们；其它 topic 传了服务端也忽略（不报错）。\n"
    " * **空串不是合法值**：`status` 的合法集是 pending/online/lost/draining，`snapshot_id` 必须非空串，\n"
    " * 因此没筛选时必须把这些键整个省略，不能传 `status: ''`（服务端会回 `common.bad_param`）。\n"
    " */\n"
    "export const TOPIC_OPTION_KEYS = ['page', 'size', 'status', 'include_deleted', 'snapshot_id']\n",
    tag='constants',
)

# 3) 构造：新加 topicOptions
text = rep(
    text,
    "    this.pending = new Set() // 还没能订阅出去的 topic（未认证时先攒着）\n",
    "    this.pending = new Set() // 还没能订阅出去的 topic（未认证时先攒着）\n"
    "    this.topicOptions = new Map() // topic -> 订阅时要透传的页参数（page/size/status/include_deleted/snapshot_id）\n",
    tag='ctor',
)

# 4) subscribe 重写：接受对象形式并保留页参数
text = rep(
    text,
    """  /** 订阅 topic（同一 topic 重复订阅会被去重；已订阅的用 since_seq 续传） */
  subscribe(topics) {
    const names = (Array.isArray(topics) ? topics : [topics])
      .map((t) => (typeof t === 'string' ? t : t && t.topic))
      .filter(Boolean)
    for (const name of names) {
      if (this.topics.has(name)) {
        // 已订阅：改用 since_seq 续传，避免重复拿全量快照
        this.pending.add(name)
      } else {
        this.topics.set(name, 0)
        this.pending.add(name)
      }
    }
    if (this.topics.size > MAX_TOPICS) {
      this.lastMessage = `一个连接最多订阅 ${MAX_TOPICS} 个主题`
    }
    if (this.status === WS_STATUS.ready) this._flushSubscribe()
  }

  unsubscribe(topics) {
    const names = (Array.isArray(topics) ? topics : [topics]).filter(Boolean)
    for (const name of names) {
      this.topics.delete(name)
      this.pending.delete(name)
    }
""",
    """  /**
   * 订阅 topic（同一 topic 重复订阅会被去重；已订阅的用 since_seq 续传）
   *
   * 支持两种形状：`'nodes'` 与 `{ topic: 'nodes', page: 1, size: 200, snapshot_id: '...' }`。
   * 对象形式里 `TOPIC_OPTION_KEYS` 列出的字段会随 subscribe 帧原样带给服务端（`nodes` 按此取同一冻结页）；
   * `undefined`/`null`/空串一律丢弃——服务端对空串 `status`/`snapshot_id` 会判 `common.bad_param`。
   */
  subscribe(topics) {
    const list = (Array.isArray(topics) ? topics : [topics]).filter(Boolean)
    const names = []
    for (const item of list) {
      const name = typeof item === 'string' ? item : item.topic
      if (!name) continue
      if (typeof item !== 'string') this._mergeTopicOptions(name, item)
      names.push(name)
    }
    for (const name of names) {
      if (this.topics.has(name)) {
        // 已订阅：改用 since_seq 续传，避免重复拿全量快照
        this.pending.add(name)
      } else {
        this.topics.set(name, 0)
        this.pending.add(name)
      }
    }
    if (this.topics.size > MAX_TOPICS) {
      this.lastMessage = `一个连接最多订阅 ${MAX_TOPICS} 个主题`
    }
    if (this.status === WS_STATUS.ready) this._flushSubscribe()
  }

  /**
   * 只更新某 topic 的页参数，**不发帧、不重新订阅**。
   *
   * 用于「拿到新页身份之后把本地口径同步给下一次订阅」——resync 之后必须走 HTTP 取页，
   * 不能靠重新 subscribe 把同一份超预算的整页快照再要一遍（§8.14 兜底口径）。
   */
  setTopicOptions(topic, options) {
    if (!topic) return
    if (!options) {
      this.topicOptions.delete(topic)
      return
    }
    this._mergeTopicOptions(topic, { topic, ...options })
  }

  /** 把可选页参数并进 topicOptions（只收 TOPIC_OPTION_KEYS 里且非空的字段） */
  _mergeTopicOptions(topic, options) {
    const next = { ...(this.topicOptions.get(topic) || {}) }
    let changed = false
    for (const key of TOPIC_OPTION_KEYS) {
      if (!(key in options)) continue
      const value = options[key]
      if (value === undefined || value === null || value === '') {
        if (key in next) {
          delete next[key]
          changed = true
        }
        continue
      }
      next[key] = value
      changed = true
    }
    if (changed || Object.keys(next).length) this.topicOptions.set(topic, next)
  }

  unsubscribe(topics) {
    const names = (Array.isArray(topics) ? topics : [topics]).filter(Boolean)
    for (const name of names) {
      this.topics.delete(name)
      this.pending.delete(name)
      this.topicOptions.delete(name)
    }
""",
    tag='subscribe',
)

# 4b) unsubscribe 里对象形式要取 .topic（原来 filter(Boolean) 对对象恒真，会发出 [object Object]）
text = rep(
    text,
    "    const names = (Array.isArray(topics) ? topics : [topics]).filter(Boolean)\n    for (const name of names) {\n      this.topics.delete(name)",
    "    const names = (Array.isArray(topics) ? topics : [topics])\n      .map((t) => (typeof t === 'string' ? t : t && t.topic))\n      .filter(Boolean)\n    for (const name of names) {\n      this.topics.delete(name)",
    tag='unsubscribe-names',
)

# 5) onclose：先把关闭码交回页面（含 1009/1013），再走原有分类
text = rep(
    text,
    """      const reason = closeReason(code, evt.reason)
      if (NO_RECONNECT_CODES.has(code)) {""",
    """      const reason = closeReason(code, evt.reason)
      // 先让页面知道关闭码：1009/1013 说明这条连接不适合再承载整页快照，
      // 页面应丢弃快照页身份（老后端把「帧超预算/队列溢出」表现为关连接，这里必须兼容）。
      if (this.handlers.onClose) {
        try {
          this.handlers.onClose(code, reason)
        } catch (e) {
          /* 页面回调出错不影响重连 */
        }
      }
      if (NO_RECONNECT_CODES.has(code)) {""",
    tag='onclose',
)

# 6) resync 帧：把 snapshot_id/reason 交给 onResync（无该回调时保持旧行为）
text = rep(
    text,
    """    if (type === 'resync') {
      const seq = Number(data.seq || 0)
      if (data.topic) this.topics.set(data.topic, seq)
      if (this.handlers.onSnapshot) this.handlers.onSnapshot(data.topic, data.payload, seq)
      return
    }""",
    """    if (type === 'resync') {
      const seq = Number(data.seq || 0)
      if (data.topic) this.topics.set(data.topic, seq)
      // resync 帧没有 payload，真正有用的信息在 snapshot_id / reason 上：
      // 有 snapshot_id 就用它走一次同参 HTTP 取同一冻结页；为空则只能重新取第一页。
      if (this.handlers.onResync) {
        this.handlers.onResync(
          data.topic,
          {
            kind: typeof data.kind === 'string' ? data.kind : '',
            reason: typeof data.reason === 'string' ? data.reason : '',
            snapshot_id: typeof data.snapshot_id === 'string' ? data.snapshot_id : '',
          },
          seq,
        )
      } else if (this.handlers.onSnapshot) {
        // 老页面（Overview/Executions 等）只认 onSnapshot，且它们的 payload 守卫会忽略 undefined
        this.handlers.onSnapshot(data.topic, data.payload, seq)
      }
      return
    }""",
    tag='resync',
)

# 7) _deliverEvent：把事件本体也交给页面（读 snapshot_id / prev_seq / revision）
text = rep(
    text,
    "    if (this.handlers.onEvent) this.handlers.onEvent(topic, kind, ev.payload, seq)\n",
    "    // 末位再给一份事件本体：分页 topic 的整页快照/增量把 snapshot_id 等放在 ev 上而不是 payload 里\n"
    "    if (this.handlers.onEvent) this.handlers.onEvent(topic, kind, ev.payload, seq, ev)\n",
    tag='deliverEvent',
)

# 8) _flushSubscribe：合并 topicOptions
text = rep(
    text,
    """  _flushSubscribe() {
    const topics = []
    for (const name of this.pending) {
      const since = this.topics.get(name) || 0
      topics.push(since > 0 ? { topic: name, since_seq: since } : { topic: name })
    }""",
    """  _flushSubscribe() {
    const topics = []
    for (const name of this.pending) {
      const since = this.topics.get(name) || 0
      const item = { topic: name }
      if (since > 0) item.since_seq = since
      const options = this.topicOptions.get(name)
      // 页参数原样带上：nodes 靠它取「同一冻结页」，而不是服务端默认页
      if (options) {
        for (const key of TOPIC_OPTION_KEYS) {
          if (options[key] === undefined || options[key] === null || options[key] === '') continue
          item[key] = options[key]
        }
      }
      topics.push(item)
    }""",
    tag='flushSubscribe',
)

if len(text) < orig_len:
    sys.stderr.write('SANITY: 文本变短了，疑似误删\n')
    sys.exit(1)

io.open(PATH, 'w', encoding='utf-8', newline='\r\n').write(text)
print('APPLY OK client.js bytes %d -> %d' % (orig_len, len(text)))