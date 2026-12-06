/**
 * 实时推送客户端（WebSocket）
 *
 * 依据：`docs/design/数织云DFC架构设计.md` §8.11–§8.18、`docs/design/接口契约.md` §8.14。
 * 服务端实现：`dfc/services/realtime/{protocol,hub,watcher}.py` + `dfc/web/handlers/ws.py`。
 *
 * 五条硬约束（改之前先读设计，别凭印象改）：
 *  1. **鉴权只走首帧** `{type:'auth',data:{token}}`，5 秒内必须发出；**不用** `?token=` 查询串、
 *     不用子协议、不用 Cookie。认证前发别的帧服务端会直接断开且不回错误帧。
 *  2. 帧信封与 HTTP 三层信封不同：`{type,id?,ts,data}`。`event` 帧的 `data` 是
 *     `{topic,seq,kind,payload}`；`payload` 与对应 HTTP 接口的 `data` 同构，可以直接替换本地状态。
 *  3. 每个 topic 的 `seq` 严格递增无空洞：**收到 seq <= 已处理序号就丢弃**（重连后可能重放）。
 *     `log.appended` 不消耗状态 seq（帧里 seq 为 null），不能拿它推进序号。
 *  4. 重连退避 1s/2s/4s…（上限 30s，±20% 抖动）；连续失败 6 次进入**降级轮询**并提示用户
 *     「实时推送已断开，正在使用降级刷新」，降级期每 60s 试恢复；关闭码 4001/4002/4003 不重连
 *     （会话过期、账号禁用、连接数超限，重连也没用）。
 *  5. 应用层心跳：每 20s 发 `ping`，15s 没收到 `pong` 视为断线主动重连（服务端另有 WS ping）。
 */

import { getToken } from '@/api/client'

export const WS_PATH = '/api/v1/ws'

/** 连接状态：idle 未开始 / connecting 握手中 / ready 已认证 / degraded 降级轮询 / closed 已关闭 */
export const WS_STATUS = {
  idle: 'idle',
  connecting: 'connecting',
  ready: 'ready',
  degraded: 'degraded',
  closed: 'closed',
}

/** 服务端常量（`dfc/services/realtime/protocol.py`），前端只做同值镜像，不重复定义口径 */
export const AUTH_TIMEOUT_MS = 5000
export const PING_INTERVAL_MS = 20000
export const PONG_TIMEOUT_MS = 15000
export const MAX_TOPICS = 50
export const MAX_FRAME_BYTES = 64 * 1024

/**
 * 订阅项里允许透传给服务端的页参数字段（`dfc/services/realtime/protocol.py` `_node_page_args`）。
 *
 * 只有 `nodes` 这类带分页的 topic 会读它们；其它 topic 传了服务端也忽略（不报错）。
 * **空串不是合法值**：`status` 的合法集是 pending/online/lost/draining，`snapshot_id` 必须非空串，
 * 因此没筛选时必须把这些键整个省略，不能传 `status: ''`（服务端会回 `common.bad_param`）。
 */
export const TOPIC_OPTION_KEYS = ['page', 'size', 'status', 'include_deleted', 'snapshot_id']

const MAX_ATTEMPTS_BEFORE_DEGRADE = 6
const BACKOFF_CAP_MS = 30000
const DEGRADE_POLL_MS = [2000, 5000] // 降级期前 5 次 2s，之后 5s
const DEGRADE_POLL_SWITCH_AFTER = 5
const RECOVER_PROBE_MS = 60000

/** 这几个关闭码重连没有意义：4001 会话过期、4002 账号禁用、4003 连接数超限 */
const NO_RECONNECT_CODES = new Set([4001, 4002, 4003])

export const DEGRADED_HINT = '实时推送已断开，正在使用降级刷新'

/** 关闭码 → 给用户看的一句话（不暴露内部细节，契约 I-4） */
function closeReason(code, reason) {
  if (code === 4001) return '登录状态已过期，请重新登录'
  if (code === 4002) return '账号已被禁用，请联系管理员'
  if (code === 4003) return '实时连接数已达上限，请关闭多余页面后重试'
  if (code === 1009) return '消息过大，实时连接已断开'
  if (code === 1013) return '服务端繁忙，实时推送已暂停'
  return reason || '实时连接已断开'
}

function wsUrl() {
  const scheme = typeof location !== 'undefined' && location.protocol === 'https:' ? 'wss' : 'ws'
  const host = typeof location !== 'undefined' ? location.host : '127.0.0.1:8899'
  return `${scheme}://${host}${WS_PATH}`
}

let frameSeq = 0
function nextFrameId() {
  frameSeq += 1
  return `c${frameSeq}`
}

/**
 * @typedef {object} RealtimeHandlers
 * @property {(topic: string, payload: any, seq: number) => void} [onSnapshot] 订阅快照 / resync 重放
 * @property {(topic: string, kind: string, payload: any, seq: number|null) => void} [onEvent] 增量事件
 * @property {(status: string, info: {message?: string, code?: number}) => void} [onStatus]
 * @property {() => void|Promise<void>} [onPoll] 降级轮询：由页面用 HTTP 拉一次全量
 * @property {(reason: string) => void} [onAuthLost] 4001/4002：会话没了，页面该跳登录
 * @property {(topic: string, payload: any, seq: number|null) => void} [onRevoked]
 *   权限被收回（topic.revoked）：页面必须停止使用该 topic 的数据并降级拉取；未接时退回 onEvent
 * @property {(topic: string, info: {kind?: string, reason?: string, snapshot_id?: string}, seq: number) => void} [onResync]
 *   服务端要求重取：整页快照超出单帧预算、页成员变化、快照页失效。`info.snapshot_id` 是**可复用的冻结页身份**，
 *   页面应用它走一次同参 HTTP（不许自己拼页）；为空表示该页身份已作废，只能重新取第一页。
 * @property {(code: number, reason: string) => void} [onClose] 连接关闭（含 1009/1013）：页面据此决定是否丢弃页身份
 */

export class RealtimeClient {
  /** @param {RealtimeHandlers} handlers */
  constructor(handlers = {}) {
    this.handlers = handlers
    this.status = WS_STATUS.idle
    this.degraded = false
    this.lastMessage = ''
    this.lastReason = '' // 最近一次断线的底层原因（只做诊断，不直接给用户看）
    this.socket = null
    this.topics = new Map() // topic -> 已处理 seq
    this.pending = new Set() // 还没能订阅出去的 topic（未认证时先攒着）
    this.topicOptions = new Map() // topic -> 订阅时要透传的页参数（page/size/status/include_deleted/snapshot_id）
    this.attempt = 0
    this.stopped = false

    this._authTimer = null
    this._pingTimer = null
    this._pongTimer = null
    this._reconnectTimer = null
    this._pollTimer = null
    this._recoverTimer = null
    this._pollTicks = 0
  }

  get isLive() {
    return this.status === WS_STATUS.ready
  }

  /** 建立连接（重复调用安全） */
  start() {
    if (this.status === WS_STATUS.ready || this.status === WS_STATUS.connecting) return
    this.stopped = false
    this._connect()
  }

  /** 主动关闭：页面卸载时必须调用，否则连接会泄漏到下一个页面（§8.20 一页一连接） */
  stop() {
    this.stopped = true
    this._clearTimers()
    this._closeSocket(1000, 'client closed')
    this._setStatus(WS_STATUS.closed, {})
  }

  /**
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
    const names = (Array.isArray(topics) ? topics : [topics])
      .map((t) => (typeof t === 'string' ? t : t && t.topic))
      .filter(Boolean)
    for (const name of names) {
      this.topics.delete(name)
      this.pending.delete(name)
      this.topicOptions.delete(name)
    }
    if (this.status === WS_STATUS.ready && names.length) {
      this._send({ type: 'unsubscribe', id: nextFrameId(), data: { topics: names } })
    }
  }

  // -- 内部：连接生命周期 ------------------------------------------------ //

  _connect() {
    if (this.stopped) return
    const token = getToken()
    if (!token) {
      // 没 token 就别连：连上也会被 1008 踢掉，白刷日志
      this._setStatus(WS_STATUS.closed, { message: '未登录' })
      return
    }
    this._setStatus(WS_STATUS.connecting, {})

    let socket
    try {
      socket = new WebSocket(wsUrl())
    } catch (e) {
      this._scheduleReconnect('无法建立实时连接')
      return
    }
    this.socket = socket

    socket.onopen = () => {
      // 首帧必须是 auth，5 秒内发出（§8.11.2）
      this._send({ type: 'auth', id: nextFrameId(), data: { token } })
      this._authTimer = setTimeout(() => this._fail('认证超时'), AUTH_TIMEOUT_MS)
    }

    socket.onmessage = (evt) => {
      const raw = typeof evt.data === 'string' ? evt.data : ''
      if (raw.length > MAX_FRAME_BYTES) {
        this._fail('收到超大帧，主动重连')
        return
      }
      let frame
      try {
        frame = JSON.parse(raw)
      } catch (e) {
        return // 坏帧直接丢，不影响连接（服务端也会这么做）
      }
      this._onFrame(frame)
    }

    socket.onerror = () => {
      /* onclose 随后一定到，统一在那里处理退避 */
    }

    socket.onclose = (evt) => {
      const code = typeof evt.code === 'number' ? evt.code : 0
      this._clearHeartbeat()
      if (this.socket === socket) this.socket = null
      if (this.stopped) return
      const reason = closeReason(code, evt.reason)
      // 先让页面知道关闭码：1009/1013 说明这条连接不适合再承载整页快照，
      // 页面应丢弃快照页身份（老后端把「帧超预算/队列溢出」表现为关连接，这里必须兼容）。
      if (this.handlers.onClose) {
        try {
          this.handlers.onClose(code, reason)
        } catch (e) {
          /* 页面回调出错不影响重连 */
        }
      }
      if (NO_RECONNECT_CODES.has(code)) {
        if (code === 4001 || code === 4002) {
          this._setStatus(WS_STATUS.closed, { message: reason, code })
          if (this.handlers.onAuthLost) this.handlers.onAuthLost(reason)
        } else {
          // 4003 连接数超限：不重连，但仍然要能用（降级轮询）
          this._enterDegraded(reason)
        }
        return
      }
      this._scheduleReconnect(reason)
    }
  }

  _onFrame(frame) {
    const type = frame && typeof frame.type === 'string' ? frame.type : ''
    const data = frame && typeof frame.data === 'object' && frame.data !== null ? frame.data : {}

    if (type === 'ready') {
      clearTimeout(this._authTimer)
      this._authTimer = null
      this.attempt = 0
      this.degraded = false
      this._pollTicks = 0
      this._clearPoll()
      this._setStatus(WS_STATUS.ready, {})
      // 恢复后所有 topic 用 since_seq 续传：服务端在缓冲窗口内给 delta，否则给快照
      for (const name of this.topics.keys()) this.pending.add(name)
      this._flushSubscribe()
      this._startHeartbeat()
      return
    }

    if (type === 'subscribed') {
      const topics = data.topics && typeof data.topics === 'object' ? data.topics : {}
      for (const [topic, info] of Object.entries(topics)) {
        if (!info || typeof info !== 'object') continue
        if (info.replay === 'delta') {
          const events = Array.isArray(info.events) ? info.events : []
          for (const ev of events) this._deliverEvent(topic, ev)
          // 服务端没给到的最新 seq 也别猜：以最后一条事件推进
          continue
        }
        if (info.replay === 'resync') {
          // 后端（hub.py:357-378）在整页超 64 KiB 时把订阅应答写成
          // {seq, replay:'resync', payload:{snapshot_id, reason:'frame too big'}}，随后再推 nodes.resync。
          // 这条应答不是整页快照，必须按 resync 处理，否则页面的 adoptPage 会拿空 items 接管。
          const resyncSeq = Number(info.seq || 0)
          this.topics.set(topic, resyncSeq)
          this._deliverResync(topic, info.payload, resyncSeq, info.payload)
          continue
        }
        const seq = Number(info.seq || 0)
        this.topics.set(topic, seq)
        if (this.handlers.onSnapshot) this.handlers.onSnapshot(topic, info.payload, seq)
      }
      return
    }

    if (type === 'event') {
      this._deliverEvent(data.topic, data)
      return
    }

    if (type === 'resync') {
      const seq = Number(data.seq || 0)
      if (data.topic) this.topics.set(data.topic, seq)
      // resync 帧没有 payload，真正有用的信息在 snapshot_id / reason 上：
      // 有 snapshot_id 就用它走一次同参 HTTP 取同一冻结页；为空则只能重新取第一页。
      this._deliverResync(data.topic, data, seq, data.payload)
      return
    }

    if (type === 'pong') {
      clearTimeout(this._pongTimer)
      this._pongTimer = null
      return
    }

    if (type === 'error') {
      // 服务端错误帧不关连接（§8.13.2），只提示；权限类错误由页面自己决定是否收敛
      const message = typeof data.message === 'string' ? data.message : '实时订阅失败'
      this.lastMessage = message
      return
    }

    if (type === 'closing') {
      this.lastMessage = typeof data.reason === 'string' ? data.reason : '服务端正在关闭实时连接'
    }
  }

  /**
   * resync 类载荷收窄：只把页面真正需要的三件事交出去。
   * resync 帧与 subscribed 应答（replay=resync）形状不同（一个在 data 上、一个在 payload 里），
   * 但页面要的是同一组字段，故共用这一个函数。
   */
  _resyncInfo(source) {
    const src = source && typeof source === 'object' ? source : {}
    return {
      kind: typeof src.kind === 'string' ? src.kind : '',
      reason: typeof src.reason === 'string' ? src.reason : '',
      snapshot_id: typeof src.snapshot_id === 'string' ? src.snapshot_id : '',
    }
  }

  _deliverResync(topic, source, seq, payload) {
    // 有 onResync 就只走它：resync 不是整页快照，绝不能喂给 onSnapshot，
    // 否则页面会把空 items 当成新一页接管（rows 清空、计数归零，白闪一次）。
    if (this.handlers.onResync) {
      this.handlers.onResync(topic, this._resyncInfo(source), seq)
      return
    }
    // 老页面（Overview/Executions 等）只认 onSnapshot：原样透传该分支原有的 payload
    // （resync 帧无 payload；subscribed 的 replay=resync 应答带 {snapshot_id, reason}）。
    if (this.handlers.onSnapshot) {
      this.handlers.onSnapshot(topic, payload, seq)
    }
  }

  _deliverEvent(topic, ev) {
    if (!topic || !ev || typeof ev !== 'object') return
    const kind = typeof ev.kind === 'string' ? ev.kind : ''
    const seq = ev.seq === null || ev.seq === undefined ? null : Number(ev.seq)

    if (kind === 'topic.revoked') {
      // 失去权限：本地要停止用这个 topic 的数据（§8.14.4）
      this.topics.delete(topic)
      this.lastMessage = `已失去 ${topic} 的订阅权限`
      // 只删本地订阅而不通知使用方：页面不知道权限没了，会继续展示已经不该看的旧数据（F17）。
      // 优先走 onRevoked；页面没接就按普通事件透传（kind 仍是 topic.revoked），由页面自行处理。
      if (this.handlers.onRevoked) this.handlers.onRevoked(topic, ev.payload, seq)
      else if (this.handlers.onEvent) this.handlers.onEvent(topic, kind, ev.payload, seq, ev)
      return
    }

    if (seq !== null) {
      const seen = this.topics.get(topic)
      if (typeof seen === 'number' && seq <= seen) return // 重放/乱序：同 seq 或更旧的直接丢
      this.topics.set(topic, seq)
    }
    // log.appended 的 seq 为 null：不推进状态序号，也不参与去重（可丢，历史走 HTTP 分页）
    // 末位再给一份事件本体：分页 topic 的整页快照/增量把 snapshot_id 等放在 ev 上而不是 payload 里
    if (this.handlers.onEvent) this.handlers.onEvent(topic, kind, ev.payload, seq, ev)
  }

  // -- 内部：发送与订阅 -------------------------------------------------- //

  _send(frame) {
    const socket = this.socket
    if (!socket || socket.readyState !== 1) return false
    try {
      socket.send(JSON.stringify(frame))
      return true
    } catch (e) {
      return false
    }
  }

  _flushSubscribe() {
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
    }
    if (!topics.length) return
    if (this._send({ type: 'subscribe', id: nextFrameId(), data: { topics } })) {
      this.pending.clear()
    }
  }

  _startHeartbeat() {
    this._clearHeartbeat()
    this._pingTimer = setInterval(() => {
      if (!this._send({ type: 'ping', id: nextFrameId(), data: {} })) return
      if (this._pongTimer) return
      this._pongTimer = setTimeout(() => {
        this._pongTimer = null
        this._fail('心跳超时')
      }, PONG_TIMEOUT_MS)
    }, PING_INTERVAL_MS)
  }

  _clearHeartbeat() {
    if (this._pingTimer) clearInterval(this._pingTimer)
    if (this._pongTimer) clearTimeout(this._pongTimer)
    if (this._authTimer) clearTimeout(this._authTimer)
    this._pingTimer = null
    this._pongTimer = null
    this._authTimer = null
  }

  _closeSocket(code, reason) {
    const socket = this.socket
    this.socket = null
    if (!socket) return
    try {
      if (socket.readyState === 0 || socket.readyState === 1) socket.close(code, reason)
    } catch (e) {
      /* 关闭失败无所谓 */
    }
  }

  /** 判定为断线：主动关掉，走重连（onclose 会处理退避） */
  _fail(message) {
    this.lastMessage = message || ''
    this._closeSocket(4000, 'client reconnect')
  }

  _scheduleReconnect(message) {
    if (this.stopped) return
    this.attempt += 1
    if (this.attempt > MAX_ATTEMPTS_BEFORE_DEGRADE) {
      this._enterDegraded(message || DEGRADED_HINT)
      return
    }
    const base = Math.min(2 ** (this.attempt - 1), BACKOFF_CAP_MS / 1000) * 1000
    const jitter = base * 0.2 * (Math.random() * 2 - 1) // ±20%
    const delay = Math.max(500, Math.round(base + jitter))
    this._setStatus(WS_STATUS.connecting, { message: message || '' })
    if (this._reconnectTimer) clearTimeout(this._reconnectTimer)
    this._reconnectTimer = setTimeout(() => {
      this._reconnectTimer = null
      this._connect()
    }, delay)
  }

  // -- 内部：降级轮询 ---------------------------------------------------- //

  _enterDegraded(message) {
    this.degraded = true
    this._pollTicks = 0
    // 文案统一用设计口径（§8.16.4「实时推送已断开，正在使用降级刷新」）：
    // 不同关闭码给出的底层原因写进 lastReason 供排查，避免用户看到五花八门的措辞。
    this.lastReason = message || ''
    this._setStatus(WS_STATUS.degraded, { message: DEGRADED_HINT })
    this._startPoll()
    if (this._recoverTimer) clearInterval(this._recoverTimer)
    this._recoverTimer = setInterval(() => this._tryRecover(), RECOVER_PROBE_MS)
  }

  _startPoll() {
    this._clearPoll()
    const tick = async () => {
      this._pollTicks += 1
      if (this.handlers.onPoll) {
        try {
          await this.handlers.onPoll()
        } catch (e) {
          /* 轮询失败由页面自己提示 */
        }
      }
      const next =
        this._pollTicks > DEGRADE_POLL_SWITCH_AFTER ? DEGRADE_POLL_MS[1] : DEGRADE_POLL_MS[0]
      this._pollTimer = setTimeout(tick, next)
    }
    this._pollTimer = setTimeout(tick, DEGRADE_POLL_MS[0])
  }

  _clearPoll() {
    if (this._pollTimer) clearTimeout(this._pollTimer)
    this._pollTimer = null
  }

  /** 降级期每 60s 试恢复一次：成功就回到 ready 并停轮询 */
  _tryRecover() {
    if (this.stopped) return
    if (this.status === WS_STATUS.ready) return
    this.attempt = 1
    this._connect()
  }

  _clearTimers() {
    this._clearHeartbeat()
    this._clearPoll()
    if (this._reconnectTimer) clearTimeout(this._reconnectTimer)
    if (this._recoverTimer) clearInterval(this._recoverTimer)
    this._reconnectTimer = null
    this._recoverTimer = null
  }

  _setStatus(status, info = {}) {
    const changed = this.status !== status
    this.status = status
    if (info.message) this.lastMessage = info.message
    if (this.handlers.onStatus && changed) {
      try {
        this.handlers.onStatus(status, info)
      } catch (e) {
        /* 回调异常不影响连接 */
      }
    }
    if (status === WS_STATUS.ready && this._recoverTimer) {
      clearInterval(this._recoverTimer)
      this._recoverTimer = null
    }
  }
}

export default RealtimeClient
