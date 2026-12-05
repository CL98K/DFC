/**
 * 测试侧「客户端规则」镜像（Node 可执行，无依赖）。
 *
 * 为什么是镜像而不是 import 源码：`web/src/realtime/client.js` 依赖 `@/api/client`
 * 别名与浏览器 `location`，`web/src/api/nodes.js` 依赖 axios 风格请求层，Node 直接
 * import 解析不了。这里只复制**判定规则**，供 `node --test` 锁住：
 *
 *  - seq 去重：`seq <= 已处理序号` 丢弃（client.js `_deliverEvent`，重连重放/乱序）；
 *  - 页身份守卫：外来 `snapshot_id` 的整页不接管（Nodes.vue `adoptPage`）；
 *  - 撤权清页：403/415 或权限类 err 时不展示旧缓存（api/nodes.js `nodePageRevoked`）；
 *  - 快照失效：400 / `node.snapshot_not_found`（api/nodes.js `nodePageSnapshotStale`）。
 *
 * 注意：这是**规则镜像**，不是 UI 本身。它不能证明真实浏览器里的 Vue 渲染结果；
 * 真浏览器执行情况见 `docs/impl/subagents/node-ws-browser.md`。
 */

export function createTopicTracker() {
  return {
    topics: new Map(), // topic -> 已处理 seq
    applied: [], // {topic, seq, kind, payload}
    revoked: [],
    lastMessage: '',
  }
}

/**
 * 与 `web/src/realtime/client.js` `_deliverEvent` 同口径。
 * @returns {{applied: boolean, reason: string}}
 */
export function deliverEvent(tracker, topic, ev) {
  if (!topic || !ev || typeof ev !== 'object') return { applied: false, reason: 'bad_frame' }
  const kind = typeof ev.kind === 'string' ? ev.kind : ''
  const seq = ev.seq === null || ev.seq === undefined ? null : Number(ev.seq)

  if (kind === 'topic.revoked') {
    // 失去权限：本地停止使用该 topic 的数据（§8.14.4）
    tracker.topics.delete(topic)
    tracker.revoked.push(topic)
    tracker.lastMessage = `已失去 ${topic} 的订阅权限`
    return { applied: false, reason: 'revoked' }
  }

  if (seq === null) {
    // log.appended 的 seq 为 null：不推进状态序号，也不参与去重
    return { applied: false, reason: 'no_seq' }
  }

  const seen = tracker.topics.get(topic)
  if (typeof seen === 'number' && seq <= seen) return { applied: false, reason: 'stale_seq' }

  tracker.topics.set(topic, seq)
  tracker.applied.push({ topic, seq, kind, payload: ev.payload })
  return { applied: true, reason: 'ok' }
}

/**
 * 与 `web/src/views/prod/Nodes.vue` `adoptPage` 同口径：页身份不一致不接管。
 * `state = {snapshotId, rows, total}`，原地更新并返回判定。
 */
export function adoptPage(state, page) {
  if (!page || typeof page !== 'object') return { adopted: false, reason: 'empty' }
  const incoming = typeof page.snapshot_id === 'string' ? page.snapshot_id : ''
  if (state.snapshotId && incoming && incoming !== state.snapshotId) {
    return { adopted: false, reason: 'foreign_snapshot' }
  }
  if (incoming) state.snapshotId = incoming
  state.rows = Array.isArray(page.items) ? page.items.slice() : []
  const total = Number(page.total)
  state.total = Number.isFinite(total) && total >= 0 ? total : state.rows.length
  return { adopted: true, reason: 'ok' }
}

/** 与 Nodes.vue `resetPage` 同口径：权限丢了，本地页必须清空。 */
export function resetPage(state) {
  state.snapshotId = ''
  state.rows = []
  state.total = 0
}

/** 与 api/nodes.js `nodePageRevoked` 同口径。 */
export function nodePageRevoked(e) {
  if (!e) return false
  const status = Number(e.status || 0)
  if (status === 403 || status === 415) return true
  const err = String(e.err || '')
  return err === 'auth.forbidden' || err === 'node.forbidden' || err === 'ws.forbidden'
}

/** 与 api/nodes.js `nodePageSnapshotStale` 同口径。 */
export function nodePageSnapshotStale(e) {
  if (!e) return false
  const err = String(e.err || '')
  if (err === 'node.snapshot_not_found') return true
  return Number(e.status || 0) === 400
}

/** `subscribed` / `error` 帧 → 页面该怎么办。stale 页绝不能被当成 snapshot 接管。 */
export function classifySubscribeFrame(frame) {
  if (!frame || typeof frame !== 'object') return 'none'
  if (frame.type === 'error') return 'error'
  if (frame.type !== 'subscribed') return 'other'
  const info = frame.data && frame.data.topics ? frame.data.topics.nodes : null
  if (!info || typeof info !== 'object') return 'missing'
  if (info.replay === 'snapshot') return 'snapshot'
  if (info.replay === 'resync') return 'resync'
  if (info.replay === 'delta') return 'delta'
  return 'other'
}

/**
 * 整页结果的落地判定（api/nodes.js `loadNodePage` + Nodes.vue `applyResult`）：
 * 撤权 → 清页；页身份失效 → 清 snapshot_id 重取；正常 → 接管。
 */
export function applyNodePageResult(state, result = {}) {
  if (result.revoked) {
    resetPage(state)
    return { applied: false, reason: 'revoked', refetched: !!result.refetched }
  }
  if (result.clearedSnapshot) state.snapshotId = ''
  const page = result.data
  const adopted = adoptPage(state, page)
  return { applied: adopted.adopted, reason: adopted.reason, refetched: !!result.refetched }
}
