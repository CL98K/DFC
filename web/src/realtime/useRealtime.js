/**
 * 页面级实时订阅（每个页面一条连接，§8.20 一页一连接）
 *
 * 用法：
 * ```js
 * const { status, degraded, hint, subscribe } = useRealtime({
 *   topics: ['overview'],
 *   onSnapshot: (topic, payload) => Object.assign(data, payload),
 *   onEvent: (topic, kind, payload) => { if (kind === 'counters.updated') Object.assign(data, payload) },
 *   onPoll: () => load(),           // 降级轮询时用什么拉全量
 *   onRevoked: (topic) => clear(topic), // 权限被收回：清掉该 topic 的数据（不接则退回 onPoll）
 * })
 * ```
 *
 * 三条纪律：
 *  1. **不要在页面里自己 `new WebSocket`**：连接数、退避、心跳、续传都在 `client.js` 里做了一遍，
 *     各页面各写一份必然 drift（服务端还有单用户 10 连接上限）。
 *  2. `onSnapshot` 的 payload 与对应 HTTP 接口的 `data` 同构 → **直接替换本地状态**，不要自己拼字段。
 *  3. 降级时（`degraded === true`）必须让页面继续能看：`onPoll` 里用 HTTP 拉全量，
 *     界面上要出现 `hint`（「实时推送已断开，正在使用降级刷新」），不能静默假装还连着呢。
 */

import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { DEGRADED_HINT, RealtimeClient, WS_STATUS } from './client'

export function useRealtime({
  topics = [],
  onSnapshot,
  onEvent,
  onPoll,
  onStatus,
  onAuthLost,
  onRevoked,
  autoStart = true,
} = {}) {
  const status = ref(WS_STATUS.idle)
  const hint = ref('')
  /** @type {import('vue').Ref<RealtimeClient|null>} */
  const clientRef = ref(null)

  const live = computed(() => status.value === WS_STATUS.ready)
  const degraded = computed(() => status.value === WS_STATUS.degraded)

  function ensure() {
    if (!clientRef.value) {
      clientRef.value = new RealtimeClient({
        onSnapshot,
        onEvent,
        onPoll,
        onAuthLost,
        // 权限被收回：页面给了 onRevoked 就交给它；没给就按降级路径用 HTTP 拉一次全量，
        // 否则页面会一直展示 socket 时代的旧数据（F17）
        onRevoked: (topic, payload, seq) => {
          if (typeof onRevoked === 'function') {
            onRevoked(topic, payload, seq)
            return
          }
          if (onPoll) Promise.resolve().then(() => onPoll()).catch(() => {})
        },
        onStatus: (next, info) => {
          status.value = next
          hint.value = next === WS_STATUS.degraded ? DEGRADED_HINT : ''
          if (onStatus) onStatus(next, info)
        },
      })
    }
    return clientRef.value
  }

  function subscribe(names) {
    ensure().subscribe(names)
  }

  function unsubscribe(names) {
    if (clientRef.value) clientRef.value.unsubscribe(names)
  }

  function reconnect() {
    const client = ensure()
    client.attempt = 0
    client.start()
  }

  onMounted(() => {
    if (!autoStart) return
    const client = ensure()
    if (topics.length) client.subscribe(topics)
    client.start()
  })

  // 页面卸载必须关连接：否则 SPA 里每换一页就多一条连接，10 条就被服务端拒了（4003）
  onBeforeUnmount(() => {
    if (clientRef.value) clientRef.value.stop()
  })

  return { status, live, degraded, hint, client: clientRef, subscribe, unsubscribe, reconnect }
}

export default useRealtime
