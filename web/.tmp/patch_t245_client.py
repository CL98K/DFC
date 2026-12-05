"""task-245：client.js 的 subscribed 分支消费 replay=resync，避免把它当整页快照交给 onSnapshot。"""
import io
import sys

TARGET = r"C:\Users\black\Desktop\WorkerSpace\DFC\web\src\realtime\client.js"

with io.open(TARGET, "r", encoding="utf-8") as fh:
    text = fh.read()

orig = text


def rep(old, new, expect=1):
    global text
    got = text.count(old)
    if got != expect:
        sys.stderr.write("MISMATCH expect %d got %d for: %r\n" % (expect, got, old[:80]))
        sys.exit(1)
    text = text.replace(old, new, expect)


# 1) 抽出 resync 载荷收窄函数，两个分支共用（_onFrame 的 resync 分支 + subscribed 的 replay=resync）
rep(
    "  _deliverEvent(topic, ev) {",
    """  /**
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

  _deliverResync(topic, source, seq) {
    // 有 onResync 就只走它：resync 不是整页快照，绝不能喂给 onSnapshot，
    // 否则页面会把空 items 当成新一页接管（rows 清空、计数归零，白闪一次）。
    if (this.handlers.onResync) {
      this.handlers.onResync(topic, this._resyncInfo(source), seq)
      return
    }
    // 老页面（Overview/Executions 等）只认 onSnapshot，且它们的 payload 守卫会忽略 undefined
    if (this.handlers.onSnapshot) {
      this.handlers.onSnapshot(topic, undefined, seq)
    }
  }

  _deliverEvent(topic, ev) {""",
)

# 2) subscribed 分支：replay === 'resync' → onResync；其余保持原样（snapshot 走 onSnapshot）
rep(
    """        if (info.replay === 'delta') {
          const events = Array.isArray(info.events) ? info.events : []
          for (const ev of events) this._deliverEvent(topic, ev)
          // 服务端没给到的最新 seq 也别猜：以最后一条事件推进
          continue
        }
        const seq = Number(info.seq || 0)""",
    """        if (info.replay === 'delta') {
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
          this._deliverResync(topic, info.payload, resyncSeq)
          continue
        }
        const seq = Number(info.seq || 0)""",
)

# 3) _onFrame 的 resync 分支改用共用函数（行为不变：有 onResync 走它，无则回退 onSnapshot）
rep(
    """      // resync 帧没有 payload，真正有用的信息在 snapshot_id / reason 上：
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
      return""",
    """      // resync 帧没有 payload，真正有用的信息在 snapshot_id / reason 上：
      // 有 snapshot_id 就用它走一次同参 HTTP 取同一冻结页；为空则只能重新取第一页。
      this._deliverResync(data.topic, data, seq)
      return""",
)

with io.open(TARGET, "w", encoding="utf-8", newline="\r\n") as fh:
    fh.write(text)

print("APPLY OK client.js chars %d -> %d" % (len(orig), len(text)))