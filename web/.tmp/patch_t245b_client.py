"""task-245 修正：_deliverResync 增加 payload 透传（subscribed 回退须原样给 info.payload）。"""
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


rep(
    """  _deliverResync(topic, source, seq) {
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
  }""",
    """  _deliverResync(topic, source, seq, payload) {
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
  }""",
)

rep(
    "          this._deliverResync(topic, info.payload, resyncSeq)",
    "          this._deliverResync(topic, info.payload, resyncSeq, info.payload)",
)

rep(
    "      this._deliverResync(data.topic, data, seq)",
    "      this._deliverResync(data.topic, data, seq, data.payload)",
)

with io.open(TARGET, "w", encoding="utf-8", newline="\r\n") as fh:
    fh.write(text)

print("APPLY OK client.js chars %d -> %d" % (len(orig), len(text)))