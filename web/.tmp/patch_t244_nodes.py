# -*- coding: utf-8 -*-
"""task-244 B 段：Nodes.vue 订阅 nodes 页 + resync 兜底复用 loadNodePage。

每个 rep() 先断言 old 出现次数，任一不符即 exit 1 且不写文件。
"""
import io
import sys

PATH = 'src/views/prod/Nodes.vue'
with io.open(PATH, encoding='utf-8', newline='') as f:
    text = f.read()
orig_len = len(text)

def rep(old, new, expect=1):
    global text
    got = text.count(old)
    if got != expect:
        sys.stderr.write('MISMATCH expect %d got %d\n--- old ---\n%s\n' % (expect, got, old))
        sys.exit(1)
    text = text.replace(old, new)

# 1) import onBeforeUnmount + RealtimeClient
rep("import { computed, onMounted, reactive, ref } from 'vue'",
    "import { computed, onBeforeUnmount, onMounted, reactive, ref } from 'vue'")

rep("import { useSession } from '@/stores/session'",
    "import { useSession } from '@/stores/session'\nimport { RealtimeClient } from '@/realtime/client'")

# 2) 新增列表口径/分页常量
rep("""// 走了兜底（整页超帧预算 / 页身份失效）时给一行说明，正常情况下为空。
const snapshotNote = ref('')""",
    """// 走了兜底（整页超帧预算 / 页身份失效）时给一行说明，正常情况下为空。
const snapshotNote = ref('')
// 服务端 `total` / `online_count` 覆盖**整份过滤后清单**（`dfc/services/node/node.py:598-690`），
// 不是本页：概览卡片用它，`rows.length` 只是本页条数。
const listTotal = ref(null)
const listOnline = ref(null)
// 一页取满（§9.6 size 上限 200）：WS 订阅必须带同样的 page/size，否则推来的是另一页。
const PAGE_SIZE = 200
// resync 兜底的互斥闸：同一时刻只允许一次同参 HTTP 取页。
const refreshing = ref(false)""")

# 3) 模板：概览与卡片标题改读服务端口径
rep('{{ fmtInt(onlineCount) }}<span class="unit">台</span>',
    '{{ fmtInt(onlineShown) }}<span class="unit">台</span>')
rep('<div class="stat-foot">共 {{ fmtInt(rows.length) }} 台已登记 · 失联 {{ fmtInt(lostCount) }}</div>',
    '<div class="stat-foot">共 {{ fmtInt(totalShown) }} 台已登记 · 失联 {{ fmtInt(lostCount) }}</div>')
rep('<span class="dim small">共 {{ fmtInt(rows.length) }} 个 · 点击行查看完整采样</span>',
    '<span class="dim small">共 {{ fmtInt(totalShown) }} 个 · 点击行查看完整采样</span>')

# 4) load() 结果处理抽成 applyResult
rep("""    const result = await loadNodePage({
      includeDeleted: canSeeDeleted.value && showDeleted.value,
      page: 1,
      size: 200,
      snapshotId: snapshotId.value,
    })
    snapshotNote.value = result.refetched
      ? '本页整页超过实时帧预算（64 KiB），已按同一快照页走 HTTP 取回。'
      : ''
    if (result.revoked) {
      snapshotId.value = ''
      snapshotNote.value = ''
      rows.value = []
      detailRow.value = null
      ElMessage.warning('节点查看权限已失效，列表已清空。')
      return
    }
    snapshotId.value = result.snapshotId
    if (result.clearedSnapshot) snapshotNote.value = '快照页已失效，已重新取第一页。'
    rows.value = pageOf(result.data).items
    if (detailRow.value) {
      const fresh = rows.value.find((r) => r.id === detailRow.value.id)
      if (fresh) detailRow.value = fresh
    }""",
    """    const result = await loadNodePage({
      includeDeleted: canSeeDeleted.value && showDeleted.value,
      page: 1,
      size: PAGE_SIZE,
      snapshotId: snapshotId.value,
    })
    if (applyResult(result)) syncSubscription()""")

# 5) 实时通道块插到 load() 之后、概览之前
rep("""    loading.value = false
  }
}

// ---------------------------------------------------------------- 概览""",
    """    loading.value = false
  }
}

// ---------------------------------------------------------------- 实时通道（§7.6 / §9.6）
// 订阅参数必须与上面 HTTP 完全一致（page/size/include_deleted；status 为空时**省略**——
// 服务端对空串 status 判 `common.bad_param`，见 `dfc/services/realtime/protocol.py:402-436`）。
// 不一致时 WS 推来的是另一页，接管进来列表就会缩水。
const NOTE_BUDGET = '本页整页超过实时帧预算（64 KiB），已按同一快照页走 HTTP 取回。'
const NOTE_STALE = '快照页已失效，已重新取第一页。'
const NOTE_PAGE_CHANGED = '页内成员有变化，已重新取第一页。'

let client = null

function subscribeParams() {
  const params = { topic: 'nodes', page: 1, size: PAGE_SIZE }
  if (canSeeDeleted.value && showDeleted.value) params.include_deleted = true
  if (snapshotId.value) params.snapshot_id = snapshotId.value
  return params
}

// 只更新页身份，不发 subscribe 帧：resync 兜底走 HTTP，不许顺手换订阅页。
function syncSubscription() {
  if (!client) return
  client.setTopicOptions('nodes', subscribeParams())
}

function rebindDetail() {
  if (!detailRow.value) return
  const fresh = rows.value.find((r) => r.id === detailRow.value.id)
  if (fresh) detailRow.value = fresh
}

// 接管一份整页快照。页身份不一致（不是本地这一页）时**不接管**，避免把另一页的行塞进来。
function adoptPage(page) {
  if (!page || typeof page !== 'object') return false
  const incoming = typeof page.snapshot_id === 'string' ? page.snapshot_id : ''
  if (snapshotId.value && incoming && incoming !== snapshotId.value) return false
  if (incoming) snapshotId.value = incoming
  rows.value = Array.isArray(page.items) ? page.items : []
  const total = Number(page.total)
  listTotal.value = Number.isFinite(total) && total >= 0 ? total : rows.value.length
  const online = Number(page.online_count)
  listOnline.value = Number.isFinite(online) && online >= 0 ? online : null
  rebindDetail()
  return true
}

// 一次取页的结果落到页面状态；返回 false 表示权限已失效、页面已清空。
function applyResult(result, note = '') {
  if (!result) return false
  if (result.revoked) {
    resetPage('节点查看权限已失效，列表已清空。')
    return false
  }
  snapshotId.value = result.snapshotId || ''
  if (!adoptPage(result.data || {})) return false
  snapshotNote.value = note
    || (result.refetched ? NOTE_BUDGET : result.clearedSnapshot ? NOTE_STALE : '')
  return true
}

// 权限丢了：本地页必须清空，不许继续展示旧缓存。
function resetPage(message = '') {
  snapshotId.value = ''
  snapshotNote.value = ''
  rows.value = []
  listTotal.value = 0
  listOnline.value = null
  detailRow.value = null
  if (client) client.unsubscribe(['nodes'])
  if (message) ElMessage.warning(message)
}

// resync 兜底：拿服务端给的冻结页身份走一次**同参** HTTP（不自己拼页、不发新订阅）。
async function refreshPage(targetSnapshotId, note) {
  if (refreshing.value) return
  refreshing.value = true
  loading.value = true
  try {
    const result = await loadNodePage({
      includeDeleted: canSeeDeleted.value && showDeleted.value,
      page: 1,
      size: PAGE_SIZE,
      snapshotId: targetSnapshotId || '',
    })
    if (applyResult(result, note)) syncSubscription()
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    loading.value = false
    refreshing.value = false
  }
}

function onSnapshot(topic, payload) {
  if (topic !== 'nodes' || !payload || typeof payload !== 'object') return
  if (adoptPage(payload)) syncSubscription()
}

function onEvent(topic, kind, payload, seq, ev) {
  if (topic !== 'nodes' || !kind) return
  if (kind === 'nodes.snapshot') {
    // 整页快照也可能以 event 帧下发：data 直接在帧上，没有 payload 键
    const page = payload && typeof payload === 'object' ? payload : ev
    if (page && adoptPage(page)) syncSubscription()
    return
  }
  if (kind !== 'node.updated') return
  const row = payload && typeof payload === 'object' ? payload : null
  if (!row || !row.id) return
  const incoming = ev && typeof ev.snapshot_id === 'string' ? ev.snapshot_id : ''
  if (snapshotId.value && incoming && incoming !== snapshotId.value) return
  const next = rows.value.slice()
  const at = next.findIndex((r) => r.id === row.id)
  if (at < 0) return // 不在本页：等下一次整页快照
  next[at] = { ...next[at], ...row }
  rows.value = next
  rebindDetail()
}

function onResync(topic, info) {
  if (topic !== 'nodes') return
  const data = info || {}
  const frozenId = typeof data.snapshot_id === 'string' ? data.snapshot_id : ''
  const reason = String(data.reason || '')
  if (frozenId) return refreshPage(frozenId, NOTE_BUDGET)
  if (/frame too big/i.test(reason)) return refreshPage(snapshotId.value, NOTE_BUDGET)
  return refreshPage('', NOTE_PAGE_CHANGED)
}

function onClose(code) {
  // 老后端把「整页超帧预算 / 队列溢出」表现成直接关连接：页身份随之作废，重连后重新取第一页。
  if (code !== 1009 && code !== 1013) return
  snapshotId.value = ''
  snapshotNote.value = NOTE_BUDGET
  syncSubscription()
}

function onAuthLost() {
  resetPage('登录状态已失效，列表已清空。')
}

function ensureClient() {
  if (client) return client
  client = new RealtimeClient({
    onSnapshot,
    onEvent,
    onResync,
    onClose,
    onAuthLost,
    onPoll: () => load(),
  })
  client.start()
  return client
}

// ---------------------------------------------------------------- 概览""")

# 6) 概览：服务端口径优先，拿不到回落本页统计
rep("""const sumReserved = computed(() => sumField('active_reserved_slots'))
const sumAvailable = computed(() => sumField('available_slots'))""",
    """const sumReserved = computed(() => sumField('active_reserved_slots'))
const sumAvailable = computed(() => sumField('available_slots'))
const onlineShown = computed(() => (typeof listOnline.value === 'number' ? listOnline.value : onlineCount.value))
const totalShown = computed(() => (typeof listTotal.value === 'number' ? listTotal.value : rows.value.length))""")

# 7) 挂载与卸载
rep("""onMounted(load)
</script>""",
    """onMounted(async () => {
  await load()
  ensureClient()
  // 订阅与上面那次 HTTP 用同一 page/size/filter，拿到的才是同一页
  client.subscribe([subscribeParams()])
})

onBeforeUnmount(() => {
  if (client) {
    client.stop()
    client = null
  }
})
</script>""")

with io.open(PATH, 'w', encoding='utf-8', newline='\n') as f:
    f.write(text)

print('APPLY OK Nodes.vue chars %d -> %d' % (orig_len, len(text)))
