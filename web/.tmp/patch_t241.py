# -*- coding: utf-8 -*-
"""task-241：节点列表「>64 KiB / 队列溢出」兜底 + 撤权清空。

写域：web/src/api/nodes.js、web/src/views/prod/Nodes.vue。
每处替换先断言出现次数，任一不符即 exit 1 且不写文件。
"""
import io
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

failures = []


def read(path):
    with io.open(path, "r", encoding="utf-8") as fh:
        text = fh.read()
    crlf = "\r\n" in text
    return text.replace("\r\n", "\n"), crlf


def write(path, text, crlf):
    if crlf:
        text = text.replace("\n", "\r\n")
    with io.open(path, "w", encoding="utf-8", newline="") as fh:
        fh.write(text)


def rep(text, old, new, label):
    count = text.count(old)
    if count != 1:
        failures.append("%s: expect 1 got %d" % (label, count))
        return text
    return text.replace(old, new, 1)


# ---------------------------------------------------------------- nodes.js
NODES_JS = os.path.join(ROOT, "src", "api", "nodes.js")
nodes_text, nodes_crlf = read(NODES_JS)

BLOCK = '''
// ---------------------------------------------------------------- 冻结页兜底
/**
 * 实时通道的预算常量（后端定义；前端只能取更小值，不许放大）：
 * · `dfc/services/realtime/protocol.py:28` `MAX_FRAME_BYTES = 64 * 1024` —— 单帧上限，
 *   超了就整帧丢弃（`web/src/realtime/client.js` 的 MAX_FRAME_BYTES 同值）；
 * · `dfc/services/realtime/protocol.py:36` `QUEUE_MAX_BYTES = 8 * 1024 * 1024` —— 单连接
 *   队列上限，订阅者积压超了只保留最新快照（慢消费者策略，`hub.py`）；
 * · `dfc/services/realtime/protocol.py:116` `NODES_SNAPSHOT_BUDGET_BYTES = MAX_FRAME_BYTES`
 *   —— 节点快照的单帧预算。
 * 一页 200 台节点的 JSON 很容易破 64 KiB，这种页根本进不了帧通道：此时既不能把页丢掉，
 * 也不能换个新页，只能拿同一个 `snapshot_id` 走 HTTP 把这份冻结页取回来。
 */
export const NODES_FRAME_BUDGET_BYTES = 64 * 1024
export const NODES_QUEUE_BUDGET_BYTES = 8 * 1024 * 1024
export const NODES_PAGE_BUDGET_BYTES = NODES_FRAME_BUDGET_BYTES

/** 一页节点 payload 的 UTF-8 字节数（与后端 `frame_size` 同口径：按编码后的字节算） */
export function nodePageBytes(page) {
  if (!page || typeof page !== 'object') return 0
  let text = ''
  try {
    text = JSON.stringify(page) || ''
  } catch (e) {
    return 0
  }
  if (!text) return 0
  if (typeof TextEncoder === 'function') return new TextEncoder().encode(text).length
  return text.length
}

/** 整页是否超单帧预算（超了就别指望帧通道能送出整页） */
export function nodePageOverBudget(page) {
  return nodePageBytes(page) > NODES_PAGE_BUDGET_BYTES
}

/** 撤权（403/415 或权限类错误码）：本地页必须清空，不许继续展示旧缓存 */
export function nodePageRevoked(e) {
  if (!e) return false
  const status = Number(e.status || 0)
  if (status === 403 || status === 415) return true
  const err = String(e.err || '')
  return err === 'auth.forbidden' || err === 'node.forbidden' || err === 'ws.forbidden'
}

/** 冻结页身份失效：400 参数不符（§9.6 :1279）/ 404 `node.snapshot_not_found` */
export function nodePageSnapshotStale(e) {
  if (!e) return false
  const err = String(e.err || '')
  if (err === 'node.snapshot_not_found') return true
  return Number(e.status || 0) === 400
}

/**
 * 取一页节点，带冻结页兜底（§9.6 :1278-1279 与 §7.6 的 WS 兜底是同一条规则）。
 *
 * 返回 `{data, snapshotId, refetched, clearedSnapshot, revoked}`：
 * · 正常：透传信封并带回本次页身份（`snapshot_id`）；
 * · `frameDropped`（队列把整页挤掉）或 `frame` 整页超单帧预算：整页**没进来**，于是用
 *   同一个 `snapshot_id`、同样的 page/size/status/include_deleted 重发一次，把这份冻结页
 *   取回来 —— 不丢页，也不换新页；
 * · 页身份失效（400/404）：那份冻结页已被淘汰，清掉 id 按同样窗口重取新页，置
 *   `clearedSnapshot`；
 * · 撤权（403/415）：不抛错，返回 `revoked` 与空页，由页面清空本地行。
 */
export async function loadNodePage(params = {}, { fetchPage = listNodes, frame = null, frameDropped = false } = {}) {
  const query = {
    page: Math.max(1, Number(params.page) || 1),
    size: Math.max(1, Number(params.size) || 10),
    status: params.status ? String(params.status) : '',
    includeDeleted: params.includeDeleted === true,
  }
  let snapshotId = params.snapshotId ? String(params.snapshotId) : ''
  // 帧没进来（队列溢出 / 整帧被丢）或整页超出单帧预算：只能走 HTTP 按同一个页身份取回。
  const refetched = frameDropped === true
    || (!!frame && typeof frame === 'object' && nodePageOverBudget(frame))
  try {
    const data = await fetchPage({ ...query, snapshotId })
    const nextId = data && typeof data.snapshot_id === 'string' && data.snapshot_id
      ? data.snapshot_id
      : snapshotId
    return { data, snapshotId: nextId, refetched, clearedSnapshot: false, revoked: false }
  } catch (e) {
    if (nodePageRevoked(e)) {
      return { data: null, snapshotId: '', refetched, clearedSnapshot: true, revoked: true, error: e }
    }
    if (!snapshotId || !nodePageSnapshotStale(e)) throw e
    const data = await fetchPage({ ...query, snapshotId: '' })
    const nextId = data && typeof data.snapshot_id === 'string' ? data.snapshot_id : ''
    return { data, snapshotId: nextId, refetched, clearedSnapshot: true, revoked: false }
  }
}
'''

if nodes_text.rstrip("\n").endswith("}"):
    nodes_text = nodes_text.rstrip("\n") + "\n" + BLOCK
else:
    failures.append("nodes.js: unexpected tail")

# ---------------------------------------------------------------- Nodes.vue
NODES_VUE = os.path.join(ROOT, "src", "views", "prod", "Nodes.vue")
vue_text, vue_crlf = read(NODES_VUE)

vue_text = rep(
    vue_text,
    """  listNodeIdentities,
  listNodes,
  putNodeQuota,""",
    """  listNodeIdentities,
  listNodes,
  loadNodePage,
  putNodeQuota,""",
    "Nodes.vue import",
)

vue_text = rep(
    vue_text,
    """const statusFilter = ref('')
const showDeleted = ref(false)
""",
    """const statusFilter = ref('')
const showDeleted = ref(false)
// 冻结页身份：重取时原样带回，服务端在同一份冻结清单里返回同一页（§9.6 :1278-1279）。
const snapshotId = ref('')
// 走了兜底（整页超帧预算 / 页身份失效）时给一行说明，正常情况下为空。
const snapshotNote = ref('')
""",
    "Nodes.vue refs",
)

OLD_LOAD = """async function load() {
  loading.value = true
  error.value = null
  try {
    // 只有超级管理员与审计员可以查已删除历史（O 权限）；其余角色一律不带这个参数。
    // 契约 §9.6：响应是信封 `{items,total,page,size,online_count,snapshot_id,revision}`，
    // 节点行在 `items` 里。这一屏仍是本地筛选与本地汇总，所以一次取满一页（size 上限 200，
    // 与 §9.6 的 100 台规模目标同量级），不为它引入后台翻页交互。
    const data = await listNodes({
      includeDeleted: canSeeDeleted.value && showDeleted.value,
      page: 1,
      size: 200,
    })
    rows.value = pageOf(data).items
    if (detailRow.value) {
      const fresh = rows.value.find((r) => r.id === detailRow.value.id)
      if (fresh) detailRow.value = fresh
    }
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    loading.value = false
  }
}"""

NEW_LOAD = """async function load() {
  loading.value = true
  error.value = null
  try {
    // 只有超级管理员与审计员可以查已删除历史（O 权限）；其余角色一律不带这个参数。
    // 契约 §9.6：响应是信封 `{items,total,page,size,online_count,snapshot_id,revision}`，
    // 节点行在 `items` 里。这一屏仍是本地筛选与本地汇总，所以一次取满一页（size 上限 200，
    // 与 §9.6 的 100 台规模目标同量级），不为它引入后台翻页交互。
    //
    // 冻结页兜底（§9.6 :1278-1279、§7.6）：一页 200 台的 JSON 会超过实时通道的单帧预算
    // （64 KiB，见 nodes.js 的 NODES_PAGE_BUDGET_BYTES），这种页进不了帧通道，只能拿同一个
    // `snapshotId` 走 HTTP 取回同一份冻结页 —— 既不丢页，也不换新页（换页会打乱「每会话
    // 2 页 / 60 秒」的冻结窗口）。页身份被淘汰（400 参数不符 / 404 node.snapshot_not_found）
    // 时清掉 id 重取；撤权（403/415）直接清空本地行，不展示旧缓存。
    const result = await loadNodePage({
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
    }
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    loading.value = false
  }
}"""

vue_text = rep(vue_text, OLD_LOAD, NEW_LOAD, "Nodes.vue load()")

vue_text = rep(
    vue_text,
    """        <div class="table-foot">
          <span class="dim small">
            采样过期就显示「未知」，不显示旧值；配额来自平台记录。
          </span>
        </div>""",
    """        <div class="table-foot">
          <span class="dim small">
            采样过期就显示「未知」，不显示旧值；配额来自平台记录。
          </span>
          <span v-if="snapshotNote" class="dim small">{{ snapshotNote }}</span>
        </div>""",
    "Nodes.vue table-foot",
)

if failures:
    for item in failures:
        sys.stderr.write("MISMATCH %s\n" % item)
    sys.exit(1)

write(NODES_JS, nodes_text, nodes_crlf)
write(NODES_VUE, vue_text, vue_crlf)

for path in (NODES_JS, NODES_VUE):
    with io.open(path, "rb") as fh:
        raw = fh.read()
    sys.stdout.write("%s bytes=%d lines=%d crlf=%d\n" % (
        os.path.basename(path), len(raw), raw.count(b"\n"), raw.count(b"\r\n")))
print("APPLY OK")
