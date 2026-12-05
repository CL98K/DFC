
const __hooks = { mounted: [], beforeUnmount: [] }
const __stub = globalThis.__T244__

import { computed, reactive, ref } from 'vue'
const onMounted = (fn) => { __hooks.mounted.push(fn) }
const onBeforeUnmount = (fn) => { __hooks.beforeUnmount.push(fn) }
const ElMessage = __stub.messages



const { createNode, deleteNode, getNodeBootstrap, getNodeLogs, getNodeProcesses, issueNodeToken, listNodeIdentities, loadNodePage, putNodeQuota, registerNodeOperation, replaceNodeCredentials } = __stub.nodes
const newIdempotencyKey = () => "idem"
const { arrayOf, copyText, errInfo, pageOf } = __stub.prod
const { useSession } = __stub.session
const { RealtimeClient } = __stub.realtime
const { dash, fmtBytes, fmtInt, numOrUnknown, parseTs, shortTime, sinceText, statusText } = __stub.format

const session = useSession()

const canWrite = computed(() => session.can('node.operate', 'maintenance'))
const isSuper = computed(() => session.user?.role === 'super')
const canReadLogs = computed(() => isSuper.value || session.user?.role === 'auditor')
// 已删除历史只对超级管理员与审计员开放：服务端对 include_deleted 就是这个口径，
// 列表开关跟着权限走，免得低权限账号点了开关只拿到一个 403。
const canSeeDeleted = computed(() => {
  const role = session.user?.role
  return role === 'super' || role === 'auditor'
})

// ---------------------------------------------------------------- 列表
const loading = ref(false)
const error = ref(null)
const rows = ref([])
const keyword = ref('')
const statusFilter = ref('')
const showDeleted = ref(false)
// 冻结页身份：重取时原样带回，服务端在同一份冻结清单里返回同一页（§9.6 :1278-1279）。
const snapshotId = ref('')
// 走了兜底（整页超帧预算 / 页身份失效）时给一行说明，正常情况下为空。
const snapshotNote = ref('')
// 服务端 `total` / `online_count` 覆盖**整份过滤后清单**（`dfc/services/node/node.py:598-690`），
// 不是本页：概览卡片用它，`rows.length` 只是本页条数。
const listTotal = ref(null)
const listOnline = ref(null)
// 一页取满（§9.6 size 上限 200）：WS 订阅必须带同样的 page/size，否则推来的是另一页。
const PAGE_SIZE = 200
// resync 兜底的互斥闸：同一时刻只允许一次同参 HTTP 取页。
const refreshing = ref(false)

const STATUS_OPTIONS = [
  { value: 'online', label: '在线' },
  { value: 'lost', label: '失联' },
  { value: 'draining', label: '排空中' },
  { value: 'pending', label: '待上线' },
]

const errorHint = computed(() => {
  const code = error.value?.err
  if (code === 'common.forbidden') {
    if (showDeleted.value) return '仅超级管理员和审计员能查看已删除节点。'
    return '当前账号没有查看节点的权限：请联系管理员开通。'
  }
  if (code === 'node.not_found') return '节点记录已经不存在了：刷新列表看最新状态。'
  return '刷新可重试，仍失败就把追踪编号给管理员。'
})

const isDeleted = (row) => !!(row && (row.deleted_at || row.delete_operation_id))

const filteredRows = computed(() => {
  const kw = keyword.value.trim().toLowerCase()
  return rows.value.filter((row) => {
    if (statusFilter.value && row.status !== statusFilter.value) return false
    if (!kw) return true
    return `${row.name || ''}`.toLowerCase().includes(kw)
      || `${row.ip || ''}`.toLowerCase().includes(kw)
      || `${row.id || ''}`.toLowerCase().includes(kw)
  })
})

const hasFilters = computed(() => !!keyword.value.trim() || !!statusFilter.value || showDeleted.value)

function clearFilters() {
  keyword.value = ''
  statusFilter.value = ''
  if (showDeleted.value) {
    showDeleted.value = false
    load()
  }
}

async function load() {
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
      size: PAGE_SIZE,
      snapshotId: snapshotId.value,
    })
    if (applyResult(result)) syncSubscription()
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    loading.value = false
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
// 这里显式把已失效的字段写成空串/空值，让 client 把它们从订阅选项里删掉——
// 少给一个键等于「保持原值」，页面身份作废后残留旧 snapshot_id 会让下一次订阅又绑到死页。
function syncSubscription() {
  if (!client) return
  client.setTopicOptions('nodes', {
    page: 1,
    size: PAGE_SIZE,
    include_deleted: canSeeDeleted.value && showDeleted.value ? true : '',
    snapshot_id: snapshotId.value || '',
    status: '',
  })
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

// ---------------------------------------------------------------- 概览
const countBy = (field, value) => rows.value.filter((r) => r[field] === value).length
const onlineCount = computed(() => countBy('status', 'online'))
const lostCount = computed(() => countBy('status', 'lost'))
const drainingCount = computed(() => countBy('status', 'draining'))

function sumField(field) {
  let total = 0
  for (const row of rows.value) {
    const v = row[field]
    if (typeof v === 'number' && Number.isFinite(v)) total += v
  }
  return fmtInt(total)
}
const sumReserved = computed(() => sumField('active_reserved_slots'))
const sumAvailable = computed(() => sumField('available_slots'))
const onlineShown = computed(() => (typeof listOnline.value === 'number' ? listOnline.value : onlineCount.value))
const totalShown = computed(() => (typeof listTotal.value === 'number' ? listTotal.value : rows.value.length))

// ---------------------------------------------------------------- 展示 helper
const statusPill = (s) => ({ online: 'ok', lost: 'danger', draining: 'warn', pending: 'info' }[s] || 'info')

const platformText = (row) => {
  if (!row) return '—'
  const os = row.os || '未知平台'
  const arch = row.arch ? ` · ${row.arch}` : ''
  return `${os}${arch}`
}

function logicalCoresOf(row) {
  if (!row) return null
  if (typeof row.cpu_logical_cores === 'number') return row.cpu_logical_cores
  if (typeof row.cpu_cores === 'number') return row.cpu_cores
  return null
}
function hasLegacyCores(row) {
  return typeof row?.cpu_logical_cores === 'number'
    && typeof row?.cpu_cores === 'number'
    && row.cpu_logical_cores !== row.cpu_cores
}

// 心跳超时阈值：契约 §9.6 定的是 180 秒（后端超时扫描同样的数）
const HEARTBEAT_TIMEOUT_MS = 180 * 1000
const HEARTBEAT_HINT = '超过 180 秒没有心跳，平台会判失联。'

const isBlank = (v) => v === null || v === undefined || v === ''

/** 采样/心跳时间：后端给的是 `YYYY-MM-DD HH:mm:ss`（Asia/Shanghai），缺失显示 — */
function stampText(v) {
  if (isBlank(v)) return '—'
  const s = String(v).replace('T', ' ')
  return s.length >= 19 ? s.slice(0, 19) : s
}

/** 百分比：缺失显示 —，0 就是 0%（绝不把 null 渲染成 0） */
function pctText(v) {
  if (isBlank(v)) return '—'
  const num = Number(v)
  return Number.isFinite(num) ? `${num}%` : '—'
}

/** 内存总量：接口给 MB，界面显示 GB 保留 1 位；缺失显示 — */
function gbText(mb) {
  if (isBlank(mb)) return '—'
  const num = Number(mb)
  return Number.isFinite(num) ? `${(num / 1024).toFixed(1)} GB` : '—'
}

function coresText(row) {
  const num = logicalCoresOf(row)
  if (typeof num !== 'number' || !Number.isFinite(num)) return '—'
  return `${num} 核`
}

function heartbeatAgeMs(row) {
  const ts = parseTs(row?.heartbeat_at)
  if (ts === null || ts === undefined) return null
  const age = Date.now() - ts
  return Number.isFinite(age) ? age : null
}

/** 状态还是「在线」但心跳已经超过 180 秒没更新：状态收敛由后端巡检负责，这里只提示 */
function heartbeatStale(row) {
  if (!row || row.status !== 'online') return false
  const age = heartbeatAgeMs(row)
  return age !== null && age > HEARTBEAT_TIMEOUT_MS
}

const QUOTA_SOURCE_TEXT = {
  cpu_default: '按逻辑核数默认',
  manual: '人工设置',
}
const quotaSourceText = (v) => QUOTA_SOURCE_TEXT[v] || (v ? String(v) : '未知')

const COMPONENT_LABELS = { report: '上报器', worker: '执行器', nats: '消息总线', step: '步骤进程' }
const componentText = (c) => COMPONENT_LABELS[c] || c || '—'

const PROC_REASON_TEXT = {
  missing: '节点还没上报过进程列表。',
  too_many_processes: '进程数超上限，这次采样已丢弃。',
  processes_not_list: '进程列表格式不对，这次采样已丢弃。',
  process_not_object: '某条进程记录格式不对，已丢弃。',
  process_component_invalid: '组件名不认识，这次采样已丢弃。',
  process_pid_invalid: '进程号不合法，这次采样已丢弃。',
  process_pid_duplicate: '进程号有重复，这次采样已丢弃。',
  process_cpu_pct_invalid: 'CPU 数值不合法，这次采样已丢弃。',
  process_mem_mb_invalid: '内存数值不合法，这次采样已丢弃。',
  process_uptime_invalid: '运行时长不合法，这次采样已丢弃。',
  proc_unavailable: '节点暂时拿不到进程信息。',
  uptime_unreadable: '节点读不到进程的运行时长。',
  stale: '采样已超过 180 秒，不再算有效数据。',
}
const PROC_QUALITY_TEXT = { valid: '有效', ok: '有效', unknown: '不可用' }

function uptimeText(v) {
  if (typeof v !== 'number' || !Number.isFinite(v)) return '未知'
  if (v < 60) return `${Math.round(v)} 秒`
  if (v < 3600) return `${Math.round(v / 60)} 分钟`
  if (v < 86400) return `${(v / 3600).toFixed(1)} 小时`
  return `${(v / 86400).toFixed(1)} 天`
}

// ---------------------------------------------------------------- 详情
const detailOpen = ref(false)
const detailRow = ref(null)

// 三个硬件采样字段全空 = 节点还没上报过采样
const hardwarePending = computed(() => {
  const row = detailRow.value
  if (!row) return false
  return isBlank(row.cpu) && isBlank(row.mem) && isBlank(row.mem_total_mb)
})

function openDetail(row) {
  detailRow.value = row
  detailOpen.value = true
}

// ---------------------------------------------------------------- 新增节点
const createOpen = ref(false)
const creating = ref(false)
const createError = ref(null)
const createForm = reactive({
  name: '',
  ip: '',
  install_dir: '',
  ssh_port: '22',
  username: '',
  password: '',
  os: '',
  arch: '',
})

const archOptions = computed(() => {
  if (createForm.os === 'windows') return [{ value: 'amd64', label: 'x86 64 位（amd64）' }]
  if (createForm.os === 'linux') {
    return [
      { value: 'amd64', label: 'x86 64 位（amd64）' },
      { value: 'arm64', label: 'ARM 64 位（arm64）' },
    ]
  }
  return [
    { value: 'amd64', label: 'x86 64 位（amd64）' },
    { value: 'arm64', label: 'ARM 64 位（arm64）' },
  ]
})

const createErrorHint = computed(() => {
  const code = createError.value?.err
  if (code === 'node.name_required') return '名称不能为空：填一个好认的名字再提交。'
  if (code === 'node.ip_required') return '地址不能为空：填 IP 或主机名。'
  if (code === 'node.exists') return '这个地址已经被别的节点占用。'
  if (code === 'node.install_dir_required') return '安装目录不能为空，要填绝对路径。'
  if (code === 'node.install_dir_invalid') {
    return '要用绝对路径，不能是系统目录。'
  }
  if (code === 'node.ssh_port_invalid') return '留空按 22，或填 1–65535。'
  if (code === 'node.username_required') return 'SSH 账号不能为空。'
  if (code === 'node.password_required') return 'SSH 口令不能为空。'
  if (code === 'common.bad_param') return '平台或架构的值不认识，请重选。'
  return '检查名称、地址和安装信息后重试。'
})

function openCreate() {
  createError.value = null
  createForm.name = ''
  createForm.ip = ''
  createForm.install_dir = ''
  createForm.ssh_port = '22'
  createForm.username = ''
  createForm.password = ''
  createForm.os = ''
  createForm.arch = ''
  createOpen.value = true
}

async function submitCreate() {
  if (!createForm.name.trim()) {
    ElMessage.warning('先填节点名称。')
    return
  }
  if (!createForm.ip.trim()) {
    ElMessage.warning('先填节点地址。')
    return
  }
  if (!createForm.install_dir.trim()) {
    ElMessage.warning('先填安装目录（目标机上的绝对路径）。')
    return
  }
  const portText = String(createForm.ssh_port ?? '').trim()
  const sshPort = portText === '' ? 22 : Number(portText)
  if (!Number.isInteger(sshPort) || sshPort < 1 || sshPort > 65535) {
    ElMessage.warning('留空按 22，或填 1–65535。')
    return
  }
  if (!createForm.username.trim()) {
    ElMessage.warning('先填 SSH 账号。')
    return
  }
  if (!createForm.password) {
    ElMessage.warning('先填 SSH 口令。')
    return
  }
  creating.value = true
  createError.value = null
  try {
    const body = {
      name: createForm.name.trim(),
      ip: createForm.ip.trim(),
      install_dir: createForm.install_dir.trim(),
      ssh_port: sshPort,
      username: createForm.username.trim(),
      password: createForm.password,
    }
    if (createForm.os) body.os = createForm.os
    if (createForm.arch) body.arch = createForm.arch
    await createNode(body)
    // 口令只在这一处进入请求体：提交后立刻从表单里抹掉，不留在内存里的响应式对象中太久
    createForm.password = ''
    ElMessage.success('已登记为待上线，等节点上报心跳。')
    createOpen.value = false
    await load()
  } catch (e) {
    createError.value = errInfo(e)
  } finally {
    creating.value = false
  }
}

// ---------------------------------------------------------------- 维护操作
const opsOpen = ref(false)
const opsTarget = ref(null)
function openOps(row) {
  opsTarget.value = row
  opsOpen.value = true
}

// 快速下线 / 恢复：直接登记 drain / resume
const controlBusy = ref('')
async function quickControl(row, kind) {
  const rev = row?.control_revision
  if (rev === null || rev === undefined) {
    ElMessage.warning('缺少节点信息，先刷新列表。')
    return
  }
  controlBusy.value = row.id
  try {
    const body = {
      operation_id: newIdempotencyKey(),
      kind,
      components: [],
      expected_control_revision: rev,
    }
    if (kind === 'resume') body.drain_operation_id = row.active_drain_operation_id
    await registerNodeOperation(row.id, body, { idempotencyKey: newIdempotencyKey() })
    ElMessage.success(kind === 'drain' ? '已登记下线，任务结束后停机。' : '已登记恢复派工。')
    await load()
  } catch (e) {
    const info = errInfo(e)
    if (e?.err === 'node.control_conflict') {
      ElMessage.warning('有人刚改过，请复核后重试。')
      await load()
    } else if (e?.err === 'node.busy') {
      ElMessage.warning('节点还有未完成的工作，原因见「维护操作」。')
    } else {
      ElMessage.error(info.message)
      if (info.unknown) ElMessage.warning('结果未知，先刷新列表确认。')
    }
  } finally {
    controlBusy.value = ''
  }
}

// ---------------------------------------------------------------- 进程
const procOpen = ref(false)
const procLoading = ref(false)
const procError = ref(null)
const procMeta = reactive({ sampled_at: '', quality: '', quality_reason: '' })
const procRows = ref([])
const procTarget = ref(null)

const procQualityText = computed(() => PROC_QUALITY_TEXT[String(procMeta.quality || '').toLowerCase()] || '未知')
const procAvailable = computed(() => ['valid', 'ok'].includes(String(procMeta.quality || '').toLowerCase()))
const procReasonText = computed(() => {
  const r = procMeta.quality_reason
  if (!r) return ''
  return PROC_REASON_TEXT[r] || '平台没有给出可读的采集原因。'
})

async function loadProcesses() {
  if (!procTarget.value) return
  procLoading.value = true
  procError.value = null
  try {
    const data = await getNodeProcesses(procTarget.value.id)
    procMeta.sampled_at = data?.sampled_at || ''
    procMeta.quality = data?.quality || ''
    procMeta.quality_reason = data?.quality_reason || ''
    procRows.value = arrayOf(data?.processes)
  } catch (e) {
    procError.value = errInfo(e)
    procRows.value = []
    procMeta.sampled_at = ''
    procMeta.quality = ''
    procMeta.quality_reason = ''
  } finally {
    procLoading.value = false
  }
}

function openProcesses(row) {
  procTarget.value = row
  procRows.value = []
  procMeta.sampled_at = ''
  procMeta.quality = ''
  procMeta.quality_reason = ''
  procError.value = null
  procOpen.value = true
  loadProcesses()
}

// ---------------------------------------------------------------- 日志
const logOpen = ref(false)
const logLoading = ref(false)
const logError = ref(null)
const logText = ref('')
const logTarget = ref(null)

function logTextOf(data) {
  if (data === null || data === undefined) return ''
  if (typeof data === 'string') return data
  if (Array.isArray(data)) return data.join('\n')
  if (typeof data === 'object') {
    if (typeof data.text === 'string') return data.text
    if (typeof data.content === 'string') return data.content
    return JSON.stringify(data, null, 2)
  }
  return String(data)
}

async function loadLogs() {
  if (!logTarget.value) return
  logLoading.value = true
  logError.value = null
  try {
    logText.value = logTextOf(await getNodeLogs(logTarget.value.id))
  } catch (e) {
    logError.value = errInfo(e)
    logText.value = ''
  } finally {
    logLoading.value = false
  }
}

function openLogs(row) {
  logTarget.value = row
  logText.value = ''
  logError.value = null
  logOpen.value = true
  loadLogs()
}

async function copyLogs() {
  if (!logText.value) return
  const ok = await copyText(logText.value)
  ElMessage[ok ? 'success' : 'warning'](ok ? '日志已复制。' : '复制失败，请手动选择后复制。')
}

function downloadLogs() {
  if (!logText.value || !logTarget.value) return
  const safe = String(logTarget.value.name || logTarget.value.id || 'node').replace(/[\\/:*?"<>|]/g, '_')
  const blob = new Blob([logText.value], { type: 'text/plain;charset=utf-8' })
  const url = URL.createObjectURL(blob)
  const a = document.createElement('a')
  a.href = url
  a.download = `node-${logTarget.value.id || 'unknown'}-${safe}.log`
  document.body.appendChild(a)
  a.click()
  document.body.removeChild(a)
  URL.revokeObjectURL(url)
}

// ---------------------------------------------------------------- 配额
const quotaOpen = ref(false)
const quotaSaving = ref(false)
const quotaError = ref(null)
const quotaRow = ref(null)
const quotaForm = reactive({ quota: 1 })

const quotaMax = computed(() => {
  const cores = logicalCoresOf(quotaRow.value)
  return typeof cores === 'number' && cores >= 1 ? cores : 8
})
const quotaMaxReason = computed(() => {
  const cores = logicalCoresOf(quotaRow.value)
  if (typeof cores === 'number' && cores >= 1) return '上限等于这台节点的逻辑核数。'
  return '还没上报逻辑核数，按上限 8 处理。'
})
const quotaErrorHint = computed(() => {
  const code = quotaError.value?.err
  if (code === 'node.quota_conflict') return '期间有人改过配额：请复核当前值后重试。'
  if (code === 'node.quota_range') return '数值超出范围：改到 1 到上限之间再试。'
  if (code === 'node.not_found') return '节点记录已经不在了：刷新列表后再试。'
  return '核对数值后重试，仍失败就找管理员。'
})

function openQuota(row) {
  quotaRow.value = row
  quotaForm.quota = typeof row.quota === 'number' ? row.quota : 1
  quotaError.value = null
  quotaOpen.value = true
}

async function submitQuota() {
  if (!quotaRow.value) return
  const value = Number(quotaForm.quota)
  if (!Number.isInteger(value) || value < 1) {
    ElMessage.warning('配额必须是大于 0 的整数。')
    return
  }
  if (value > quotaMax.value) {
    ElMessage.warning(`配额不能超过 ${quotaMax.value}。`)
    return
  }
  quotaSaving.value = true
  quotaError.value = null
  try {
    const updated = await putNodeQuota(quotaRow.value.id, {
      quota: value,
      expectedRevision: quotaRow.value.quota_revision,
    })
    ElMessage.success('配额已更新。')
    quotaOpen.value = false
    await load()
    const fresh = rows.value.find((r) => r.id === (updated?.id || quotaRow.value.id))
    if (fresh && detailRow.value?.id === fresh.id) detailRow.value = fresh
  } catch (e) {
    quotaError.value = errInfo(e)
    if (e?.err === 'node.quota_conflict') await load()
  } finally {
    quotaSaving.value = false
  }
}

// ---------------------------------------------------------------- 交互终端
// §9.13.2：一次会话一个 PTY，断线即关会话（不重连、不回放、输出不落盘）。
// 入口只给「超级管理员 + 节点维护权限」，与建会话接口的权限口径一致；Windows 节点禁用。
const canTerminal = computed(() => isSuper.value && canWrite.value)
const isLinux = (row) => String(row?.os || '').toLowerCase() === 'linux'
const termOpen = ref(false)
const termRow = ref(null)
const termTitle = computed(() => {
  const row = termRow.value
  if (!row) return '交互终端'
  const name = row.name ? `${row.name}（${row.id}）` : String(row.id || '')
  return `交互终端 · ${name}`
})
function openTerminal(row) {
  termRow.value = row
  termOpen.value = true
}

// ---------------------------------------------------------------- 替换凭据
const credOpen = ref(false)
const credSaving = ref(false)
const credError = ref(null)
const credRow = ref(null)
const credForm = reactive({ username: '', password: '' })
const credReceipt = ref(null)

const canReplaceCredentials = computed(() => isSuper.value && canWrite.value)

const credErrorHint = computed(() => {
  const code = credError.value?.err
  if (code === 'node.username_required') return '账号不能为空：账号与口令必须成对提交。'
  if (code === 'node.password_required') return '口令不能为空：账号与口令必须成对提交。'
  if (code === 'node.not_found') return '节点记录已经不在了：刷新列表后再试。'
  if (code === 'common.forbidden') return '替换凭据需要超级管理员且具备节点写权限。'
  return '核对账号口令后重试，凭据不回显。'
})

function openCredentials(row) {
  credRow.value = row
  credForm.username = ''
  credForm.password = ''
  credReceipt.value = null
  credError.value = null
  credOpen.value = true
}

async function submitCredentials() {
  if (!credRow.value) return
  if (!credForm.username.trim()) {
    ElMessage.warning('先填 SSH 账号。')
    return
  }
  if (!credForm.password) {
    ElMessage.warning('先填 SSH 口令。')
    return
  }
  credSaving.value = true
  credError.value = null
  try {
    const receipt = await replaceNodeCredentials(
      credRow.value.id,
      { username: credForm.username.trim(), password: credForm.password },
      { idempotencyKey: newIdempotencyKey() },
    )
    // 提交即抹掉表单里的明文，只留服务端的非秘密回执
    credForm.username = ''
    credForm.password = ''
    credReceipt.value = receipt
    ElMessage.success('凭据已替换。')
  } catch (e) {
    credError.value = errInfo(e)
  } finally {
    credSaving.value = false
  }
}

// ---------------------------------------------------------------- 接入指引
const onboardOpen = ref(false)
const onboardLoading = ref(false)
const onboardRow = ref(null)
const onboardError = ref(null)
const bootstrap = ref(null)
const identitySetRevision = ref(null)
const tokenOnce = ref('')
const tokenIssuing = ref(false)

const onboardPlatform = computed(() => {
  // 平台以服务端登记值为准（bootstrap.platform），取不到才回落到列表行
  const p = (bootstrap.value || {}).platform || null
  const row = onboardRow.value || {}
  const os = (p && p.os) || row.os || ''
  const arch = (p && p.arch) || row.arch || ''
  if (!os && !arch) return '未知'
  return `${os || '未知平台'} · ${arch || '未知架构'}`
})

const bundle = computed(() => {
  const b = bootstrap.value
  if (!b) return null
  // 契约为 source_bundle；后端并行改造期间的旧结构是 nats，两种都读，字段语义一致
  const sb = b.source_bundle || null
  if (sb) {
    return {
      artifact: sb.artifact || '',
      contains: Array.isArray(sb.contains) ? sb.contains : [],
      sha256: sb.sha256 || '',
      size_bytes: sb.size_bytes,
      available: sb.available !== false,
      // 取不到源码包时后端会带一句人话说明，直接给用户看
      message: sb.message || '',
    }
  }
  const legacy = b.nats || null
  if (legacy) {
    return {
      artifact: legacy.version ? `安装包 ${legacy.version}` : '',
      contains: ['消息总线'],
      sha256: legacy.sha256 || '',
      size_bytes: legacy.size_bytes,
      available: legacy.available !== false,
      message: legacy.message || '',
    }
  }
  return { artifact: '', contains: [], sha256: '', size_bytes: null, available: false, message: '' }
})

// supported:false = 该平台安装链未验收；后端对安装类操作会直接 400 node.platform_unsupported
const platformSupported = computed(() => {
  const p = (bootstrap.value || {}).platform || null
  return !p || p.supported !== false
})

const runtimeInfo = computed(() => {
  const r = (bootstrap.value || {}).runtime || {}
  return {
    python: r.python_min_version || '',
    dependencies: r.dependencies || '',
    preflight: r.preflight || '',
  }
})

const onboardErrorText = computed(() => {
  const code = onboardError.value?.err
  if (code === 'node.platform_unset') {
    return '还没登记平台与架构，先补上再取指引。'
  }
  if (code === 'node.platform_unsupported') {
    return '该平台暂未支持安装，请联系管理员。'
  }
  return '暂时拿不到安装元数据，稍后重试。'
})

async function loadOnboard() {
  if (!onboardRow.value) return
  onboardLoading.value = true
  onboardError.value = null
  const id = onboardRow.value.id
  try {
    bootstrap.value = await getNodeBootstrap(id)
  } catch (e) {
    bootstrap.value = null
    onboardError.value = errInfo(e)
  }
  try {
    const data = await listNodeIdentities(id, { page: 1, size: 1 })
    if (data && Number.isFinite(Number(data.identity_set_revision))) {
      identitySetRevision.value = Number(data.identity_set_revision)
    }
  } catch (e) {
    // 令牌清单拉不到不影响第 3 步，保持静默
    identitySetRevision.value = null
  }
  onboardLoading.value = false
}

function openOnboard(row) {
  onboardRow.value = row
  bootstrap.value = null
  onboardError.value = null
  identitySetRevision.value = null
  tokenOnce.value = ''
  onboardOpen.value = true
  loadOnboard()
}

async function issueToken() {
  if (!onboardRow.value) return
  if (identitySetRevision.value === null) {
    ElMessage.warning('先刷新指引再签发。')
    return
  }
  tokenIssuing.value = true
  try {
    const res = await issueNodeToken(
      onboardRow.value.id,
      { expected_identity_set_revision: identitySetRevision.value, allowed_roles: ['worker', 'sampler'] },
      { idempotencyKey: newIdempotencyKey() },
    )
    tokenOnce.value = res?.token_once || ''
    if (tokenOnce.value) {
      ElMessage.success('令牌已签发：只显示这一次，请立刻复制。')
    } else {
      ElMessage.warning('没拿到令牌明文，清掉后重新签发。')
    }
    await loadOnboard()
  } catch (e) {
    const info = errInfo(e)
    if (e?.err === 'common.identity_set_conflict' || e?.err === 'node.identity_conflict') {
      ElMessage.warning('令牌集刚被改过，刷新后再试。')
      await loadOnboard()
    } else {
      ElMessage.error(info.message)
    }
  } finally {
    tokenIssuing.value = false
  }
}

async function copyToken() {
  const ok = await copyText(tokenOnce.value)
  ElMessage[ok ? 'success' : 'warning'](ok ? '令牌已复制。' : '复制失败，请手动选择后复制。')
}

// ---------------------------------------------------------------- 卸载节点
const uninstallOpen = ref(false)
const uninstalling = ref(false)
const uninstallError = ref(null)
const uninstallRow = ref(null)
const uninstallBlocked = ref([])
const uninstallForm = reactive({ serviceAction: 'stop' })

const BLOCK_REASON_TEXT = {
  active_reservation: '还有预留槽位没释放，等任务结束。',
  unfinished_step: '节点上还有没结束的步骤：等步骤跑完再试。',
  outstanding_lease: '还有租约没归还，等它到期。',
  unknown_outcome: '上次结果未知，先确认节点状态。',
  material_protection: '还有产物在用机器上的文件，先处理。',
  running_tasks: '还有任务在跑，等结束或先下线。',
  auto_start_not_persisted_disabled: '自启动没持久化，先确认启动方式。',
}

const uninstallErrorHint = computed(() => {
  const code = uninstallError.value?.err
  if (code === 'node.control_conflict') return '有人刚改过这台节点，刷新后再试。'
  if (code === 'node.operation_conflict') return '还有维护操作没结束，等它结束。'
  return '按上面的原因处理后再试。'
})

function blockedReasonsOf(e) {
  const d = e?.data
  if (Array.isArray(d)) return d
  if (Array.isArray(d?.blocked_reasons)) return d.blocked_reasons
  if (Array.isArray(d?.blocked)) return d.blocked
  if (Array.isArray(e?.blocked_reasons)) return e.blocked_reasons
  return []
}

function blockedSentences(list) {
  const seen = new Set()
  const out = []
  for (const raw of list || []) {
    const code = typeof raw === 'string' ? raw : raw?.reason || raw?.code || ''
    if (!code || seen.has(code)) continue
    seen.add(code)
    out.push(BLOCK_REASON_TEXT[code] || '平台没写这条例外的说明，截图给管理员。')
  }
  return out
}

function openUninstall(row) {
  uninstallRow.value = row
  uninstallForm.serviceAction = 'stop'
  uninstallError.value = null
  uninstallBlocked.value = []
  uninstallOpen.value = true
}

async function submitUninstall() {
  if (!uninstallRow.value) return
  const rev = uninstallRow.value.control_revision
  if (rev === null || rev === undefined) {
    ElMessage.warning('缺少节点信息，先刷新列表再卸载。')
    return
  }
  uninstalling.value = true
  uninstallError.value = null
  uninstallBlocked.value = []
  try {
    const res = await deleteNode(
      uninstallRow.value.id,
      { serviceAction: uninstallForm.serviceAction, expectedRevision: rev },
      { idempotencyKey: newIdempotencyKey() },
    )
    ElMessage.success(
      `卸载已登记，进度见「维护操作」。`,
    )
    uninstallOpen.value = false
    detailOpen.value = false
    await load()
  } catch (e) {
    uninstallError.value = errInfo(e)
    const blocked = blockedSentences(blockedReasonsOf(e))
    if (blocked.length) uninstallBlocked.value = blocked
    if (e?.err === 'node.busy') {
      ElMessage.warning('节点还有未完成的工作，没登记。')
      await load()
    } else if (e?.err === 'node.control_conflict' || e?.err === 'node.operation_conflict') {
      ElMessage.warning('期间有人改过这台节点，请复核后重试。')
      await load()
    }
  } finally {
    uninstalling.value = false
  }
}

// ---------------------------------------------------------------- 行操作分发
function onRowCommand(command, row) {
  if (!row) return
  if (!isDeleted(row)) {
    if (command === 'ops') return openOps(row)
    if (command === 'processes') return openProcesses(row)
    if (command === 'logs') return openLogs(row)
    if (command === 'terminal') return openTerminal(row)
    if (command === 'quota') return openQuota(row)
    if (command === 'credentials') return openCredentials(row)
    if (command === 'onboard') return openOnboard(row)
    if (command === 'drain') return quickControl(row, 'drain')
    if (command === 'resume') return quickControl(row, 'resume')
    if (command === 'uninstall') return openUninstall(row)
    return
  }
  ElMessage.info('节点已删除，不能再操作。')
}

onMounted(async () => {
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

export {
  load, onSnapshot, onEvent, onResync, onClose, onAuthLost, ensureClient,
  subscribeParams, syncSubscription, adoptPage, applyResult, resetPage, refreshPage,
  rows, listTotal, listOnline, snapshotId, snapshotNote, totalShown, onlineShown, __hooks,
}
