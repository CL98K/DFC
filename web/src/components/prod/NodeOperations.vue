<!--
  节点 · 维护操作面板（组件）

  契约：docs/design/接口契约.md §9.13.1（维护操作登记与进度）
  · GET  /nodes/{id}/operations?page=&size=         → {items,total,page,size}（按 created_at,id 稳定倒序）
  · POST /nodes/{id}/operations                     → 201/202/200 回执（install→等待上报；stop/uninstall→复用持久下线）
  · GET  /nodes/{id}/operations/{op_id}              → {operation_id,state,revision,steps[],last_received_at,…}
  · GET  /nodes/{id}/operations/{op_id}/events?after_seq&limit → {items,next_after_seq}

  设计取舍：
  · kind 闭集只有 install / stop / uninstall / drain / resume —— `upgrade` 已在契约里取消，
    升级不是独立动作（要先停机再部署），本面板不再提供。
  · **不接受安装路径**：安装归属（目录、制品版本）由服务端按节点登记记录决定，
    这里不提供目录输入框，改为一句说明，避免前端伪造一个契约不存在的参数。
  · 卸载的服务处理方式（停止服务保留文件 / 卸载服务移除文件）属于 DELETE /nodes/{id} 的
    `service_action`（契约 §9.6），不在本面板的 operations 请求体里；本面板登记的是
    普通维护操作。页面「卸载节点」流程只提交控制版本号，服务端按节点事实自动决定
    直接清理记录还是登记 `uninstall` 下线意图。
  · 文案守 docs/impl/handler-conventions.md §5：不出现 HTTP 码/错误码/字段名；
    修订号一律叫「修订」；并发冲突统一「期间有人改过，请复核后重试」。
  · 机器码只在开发态（import.meta.env.DEV）露出，且只走文本插值，无 v-html。
-->
<template>
  <div class="ops">
    <div class="ops-head">
      <div class="ops-head-row">
        <div class="ops-title">维护操作</div>
        <el-button class="ops-refresh" size="small" :loading="loading" @click="reloadAll">刷新</el-button>
      </div>
    </div>

    <el-alert
      class="mt12"
      type="info"
      :closable="false"
      show-icon
      title="平台只登记操作意图，由节点执行器执行并回报进度。"
    />

    <el-alert
      v-if="blockingOps.length"
      class="mt8"
      type="warning"
      :closable="false"
      show-icon
      :title="`还有 ${blockingOps.length} 个操作没结束（${blockingOps.map((o) => kindText(o.kind)).join('、')}），先等它们结束再登记。`"
    />

    <el-alert
      v-if="!canWrite"
      class="mt8"
      type="info"
      :closable="false"
      show-icon
      title="只能查看，不能登记新操作。"
    />

    <ErrorAlert v-if="listError" :error="listError" class="mt12" retryable @retry="loadList">
      <template #hint>
        <span class="hint-warn">
          权限被拒找管理员；网络问题稍后重试。
        </span>
      </template>
    </ErrorAlert>

    <!-- 登记 -->
    <div v-if="canWrite" class="reg-box mt12">
      <div class="reg-head">
        <span class="section-label">登记一次维护操作</span>
        <span class="small dim">同一意图重复提交不会重复执行。</span>
      </div>
      <div class="reg-grid">
        <div class="reg-field">
          <div class="field-label">操作</div>
          <el-select v-model="regForm.kind" size="small" class="w150" @change="onKindChange">
            <el-option v-for="k in KIND_OPTIONS" :key="k.value" :value="k.value" :label="k.label" />
          </el-select>
        </div>
        <div v-if="needsComponents" class="reg-field grow">
          <div class="field-label">涉及组件</div>
          <el-select
            v-model="regForm.components"
            size="small"
            multiple
            collapse-tags
            collapse-tags-tooltip
            placeholder="选择这次操作要动的组件"
            class="w240"
          >
            <el-option v-for="c in COMPONENTS" :key="c.value" :value="c.value" :label="c.label" />
          </el-select>
        </div>
        <div class="reg-field grow">
          <div class="field-label">备注（可选，会进入审计留痕）</div>
          <el-input v-model="regForm.note" size="small" maxlength="200" placeholder="例如：换机器前先停机" />
        </div>
      </div>
      <div class="small dim mt8">
        <template v-if="regForm.kind === 'install'">
          由服务端按登记归属落地，这里不填路径。
        </template>
        <template v-else-if="regForm.kind === 'drain'">
          下线先停派工，等任务结束后再停机。
        </template>
        <template v-else-if="regForm.kind === 'resume'">
          恢复只对下线节点有效，修订不符会被拒。
        </template>
        <template v-else-if="regForm.kind === 'uninstall'">
          卸载只移除服务；删平台记录请用列表的「卸载节点」。
        </template>
        <template v-else>
          停止只停服务，不动程序文件与数据。
        </template>
      </div>
      <div class="mt12">
        <el-button size="small" type="primary" :loading="registering" :disabled="!!blockingOps.length" @click="doRegister">
          登记操作
        </el-button>
        <span class="small dim ml8">当前修订：{{ dash(node?.control_revision) }}</span>
      </div>

      <div v-if="registerRefusal" class="block-alert mt12">
        <div class="block-title">这次部署没有登记（未向目标机派发任何东西）</div>
        <div class="small">{{ registerRefusal.message }}</div>
        <div class="small dim mt8 mono">code: {{ registerRefusal.code }}</div>
      </div>
    </div>

    <!-- 列表 -->
    <div class="mt16">
      <div class="section-label mb8">已登记的操作</div>
      <el-table class="dfc-list-table"
        v-loading="loading"
        :data="items"
        size="small"
        row-key="operation_id"
        highlight-current-row
        max-height="260"
        @current-change="onSelect"
      >
        <el-table-column label="操作" min-width="150">
          <template #default="{ row }">
            <div class="cell-main">{{ kindText(row.kind) }}</div>
            <div class="cell-sub mono-sm break-all">{{ row.operation_id }}</div>
          </template>
        </el-table-column>
        <el-table-column label="状态" width="130">
          <template #default="{ row }">
            <el-tag size="small" :type="stateType(displayState(row))">{{ stateText(displayState(row)) }}</el-tag>
            <div v-if="isOpen(row)" class="small dim">未结束</div>
          </template>
        </el-table-column>
        <el-table-column label="修订" width="90">
          <template #default="{ row }">{{ dash(row.revision ?? row.control_revision) }}</template>
        </el-table-column>
        <el-table-column label="登记时间" width="150">
          <template #default="{ row }">
            <div>{{ fullTime(row.created_at) }}</div>
            <div class="cell-sub">{{ sinceText(row.created_at) }}</div>
          </template>
        </el-table-column>
        <el-table-column label="最后上报" width="150">
          <template #default="{ row }">
            <div>{{ fullTime(row.last_received_at || row.updated_at) }}</div>
            <div class="cell-sub">{{ sinceText(row.last_received_at || row.updated_at) }}</div>
          </template>
        </el-table-column>
        <template #empty>
          <div class="small dim">还没有维护操作。</div>
        </template>
      </el-table>
    </div>

    <!-- 详情 / 时间线 -->
    <div v-if="selectedId" class="detail mt16">
      <div class="between">
        <span class="section-label">操作详情</span>
        <span>
          <el-button size="small" :loading="detailLoading" @click="loadDetail">刷新进度</el-button>
          <el-button size="small" :loading="eventsLoading" @click="loadEvents(false)">刷新事件</el-button>
        </span>
      </div>

      <ErrorAlert v-if="detailError" :error="detailError" class="mt8" retryable @retry="loadDetail" />

      <div v-if="detail" class="kv-cells mt8">
        <div class="kv-cell">
          <div class="k">操作</div>
          <div class="v">{{ kindText(detail.kind) }}</div>
        </div>
        <div class="kv-cell">
          <div class="k">状态</div>
          <div class="v">
            <el-tag size="small" :type="stateType(displayState(detail))">{{ stateText(displayState(detail)) }}</el-tag>
          </div>
        </div>
        <div class="kv-cell">
          <div class="k">修订</div>
          <div class="v mono">{{ dash(detail.revision) }}</div>
        </div>
        <div class="kv-cell">
          <div class="k">登记时间</div>
          <div class="v">{{ fullTime(detail.created_at) }}</div>
        </div>
        <div class="kv-cell">
          <div class="k">最后上报</div>
          <div class="v">{{ fullTime(detail.last_received_at || detail.updated_at) }}</div>
        </div>
        <div class="kv-cell">
          <div class="k">步骤数</div>
          <div class="v">{{ fmtInt((detail.steps || []).length) }}</div>
        </div>
      </div>

      <div v-if="stateHint" class="state-hint mt8">{{ stateHint }}</div>

      <div v-if="detailBlocked.length" class="block-alert mt8">
        <div class="block-title">这次操作被拒绝，原因如下</div>
        <ul class="block-list">
          <li v-for="(s, i) in detailBlocked" :key="i">{{ s }}</li>
        </ul>
      </div>

      <div class="mt12">
        <div class="section-label mb8">步骤进度</div>
        <el-timeline v-if="(detail?.steps || []).length">
          <el-timeline-item
            v-for="(step, i) in detail.steps"
            :key="step.step_id || i"
            :timestamp="stepTimestamp(step)"
            :type="stepType(step.status)"
            placement="top"
          >
            <div class="step-line">
              <span class="strong">{{ componentLabel(step.component) }}</span>
              <span class="dim"> · {{ step.action || '—' }}</span>
              <el-tag size="small" class="ml8" :type="stepType(step.status)">{{ stepStatusText(step.status) }}</el-tag>
            </div>
            <div v-if="step.result" class="small dim">结果：{{ step.result }}</div>
            <div v-if="step.safe_error_message" class="small hint-warn">提示：{{ step.safe_error_message }}</div>
            <div v-if="isDev && step.safe_error_code" class="small mono-sm dim">开发态：{{ step.safe_error_code }}</div>
          </el-timeline-item>
        </el-timeline>
        <div v-else class="small dim">还没有收到步骤上报。</div>
      </div>

      <div class="mt16">
        <div class="between">
          <span class="section-label">事件流</span>
          <el-button size="small" text @click="loadEvents(true)">继续拉取</el-button>
        </div>
        <div v-if="events.length" class="event-box mt8">
          <div v-for="ev in events" :key="ev.event_id" class="event-row">
            <span class="mono-sm dim">{{ fullTime(ev.occurred_at || ev.received_at) }}</span>
            <span>{{ componentLabel(ev.component) }} · {{ ev.action || '—' }}</span>
            <el-tag size="small" :type="stepType(ev.status)">{{ stepStatusText(ev.status) }}</el-tag>
            <el-tag v-if="ev.delayed" size="small" type="info">延迟送达</el-tag>
          </div>
        </div>
        <div v-else class="small dim">还没有事件上报。</div>
      </div>
    </div>
  </div>
</template>

<script setup>
import { computed, onBeforeUnmount, onMounted, reactive, ref, watch } from 'vue'
import { ElMessage } from 'element-plus'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import {
  getNodeOperation,
  getNodeOperationEvents,
  listNodeOperations,
  registerNodeOperation,
} from '@/api/nodes'
import { newIdempotencyKey } from '@/api/client'
import { arrayOf, errInfo, pageOf } from '@/utils/prod'
import { dash, fmtInt, fullTime, sinceText, statusText } from '@/utils/format'

const props = defineProps({
  node: { type: Object, default: null },
  canWrite: { type: Boolean, default: false },
})

const isDev = import.meta.env.DEV

// ---- 文案表 ----
const KIND_OPTIONS = [
  { value: 'install', label: '部署' },
  { value: 'stop', label: '停止' },
  { value: 'uninstall', label: '卸载' },
  { value: 'drain', label: '下线' },
  { value: 'resume', label: '恢复' },
]
const KIND_TEXT = KIND_OPTIONS.reduce((acc, k) => {
  acc[k.value] = k.label.replace(/（.*$/, '')
  return acc
}, {})

const COMPONENTS = [
  { value: 'report', label: '上报器' },
  { value: 'worker', label: '执行器' },
  { value: 'nats', label: '消息总线' },
]

const OPSTATE_TEXT = {
  awaiting_report: '等待节点上报',
  running: '进行中',
  succeeded: '已完成',
  failed: '失败',
  unknown: '结果未知',
}
const OPSTATE_TYPE = {
  awaiting_report: 'warning',
  running: 'warning',
  succeeded: 'success',
  failed: 'danger',
  unknown: 'info',
}
const STEP_STATUS_TEXT = {
  pending: '未开始',
  running: '进行中',
  succeeded: '已完成',
  failed: '失败',
  skipped: '已跳过',
  unknown: '未知',
}
const BLOCK_REASON_TEXT = {
  active_reservation: '还有预留槽位没释放，等任务结束。',
  unfinished_step: '节点上还有没结束的步骤：等步骤跑完再试。',
  outstanding_lease: '还有租约没归还，等它到期。',
  unknown_outcome: '上次结果未知，先确认节点状态。',
  material_protection: '还有产物在用机器上的文件，先处理。',
  running_tasks: '还有任务在跑，等结束或先下线。',
  auto_start_not_persisted_disabled: '自启动没持久化，先确认启动方式。',
}

const kindText = (k) => KIND_TEXT[k] || '未知操作'
const componentLabel = (c) => (COMPONENTS.find((x) => x.value === c) || {}).label || c || '—'
const stateText = (s) => OPSTATE_TEXT[s] || '未知'
const stateType = (s) => OPSTATE_TYPE[s] || 'info'
const stepStatusText = (s) => STEP_STATUS_TEXT[s] || s || '未知'
const stepType = (s) => ({ succeeded: 'success', failed: 'danger', running: 'warning', pending: 'info', skipped: 'info' }[s] || 'info')

// ---- 状态 ----
const loading = ref(false)
const listError = ref(null)
const items = ref([])
const selectedId = ref('')
const detail = ref(null)
const detailLoading = ref(false)
const detailError = ref(null)
const detailBlocked = ref([])
const events = ref([])
const eventsLoading = ref(false)
const eventAfter = ref(0)
const registering = ref(false)
// task-47：部署被受理拒绝时（例如节点还没上报平台）在这里长期保留原因，别只弹一次 toast。
const registerRefusal = ref(null)

const regForm = reactive({ kind: 'install', components: [], note: '' })
const regId = ref('')
const regKey = ref('')

const nodeId = computed(() => props.node?.id || '')

const needsComponents = computed(() => ['install', 'stop', 'uninstall'].includes(regForm.kind))

function isOpen(row) {
  const s = row?.state
  if (!s) return false
  return s !== 'succeeded' && s !== 'failed'
}

const blockingOps = computed(() => items.value.filter(isOpen))

function displayState(op) {
  const s = op?.state
  if (!s) return 'unknown'
  if (s === 'succeeded' || s === 'failed') return s
  const nodeStatus = props.node?.status
  if (nodeStatus && nodeStatus !== 'online') return 'awaiting_report'
  return s
}

const stateHint = computed(() => {
  const d = detail.value
  if (!d) return ''
  const state = displayState(d)
  const offline = props.node?.status && props.node.status !== 'online'
  if (state === 'awaiting_report') {
    return offline
      ? '节点不在线，已登记，等心跳恢复后执行。'
      : '已登记，等节点开始执行。'
  }
  if (state === 'running') return '正在执行，下面是已上报的步骤。'
  if (state === 'succeeded') return '已完成，无需再操作。'
  if (state === 'failed') {
    return '执行失败，按步骤提示处理后重新登记。'
  }
  return '结果未知，先确认节点状态，别重复登记。'
})

function stepTimestamp(step) {
  const t = step.finished_at || step.started_at
  if (!t) return '未上报时间'
  return `${fullTime(t)}`
}

function blockedSentences(list) {
  const seen = new Set()
  const out = []
  for (const raw of list || []) {
    const code = typeof raw === 'string' ? raw : raw?.reason || raw?.code || ''
    if (!code || seen.has(code)) continue
    seen.add(code)
    out.push(BLOCK_REASON_TEXT[code] || '平台没写说明，把当前状态截图给管理员。')
  }
  if (!out.length) out.push('平台没给原因，刷新节点状态再试。')
  return out
}

function blockedReasonsOf(e) {
  const d = e?.data
  if (Array.isArray(d)) return d
  if (Array.isArray(d?.blocked_reasons)) return d.blocked_reasons
  if (Array.isArray(d?.blocked)) return d.blocked
  if (Array.isArray(e?.blocked_reasons)) return e.blocked_reasons
  return []
}

// ---- 数据加载 ----
async function loadList() {
  if (!nodeId.value) return
  loading.value = true
  listError.value = null
  try {
    const data = await listNodeOperations(nodeId.value, { page: 1, size: 50 })
    const page = pageOf(data, 50)
    items.value = arrayOf(page.items)
    if (selectedId.value && !items.value.some((o) => o.operation_id === selectedId.value)) {
      selectedId.value = ''
      detail.value = null
    }
  } catch (e) {
    listError.value = errInfo(e)
  } finally {
    loading.value = false
  }
}

async function loadDetail() {
  if (!nodeId.value || !selectedId.value) return
  detailLoading.value = true
  detailError.value = null
  try {
    detail.value = await getNodeOperation(nodeId.value, selectedId.value)
    if (isOpen(detail.value)) startPoll()
    else stopPoll()
  } catch (e) {
    detailError.value = errInfo(e)
  } finally {
    detailLoading.value = false
  }
}

async function loadEvents(append) {
  if (!nodeId.value || !selectedId.value) return
  eventsLoading.value = true
  try {
    const query = { limit: 100 }
    if (append && eventAfter.value) query.after_seq = eventAfter.value
    const data = await getNodeOperationEvents(nodeId.value, selectedId.value, query)
    const page = arrayOf(data?.items)
    events.value = append ? events.value.concat(page) : page
    eventAfter.value = data?.next_after_seq || eventAfter.value
  } catch (e) {
    // 事件流是辅助信息：拉不到就在详情里保住进度，不覆盖主错误
    if (!detailError.value) detailError.value = errInfo(e)
  } finally {
    eventsLoading.value = false
  }
}

async function reloadAll() {
  await loadList()
  if (selectedId.value) {
    await loadDetail()
    await loadEvents(false)
  }
}

function onSelect(row) {
  const id = row?.operation_id || ''
  if (!id || id === selectedId.value) return
  selectedId.value = id
  detail.value = null
  detailBlocked.value = []
  events.value = []
  eventAfter.value = 0
  loadDetail()
  loadEvents(false)
}

// 轮询：只要当前操作还没结束，就持续刷新详情与事件；结束后停表
let pollTimer = null
function startPoll() {
  if (pollTimer) return
  pollTimer = window.setInterval(async () => {
    if (!selectedId.value) {
      stopPoll()
      return
    }
    await loadDetail()
    await loadEvents(true)
    if (!detail.value || !isOpen(detail.value)) stopPoll()
  }, 4000)
}
function stopPoll() {
  if (pollTimer) {
    window.clearInterval(pollTimer)
    pollTimer = null
  }
}

// ---- 登记 ----
function resetIntent() {
  regId.value = newIdempotencyKey()
  regKey.value = newIdempotencyKey()
}

function onKindChange() {
  if (regForm.kind === 'drain' || regForm.kind === 'resume') regForm.components = []
}

async function doRegister() {
  if (!nodeId.value) return
  if (needsComponents.value && !regForm.components.length) {
    ElMessage.warning('先选组件：上报器、执行器或消息总线。')
    return
  }
  if (regForm.kind === 'resume' && !props.node?.active_drain_operation_id) {
    ElMessage.warning('节点不在下线状态，没有可恢复的操作。')
    return
  }
  const rev = props.node?.control_revision
  if (rev === null || rev === undefined) {
    ElMessage.warning('缺少节点信息，先刷新列表。')
    return
  }
  const body = {
    operation_id: regId.value,
    kind: regForm.kind,
    components: needsComponents.value ? regForm.components : [],
    note: regForm.note.trim() || undefined,
    expected_control_revision: rev,
  }
  if (regForm.kind === 'resume') body.drain_operation_id = props.node.active_drain_operation_id

  registering.value = true
  registerRefusal.value = null
  try {
    const res = await registerNodeOperation(nodeId.value, body, { idempotencyKey: regKey.value })
    ElMessage.success('已登记，等节点执行并在下方回报进度。')
    if (res?.operation_id) {
      selectedId.value = res.operation_id
      detail.value = res
      events.value = []
      eventAfter.value = 0
    }
    regForm.note = ''
    resetIntent()
    await loadList()
    if (selectedId.value) {
      await loadDetail()
      await loadEvents(false)
    }
  } catch (e) {
    const info = errInfo(e)
    if (e?.err === 'node.operation_conflict' || e?.err === 'node.control_conflict') {
      ElMessage.warning('有人刚改过，请复核后重试。')
      resetIntent()
    } else if (e?.err === 'node.busy') {
      detailBlocked.value = blockedSentences(blockedReasonsOf(e))
      ElMessage.warning('节点还有未完成的工作，没登记。')
      resetIntent()
    } else if (
      e?.err === 'node.platform_unset' ||
      e?.err === 'node.platform_unsupported'
    ) {
      // 目标节点还没上报平台/架构，安装包无法确定：不是「失败」，是根本没开始。
      registerRefusal.value = { code: e.err, message: info.message }
      ElMessage.warning('这次部署没有登记：节点还缺平台信息，先让它上报。')
      resetIntent()
    } else {
      ElMessage.error(info.message)
      if (info.unknown) {
        ElMessage.warning('结果未知，先刷新列表确认是否已登记。')
      }
    }
    await loadList()
  } finally {
    registering.value = false
  }
}

// ---- 生命周期 ----
watch(
  () => props.node?.id,
  () => {
    stopPoll()
    items.value = []
    selectedId.value = ''
    detail.value = null
    detailError.value = null
    detailBlocked.value = []
    events.value = []
    eventAfter.value = 0
    listError.value = null
    regForm.kind = 'install'
    regForm.components = []
    regForm.note = ''
    resetIntent()
    loadList()
  },
)

onMounted(() => {
  resetIntent()
  loadList()
})

onBeforeUnmount(() => {
  stopPoll()
})
</script>

<style scoped>
.ops {
  padding: 2px;
}
.ops-title {
  font-weight: 600;
  font-size: 15px;
}
.small {
  font-size: 12px;
}
.mt8 {
  margin-top: 8px;
}
.mt12 {
  margin-top: 12px;
}
.mt16 {
  margin-top: 16px;
}
.ml8 {
  margin-left: 8px;
}
.mb8 {
  margin-bottom: 8px;
}
.reg-box {
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius);
  padding: 12px;
  background: var(--dfc-surface-2);
}
.reg-head {
  display: flex;
  align-items: baseline;
  gap: 10px;
  margin-bottom: 10px;
}
.reg-grid {
  display: flex;
  flex-wrap: wrap;
  align-items: flex-end;
  gap: 12px;
}
.reg-field {
  display: flex;
  flex-direction: column;
  gap: 4px;
}
.w150 {
  width: 190px;
}
.w240 {
  width: 260px;
}
.grow {
  flex: 1 1 220px;
}
.hint-warn {
  display: block;
  margin-top: 6px;
  font-size: 12px;
  color: #b45309;
}
.state-hint {
  font-size: 12px;
  color: var(--dfc-text-2);
  background: var(--dfc-surface-2);
  border-radius: 8px;
  padding: 8px 10px;
}
.block-alert {
  border: 1px solid #fca5a5;
  background: #fef2f2;
  border-radius: 8px;
  padding: 8px 10px;
}
.block-title {
  font-size: 12px;
  font-weight: 600;
  color: #b91c1c;
}
.block-list {
  margin: 6px 0 0;
  padding-left: 18px;
  font-size: 12px;
  color: #7f1d1d;
}
.step-line {
  font-size: 13px;
}
.event-box {
  max-height: 220px;
  overflow: auto;
  border: 1px solid var(--dfc-line);
  border-radius: 8px;
}
.event-row {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 6px 10px;
  font-size: 12px;
  border-bottom: 1px solid var(--dfc-line);
}
.event-row:last-child {
  border-bottom: 0;
}
:deep(.el-table__row) {
  cursor: pointer;
}
/* 顶栏：刷新固定在标题行最右，窄屏也不换行掉到下一行 */
.ops-head-row { display: flex; align-items: center; gap: 12px; }
.ops-head-row .ops-title { min-width: 0; }
.ops-refresh { flex: 0 0 auto; margin-left: auto; }
</style>
