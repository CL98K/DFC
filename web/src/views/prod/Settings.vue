<!--
  系统 · 系统设置（P1 生产页）

  契约：docs/design/接口契约.md §9.16（GET /settings、GET /settings/catalog、PUT /settings）
  · GET /settings/catalog → 配置目录：25 个业务键的元数据
      `{revision, etag, effective_at, keys|items:[{key,label,name,category,scope,storage,type,unit,
        default,min,max,options,enum,editable,permission,effective_when,effect,sensitive,
        restart_required,source,description}]}`
    type ∈ int | bool | enum；enum 用 options（与 enum 同值）渲染下拉。
  · GET /settings → 25 个业务键的扁平值 + 只读元数据（updated_at/updated_by/revision/etag/effective_at）。
  · PUT /settings → S；**必须带 `If-Match: <etag>`**（强 ETag，形如 `"setting-<revision>"`），
    只提交改动过的键（契约允许任意子集），请求级可带 `confirm_retention_shorten: true`。
  · 错误：400 setting.block_too_large、400 common.bad_param、
    409 setting.retention_shorten_confirm（data 给出缩短影响）、409 setting.version_conflict、
    428 common.precondition_required（缺/过期 If-Match 前置条件）。
  · 冲突不自动重试写：先提示并重新 GET 拿最新 revision/etag，让用户复核后再提交。

  本页**按服务端目录渲染**：新增/调整键只改服务端（dfc/services/setting.py 的 CATALOG_META），
  前端不再硬编码字段清单——页面上的字段、分组、单位、区间、可选值、生效说明都来自 catalog。
  无 v-html；message 文本插值。
-->
<template>
  <div class="page">
    <div class="page-head">
      <div>
        <div class="page-title">系统设置</div>
        <p class="page-desc">调整分块容量、心跳校验、保留期与采样回收策略；字段由服务端配置目录定义。</p>
      </div>
      <div class="page-actions">
        <span v-if="canWrite && dirtyCount" class="pill warn">
          <span class="dot-sm"></span>待保存 {{ dirtyCount }} 项
        </span>
        <el-button size="small" :disabled="!dirtyCount" title="丢弃未保存的改动，恢复为服务端最新值" @click="resetAll">撤销改动</el-button>
        <el-button size="small" :loading="loading" @click="load">重新读取</el-button>
        <el-button
          v-if="canWrite"
          size="small"
          type="primary"
          :loading="saving"
          :disabled="!dirtyCount || !ifMatch"
          @click="save()"
        >保存改动{{ dirtyCount ? `（${dirtyCount}）` : '' }}</el-button>
      </div>
    </div>

    <ErrorAlert v-if="error" :error="error" class="mb12" @retry="load">
      <template #hint>
        <span v-if="error.err === 'setting.block_too_large'" class="hint-warn">
          块配置超出上限，请调小后再保存。
        </span>
        <span v-else-if="error.err === 'common.bad_param'" class="hint-warn">
          值超出允许区间；心跳任务周期要小于节点心跳周期。
        </span>
        <span v-else-if="error.err === 'setting.version_conflict'" class="hint-warn">
          {{ conflictHint }}
        </span>
        <span v-else-if="error.err === 'common.precondition_required'" class="hint-warn">
          缺少保存标识，请重新读取后再保存。
        </span>
      </template>
    </ErrorAlert>

    <div class="settings-wrap">
      <div class="card meta-card">
        <div class="card-body tight meta-row">
          <div class="flex items-center wrap gap8">
            <span class="pill" :class="ifMatch ? 'ok' : 'danger'">
              <span class="dot-sm"></span>{{ ifMatch ? '可以编辑' : '未取到保存令牌' }}
            </span>
            <span class="pill mono" title="可调业务键数量">业务键 {{ catalog.length }}</span>
          </div>
          <div class="dim small meta-ids">
            <span>最后修改 <span class="mono">{{ fullTime(values.updated_at) }}</span></span>
          </div>
        </div>
        <div v-if="!loading && !ifMatch" class="empty-box meta-empty">
          <div class="empty-title">没有取到当前保存令牌</div>
          <div class="empty-desc">服务端未返回保存标识，保存会被拒绝，请重新读取。</div>
        </div>
      </div>

      <div v-if="!loading && !groups.length" class="empty-box">
        <div class="empty-title">没有取到配置目录</div>
        <div class="empty-desc">暂未取到字段定义，请点「重新读取」。</div>
      </div>

      <el-form label-position="top" size="small" :disabled="!canWrite" class="settings-form">
        <div v-for="group in groups" :key="group.name" class="card">
          <div class="card-head">
            <div class="card-title"><span class="dot"></span>{{ group.name }}</div>
            <span class="dim small">{{ group.hint }}</span>
          </div>
          <div class="card-body">
            <div class="form-grid">
              <el-form-item
                v-for="item in group.items"
                :key="item.key"
                :class="{ 'is-dirty': isDirty(item.key) }"
              >
                <template #label>
                  <span class="field-name">{{ item.label }}</span>
                  <span class="field-key mono">{{ item.key }}</span>
                  <span v-if="item.restart_required" class="field-tag">需重启</span>
                  <span v-else-if="item.sensitive" class="field-tag warn">敏感</span>
                </template>

                <el-select
                  v-if="item.type === 'enum'"
                  v-model="values[item.key]"
                  :disabled="!canWrite || item.editable === false"
                  :placeholder="unset(item.key) ? '—' : '请选择'"
                  class="full"
                  @change="touch(item.key)"
                >
                  <el-option v-for="opt in item.options || item.enum || []" :key="opt" :label="opt" :value="opt" />
                </el-select>

                <el-switch
                  v-else-if="item.type === 'bool'"
                  v-model="values[item.key]"
                  :disabled="!canWrite || item.editable === false"
                  @change="touch(item.key)"
                />

                <el-input-number
                  v-else
                  v-model="values[item.key]"
                  controls-position="right"
                  :min="item.min ?? undefined"
                  :max="item.max ?? undefined"
                  :step="stepOf(item)"
                  :disabled="!canWrite || item.editable === false"
                  :placeholder="unset(item.key) ? '—' : ''"
                  @change="touch(item.key)"
                />

                <div class="field-hint">
                  {{ item.description || item.effect || '' }}
                </div>
                <div class="field-meta">
                  <span v-if="unset(item.key)" class="field-tag warn">未设置</span>
                  <span v-if="item.unit">单位 {{ item.unit }}</span>
                  <span v-if="item.min != null || item.max != null">区间 {{ item.min ?? '—' }}–{{ item.max ?? '—' }}</span>
                  <span v-if="item.type === 'bool' && !unset(item.key)">{{ values[item.key] ? '已开启' : '已关闭' }}</span>
                  <span v-if="item.effect && item.effect !== item.description">生效 {{ item.effect }}</span>
                </div>
              </el-form-item>
            </div>
          </div>
        </div>
      </el-form>

      <div class="card archive-card">
        <div class="card-head">
          <div class="card-title"><span class="dot"></span>PostgreSQL 归档（只读）</div>
          <span class="dim small archive-head-meta">
            <span v-if="archive" class="pill" :class="archive.quality === 'fresh' ? 'ok' : 'danger'">
              <span class="dot-sm"></span>{{ archive.quality === 'fresh' ? '可观测' : '不可观测' }}
            </span>
            <span>采样 <span class="mono">{{ pick(archive, 'sampled_at') }}</span></span>
            <span v-if="archivePendingRestart" class="field-tag warn">有待重启参数</span>
          </span>
        </div>
        <div class="card-body">
          <div v-if="!archive" class="archive-empty dim small">
            没取到归档状态（{{ archiveError || '不可用' }}）。本区是只读观测，不提供任何修改入口。
          </div>
          <template v-else>
            <p class="archive-note dim small">
              WAL 归档是<strong>观测量</strong>，不参与就绪判定：读不到就显示「—」并给出原因，不填 0，也不影响上面的设置保存。
            </p>
            <div class="archive-grid">
              <div class="archive-cell">
                <div class="archive-label">归档模式 <span class="mono">archive_mode</span></div>
                <div class="archive-value mono">{{ archiveSetting('archive_mode') }}</div>
              </div>
              <div class="archive-cell">
                <div class="archive-label">WAL 级别 <span class="mono">wal_level</span></div>
                <div class="archive-value mono">{{ archiveSetting('wal_level') }}</div>
              </div>
              <div class="archive-cell">
                <div class="archive-label">切段超时 <span class="mono">archive_timeout</span></div>
                <div class="archive-value mono">{{ archiveSetting('archive_timeout') }} <span class="dim">秒</span></div>
              </div>
              <div class="archive-cell">
                <div class="archive-label">归档目录 <span class="mono">DFC_PG_ARCHIVE_DIR</span></div>
                <div class="archive-value mono">{{ pick(archive, 'target_dir') }}</div>
              </div>
              <div class="archive-cell wide">
                <div class="archive-label">归档命令 <span class="mono">archive_command</span></div>
                <div class="archive-value mono">{{ archiveSetting('archive_command') }}</div>
              </div>
            </div>

            <div class="archive-sub-title">pg_stat_archiver</div>
            <div v-if="!archiveArchiver" class="archive-empty dim small">
              归档统计不可读（{{ pick(archive, 'quality_reason') }}），不填 0。
            </div>
            <div v-else class="archive-grid">
              <div class="archive-cell">
                <div class="archive-label">成功归档段数</div>
                <div class="archive-value mono">{{ pick(archiveArchiver, 'archived_count') }}</div>
              </div>
              <div class="archive-cell">
                <div class="archive-label">失败次数</div>
                <div class="archive-value mono">{{ pick(archiveArchiver, 'failed_count') }}</div>
              </div>
              <div class="archive-cell">
                <div class="archive-label">最近成功段</div>
                <div class="archive-value mono">{{ pick(archiveArchiver, 'last_archived_wal') }}</div>
              </div>
              <div class="archive-cell">
                <div class="archive-label">最近成功时间</div>
                <div class="archive-value mono">{{ pick(archiveArchiver, 'last_archived_time') }}</div>
              </div>
              <div class="archive-cell">
                <div class="archive-label">最近失败段</div>
                <div class="archive-value mono">{{ pick(archiveArchiver, 'last_failed_wal') }}</div>
              </div>
              <div class="archive-cell">
                <div class="archive-label">最近失败时间</div>
                <div class="archive-value mono">{{ pick(archiveArchiver, 'last_failed_time') }}</div>
              </div>
              <div class="archive-cell">
                <div class="archive-label">统计重置时间</div>
                <div class="archive-value mono">{{ pick(archiveArchiver, 'stats_reset') }}</div>
              </div>
            </div>
            <p v-if="archive.quality !== 'fresh'" class="archive-note dim small">
              不可观测原因：<span class="mono">{{ pick(archive, 'quality_reason') }}</span>
            </p>
          </template>
        </div>
      </div>

      <p class="read-note dim small">
        只提交改动过的键；越界由服务端判定。
      </p>
    </div>
  </div>
</template>

<script setup>
import { computed, onMounted, reactive, ref } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import { api } from '@/api/client'
import { errInfo } from '@/utils/prod'
import { useSession } from '@/stores/session'
import { fullTime } from '@/utils/format'

const session = useSession()
const canWrite = computed(() => session.can('identity.manage', 'maintenance'))

/**
 * 目录分组顺序（目录里没出现的分组按发现顺序追加在后面）。
 * 分组名与 `dfc/services/setting.py::CATALOG_META` 的 category 逐字一致：
 * 执行分块的行数/体积/时延归「数据块」，链深度归「血缘」，灰度与人工确认归「发布」。
 * 分类只是 UI 分组，接口契约未枚举取值，故不与设计文档绑定。
 */
const CATEGORY_ORDER = ['数据块', '血缘', '发布', '心跳', '保留', '采样', '清理', '日志']
const CATEGORY_HINT = {
  数据块: '执行分块的单块行数、体积与时延上限',
  血缘: '血缘链展开深度上限',
  发布: '灰度块数与发布前人工确认',
  心跳: '节点/任务失联判定',
  保留: '各表历史数据的保留天数',
  采样: '节点与总线的采样周期',
  清理: '后台清理的节奏与批量',
  日志: '进程日志级别',
}

const loading = ref(false)
const saving = ref(false)
const error = ref(null)

/** 目录项（服务端权威元数据） */
const catalog = ref([])
/** 业务键的当前值（含 updated_at 等只读元数据，仅用于元数据行展示） */
const values = reactive({})
/** 原值快照：只提交相对它变化的键 */
const original = ref({})
/**
 * 本地有未保存改动的键：`load()` 不会用服务端值覆盖这些键，只有在保存成功
 * 或用户撤销改动后才清空。否则冲突后自动 `load()` 会把用户的修改悄悄重置。
 */
const localDirty = ref(new Set())

const meta = reactive({ revision: null, etag: '', effective_at: '' })

/**
 * PostgreSQL WAL 归档状态（**只读观测**，来自 GET /readiness 的顶层 `pg_archive`）。
 * 它不参与 `ready` 判定，页面也不提供任何写入口：读不到就显示「—」+原因，
 * 不填 0、不隐藏、不影响上面的设置保存。
 */
const archive = ref(null)
const archiveError = ref('')

/** 展示用：值缺失一律「—」，不拿默认值顶替（`archive_mode=off` 与「读不到」不是一回事） */
function pick(source, key) {
  const value = source ? source[key] : null
  return value === null || value === undefined || value === '' ? '—' : String(value)
}

const archiveSettings = computed(() => archive.value?.settings || {})
const archiveArchiver = computed(() => archive.value?.archiver || null)
const archivePendingRestart = computed(() => archive.value?.pending_restart === true)

function archiveSetting(key) {
  const item = archiveSettings.value[key]
  return pick(item, 'value')
}

/**
 * 并发前置条件：`revision` / `etag` 来自 GET（§9.16 明示 GET 下发 etag）。
 * 服务端若未提供 etag，则按强 ETag 格式 `"setting-<revision>"` 组出来；
 * 两者都拿不到时不发 PUT（否则必然 428），直接禁用保存——不盲写。
 */
const ifMatch = computed(() => {
  if (meta.etag) return meta.etag
  if (meta.revision === null || meta.revision === undefined) return ''
  return `"setting-${meta.revision}"`
})

/** 目录项按 category 分组，组内保持目录顺序 */
const groups = computed(() => {
  const map = new Map()
  for (const item of catalog.value) {
    const name = item.category || '其它'
    if (!map.has(name)) map.set(name, [])
    map.get(name).push(item)
  }
  const out = []
  for (const name of CATEGORY_ORDER) {
    if (map.has(name)) {
      out.push({ name, hint: CATEGORY_HINT[name] || '', items: map.get(name) })
      map.delete(name)
    }
  }
  for (const [name, items] of map) out.push({ name, hint: CATEGORY_HINT[name] || '', items })
  return out
})

const STEP = {
  block_rows: 1000,
  block_max_latency_ms: 100,
  node_sample_interval_sec: 10,
  node_sample_stale_sec: 60,
  bus_sample_interval_sec: 5,
  gc_interval_sec: 60,
  gc_batch_rows: 100,
  gc_batch_pause_ms: 10,
}
function stepOf(item) {
  return STEP[item.key] || 1
}

function isDirty(key) {
  const a = values[key]
  const b = original.value[key]
  if (typeof a === 'number' || typeof b === 'number') return Number(a) !== Number(b)
  return a !== b
}

/** 服务端没给值的键：显示「—」，不展示 default，也不参与保存（除非用户真的改了） */
function unset(key) {
  const v = values[key]
  return v === null || v === undefined || v === ''
}

const dirtyKeys = computed(() => catalog.value.map((it) => it.key).filter((k) => isDirty(k)))
const dirtyCount = computed(() => dirtyKeys.value.length)

/** 本地未保存改动所在的分组（去重），冲突提示里用它说明哪些分组被保留 */
const localDirtyGroups = computed(() =>
  groups.value.filter((g) => g.items.some((it) => localDirty.value.has(it.key))).map((g) => g.name),
)
const localDirtyCount = computed(() => localDirty.value.size)

/** 版本冲突提示：已读到服务端最新值，但本地未保存的改动没有被覆盖 */
const conflictHint = computed(() => {
  if (!localDirtyCount.value) return '期间有人改过，已读取最新值；本地没有未保存的改动。'
  const where = localDirtyGroups.value.length ? `（${localDirtyGroups.value.join('、')}）` : ''
  return `期间有人改过，已读取最新值；你未保存的 ${localDirtyCount.value} 项改动仍保留在页面上${where}，复核后可带最新版本重新保存。`
})

function touch(key) {
  const next = new Set(localDirty.value)
  // 改回与基线相同的值等于没有改动；只有真正不同的键才算本地未保存
  if (isDirty(key)) next.add(key)
  else next.delete(key)
  localDirty.value = next
}

function applySettings(data, { keepLocal = false } = {}) {
  if (!data || typeof data !== 'object') return
  const snap = {}
  const kept = new Set()
  for (const item of catalog.value) {
    const key = item.key
    // 目录里有、服务端值里没有 → 记 null（显示「—」），**不拿 default 顶替**：
    // 顶替会让「本机没配这个键」看起来像「已经按默认值生效了」。
    const serverValue = key in data ? data[key] : null
    snap[key] = serverValue
    // 重新读取时，本地有未保存改动的键保留表单值；基线仍更新为服务端最新值，
    // 这样 dirty 判断和保存用的 ETag 都对得上最新版本。
    if (keepLocal && localDirty.value.has(key) && values[key] !== serverValue) {
      kept.add(key)
      continue
    }
    values[key] = serverValue
  }
  values.updated_at = data.updated_at || ''
  meta.revision = data.revision ?? null
  meta.etag = typeof data.etag === 'string' ? data.etag : ''
  meta.effective_at = data.effective_at || ''
  original.value = snap
  localDirty.value = kept
}

function applyCatalog(data) {
  const items = Array.isArray(data?.keys) ? data.keys : Array.isArray(data?.items) ? data.items : []
  catalog.value = items.filter((it) => it && typeof it.key === 'string')
}

/**
 * 归档状态独立加载：它属观测项，**不许**因为它失败而把设置页打成错误页。
 * `GET /readiness` 未就绪时返回 503 `common.not_ready`，但 `data` 里是完整的
 * 就绪视图，所以归档块从 `e.data.pg_archive` 取，而不是只信 `errInfo`（它不带 data）。
 */
async function loadArchive() {
  archiveError.value = ''
  try {
    const data = await api.get('/readiness')
    archive.value = data?.pg_archive || null
    if (!archive.value) archiveError.value = '响应里没有归档块'
  } catch (e) {
    const fromError = e?.data?.pg_archive || null
    archive.value = fromError
    if (!fromError) archiveError.value = e?.err || e?.message || '读取失败'
  }
}

async function load() {
  loading.value = true
  error.value = null
  try {
    const [settings, cat] = await Promise.all([api.get('/settings'), api.get('/settings/catalog')])
    applyCatalog(cat)
    // 重新读取不能冲掉用户没保存的改动：有本地改动的键保留表单值，
    // 只把基线 / revision / ETag 更新成服务端最新值，冲突后可直接复核再保存。
    applySettings(settings, { keepLocal: true })
    await loadArchive()
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    loading.value = false
  }
}

function resetAll() {
  const snap = original.value
  for (const key of Object.keys(snap)) values[key] = snap[key]
  localDirty.value = new Set()
  ElMessage.info('已撤销未保存的改动，恢复为服务端最新值')
}

/** 本地做区间校验，避免明知会被拒还发请求（服务端仍是权威） */
function localCheck() {
  for (const item of catalog.value) {
    if (!dirtyKeys.value.includes(item.key)) continue
    const v = values[item.key]
    if (item.type === 'int') {
      const n = Number(v)
      if (!Number.isFinite(n)) {
        error.value = { message: `${item.label}要填数字。`, err: 'common.bad_param', traceId: '' }
        return false
      }
      if ((item.min != null && n < item.min) || (item.max != null && n > item.max)) {
        error.value = {
          message: `${item.label}只填 ${item.min ?? '—'}–${item.max ?? '—'}`,
          err: 'common.bad_param',
          traceId: '',
        }
        return false
      }
    }
    if (item.type === 'enum' && Array.isArray(item.options) && !item.options.includes(v)) {
      error.value = {
        message: `${item.label}只能选 ${item.options.join(' / ')}`,
        err: 'common.bad_param',
        traceId: '',
      }
      return false
    }
  }
  return true
}

/** 预览端点接受的键：六个保留天数 + 资源最小保留旧版数（契约 §9.16） */
const PREVIEW_KEYS = new Set([
  'retention_exec_chunk_days',
  'retention_exec_log_days',
  'retention_execution_days',
  'retention_alert_days',
  'retention_audit_days',
  'retention_login_attempt_days',
  'resource_min_versions',
])

/** 表格名 → 中文对象名，客户文案里不出现库表名 */
const TABLE_LABELS = {
  dfc_exec_chunk: '执行分块',
  dfc_exec_log: '执行日志',
  dfc_execution: '执行记录',
  dfc_alert: '告警',
  dfc_audit: '审计留痕',
  dfc_login_attempt: '登录尝试记录',
  dfc_resource_version: '资源旧版',
}

async function previewChanges(changes) {
  return api.post('/settings/retention-preview', {
    changes,
    expected_revision: meta.revision,
  })
}

/** 把预览/409 的影响面拼成客户能读懂的确认文案（不出现表名与字段名） */
function impactLines(preview) {
  if (Array.isArray(preview?.summary) && preview.summary.length) return preview.summary
  const raw = preview?.retention ?? preview?.version ?? preview
  const items = Array.isArray(preview?.impact) ? preview.impact : raw && typeof raw === 'object' ? [raw] : []
  return items
    .filter((it) => it && it.key)
    .map((it) => {
      const name = TABLE_LABELS[it.table] || '历史数据'
      if (it.key === 'resource_min_versions') {
        const extra = it.affected_resources ? `，涉及 ${it.affected_resources} 个资源` : ''
        return `旧版至少留 ${it.from ?? '—'} → ${it.to ?? '—'}，约删 ${it.will_delete_rows ?? '—'} 个${extra}`
      }
      if (it.from === it.to) return `${name}保持 ${it.to ?? '—'} 天，不删`
      return `${name} ${it.from ?? '—'}→${it.to ?? '—'} 天，约删 ${it.will_delete_rows ?? '—'} 行，最早留到 ${it.oldest_kept ?? '—'}`
    })
}

/**
 * 缩短保留期的二次确认：409 setting.retention_shorten_confirm 的 data 给出最大影响项
 * `{table,from,to,will_delete_rows,oldest_kept}`（will_delete_rows 可能是字符串如 ">=100000"）。
 * 用户确认后带请求级 `confirm_retention_shorten: true` 重发。
 */
async function confirmShorten(data, title = '确认这次删除影响？') {
  const lines = impactLines(data)
  const text = lines.length
    ? `${lines.slice(0, 2).join('\n')}\n\n删除后无法恢复。`
    : '更早的历史数据会被删除，且无法恢复。'
  try {
    await ElMessageBox.confirm(text, title, {
      type: 'warning',
      confirmButtonText: '确认影响并保存',
      cancelButtonText: '取消',
      customStyle: { whiteSpace: 'pre-line' },
    })
    return true
  } catch (e) {
    return false
  }
}

/**
 * 提交：先校验 → 若有保留天数 / 资源最小保留旧版数的改动，先调预览端点拿影响面，
 * 下调时让客户确认（上调直接提交）→ 再带原 ETag 提交。
 * 契约 §9.16：旧版下限下调与保留天数缩短走同一个预览端点与同一个确认标记。
 */
async function save(confirmRetentionShorten = false) {
  if (!localCheck()) return
  if (!ifMatch.value) {
    error.value = {
      message: '还没加载完，请先刷新',
      err: 'common.precondition_required',
      traceId: '',
    }
    return
  }

  const body = {}
  dirtyKeys.value.forEach((k) => {
    body[k] = values[k]
  })
  if (!Object.keys(body).length) {
    ElMessage.info('没有需要保存的改动')
    return
  }
  if (confirmRetentionShorten) body.confirm_retention_shorten = true

  saving.value = true
  error.value = null
  try {
    if (!confirmRetentionShorten) {
      const changes = {}
      for (const key of Object.keys(body)) {
        if (PREVIEW_KEYS.has(key)) changes[key] = body[key]
      }
      if (Object.keys(changes).length) {
        let preview = null
        try {
          preview = await previewChanges(changes)
        } catch (e) {
          const info = errInfo(e)
          if (info.err === 'setting.version_conflict') {
            await load()
            error.value = info
            ElMessage.error(info.message || '期间有人改过，请复核后重试')
            return
          }
          throw e
        }
        if (preview?.requires_confirm) {
          const ok = await confirmShorten(preview, '这次改动会删除历史数据，确认影响？')
          if (!ok) {
            saving.value = false
            ElMessage.info('已取消保存，改动仍在页面上')
            return
          }
          body.confirm_retention_shorten = true
        }
      }
    }
    applySettings(
      await api.put('/settings', body, {
        headers: { 'If-Match': ifMatch.value },
      }),
    )
    ElMessage.success('设置已保存')
  } catch (e) {
    const info = errInfo(e)
    // 冲突 / 缺前置条件：不盲目重试写，先把后端原文提示出来，再重新读取最新设置
    if (info.err === 'setting.version_conflict') {
      await load()
      error.value = info
      ElMessage.error(info.message || '期间有人改过，请复核后重试')
    } else if (info.err === 'common.precondition_required') {
      await load()
      error.value = info
      ElMessage.error(info.message || '期间有人改过，请复核后重试')
    } else if (info.err === 'setting.retention_shorten_confirm') {
      if (await confirmShorten(e?.data)) {
        saving.value = false
        await save(true)
        return
      }
      ElMessage.info('已取消保存，改动仍在页面上')
      error.value = info
    } else {
      error.value = info
    }
  } finally {
    saving.value = false
  }
}

onMounted(load)
</script>

<style scoped>
.settings-wrap {
  /* 之前这里钉了 max-width: 1180px，窗口一宽右侧就空出一大片；
     .page 本身已有 1600px 上限，这里不再二次收窄。 */
  width: 100%;
}
.hint-warn {
  display: block;
  margin-top: 4px;
  color: var(--dfc-warn);
}

/* 元数据 */
.meta-card {
  margin-bottom: 16px;
}
/* 只读标识行：当前 revision / ETag / 最后修改，窄屏自动换行 */
.meta-ids {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 4px 10px;
  justify-content: flex-end;
}
.meta-row {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
}
.meta-empty {
  padding: 22px 18px;
  border-top: 1px solid var(--dfc-line);
}

/* 表单栅格 */
.settings-form :deep(.el-form-item) {
  margin-bottom: 18px;
}
.settings-form :deep(.el-form-item__label) {
  display: flex;
  align-items: baseline;
  gap: 8px;
  width: 100%;
  padding: 0 0 4px;
  line-height: 1.4;
}
.settings-form :deep(.el-form-item__content) {
  flex-direction: column;
  align-items: flex-start;
  gap: 2px;
  line-height: 1.5;
}
/* 按可用宽度决定列数：宽屏多排一列，而不是把每格拉到 500px 宽只放一个数字 */
.form-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(320px, 100%), 1fr));
  column-gap: 24px;
  align-items: start;
}
.field-name {
  color: var(--dfc-text);
  font-size: 12.5px;
  font-weight: 600;
}
.field-key {
  color: var(--dfc-text-3);
  font-size: 11px;
  font-weight: 400;
}
.field-tag {
  padding: 0 5px;
  border-radius: 4px;
  background: #eef2f8;
  color: var(--dfc-text-3);
  font-size: 10.5px;
}
.field-tag.warn {
  background: #fff4e6;
  color: var(--dfc-warn);
}
.field-hint {
  color: var(--dfc-text-3);
  font-size: 11.5px;
  line-height: 1.5;
}
.field-meta {
  display: flex;
  flex-wrap: wrap;
  gap: 10px;
  color: var(--dfc-text-3);
  font-size: 11px;
  opacity: 0.9;
}
/* 控件填满所在列：与栅格同宽后每行左右都有清晰的对齐线 */
.settings-form :deep(.el-input-number),
.settings-form :deep(.el-select) {
  width: 100%;
}
/* 去掉步进按钮底色，− / + 变成框内图标 */
.settings-form :deep(.el-input-number__decrease),
.settings-form :deep(.el-input-number__increase) {
  width: 26px;
  border: none;
  background: transparent;
  color: var(--dfc-text-3);
}
.settings-form :deep(.el-input-number__decrease:hover),
.settings-form :deep(.el-input-number__increase:hover) {
  color: var(--el-color-primary);
  background: #eff6ff;
}
.settings-form :deep(input[type='number']) {
  -moz-appearance: textfield;
}
.settings-form :deep(input[type='number']::-webkit-outer-spin-button),
.settings-form :deep(input[type='number']::-webkit-inner-spin-button) {
  -webkit-appearance: none;
  margin: 0;
}
.settings-form :deep(.el-input__inner) {
  font-variant-numeric: tabular-nums;
  text-align: left;
}
.settings-form :deep(.el-form-item.is-dirty) .field-key {
  color: var(--dfc-warn);
}
.settings-form :deep(.el-form-item.is-dirty) .el-input__wrapper {
  box-shadow: 0 0 0 1px #f5d9b8 inset;
}

.read-note {
  margin-top: 16px;
}

/* PostgreSQL 归档（只读）：纯展示，无任何输入控件 */
.archive-card {
  margin-top: 16px;
}
.archive-head-meta {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 4px 10px;
}
.archive-note {
  margin: 0 0 12px;
  line-height: 1.55;
}
.archive-empty {
  padding: 6px 0;
}
.archive-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(240px, 100%), 1fr));
  column-gap: 24px;
  row-gap: 12px;
}
.archive-cell {
  display: flex;
  flex-direction: column;
  gap: 2px;
}
.archive-cell.wide {
  grid-column: 1 / -1;
}
.archive-label {
  color: var(--dfc-text-3);
  font-size: 11.5px;
}
.archive-value {
  color: var(--dfc-text);
  font-size: 12.5px;
  word-break: break-all;
}
.archive-sub-title {
  margin: 16px 0 10px;
  color: var(--dfc-text-2);
  font-size: 12px;
  font-weight: 600;
}
.mb12 {
  margin-bottom: 12px;
}

@media (max-width: 1320px) {
  .form-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}
@media (max-width: 900px) {
  .form-grid {
    grid-template-columns: minmax(0, 1fr);
  }
}
</style>
