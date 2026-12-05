# -*- coding: utf-8 -*-
"""task-110: 一次性精确文本补丁（Nodes.vue 节点详情 / 心跳 / 接入指引 / 已删除开关）。
每处替换先断言出现次数，任一 mismatch 直接 exit(1) 不写文件。
"""
import io
import sys

P = r"C:\Users\black\Desktop\WorkerSpace\DFC\web\src\views\prod\Nodes.vue"
s = io.open(P, encoding="utf-8").read()
n = 0


def rep(old, new, count=1):
    global s, n
    got = s.count(old)
    if got != count:
        sys.stderr.write("MISMATCH #%d: expected %d, got %d\n---\n%s\n---\n" % (n + 1, count, got, old[:400]))
        sys.exit(1)
    s = s.replace(old, new, count)
    n += 1


# 1) format import 加 parseTs
rep(
    """import {
  dash,
  fmtBytes,
  fmtInt,
  numOrUnknown,
  shortTime,
  sinceText,
  statusText,
} from '@/utils/format'""",
    """import {
  dash,
  fmtBytes,
  fmtInt,
  numOrUnknown,
  parseTs,
  shortTime,
  sinceText,
  statusText,
} from '@/utils/format'""",
)

# 2) 已删除历史的可见权限
rep(
    "const canReadLogs = computed(() => isSuper.value || session.user?.role === 'auditor')",
    """const canReadLogs = computed(() => isSuper.value || session.user?.role === 'auditor')
// 已删除历史只对超级管理员与审计员开放：服务端对 include_deleted 就是这个口径，
// 列表开关跟着权限走，免得低权限账号点了开关只拿到一个 403。
const canSeeDeleted = computed(() => {
  const role = session.user?.role
  return role === 'super' || role === 'auditor'
})""",
)

# 3) 筛选行的开关
rep(
    """          <template v-if="isSuper">
            <el-switch v-model="showDeleted" size="small" @change="load" />
            <span class="dim small">显示已删除</span>
          </template>""",
    """          <template v-if="canSeeDeleted">
            <el-switch v-model="showDeleted" size="small" @change="load" />
            <span class="dim small">显示已删除</span>
          </template>""",
)

# 4) 403 文案
rep(
    "  if (code === 'common.forbidden') return '当前账号没有查看节点的权限：请联系管理员开通。'",
    """  if (code === 'common.forbidden') {
    if (showDeleted.value) return '仅超级管理员与审计员可查看已删除节点：关掉「显示已删除」再刷新。'
    return '当前账号没有查看节点的权限：请联系管理员开通。'
  }""",
)

# 5) load 的 include_deleted
rep(
    """    // 只有超级管理员可以查已删除历史（O 权限）；其余角色一律不带这个参数
    const data = await listNodes({ includeDeleted: isSuper.value && showDeleted.value })""",
    """    // 只有超级管理员与审计员可以查已删除历史（O 权限）；其余角色一律不带这个参数
    const data = await listNodes({ includeDeleted: canSeeDeleted.value && showDeleted.value })""",
)

# 6) 列表「状态」列：心跳超时小标
rep(
    """              <el-table-column label="状态" width="100">
                <template #default="{ row }">
                  <span class="pill" :class="statusPill(row.status)">
                    <i class="dot-sm" />{{ statusText(row.status) }}
                  </span>
                </template>
              </el-table-column>""",
    """              <el-table-column label="状态" width="150">
                <template #default="{ row }">
                  <div class="flex items-center gap8 status-stack">
                    <span class="pill" :class="statusPill(row.status)">
                      <i class="dot-sm" />{{ statusText(row.status) }}
                    </span>
                    <el-tooltip v-if="heartbeatStale(row)" :content="HEARTBEAT_HINT" placement="top">
                      <span class="pill warn heartbeat-flag">心跳超时</span>
                    </el-tooltip>
                  </div>
                </template>
              </el-table-column>""",
)

# 7) 详情顶部状态行：心跳超时小标
rep(
    """        <div class="flex items-center gap8 mb12">
          <span class="pill" :class="statusPill(detailRow.status)">{{ statusText(detailRow.status) }}</span>
          <span class="mono small dim">{{ detailRow.id }}</span>""",
    """        <div class="flex items-center gap8 mb12">
          <span class="pill" :class="statusPill(detailRow.status)">{{ statusText(detailRow.status) }}</span>
          <el-tooltip v-if="heartbeatStale(detailRow)" :content="HEARTBEAT_HINT" placement="top">
            <span class="pill warn heartbeat-flag">心跳超时</span>
          </el-tooltip>
          <span class="mono small dim">{{ detailRow.id }}</span>""",
)

# 8) 基本信息：SSH 端口 / 安装目录 / 凭据更新时间
rep(
    """          <div class="kv-cell">
            <div class="k">地址</div>
            <div class="v mono">{{ detailRow.ip || '—' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">平台</div>
            <div class="v">{{ detailRow.os || '—' }} · {{ detailRow.arch || '—' }}</div>
          </div>""",
    """          <div class="kv-cell">
            <div class="k">地址</div>
            <div class="v mono">{{ detailRow.ip || '—' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">SSH 端口</div>
            <div class="v mono">{{ dash(detailRow.ssh_port) }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">平台</div>
            <div class="v">{{ detailRow.os || '—' }} · {{ detailRow.arch || '—' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">安装目录</div>
            <div class="v mono-sm break-all">{{ detailRow.install_dir || '—' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">凭据更新时间</div>
            <div class="v">
              {{ stampText(detailRow.credentials_updated_at) }}
              <span v-if="detailRow.credentials_updated_at" class="dim small">
                （{{ sinceText(detailRow.credentials_updated_at) }}）
              </span>
            </div>
          </div>""",
)

# 9) 逻辑核数：空值显示 —
rep(
    "              {{ numOrUnknown(logicalCoresOf(detailRow), ' 核') }}",
    "              {{ coresText(detailRow) }}",
)

# 10) 控制版本号标签
rep(
    """          <div class="kv-cell">
            <div class="k">版本号</div>
            <div class="v mono">{{ dash(detailRow.control_revision) }}</div>
          </div>""",
    """          <div class="kv-cell">
            <div class="k">控制版本号</div>
            <div class="v mono">{{ dash(detailRow.control_revision) }}</div>
          </div>""",
)

# 11) 资源采样：CPU/内存/内存总量空态 —、心跳格式与相对时间
rep(
    """          <div class="kv-cell">
            <div class="k">CPU</div>
            <div class="v">{{ numOrUnknown(detailRow.cpu, '%') }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">内存</div>
            <div class="v">{{ numOrUnknown(detailRow.mem, '%') }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">内存总量</div>
            <div class="v">{{ numOrUnknown(detailRow.mem_total_mb, ' MB') }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">最近心跳</div>
            <div class="v">{{ detailRow.heartbeat_at || '未知' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">采样时间</div>
            <div class="v">{{ detailRow.sampled_at || '未知' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">采样尝试</div>
            <div class="v">{{ detailRow.sample_attempt_at || '未知' }}</div>
          </div>""",
    """          <div class="kv-cell">
            <div class="k">CPU</div>
            <div class="v">{{ pctText(detailRow.cpu) }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">内存</div>
            <div class="v">{{ pctText(detailRow.mem) }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">内存总量</div>
            <div class="v">{{ gbText(detailRow.mem_total_mb) }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">最近心跳</div>
            <div class="v">
              {{ stampText(detailRow.heartbeat_at) }}
              <span v-if="detailRow.heartbeat_at" class="dim small">
                （{{ sinceText(detailRow.heartbeat_at) }}）
              </span>
            </div>
          </div>
          <div class="kv-cell">
            <div class="k">采样时间</div>
            <div class="v">{{ stampText(detailRow.sampled_at) }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">采样尝试</div>
            <div class="v">{{ stampText(detailRow.sample_attempt_at) }}</div>
          </div>""",
)

# 12) 资源采样卡片下的空态/过期说明（插在 last_error 卡片之后、该 kv-cells 结束处）
rep(
    """          <div v-if="detailRow.last_error" class="kv-cell">
            <div class="k">最近错误</div>
            <div class="v danger-text">{{ detailRow.last_error }}</div>
          </div>
        </div>

        <div class="section-label mt16">配额</div>""",
    """          <div v-if="detailRow.last_error" class="kv-cell">
            <div class="k">最近错误</div>
            <div class="v danger-text">{{ detailRow.last_error }}</div>
          </div>
        </div>
        <div v-if="hardwarePending" class="sample-pending">
          节点尚未上报硬件采样（等待节点心跳上报后自动出现）。
        </div>
        <div v-else-if="heartbeatStale(detailRow)" class="sample-pending">
          心跳已超过 180 秒没有更新：下面是最后一次采样的值，可能已经过期。
        </div>

        <div class="section-label mt16">配额</div>""",
)

# 13) 展示 helper：时间戳/百分比/GB/核数/心跳是否超时
rep(
    """function hasLegacyCores(row) {
  return typeof row?.cpu_logical_cores === 'number'
    && typeof row?.cpu_cores === 'number'
    && row.cpu_logical_cores !== row.cpu_cores
}""",
    """function hasLegacyCores(row) {
  return typeof row?.cpu_logical_cores === 'number'
    && typeof row?.cpu_cores === 'number'
    && row.cpu_logical_cores !== row.cpu_cores
}

// 心跳超时阈值：契约 §9.6 定的是 180 秒（后端超时扫描同样的数）
const HEARTBEAT_TIMEOUT_MS = 180 * 1000
const HEARTBEAT_HINT = '平台以 180 秒为心跳超时阈值（契约 §9.6）：状态收敛由平台巡检负责，这里只是提示。'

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
}""",
)

# 14) hardwarePending（放在 detailRow 之后，避免依赖顺序）
rep(
    """const detailOpen = ref(false)
const detailRow = ref(null)""",
    """const detailOpen = ref(false)
const detailRow = ref(null)

// 三个硬件采样字段全空 = 节点还没上报过采样
const hardwarePending = computed(() => {
  const row = detailRow.value
  if (!row) return false
  return isBlank(row.cpu) && isBlank(row.mem) && isBlank(row.mem_total_mb)
})""",
)

# 15) bundle 透出 message
rep(
    """    return {
      artifact: sb.artifact || '',
      contains: Array.isArray(sb.contains) ? sb.contains : [],
      sha256: sb.sha256 || '',
      size_bytes: sb.size_bytes,
      available: sb.available !== false,
    }""",
    """    return {
      artifact: sb.artifact || '',
      contains: Array.isArray(sb.contains) ? sb.contains : [],
      sha256: sb.sha256 || '',
      size_bytes: sb.size_bytes,
      available: sb.available !== false,
      // 取不到源码包时后端会带一句人话说明，直接给用户看
      message: sb.message || '',
    }""",
)
rep(
    """    return {
      artifact: legacy.version ? `nats ${legacy.version}` : '',
      contains: ['nats（消息总线）'],
      sha256: legacy.sha256 || '',
      size_bytes: legacy.size_bytes,
      available: legacy.available !== false,
    }""",
    """    return {
      artifact: legacy.version ? `nats ${legacy.version}` : '',
      contains: ['nats（消息总线）'],
      sha256: legacy.sha256 || '',
      size_bytes: legacy.size_bytes,
      available: legacy.available !== false,
      message: legacy.message || '',
    }""",
)
rep(
    "  return { artifact: '', contains: [], sha256: '', size_bytes: null, available: false }",
    "  return { artifact: '', contains: [], sha256: '', size_bytes: null, available: false, message: '' }",
)

# 16) platformSupported
rep(
    """const runtimeInfo = computed(() => {
  const r = (bootstrap.value || {}).runtime || {}""",
    """// supported:false = 该平台安装链未验收；后端对安装类操作会直接 400 node.platform_unsupported
const platformSupported = computed(() => {
  const p = (bootstrap.value || {}).platform || null
  return !p || p.supported !== false
})

const runtimeInfo = computed(() => {
  const r = (bootstrap.value || {}).runtime || {}""",
)

# 17) 步骤 1：平台未验收提示
rep(
    """            <div class="onboard-text">
              平台：{{ onboardPlatform }}。不确定就先留空，节点自报后会补上；人工登记的值优先。
            </div>""",
    """            <div class="onboard-text">
              平台：{{ onboardPlatform }}。不确定就先留空，节点自报后会补上；人工登记的值优先。
            </div>
            <div v-if="!platformSupported" class="onboard-text hint-warn">
              该平台安装链未验收，不受理安装：平台不会给这台节点出安装元数据，登记安装操作会被后端拒绝（node.platform_unsupported）。
            </div>""",
)

# 18) 步骤 3：源码包不可取 + message；contains 空值保护
rep(
    """                包含：<span v-if="bundle.contains.length">{{ bundle.contains.join('、') }}</span>
                <span v-else>按平台登记的制品清单</span>
              </div>
              <div v-else class="onboard-text hint-warn">
                源包不可用，请联系管理员：这台节点的平台还没有可用的源包制品，平台不会给出下载地址或安装命令。
              </div>""",
    """                包含：<span v-if="bundle.contains?.length">{{ bundle.contains.join('、') }}</span>
                <span v-else>按平台登记的制品清单</span>
              </div>
              <div v-else class="onboard-text hint-warn">
                <div>
                  源码包暂不可取<span v-if="bundle && bundle.message">：{{ bundle.message }}</span>
                  <span v-else>：这台节点的平台还没有可用的源包制品</span>。
                </div>
                <div class="mt8">平台不会给出下载地址或安装命令；补齐制品后点「刷新指引」重新取。</div>
              </div>""",
)

# 19) 400 node.platform_unsupported 的中文解释
rep(
    """  if (code === 'node.platform_unsupported') {
    return '这台节点的平台不在支持范围内：平台不会给安装元数据，请联系管理员确认支持的平台。'
  }""",
    """  if (code === 'node.platform_unsupported') {
    return '该平台安装链未验收，不受理安装：这台节点的平台不在已验收范围内，平台不会给安装元数据，请联系管理员确认支持的平台。'
  }""",
)

# 20) scoped 样式
rep(
    """.table-empty {
  padding: 22px 16px;
}""",
    """.table-empty {
  padding: 22px 16px;
}
.status-stack {
  flex-wrap: wrap;
}
.heartbeat-flag {
  font-size: 11px;
  line-height: 16px;
  padding: 1px 6px;
}
.sample-pending {
  margin-top: 8px;
  padding: 6px 10px;
  border-radius: 6px;
  background: #fffbeb;
  color: #92400e;
  font-size: 12px;
  line-height: 1.6;
}""",
)

io.open(P, "w", encoding="utf-8", newline="").write(s)
print("patched %d blocks" % n)
