# -*- coding: utf-8 -*-
"""R4：系统状态页去术语、状态白话映射、依赖服务、空缓存提示。"""
import io

p = r'web/src/views/prod/ServiceLogs.vue'
s = io.open(p, encoding='utf-8').read()


def rep(a, b):
    global s
    assert s.count(a) == 1, ('NOTFOUND/DUP', a[:80], s.count(a))
    s = s.replace(a, b)


# 1) 文件头注释与页面副标题
rep('''    状态只做展示：缺证据就是 unknown / null，不推导、不补默认值。''',
    '''    状态只做展示：没有上报就是 unknown / null，不推导、不补默认值。''')
rep('''    找不齐就明确说「无日志来源 / 实例不一致」，绝不对其它实例或同类首项降级。''',
    '''    找不齐就明确说「无日志来源 / 进程标识不一致」，绝不对其它进程或同类首项降级。''')
rep('''          五个平台控制服务的存活与就绪证据；点选服务查看它最近的日志。状态未知时如实显示「未知」，前端不推导。''',
    '''          五个平台控制服务的运行状态；点选服务查看它最近的日志。没有心跳时显示「未启动 / 没有心跳」，前端不推导。''')

# 2) 控制服务卡片
rep('''              <div class="component-name">
                <span>{{ componentLabel(row.component) }}</span>
                <el-tag size="small" :type="livenessMeta(row.liveness).type" effect="plain">
                  {{ livenessMeta(row.liveness).text }}
                </el-tag>
              </div>
              <div class="component-meta">
                <span>就绪
                  <el-tag size="small" :type="readinessMeta(row.readiness).type" effect="plain">
                    {{ readinessMeta(row.readiness).text }}
                  </el-tag>
                </span>
                <span>质量
                  <el-tag size="small" :type="qualityMeta(row.quality).type" effect="plain">
                    {{ qualityMeta(row.quality).text }}
                  </el-tag>
                </span>
              </div>
              <div class="component-sub">
                最近心跳 {{ ageText(row.age_sec) }}
                <el-tag v-if="row.stale" size="small" type="warning" effect="plain">陈旧</el-tag>
              </div>
              <div class="component-sub">最近证据 {{ row.last_seen_at ? dateTime(row.last_seen_at) : '—' }}</div>
              <div v-if="row.quality_reason" class="component-reason">{{ qualityReasonText(row.quality_reason) }}</div>
              <div class="component-sub mono-sm">{{ row.instance_id || '实例未知' }} · {{ evidenceText(row) }}</div>''',
    '''              <div class="component-name">
                <span>{{ componentLabel(row.component) }}</span>
                <el-tag size="small" :type="serviceStatus(row).type" effect="plain">
                  {{ serviceStatus(row).text }}
                </el-tag>
              </div>
              <div class="component-meta">
                <span>上报状态
                  <el-tag size="small" :type="qualityText(row.quality).type" effect="plain">
                    {{ qualityText(row.quality).text }}
                  </el-tag>
                </span>
                <el-tag v-if="row.stale" size="small" type="warning" effect="plain">数据陈旧</el-tag>
              </div>
              <div class="component-sub">最近心跳 {{ heartbeatText(row) }}</div>
              <div class="component-sub">最近上报 {{ row.last_seen_at ? dateTime(row.last_seen_at) : '—' }}</div>
              <div v-if="row.quality_reason" class="component-reason">{{ plainReason(row.quality_reason) }}</div>
              <div class="component-sub mono-sm">进程标识 {{ row.instance_id || '未知' }} · {{ evidenceText(row) }}</div>''')

# 3) legend + 依赖服务区块
rep('''          <div v-if="!statusError" class="legend-line">
            <span>存活只表示进程在；就绪才表示可服务。缺证据显示「未知」，不用 0 或「在线」代替。</span>
          </div>
        </div>
      </section>
''',
    '''          <div v-if="!statusError" class="legend-line">
            <span>运行中只表示进程在；就绪才表示可服务。没有心跳显示「未启动 / 没有心跳」，不用 0 或「在线」代替。</span>
          </div>
        </div>
      </section>

      <!-- 依赖服务：由监控服务上报；端点未上线或失败时整块静默隐藏 -->
      <section v-if="dependencies.length" class="card deps-card">
        <div class="card-head">
          <div class="card-title">
            <span class="dot"></span>依赖服务
            <span class="card-sub">由监控服务上报</span>
          </div>
        </div>
        <div class="card-body">
          <div v-for="dep in dependencies" :key="dep.key" class="dep-row">
            <span class="dep-name">{{ dep.name }}</span>
            <el-tag size="small" :type="dependencyStatus(dep).type" effect="plain">
              {{ dependencyStatus(dep).text }}
            </el-tag>
            <span class="dim small">最近检查 {{ dep.last_seen_at ? dateTime(dep.last_seen_at) : '—' }}</span>
            <span class="dim small">由监控服务上报</span>
          </div>
        </div>
      </section>
''')

# 4) 日志卡副标题
rep('''            <span class="card-sub">{{ componentLabel(selected.component) }} · {{ selected.instance_id ? '实例 ' + selected.instance_id : '实例未知' }}</span>''',
    '''            <span class="card-sub">{{ componentLabel(selected.component) }} · {{ selected.instance_id ? '进程标识 ' + selected.instance_id : '进程标识未知' }}</span>''')

# 5) 来源匹配提示
rep('''          <div v-if="sourceState === 'loading'" class="cell-note dim">正在按组件与实例匹配日志来源…</div>''',
    '''          <div v-if="sourceState === 'loading'" class="cell-note dim">正在按组件与进程标识匹配日志来源…</div>''')

rep('''            title="实例不一致：状态缺少实例标识"
            description="无法确认日志来源属于当前实例；为避免串读其它实例，这里不选任何来源，也不回退到同类首项。"''',
    '''            title="进程标识不一致：状态缺少进程标识"
            description="无法确认日志来源属于当前进程；为避免串读其它进程，这里不选任何来源，也不回退到同类首项。"''')

rep('''            title="实例不一致"
            :description="'已登记来源的实例与当前组件状态不一致，不能猜用其它实例的日志。候选实例：' + (candidates.map((c) => c.instance_id || '（无实例标识）').join('、') || '无')"''',
    '''            title="进程标识不一致"
            :description="'已登记来源的进程标识与当前组件状态不一致，不能猜用其它进程的日志。候选进程标识：' + (candidates.map((c) => c.instance_id || '（无进程标识）').join('、') || '无')"''')

rep('''          <el-alert
            v-else-if="sourceState === 'unavailable'"
            type="warning"
            :closable="false"
            show-icon
            title="日志来源暂不可用"
            description="已精确匹配到来源，但它当前没有可读缓存（采集不可用或正在轮转）。不切换到其它实例，稍后再刷新。"
          />''',
    '''          <el-alert
            v-else-if="sourceState === 'unavailable'"
            type="warning"
            :closable="false"
            show-icon
            title="日志来源暂不可用"
            description="已精确匹配到来源，但它当前没有可读缓存（采集不可用或正在轮转）。不切换到其它进程，稍后再刷新。"
          />''')

# 6) 空缓存提示：来源存在、没有条目且本页完整时，不显示空白表格
rep('''            <div v-else class="table-scroll log-scroll">''',
    '''            <el-alert
              v-else-if="noHistoryCache"
              type="info"
              :closable="false"
              show-icon
              title="暂无历史缓存"
              description="该来源暂不保留历史缓存，请稍后再看或到服务终端查看。"
            />

            <div v-else class="table-scroll log-scroll">''')

# 7) 脚本 import 与工具函数
rep('''import { SERVICE_COMPONENTS, getSystemStatusServices } from '@/api/systemStatus\'''',
    '''import {
  SERVICE_COMPONENTS,
  getSystemStatusDependencies,
  getSystemStatusServices,
} from '@/api/systemStatus\'''')

rep('''import {
  ageText,
  collectionMeta,
  componentLabel,
  livenessMeta,
  qualityMeta,
  qualityReasonText,
  readinessMeta,
} from '@/utils/components\'''',
    '''import { ageText, collectionMeta, componentLabel } from '@/utils/components\'''')

# 8) 状态映射 + 依赖加载
rep('''function evidenceText(row) {
  if (!row.evidence_source || row.evidence_source === 'none') return '无采集证据'
  return '证据 ' + row.evidence_source
}''',
    '''/* ---------------- 白话状态映射 ---------------- */
const QUALITY_UI = {
  valid: { text: '正常', type: 'success' },
  unknown: { text: '未上报', type: 'warning' },
}

/** 上报状态：valid → 正常；unknown → 未上报；其它值不乐观显示。 */
function qualityText(quality) {
  const key = typeof quality === 'string' ? quality.trim().toLowerCase() : ''
  return QUALITY_UI[key] || { text: '未知', type: 'info' }
}

/**
 * 控制服务状态一句话：运行中·就绪 / 运行中·未就绪 / 未启动·没有心跳 / 已退出 / 未知。
 * 只按机器值映射，不做任何推断。
 */
function serviceStatus(row) {
  const liveness = row?.liveness
  const readiness = row?.readiness
  if (liveness === 'alive' && readiness === 'ready') return { text: '运行中 · 就绪', type: 'success' }
  if (liveness === 'alive' && readiness === 'not_ready') return { text: '运行中 · 未就绪', type: 'warning' }
  if (liveness === 'exited') return { text: '已退出', type: 'danger' }
  if (liveness === 'unknown' && row?.reason_code === 'not_collected') {
    return { text: '未启动 / 没有心跳', type: 'info' }
  }
  return { text: '未知', type: 'info' }
}

function heartbeatText(row) {
  if (row?.reason_code === 'not_collected' && row?.age_sec == null) return '没有心跳'
  return ageText(row?.age_sec)
}

/** 依赖服务状态：在线 / 运行中·未就绪 / 离线 / 未知。 */
function dependencyStatus(dep) {
  const liveness = dep?.liveness
  const readiness = dep?.readiness
  if (liveness === 'alive' && readiness === 'ready') return { text: '在线', type: 'success' }
  if (liveness === 'alive' && readiness === 'not_ready') return { text: '运行中 · 未就绪', type: 'warning' }
  if (liveness === 'exited') return { text: '离线', type: 'danger' }
  return { text: '未知', type: 'info' }
}

/** 质量原因转白话：不出现「证据」字样。 */
const REASON_TEXT = { 尚未采集到可信证据: '尚未收到监控上报' }

function plainReason(reason) {
  const text = typeof reason === 'string' ? reason.trim() : ''
  if (!text) return ''
  return (REASON_TEXT[text] || text).replace(/证据/g, '上报')
}

function evidenceText(row) {
  if (!row.evidence_source || row.evidence_source === 'none') return '无上报来源'
  return '来源 ' + row.evidence_source
}

/* ---------------- 依赖服务（数据库等） ---------------- */
const dependencies = ref([])

const DEP_LABELS = { pgsql: '数据库 PostgreSQL', postgres: '数据库 PostgreSQL', postgresql: '数据库 PostgreSQL' }

function normalizeDependencies(payload) {
  const raw = payload?.items ?? payload?.dependencies ?? (Array.isArray(payload) ? payload : payload ? [payload] : [])
  const list = arrayOf(raw)
  const out = []
  for (const item of list) {
    if (!item || typeof item !== 'object') continue
    const key = String(item.component || item.name || '').trim()
    if (!key) continue
    out.push({
      key,
      name: DEP_LABELS[key.toLowerCase()] || item.label || item.name || key,
      liveness: item.liveness ?? 'unknown',
      readiness: item.readiness ?? 'unknown',
      last_seen_at: item.last_seen_at ?? item.observed_at ?? null,
    })
  }
  return out
}

/** 端点尚未上线或失败时静默隐藏：不弹提示、不写状态错误、不吃掉页面其它内容。 */
async function loadDependencies() {
  try {
    const payload = await getSystemStatusDependencies()
    dependencies.value = normalizeDependencies(payload)
  } catch {
    dependencies.value = []
  }
}''')

# 9) 空缓存 computed（放在 items/olderCursor 之后）
rep('''const pagePartial = ref(false)
const level = ref('')''',
    '''const pagePartial = ref(false)
const noHistoryCache = computed(
  () => sourceState.value === 'ready' && !!source.value && !tailLoading.value && items.value.length === 0 && !olderCursor.value && !pagePartial.value,
)
const level = ref('')''')

# 10) 挂载时加载依赖
rep('''onMounted(async () => {
  if (canSee.value) await loadStatus()
})''',
    '''onMounted(async () => {
  if (!canSee.value) return
  loadDependencies()
  await loadStatus()
})''')

# 11) 依赖行样式
rep('''.legend-line { margin-top: 10px; font-size: 12px; color: var(--dfc-text-3, #6b7280); }''',
    '''.legend-line { margin-top: 10px; font-size: 12px; color: var(--dfc-text-3, #6b7280); }
.deps-card .card-body { display: flex; flex-direction: column; gap: 8px; }
.dep-row { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; font-size: 13px; }
.dep-name { font-weight: 600; }''')

io.open(p, 'w', encoding='utf-8', newline='').write(s)
print('patched ServiceLogs.vue')
