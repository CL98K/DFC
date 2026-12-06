<!--
  运行 · 调度日历

  数据来源：`GET /schedule?flow=`（后端 `dfc/web/handlers/ext/schedule_list.py`）
  · 实际返回**数组**：一条流程一行，字段
      {flow, flow_id, enabled(bool), cron, next_run, last_run, paused_reason,
       timezone, timezone_version, misfire_policy, overlap_policy,
       revision(int), effective_at, status(流程状态), release}
    · 后端从 `dfc_flow LEFT JOIN dfc_schedule` 查出：没有排期行的流程也返回（enabled:false），
      所以「漏排」与「停跑」在页面上可以区分。
  · 契约 §9.8 描述的是**单流程**排期视图（{schedule, runs, upcoming, timezone, flow}），
    本后端实现不提供 runs / upcoming（近期回看、未来触发计划）两个列表，故本页不伪造它们，
    只在页面上如实说明「后端未提供回看/前瞻数据」。
  · 排期写操作只在单流程页 `web/src/views/prod/FlowDetail.vue`：
    `PUT /flows/{id}/schedule` 必须带 `If-Match` 当前 revision
    （缺失 → 428 common.precondition_required；冲突 → 409 schedule.version_conflict）。
    本页只读 + 跳转，不发任何写请求。
  · timezone 固定 Asia/Shanghai；misfire_policy 固定 coalesce_latest；
    overlap_policy 固定 skip —— 均服务端固定，不接受另传。
  · 无 v-html；message 文本插值。
-->
<template>
  <div class="page">
    <div class="page-head">
      <div class="page-heading">
        <div class="page-title">
          调度日历
          <span class="page-badge">只读</span>
        </div>
        <p class="page-desc">查看定时触发计划与下次运行时间。</p>
      </div>
      <div class="page-actions">
        <el-button size="small" :loading="loading" @click="load">刷新</el-button>
      </div>
    </div>

    <ErrorAlert v-if="error" :error="error" class="mb16" @retry="load">
      <template #hint>
        <span v-if="error.err === 'flow.not_found'" class="hint-warn">该流程不存在或已不可见。</span>
        <span v-else-if="error.err === 'auth.forbidden'" class="hint-warn">
          当前角色没有「运行 / 触发 / 停止执行」的读权限。
        </span>
      </template>
    </ErrorAlert>

    <!-- 汇总 -->
    <div class="stat-grid cols-4">
      <div class="stat">
        <div class="stat-label">流程总数</div>
        <div class="stat-value">{{ rows.length }}</div>
        <div class="stat-foot">含已建流程但未排期者</div>
      </div>
      <div class="stat">
        <div class="stat-label">已启用调度</div>
        <div class="stat-value">{{ countEnabled }}</div>
        <div class="stat-foot">调度开关为开启</div>
      </div>
      <div class="stat">
        <div class="stat-label">未排期 / 已停用</div>
        <div class="stat-value warn">{{ rows.length - countEnabled }}</div>
        <div class="stat-foot">没有排期行或调度关闭</div>
      </div>
      <div class="stat">
        <div class="stat-label">有下次触发时间</div>
        <div class="stat-value">{{ countNextRun }}</div>
        <div class="stat-foot">已算出下一次触发时刻</div>
      </div>
    </div>

    <!-- 筛选 -->
    <div class="card filter-card">
      <div class="filters">
        <span class="field-label">流程</span>
        <el-select
          v-model="flowFilter"
          size="small"
          clearable
          filterable
          placeholder="全部流程"
          style="width: 260px"
          @change="load"
        >
          <el-option v-for="f in flows" :key="f.id" :value="f.id" :label="`${f.name}（${f.id}）`" />
        </el-select>
        <span class="spacer"></span>
        <span class="filters-hint nowrap">时间均为 Asia/Shanghai 本地时间</span>
        <span class="dim small nowrap">共 {{ rows.length }} 条</span>
      </div>
    </div>

    <!-- 排期列表 -->
    <div class="card">
      <div class="card-head">
        <div class="card-title"><i class="dot"></i>排期列表</div>
        <span class="dim small">没有排期行的流程也会列出，可与「停跑」区分</span>
      </div>
      <div class="card-body flush">
        <div class="table-scroll">
          <el-table class="dfc-list-table" v-loading="loading" :data="rows" size="small">
            <el-table-column label="流程" min-width="190">
              <template #default="{ row }">
                <div class="cell-main">{{ row.flow || '—' }}</div>
                <div class="cell-sub mono">{{ row.flow_id || '—' }}</div>
              </template>
            </el-table-column>
            <el-table-column label="调度状态" width="108">
              <template #default="{ row }">
                <el-tag size="small" :type="row.enabled ? 'success' : 'info'" effect="plain">
                  {{ row.enabled ? '已启用' : '未启用' }}
                </el-tag>
                <div v-if="row.paused_reason" class="cell-sub warn-text">{{ row.paused_reason }}</div>
              </template>
            </el-table-column>
            <el-table-column label="流程状态" width="108">
              <template #default="{ row }">
                <el-tag v-if="row.status" size="small" :type="statusType(row.status)" effect="plain">
                  {{ statusText(row.status) }}
                </el-tag>
                <span v-else class="dim">—</span>
              </template>
            </el-table-column>
            <el-table-column label="cron" min-width="124">
              <template #default="{ row }">
                <span class="mono small">{{ row.cron || '—' }}</span>
              </template>
            </el-table-column>
            <el-table-column label="下次触发" width="164">
              <template #default="{ row }">
                <span class="mono small">{{ row.next_run || '—' }}</span>
              </template>
            </el-table-column>
            <el-table-column label="上次触发 / 生效" width="200">
              <template #default="{ row }">
                <div class="cell-main mono">{{ stamp(row.last_run) }}</div>
                <div class="cell-sub mono">生效 {{ stamp(row.effective_at) }}</div>
              </template>
            </el-table-column>
            <el-table-column label="版本" width="146">
              <template #default="{ row }">
                <div class="cell-main mono">{{ row.release || '—' }}</div>
                <div class="cell-sub mono">版本号 {{ row.revision }}</div>
              </template>
            </el-table-column>
            <el-table-column label="操作" align="left" width="72" fixed="right" class-name="col-ops">
              <template #default="{ row }">
                <div class="row-actions">
                  <el-button link size="small" type="primary" @click="gotoFlow(row)">流程详情</el-button>
                </div>
              </template>
            </el-table-column>
            <template #empty>
              <div class="empty-box">
                <div class="empty-title">没有可展示的流程调度信息</div>
                <div class="empty-desc">
                  暂无排期，先清除筛选或新建流程。
                </div>
              </div>
            </template>
          </el-table>
        </div>
      </div>
    </div>

    <!-- 策略与边界 -->
    <div class="grid-2-1 mt16">
      <div class="card">
        <div class="card-head">
          <div class="card-title"><i class="dot"></i>策略与约束</div>
          <span class="dim small">服务端固定，界面不接受另传</span>
        </div>
        <div class="card-body">
          <div class="kv-cells">
            <div class="kv-cell">
              <div class="k">时区</div>
              <div class="v mono">{{ policyOf('timezone') }}</div>
            </div>
            <div class="kv-cell">
              <div class="k">时区版本</div>
              <div class="v mono">{{ policyOf('timezone_version') }}</div>
            </div>
            <div class="kv-cell">
              <div class="k">补跑策略</div>
              <div class="v mono">{{ policyOf('misfire_policy') }}</div>
            </div>
            <div class="kv-cell">
              <div class="k">重叠策略</div>
              <div class="v mono">{{ policyOf('overlap_policy') }}</div>
            </div>
          </div>
          <div class="dim small mt12">
            「—」表示尚未排期；补跑取最近一次，重叠跳过。
          </div>
        </div>
      </div>

      <div class="card">
        <div class="card-head">
          <div class="card-title"><i class="dot"></i>本页边界</div>
        </div>
        <div class="card-body">
          <div class="bound small">
            <p>本页只读，修改计划请到流程详情页。</p>
            <p class="mt8">后端暂不提供历史运行与未来触发计划。</p>
          </div>
        </div>
      </div>
    </div>
  </div>
</template>

<script setup>
import { computed, onMounted, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import { api } from '@/api/client'
import { arrayOf, errInfo } from '@/utils/prod'
import { statusText, statusType } from '@/utils/format'

const route = useRoute()
const router = useRouter()

const loading = ref(false)
const error = ref(null)
const rows = ref([])
const flows = ref([])
const flowFilter = ref('')

const countEnabled = computed(() => rows.value.filter((r) => r.enabled).length)
const countNextRun = computed(() => rows.value.filter((r) => !!r.next_run).length)

/** 策略项：取第一行非空值（服务端固定，全表一致）；全空说明还没排期 */
function policyOf(key) {
  const hit = rows.value.find((r) => r[key])
  return hit ? hit[key] : '—'
}

/** 时间戳只留到秒：后端给的是 `2026-11-22 12:57:18.529599+08:00`，列表里带微秒和时区读不下去 */
function stamp(value) {
  if (!value) return '—'
  const m = String(value).match(/^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})/)
  return m ? `${m[1]} ${m[2]}` : String(value)
}

async function loadFlows() {
  try {
    flows.value = arrayOf(await api.get('/flows'))
  } catch (e) {
    // 拉流程列表失败不阻塞排期列表（筛选器退化为不可选）
    flows.value = []
  }
}

async function load() {
  loading.value = true
  error.value = null
  try {
    const query = {}
    if (flowFilter.value) query.flow = flowFilter.value
    rows.value = arrayOf(await api.get('/schedule', { query }))
  } catch (e) {
    error.value = errInfo(e)
    rows.value = []
  } finally {
    loading.value = false
  }
}

function gotoFlow(row) {
  if (!row?.flow_id) return
  router.push(`/flows/${encodeURIComponent(row.flow_id)}`)
}

onMounted(() => {
  if (route.query.flow) flowFilter.value = String(route.query.flow)
  loadFlows()
  load()
})
</script>

<style scoped>
.mt8 {
  margin-top: 8px;
}
.mt12 {
  margin-top: 12px;
}
.mt16 {
  margin-top: 16px;
}

/* 两栏里的卡片是兄弟节点，避免吃到全局 `.card + .card` 的上间距 */
.grid-2-1 > .card + .card {
  margin-top: 0;
}

.filter-card {
  margin-bottom: var(--dfc-gap);
}
.filter-card .filters {
  border-bottom: 0;
  border-radius: var(--dfc-radius);
}
.filters .spacer {
  flex: 1;
}
.filters-hint {
  color: var(--dfc-text-3);
  font-size: 11.5px;
}

.warn-text {
  color: var(--dfc-warn);
}
.hint-warn {
  display: block;
  margin-top: 6px;
  font-size: 12px;
  color: var(--dfc-warn);
}

.bound p {
  margin: 0;
  font-size: 12px;
  line-height: 1.75;
  color: var(--dfc-text-2);
}
</style>
