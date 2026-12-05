<!--
  运行编排 · 流程详情（P1 生产页）

  契约：docs/design/接口契约.md §9.4、§6.1、§5
  · GET /flows/{id} → 流程头（含整数 draft_revision）+ steps:[] + edges:[]
    · step 头：{id,name,kind,model_ref,topic_out,inputs:[{from,role}],x,y,w,h,descr}
    · kind ∈ extract|transform|load；role 只有 stream|table
    · extract 可带 read{ds_id,table,sql,cursor} 与 parallelism(1..N)；load 可带 write{…} 与 shards(1..N)
    · transform 的 read/write 为 null
    · 画布边类型 4 种：trigger|stream|table|union
  · PUT /flows/{id} {expected_draft_revision!,name?,steps?,edges?,max_chain?}
    → 流程对象（含新 draft_revision）；409 flow.version_conflict、400 flow.invalid_inputs
  · POST /flows/{id}/validate → {ok,chain_len,checks:[{name,ok,detail}]}，7 项固定顺序，ok:false 仍 200
  · POST /flows/{id}/release {expected_draft_revision!,note?} + Idempotency-Key
    → {release,published_at,message}；409 flow.not_runnable / flow.invalid_release
    · 新代码必须用 /release，禁止 /publish（两者返回形状不同）
  · POST /flows/{id}/run 空对象 + Idempotency-Key → 201 执行对象本体（不是 {execution:…} 包装）
  · GET /flows/{id}/releases → [{release,status,owner,ts,steps}]，status ∈ running|offline
  · GET /flows/{id}/releases/{release}/layout → 模拟落点，**页面必须写明「模拟结果与实际落点可能不一致」**
  · POST /flows/{id}/offline → {release,status:"offline",message}；409 flow.already_offline
  · PUT /flows/{id}/schedule {enabled?,cron?} + If-Match 当前 revision 原文
    → {enabled,cron,timezone,next_run,last_run,paused_reason,revision,effective_at,timezone_version,misfire_policy,overlap_policy}
    · 缺 If-Match → 428 common.precondition_required；冲突 → 409 schedule.version_conflict
    · timezone/misfire_policy/overlap_policy 服务端固定，不另传
  · 「分片数(shards)」必须是不折叠的输入框（1..N），不得放进折叠区
  · 无 v-html；message 文本插值。
-->
<template>
  <div class="page">
    <div class="page-head">
      <div class="page-heading">
        <div class="page-title">
          {{ flow.name || id }}
          <el-tag v-if="dirty" size="small" type="warning" effect="plain">未保存</el-tag>
        </div>
        <p class="page-desc">查看并编辑流程结构，发布后生成新版本。</p>
      </div>
      <div class="page-actions">
        <el-button size="small" @click="$router.push('/flows')">返回列表</el-button>
        <el-button size="small" :loading="loading" @click="reload">刷新</el-button>
        <el-button size="small" :loading="validating" @click="doValidate">结构校验</el-button>
        <el-button size="small" :disabled="!canWrite || !dirty" :loading="saving" @click="saveDraft">保存草稿</el-button>
        <el-button size="small" :disabled="!canRelease" :loading="releasing" @click="doRelease">生成发布版本</el-button>
        <el-button size="small" type="primary" :disabled="!canRun" :loading="running" @click="doRun">手动触发</el-button>
      </div>
    </div>

    <ErrorAlert v-if="error" :error="error" class="mb12">
      <template #hint>
        <span v-if="error.err === 'flow.version_conflict'" class="hint-warn">
          草稿已被他人更新，请刷新后重试。
        </span>
        <span v-else-if="error.err === 'flow.invalid_inputs'" class="hint-warn">
          草稿结构不合法：步骤缺输入边、成环或连线悬空。
        </span>
      </template>
    </ErrorAlert>
    <ErrorAlert v-if="notice" :error="notice" soft title="提示" class="mb12" />

    <div class="card">
      <div class="card-body tight">
        <div class="kv-cells">
          <div class="kv-cell">
            <div class="k">流程 ID</div>
            <div class="v mono">{{ id }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">状态</div>
            <div class="v">
              <span class="pill" :class="{ ok: flow.status === 'published', warn: flow.status === 'draft' }">
                {{ statusText(flow.status) }}
              </span>
            </div>
          </div>
          <div class="kv-cell">
            <div class="k">当前发布版本</div>
            <div class="v mono">{{ flow.release || '未发布' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">草稿版本</div>
            <div class="v num">{{ draftRevision ?? '—' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">定时</div>
            <div class="v mono">{{ flow.cron || '未启用' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">更新时间</div>
            <div class="v mono">{{ flow.updated_at || '—' }}</div>
          </div>
        </div>
      </div>
    </div>

    <div class="card mt16">
      <div class="card-head">
        <div class="card-title"><span class="dot"></span>流程画布</div>
        <div class="flex items-center gap8">
          <span class="dim small nowrap">拖拽步骤调整坐标，保存草稿后回写</span>
          <el-button size="small" text @click="canvas?.zoomBy(-0.1)">缩小</el-button>
          <el-button size="small" text @click="canvas?.zoomBy(0.1)">放大</el-button>
          <el-button size="small" text @click="canvas?.fit()">适配</el-button>
        </div>
      </div>
      <div class="card-body canvas-wrap">
        <div class="canvas-frame">
          <GraphCanvas
            v-if="steps.length"
            ref="canvas"
            :nodes="steps"
            :edges="canvasEdges"
            :selected="selectedId"
            :height="460"
            @select="onSelect"
            @move="onMove"
          >
            <template #node="{ node }">
              <div class="gnode">
                <div class="gnode-type" :class="`k-${node.kind || 'other'}`">{{ KIND_TEXT[node.kind] || node.kind }}</div>
                <div class="gnode-title">{{ node.name || node.id }}</div>
                <div v-if="node.model_ref" class="gnode-sub mono">{{ node.model_ref }}</div>
                <div v-else-if="node.read?.table" class="gnode-sub mono">{{ node.read.table }}</div>
                <div v-else-if="node.write?.table" class="gnode-sub mono">{{ node.write.table }}</div>
                <div class="gnode-flags">
                  <el-tag v-if="node.parallelism > 1" size="small" effect="plain">并行 {{ node.parallelism }}</el-tag>
                  <el-tag v-if="node.shards" size="small" effect="plain" type="warning">分片 {{ node.shards }}</el-tag>
                </div>
              </div>
            </template>
          </GraphCanvas>
          <div v-else class="empty-box canvas-empty">
            <div class="empty-icon"><el-icon><Share /></el-icon></div>
            <div class="empty-title">该流程还没有步骤</div>
            <div class="empty-desc">草稿为空，先在画布上补齐步骤与连边再发布。</div>
          </div>
        </div>
        <div class="legend">
          <span><i class="lg trigger" />trigger</span>
          <span><i class="lg stream" />stream</span>
          <span><i class="lg table" />table</span>
          <span><i class="lg union" />union</span>
        </div>
      </div>
    </div>

    <div class="card mt16">
      <div class="card-head">
        <div class="card-title"><span class="dot"></span>步骤详情</div>
        <div class="flex items-center gap8">
          <span class="dim small">最大链长</span>
          <el-input-number v-model="maxChain" :min="1" :max="64" size="small" controls-position="right" style="width: 110px" />
        </div>
      </div>
      <div class="card-body" v-if="selected">
        <div class="kv-cells">
          <div class="kv-cell">
            <div class="k">步骤 ID</div>
            <div class="v mono">{{ selected.id }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">类型</div>
            <div class="v">{{ KIND_TEXT[selected.kind] || selected.kind || '—' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">名称</div>
            <div class="v">{{ selected.name || '—' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">模型引用</div>
            <div class="v mono">{{ selected.model_ref || '—' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">输出主题</div>
            <div class="v mono">{{ selected.topic_out || '—' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">坐标</div>
            <div class="v mono">({{ Math.round(selected.x ?? 0) }}, {{ Math.round(selected.y ?? 0) }})</div>
          </div>
        </div>

        <div class="section-label mt16">入边（inputs）</div>
        <div v-if="(selected.inputs || []).length" class="tag-line">
          <el-tag v-for="(inp, i) in selected.inputs" :key="i" size="small" effect="plain" class="mr6">
            {{ inp.from }}:{{ inp.role }}
          </el-tag>
        </div>
        <div v-else class="dim small">无入边（起点步骤）</div>

        <template v-if="selected.kind === 'extract'">
          <div class="section-label mt16">并行度 parallelism（1..N，仅 extract）</div>
          <div class="flex items-center gap12 mt8">
            <el-input-number v-model="selected.parallelism" :min="1" :max="64" size="small" @change="markDirty" />
            <span class="dim small">发布期按源数据量与读取速率给推荐上限；改小只降吞吐、不报错</span>
          </div>
          <div class="section-label mt16">read 读配置（发布期冻结）</div>
          <pre class="json-box">{{ pretty(selected.read) }}</pre>
        </template>

        <template v-if="selected.kind === 'load'">
          <div class="section-label mt16">分片数 shards（1..N，load 必须可见不可折叠）</div>
          <div class="flex items-center gap12 mt8">
            <el-input-number v-model="selected.shards" :min="1" :max="512" size="small" @change="markDirty" />
            <span class="dim small">1 ≤ shards ≤ N 合法，改小只降单组吞吐</span>
          </div>
          <div class="section-label mt16">write 写配置（发布期冻结）</div>
          <pre class="json-box">{{ pretty(selected.write) }}</pre>
        </template>

        <template v-if="selected.kind === 'transform'">
          <div class="dim small mt16">读写参数配在数据来源与结果输出步骤上。</div>
        </template>

        <div class="section-label mt16">说明</div>
        <div class="dim small">{{ selected.descr || '—' }}</div>
      </div>
      <div v-else class="empty-box">
        <div class="empty-icon"><el-icon><Grid /></el-icon></div>
        <div class="empty-title">未选择步骤</div>
        <div class="empty-desc">点选一个步骤查看配置。</div>
      </div>
    </div>

    <div v-if="validation" class="card mt16">
      <div class="card-head">
        <div class="card-title"><span class="dot"></span>结构校验</div>
        <div class="flex items-center gap8">
          <el-tag :type="validation.ok ? 'success' : 'danger'" size="small" effect="dark">
            {{ validation.ok ? '通过' : '不通过' }}
          </el-tag>
          <span class="dim small mono">链长 = {{ validation.chain_len ?? '—' }}</span>
          <span class="dim small">校验不通过也照常返回结果，逐项给出原因</span>
        </div>
      </div>
      <div class="card-body">
        <el-table class="dfc-list-table" :data="validation.checks || []" size="small">
          <el-table-column type="index" label="#" width="52" />
          <el-table-column prop="name" label="检查项" width="200" />
          <el-table-column label="结果" width="90">
            <template #default="{ row }">
              <el-tag size="small" :type="row.ok ? 'success' : 'danger'">{{ row.ok ? '通过' : '不通过' }}</el-tag>
            </template>
          </el-table-column>
          <el-table-column label="说明" min-width="300">
            <template #default="{ row }"><span :class="{ fail: !row.ok }">{{ row.detail || '—' }}</span></template>
          </el-table-column>
          <template #empty>
            <div class="empty-box">
              <div class="empty-title">无检查结果</div>
            </div>
          </template>
        </el-table>
      </div>
    </div>

    <div class="card mt16">
      <div class="card-head">
        <div class="card-title"><span class="dot"></span>发布历史</div>
        <div class="flex items-center gap8">
          <span class="dim small nowrap">发布版本不可变，执行使用冻结快照</span>
          <el-button size="small" :loading="releasesLoading" @click="loadReleases">刷新</el-button>
        </div>
      </div>
      <div class="card-body flush">
        <ErrorAlert v-if="releasesError" :error="releasesError" class="alert-inline" />
        <div class="table-scroll">
          <el-table class="dfc-list-table" v-loading="releasesLoading" :data="releases" size="small">
            <el-table-column label="发布版本" width="130">
              <template #default="{ row }"><span class="mono small">{{ row.release }}</span></template>
            </el-table-column>
            <el-table-column label="状态" width="100">
              <template #default="{ row }">
                <el-tag size="small" :type="row.status === 'offline' ? 'info' : 'success'">
                  {{ row.status === 'offline' ? '已下线' : '运行中' }}
                </el-tag>
              </template>
            </el-table-column>
            <el-table-column label="操作人" width="110">
              <template #default="{ row }">{{ row.owner || '—' }}</template>
            </el-table-column>
            <el-table-column label="发布时间" width="170">
              <template #default="{ row }"><span class="mono small">{{ row.ts || '—' }}</span></template>
            </el-table-column>
            <el-table-column label="步骤数" width="90" align="right">
              <template #default="{ row }"><span class="num">{{ fmtInt(row.steps) }}</span></template>
            </el-table-column>
            <el-table-column label="操作" width="170" fixed="right">
              <template #default="{ row }">
                <div class="row-actions">
                  <el-button link size="small" @click="openLayout(row.release)">落点模拟</el-button>
                  <el-button
                    v-if="row.status !== 'offline'"
                    link
                    size="small"
                    type="danger"
                    :disabled="!canWrite"
                    @click="doOffline(row.release)"
                  >下线</el-button>
                </div>
              </template>
            </el-table-column>
            <template #empty>
              <div class="empty-box">
                <div class="empty-icon"><el-icon><Tickets /></el-icon></div>
                <div class="empty-title">尚未生成发布版本</div>
                <div class="empty-desc">发布后可在这里查看历史版本。</div>
              </div>
            </template>
          </el-table>
        </div>
        <div class="table-foot">
          <span class="dim">共 <b class="num">{{ fmtInt(releases.length) }}</b> 个发布版本</span>
          <span class="dim small">落点模拟仅供参考，实际落点以调度时为准</span>
        </div>
      </div>
    </div>

    <div class="card mt16">
      <div class="card-head">
        <div class="card-title"><span class="dot"></span>定时调度</div>
        <div class="flex items-center gap8">
          <span class="dim small mono">版本号 {{ schedule.revision ?? '—' }}</span>
          <el-button size="small" :loading="scheduleLoading" @click="loadSchedule">刷新</el-button>
        </div>
      </div>
      <div class="card-body">
        <ErrorAlert v-if="scheduleError" :error="scheduleError" class="mb12">
          <template #hint>
            <span v-if="scheduleError.err === 'common.precondition_required'" class="hint-warn">
              页面数据已过期，请先「刷新」再提交。
            </span>
            <span v-else-if="scheduleError.err === 'schedule.version_conflict'" class="hint-warn">
              调度已被他人修改，请刷新后重试。
            </span>
          </template>
        </ErrorAlert>
        <div class="sched-grid">
          <div>
            <div class="dim small mb12">启用</div>
            <el-switch v-model="scheduleForm.enabled" :disabled="!canWrite" />
          </div>
          <div>
            <div class="dim small mb12">cron 表达式</div>
            <el-input v-model="scheduleForm.cron" size="small" placeholder="0 2 * * *" :disabled="!canWrite" style="width: 200px" />
          </div>
          <div>
            <div class="dim small mb12">提交</div>
            <el-button size="small" type="primary" :disabled="!canWrite" :loading="scheduleSaving" @click="saveSchedule">
              提交变更
            </el-button>
          </div>
        </div>
        <div class="kv-cells mt16">
          <div class="kv-cell">
            <div class="k">时区</div>
            <div class="v">{{ schedule.timezone || 'Asia/Shanghai' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">下次运行</div>
            <div class="v mono">{{ schedule.next_run || '—' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">上次运行</div>
            <div class="v mono">{{ schedule.last_run || '—' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">暂停原因</div>
            <div class="v">{{ schedule.paused_reason || '—' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">生效时间</div>
            <div class="v mono">{{ schedule.effective_at || '—' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">时区版本号</div>
            <div class="v mono">{{ schedule.timezone_version || '—' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">错过触发</div>
            <div class="v mono">{{ schedule.misfire_policy || '—' }}</div>
          </div>
          <div class="kv-cell">
            <div class="k">overlap</div>
            <div class="v mono">{{ schedule.overlap_policy || '—' }}</div>
          </div>
        </div>
      </div>
    </div>

    <!-- 落点模拟 -->
    <el-dialog v-model="layoutOpen" :title="`落点模拟 · ${layoutRelease}`" width="78%" top="7vh">
      <div class="sim-warn">
        模拟结果与实际落点可能不一致：模拟用提交时刻的节点余量，实际调度用取到租约那一刻的余量，
        该编号可能已被占用，仅作发布前参考。
      </div>
      <ErrorAlert v-if="layoutError" :error="layoutError" class="mb12">
        <template #hint>
          <span v-if="layoutError.err === 'flow.release_not_found'" class="hint-warn">
            该版本不存在或已被清理。
          </span>
        </template>
      </ErrorAlert>
      <template v-if="layout">
        <div class="kv-grid mb12">
          <div><span class="dim">release</span><b class="mono">{{ layout.release }}</b></div>
          <div>
            <span class="dim">runnable</span>
            <b><el-tag size="small" :type="layout.runnable ? 'success' : 'danger'">{{ layout.runnable ? '可运行' : '不可运行' }}</el-tag></b>
          </div>
        </div>
        <div class="card-sub">节点容量</div>
        <el-table class="dfc-list-table" :data="layout.nodes || []" size="small">
          <el-table-column prop="node" label="节点" width="130" />
          <el-table-column label="配额" width="100" align="right">
            <template #default="{ row }">{{ numOrUnknown(row.quota) }} / {{ numOrUnknown(row.effective_quota ?? row.quota_cap) }}</template>
          </el-table-column>
          <el-table-column label="空闲内存" width="110" align="right">
            <template #default="{ row }">{{ row.free_mb == null ? '未知' : `${fmtInt(row.free_mb)} MB` }}</template>
          </el-table-column>
          <el-table-column label="可共宿" width="90">
            <template #default="{ row }">{{ row.can_co_host ? '是' : '否' }}</template>
          </el-table-column>
          <el-table-column label="步骤" min-width="140">
            <template #default="{ row }">{{ (row.steps || []).join('，') || '—' }}</template>
          </el-table-column>
          <el-table-column label="采样" width="150">
            <template #default="{ row }"><span class="mono small">{{ fullTime(row.sampled_at) }}</span></template>
          </el-table-column>
          <el-table-column label="最近错误" min-width="140">
            <template #default="{ row }">{{ row.last_error || '—' }}</template>
          </el-table-column>
          <template #empty><el-empty description="无节点容量样本" :image-size="56" /></template>
        </el-table>
        <div class="card-sub mt16">阶段</div>
        <el-table class="dfc-list-table" :data="layout.stages || []" size="small">
          <el-table-column prop="stage_id" label="stage" width="140" />
          <el-table-column label="驻留步骤" min-width="180">
            <template #default="{ row }">{{ (row.resident_steps || []).join('，') || '—' }}</template>
          </el-table-column>
          <el-table-column label="slots" width="90" align="right">
            <template #default="{ row }">{{ fmtInt(row.slots) }}</template>
          </el-table-column>
          <el-table-column label="内存预算" width="110" align="right">
            <template #default="{ row }">{{ row.mem_budget_mb == null ? '未知' : `${fmtInt(row.mem_budget_mb)} MB` }}</template>
          </el-table-column>
          <el-table-column label="建议节点" min-width="140">
            <template #default="{ row }">{{ (row.proposed_nodes || []).join('，') || '—' }}</template>
          </el-table-column>
          <template #empty><el-empty description="无阶段" :image-size="56" /></template>
        </el-table>
        <div class="card-sub mt16">边与规则命中</div>
        <el-table class="dfc-list-table" :data="layout.edges || []" size="small">
          <el-table-column label="from → to" min-width="200">
            <template #default="{ row }"><span class="mono small">{{ row.from }} → {{ row.to }}</span></template>
          </el-table-column>
          <el-table-column label="同节点" width="90">
            <template #default="{ row }">{{ row.same_node ? '是' : '否' }}</template>
          </el-table-column>
          <el-table-column label="reason" width="110">
            <template #default="{ row }">
              <el-tag size="small" effect="plain">{{ REASON_TEXT[row.reason] || row.reason || '—' }}</el-tag>
            </template>
          </el-table-column>
          <template #empty><el-empty description="无边" :image-size="56" /></template>
        </el-table>
        <div v-if="(layout.table_barriers || []).length" class="barriers">
          表屏障：<span class="mono">{{ (layout.table_barriers || []).join('，') }}</span>
        </div>
      </template>
    </el-dialog>
  </div>
</template>

<script setup>
import { computed, onMounted, reactive, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ElMessage, ElMessageBox } from 'element-plus'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import GraphCanvas from '@/canvas/GraphCanvas.vue'
import { api } from '@/api/client'
import { arrayOf, errInfo } from '@/utils/prod'
import { useSession } from '@/stores/session'
import { fmtInt, numOrUnknown, pretty, statusText, fullTime } from '@/utils/format'

const route = useRoute()
const router = useRouter()
const session = useSession()
const id = computed(() => String(route.params.id || ''))
// §9.7 权限坐标：流程 / 编排 DAG（保存草稿、调度写）；发布版本另属独立坐标
const canWrite = computed(() => session.can('flow.draft.write', 'maintenance'))
const canRelease = computed(() => session.can('flow.publish', 'maintenance'))
const canRun = computed(() => session.can('execution.control', 'maintenance'))

const KIND_TEXT = { extract: '抽取', transform: '融合', load: '写入' }
const REASON_TEXT = { intrinsic: '固有同机', fit: '容量适配', split: '拆分跨机' }

const loading = ref(false)
const error = ref(null)
const notice = ref(null)

const flow = ref({})
const draftRevision = ref(null)
const steps = ref([])
const edges = ref([])
const maxChain = ref(null)
const dirty = ref(false)
const selectedId = ref('')
const canvas = ref(null)

const saving = ref(false)
const validating = ref(false)
const validation = ref(null)
const releasing = ref(false)
const running = ref(false)

const releases = ref([])
const releasesLoading = ref(false)
const releasesError = ref(null)

const layoutOpen = ref(false)
const layoutRelease = ref('')
const layout = ref(null)
const layoutError = ref(null)

const schedule = ref({})
const scheduleForm = reactive({ enabled: false, cron: '' })
const scheduleSaving = ref(false)
const scheduleLoading = ref(false)
const scheduleError = ref(null)

const selected = computed(() => steps.value.find((s) => s.id === selectedId.value) || null)

/* 画布边：step.inputs 是权威（stream|table），edges[] 若后端给了就直接用 */
const canvasEdges = computed(() => {
  if (edges.value.length) return edges.value
  const out = []
  steps.value.forEach((s) => {
    ;(s.inputs || []).forEach((inp) => {
      out.push({ from: inp.from, to: s.id, kind: inp.role })
    })
  })
  return out
})

function markDirty() {
  dirty.value = true
}

/* 画布自动避让：草稿里两个节点框若互相重叠（后加的节点常被放在同一默认坐标，
   例如 融合 x=300 与 写入 x=340），画面上会看成「一张卡被复制了一份」的重影。
   这里只在**显示时**按当前 x 顺序重排成一行，不自动保存——用户拖过再保存才会写回草稿。 */
const DEFAULT_BOX_W = 190
const DEFAULT_BOX_H = 92

function arrangeOverlaps(list) {
  if (!Array.isArray(list) || list.length < 2) return false
  const boxes = list.map((n) => ({
    x: Number(n.x) || 0,
    y: Number(n.y) || 0,
    w: Number(n.w) || DEFAULT_BOX_W,
    h: Number(n.h) || DEFAULT_BOX_H,
  }))
  let overlapping = false
  for (let i = 0; i < boxes.length && !overlapping; i += 1) {
    for (let j = i + 1; j < boxes.length; j += 1) {
      const a = boxes[i]
      const b = boxes[j]
      if (a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h) {
        overlapping = true
        break
      }
    }
  }
  if (!overlapping) return false
  const order = list.map((_, i) => i).sort((i, j) => boxes[i].x - boxes[j].x || i - j)
  let cursor = 40
  order.forEach((i) => {
    list[i].x = cursor
    list[i].y = 80
    cursor += boxes[i].w + 56
  })
  return true
}

async function loadAll() {
  loading.value = true
  error.value = null
  notice.value = null
  try {
    const data = await api.get(`/flows/${encodeURIComponent(id.value)}`)
    flow.value = data && typeof data === 'object' ? data : {}
    draftRevision.value = typeof data?.draft_revision === 'number' ? data.draft_revision : null
    steps.value = Array.isArray(data?.steps) ? data.steps.map((s) => ({ ...s })) : []
    edges.value = Array.isArray(data?.edges) ? data.edges.map((e) => ({ ...e })) : []
    maxChain.value = typeof data?.max_chain === 'number' ? data.max_chain : null
    arrangeOverlaps(steps.value)
    dirty.value = false
    if (!steps.value.some((s) => s.id === selectedId.value)) selectedId.value = steps.value[0]?.id || ''
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    loading.value = false
  }
}

function reload() {
  loadAll()
  loadReleases()
  loadSchedule()
}

function onSelect(sid) {
  selectedId.value = sid || ''
}

function onMove({ id: sid, x, y }) {
  const s = steps.value.find((item) => item.id === sid)
  if (!s) return
  s.x = x
  s.y = y
  dirty.value = true
}

async function saveDraft() {
  saving.value = true
  error.value = null
  notice.value = null
  try {
    const payload = { expected_draft_revision: draftRevision.value, steps: steps.value, edges: edges.value }
    if (maxChain.value != null) payload.max_chain = maxChain.value
    const data = await api.put(`/flows/${encodeURIComponent(id.value)}`, payload)
    if (typeof data?.draft_revision === 'number') draftRevision.value = data.draft_revision
    if (data && typeof data === 'object')
      flow.value = { ...flow.value, ...data, steps: undefined, edges: undefined }
    dirty.value = false
    ElMessage.success('草稿已保存')
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    saving.value = false
  }
}

async function doValidate() {
  validating.value = true
  error.value = null
  try {
    // 结构校验的结论（ok:false）仍是 HTTP 200，按业务结果渲染，不落错误块
    validation.value = await api.post(`/flows/${encodeURIComponent(id.value)}/validate`, {})
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    validating.value = false
  }
}

async function doRelease() {
  try {
    await ElMessageBox.confirm(
      `冻结当前草稿并生成新的发布版本？已发布版本不可撤销。`,
      '生成发布版本',
      { confirmButtonText: '生成', cancelButtonText: '取消' },
    )
  } catch (e) {
    return
  }
  releasing.value = true
  error.value = null
  try {
    const res = await api.action(`/flows/${encodeURIComponent(id.value)}/release`, {
      expected_draft_revision: draftRevision.value,
    })
    ElMessage.success(res?.message || `已生成发布版本 ${res?.release || ''}`)
    flow.value = { ...flow.value, release: res?.release || flow.value.release }
    loadReleases()
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    releasing.value = false
  }
}

async function doRun() {
  running.value = true
  error.value = null
  notice.value = null
  try {
    const execution = await api.action(`/flows/${encodeURIComponent(id.value)}/run`, {})
    const execId = execution?.id
    if (execId) {
      ElMessage.success(`已触发执行 ${execId}`)
      router.push(`/executions/${encodeURIComponent(execId)}`)
    } else {
      notice.value = { message: '已触发执行，但未返回执行详情。' }
    }
  } catch (e) {
    if (e?.err === 'flow.not_runnable') error.value = errInfo(e)
    else error.value = errInfo(e)
  } finally {
    running.value = false
  }
}

async function loadReleases() {
  releasesLoading.value = true
  releasesError.value = null
  try {
    releases.value = arrayOf(await api.get(`/flows/${encodeURIComponent(id.value)}/releases`))
  } catch (e) {
    releasesError.value = errInfo(e)
    releases.value = []
  } finally {
    releasesLoading.value = false
  }
}

async function doOffline(release) {
  try {
    await ElMessageBox.confirm(
      `下线发布版本 ${release}？运行中的执行不受影响。`,
      '下线发布版本',
      { type: 'warning', confirmButtonText: '下线', cancelButtonText: '取消' },
    )
  } catch (e) {
    return
  }
  try {
    const res = await api.action(`/flows/${encodeURIComponent(id.value)}/offline`, {})
    ElMessage.success(res?.message || `发布版本 ${release} 已下线`)
    loadReleases()
  } catch (e) {
    if (e?.err === 'flow.already_offline') ElMessage.warning(e.message || '该发布版本已下线')
    else error.value = errInfo(e)
  }
}

async function openLayout(release) {
  layoutRelease.value = release
  layout.value = null
  layoutError.value = null
  layoutOpen.value = true
  try {
    layout.value = await api.get(
      `/flows/${encodeURIComponent(id.value)}/releases/${encodeURIComponent(release)}/layout`,
    )
  } catch (e) {
    layoutError.value = errInfo(e)
  }
}

async function loadSchedule() {
  // 契约 §9.4 / §9.7：GET /schedule 返回数组（一条流程一行），没有 /flows/{id}/schedule 单点读。
  // 按 flow_id（回退 flow 名）选中当前流程那一行，载入 enabled/cron/revision/etag；
  // 行缺失即没有排期配置：enabled=false、cron 留空，不能用 flow.cron 反推「已启用」。
  scheduleLoading.value = true
  scheduleError.value = null
  try {
    const rows = arrayOf(await api.get('/schedule', { query: { flow: id.value || undefined } }))
    const name = flow.value.name
    const row = rows.find((r) => r && (r.flow_id === id.value || (name && r.flow === name))) || null
    if (row) {
      schedule.value = row
      scheduleForm.enabled = row.enabled === true
      scheduleForm.cron = row.cron || ''
    } else {
      schedule.value = {}
      scheduleForm.enabled = false
      scheduleForm.cron = ''
    }
  } catch (e) {
    scheduleError.value = errInfo(e)
    schedule.value = {}
    scheduleForm.enabled = false
    scheduleForm.cron = ''
  } finally {
    scheduleLoading.value = false
  }
}

async function saveSchedule() {
  scheduleSaving.value = true
  scheduleError.value = null
  try {
    const headers = {}
    // 契约 §9.4 / §9.7：If-Match 原样携带 GET 日历行内的强 ETag（"schedule-<revision>"），
    // 不自行拼字符串、不传通配符。
    if (schedule.value.etag) headers['If-Match'] = schedule.value.etag
    const body = { enabled: scheduleForm.enabled }
    if (scheduleForm.enabled) body.cron = scheduleForm.cron.trim()
    const res = await api.put(`/flows/${encodeURIComponent(id.value)}/schedule`, body, { headers })
    ElMessage.success('调度已更新')
    flow.value = { ...flow.value, cron: res?.cron || '' }
    // PUT 响应不含 etag：重新读日历行，拿到保存后的 revision/etag 供下次提交。
    await loadSchedule()
  } catch (e) {
    scheduleError.value = errInfo(e)
  } finally {
    scheduleSaving.value = false
  }
}

onMounted(reload)
</script>

<style scoped>
.small { font-size: 12px; }
.ml8 { margin-left: 8px; }
.mr6 { margin-right: 6px; }

.canvas-wrap { padding: 12px; }
.canvas-frame {
  height: 460px;
  width: 100%;
  overflow: hidden;
  background: var(--dfc-surface-2);
  border: 1px solid var(--dfc-line);
  border-radius: 10px;
}
.canvas-frame :deep(.canvas) { width: 100%; height: 460px; border-radius: 10px; }
.canvas-empty {
  display: flex;
  flex-direction: column;
  align-items: center;
  justify-content: center;
  height: 100%;
  padding: 0;
}

.gnode {
  min-width: 132px;
  padding: 8px 10px;
  background: var(--dfc-surface);
  border: 1px solid var(--dfc-line);
  border-radius: 8px;
  box-shadow: var(--dfc-shadow-1);
}
.gnode-type {
  font-size: 10.5px;
  font-weight: 600;
  letter-spacing: 0.04em;
  text-transform: uppercase;
  color: var(--dfc-text-3);
}
.gnode-type.k-extract { color: var(--dfc-primary); }
.gnode-type.k-transform { color: var(--dfc-info); }
.gnode-type.k-load { color: var(--dfc-success); }
.gnode-title {
  margin-top: 2px;
  overflow: hidden;
  font-size: 12.5px;
  font-weight: 600;
  white-space: nowrap;
  text-overflow: ellipsis;
  color: var(--dfc-text);
}
.gnode-sub {
  overflow: hidden;
  font-size: 11px;
  white-space: nowrap;
  text-overflow: ellipsis;
  color: var(--dfc-text-3);
}
.gnode-flags {
  display: flex;
  gap: 4px;
  margin-top: 4px;
}

.legend {
  display: flex;
  flex-wrap: wrap;
  gap: 16px;
  padding: 10px 4px 2px;
  font-size: 11.5px;
  color: var(--dfc-text-2);
}
.lg {
  display: inline-block;
  width: 14px;
  margin-right: 6px;
  vertical-align: middle;
  border-top: 2px solid var(--dfc-text-3);
}
.lg.stream { border-color: var(--dfc-primary); }
.lg.table { border-color: var(--dfc-success); }
.lg.union { border-color: var(--dfc-warn); }
.lg.trigger { border-top-style: dashed; }

.json-box {
  max-height: 220px;
  margin: 8px 0 0;
  padding: 10px 12px;
  overflow: auto;
  font-size: 11.5px;
  line-height: 1.55;
  background: var(--dfc-surface-2);
  border: 1px solid var(--dfc-line);
  border-radius: 8px;
}

.sched-grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(180px, 240px));
  gap: 16px;
}
@media (max-width: 1100px) {
  .sched-grid { grid-template-columns: 1fr; }
}

.kv-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 8px 24px;
  font-size: 12.5px;
}
.kv-grid .wide { grid-column: 1 / -1; }

.alert-inline { margin: 12px 18px 0; }
.fail { color: var(--dfc-danger); }
.hint-warn {
  display: block;
  margin-top: 6px;
  color: var(--dfc-warn);
}
.sim-warn {
  margin-bottom: 12px;
  padding: 8px 12px;
  font-size: 12px;
  color: var(--dfc-warn);
  background: var(--dfc-warn-soft);
  border: 1px solid #fde3c4;
  border-radius: 8px;
}
.barriers {
  margin-top: 12px;
  font-size: 12px;
  color: var(--dfc-text-2);
}
</style>
