<!--
  数据资产 · 血缘分析

  契约：docs/design/接口契约.md §9.8
  · GET /lineage/models → [{id,name,version}]（模型下拉，只列当前用户所在业务空间的模型）
  · GET /lineage/tables → ["dwd.order_detail", …]（源表清单，用于补录时选 src）
  · GET /lineage?model= → {model, model_name, release, execution_id,
      summary:{fields,steps,sources,unknown},
      chain:[{step,name,kind,maps:[{src,dst,expr,kind}]}],
      fields:[{out,src,steps,kind}],
      unknown:[{field,reason}]}
    · 不传 model 时服务端挑主模型；一个模型都没有时返回空图，不报错
    · kind ∈ direct|lookup；chain 的 step 上还会出现 unknown（解析断点，图里也要能看见）
    · fields[].steps 是后端拼好的字符串（"s1 → s3"），不是数组
    · fields[].src 可能是多个来源用 " + " 合并（一个字段由多条入边汇成）
    · unknown 是「解析断点清单」，如实展示即符合契约，不是页面错误
  · GET /lineage/impact?field=&page=&size= → {field,upstream,downstream,models,executions,page,size,total,
      truncated,stopped_reason,max_hops}
    · 缺 field → 400 lineage.field_required
    · truncated=true 表示「没展开完」，必须提示（别让人以为影响面就这么大）：
      stopped_reason ∈ hops_limit|probe_budget|page_window，页面按它给人话，机器值不上屏
  · GET /lineage/impact-report?model=&from_release=&to_release= → {model,model_name,flow,flow_name,
      from_release,to_release,baseline,
      summary:{added,removed,changed,downstream,probed,truncated},
      changes:{added:[…],removed:[…],changed:[…]},
      downstream:[{field,via}], releases:[{release,status,created_at}]}
    · 「变更影响报告」：对比同一个流程两版的字段级血缘（键 = 节点 + 结果字段），而不只是某个字段的影响面
    · 留空 from_release / to_release 时由服务端取「上一版 → 最新一版」；只有一版时 baseline=true，全部字段算新增
    · 下游字段是服务端复用 /lineage/impact 逐个追出来的，最多探 20 个字段；summary.truncated=true 表示没算完
    · 选了该流程不存在的版本 → 404 flow.release_not_found
  · GET /lineage/export?model= → CSV 下载（表头：结果字段,源表.字段,经过 step,解析方式）
  · POST /lineage/unknown {field!,src!,model?,steps?,kind?,note?}
    · note 必须以「人工补录：」开头（本页自动加前缀）
    · model 决定补录写到哪个模型当前那一版，缺省时服务端按主模型挑
    · steps 只接受流程里真实存在的 step id，写错会被拒
    · 400 lineage.fields_required / 404 lineage.unknown_not_found
  · 无 v-html；message 文本插值。
-->
<template>
  <div class="page">
    <div class="page-head">
      <div class="page-heading">
        <div class="page-title">血缘分析</div>
        <p class="page-desc">追踪字段从源表经算子到结果的流转路径。</p>
      </div>
      <div class="page-actions">
        <el-button size="small" :loading="loading" :disabled="!model" @click="loadLineage">刷新</el-button>
        <el-button
          size="small"
          type="primary"
          :disabled="!canWrite"
          :title="canWrite ? '' : '仅超级用户可补录'"
          @click="openUnknown()"
        >人工补录</el-button>
        <el-button size="small" :loading="exporting" :disabled="!model" @click="doExport">导出 CSV</el-button>
      </div>
    </div>

    <ErrorAlert v-if="error" :error="error" class="mb12" @retry="loadLineage">
      <template #hint>
        <span v-if="error.err === 'lineage.field_required'" class="hint-warn">先填字段名</span>
      </template>
    </ErrorAlert>

    <div class="layout-stack">
      <div class="card">
        <div class="card-head">
          <div class="card-title"><span class="dot" />范围</div>
          <span class="dim small">{{ tables.length }} 张源表</span>
        </div>
        <div class="filters">
          <span class="dim small">模型</span>
          <el-select
            v-model="model"
            class="model-sel"
            size="small"
            filterable
            clearable
            placeholder="选择模型"
            @change="onModelChange"
          >
            <el-option
              v-for="m in models"
              :key="m.id"
              :value="m.id"
              :label="m.name || m.id" :title="`${m.id} · v${m.version}`"
            />
          </el-select>
          <span class="dim small">发布版本</span>
          <span class="mono small">{{ lineage.release || '—' }}</span>
          <span class="dim small">执行</span>
          <span class="mono small">{{ lineage.execution_id || '—' }}</span>
          <span class="grow"></span>
          <span class="dim small nowrap">换模型会重新解析</span>
        </div>
        <div class="card-body">
          <div class="sec-label">源表</div>
          <div v-if="tables.length" class="tag-line">
            <el-tag v-for="t in tables" :key="t" size="small" effect="plain" class="mr6 mono">{{ t }}</el-tag>
          </div>
          <div v-else class="dim small">还没有源表清单，点「刷新」重试。</div>
        </div>
      </div>
      <div class="card mb16">
        <div class="card-head">
          <div class="card-title"><span class="dot" />血缘图</div>
          <span class="dim small" title="直接映射＝一列直接来自上游；查表关联＝经关联表取回；解析断点＝没能判定来源">方式：直接映射 · 查表关联 · 解析断点</span>
        </div>
        <div class="card-body flush">
          <div v-if="chainRows.length" class="graph-box">
            <div class="flow">
              <template v-for="(s, i) in chainRows" :key="i">
                <div class="flow-box">
                  <div class="flow-step mono small">{{ s.step }}</div>
                  <div class="flow-name">{{ s.name || '—' }}</div>
                  <div class="cell-sub">{{ (s.maps || []).length }} 条映射 · {{ KIND_TEXT[s.kind] || '—' }}</div>
                </div>
                <span v-if="i < chainRows.length - 1" class="flow-arrow">→</span>
              </template>
            </div>
          </div>
          <div v-else class="empty-box graph-empty">
            <div class="empty-icon">⌁</div>
            <div class="empty-title">{{ lineage.model ? '这一版没有解析链' : '还没有可看的模型' }}</div>
            <div class="empty-desc">
              {{ lineage.model
                ? '这一版没有字段来源，重新发布一版即可。'
                : '还没有可看血缘的模型，先发布一版模型。' }}
            </div>
          </div>
        </div>
      </div>

      <div v-if="lineage.model" class="stat-grid cols-4 mb16">
        <div class="stat">
          <div class="stat-label">字段</div>
          <div class="stat-value num">{{ fmtInt(lineage.summary?.fields) }}</div>
          <div class="stat-foot">结果字段数</div>
        </div>
        <div class="stat">
          <div class="stat-label">步骤</div>
          <div class="stat-value num">{{ fmtInt(lineage.summary?.steps) }}</div>
          <div class="stat-foot">解析链节点数</div>
        </div>
        <div class="stat">
          <div class="stat-label">源表</div>
          <div class="stat-value num">{{ fmtInt(lineage.summary?.sources) }}</div>
          <div class="stat-foot">涉及的源表</div>
        </div>
        <div class="stat">
          <div class="stat-label">解析断点</div>
          <div class="stat-value num warn">{{ fmtInt(lineage.summary?.unknown) }}</div>
          <div class="stat-foot">待人工补录</div>
        </div>
      </div>

      <div v-if="lineage.model" class="card mb16">
        <div class="card-head">
          <div class="card-title"><span class="dot" />解析链明细</div>
          <span class="dim small">{{ chainRows.length }} 个节点</span>
        </div>
        <div class="card-body flush">
          <div class="table-scroll">
            <el-table class="dfc-list-table" :data="chainRows" size="small">
              <el-table-column label="节点" width="110">
                <template #default="{ row }"><span class="mono small">{{ row.step }}</span></template>
              </el-table-column>
              <el-table-column label="名称" min-width="150">
                <template #default="{ row }">{{ row.name || '—' }}</template>
              </el-table-column>
              <el-table-column label="方式" width="100">
                <template #default="{ row }">
                  <el-tag size="small" effect="plain">{{ KIND_TEXT[row.kind] || '—' }}</el-tag>
                </template>
              </el-table-column>
              <el-table-column label="映射数" width="88" align="right">
                <template #default="{ row }"><span class="num">{{ (row.maps || []).length }}</span></template>
              </el-table-column>
              <el-table-column label="字段映射" min-width="300">
                <template #default="{ row }">
                  <div v-if="(row.maps || []).length" class="maps">
                    <div v-for="(m, i) in row.maps" :key="i" class="map-line">
                      <span class="mono">{{ m.src }}</span>
                      <span class="arrow">→</span>
                      <span class="mono dst">{{ m.dst }}</span>
                      <span v-if="m.expr" class="dim small">[{{ m.expr }}]</span>
                      <el-tag v-if="m.kind" size="small" effect="plain" class="ml8">{{ KIND_TEXT[m.kind] || '—' }}</el-tag>
                    </div>
                  </div>
                  <span v-else class="dim">无映射</span>
                </template>
              </el-table-column>
              <template #empty>
                <div class="empty-box">
                  <div class="empty-icon">⌁</div>
                  <div class="empty-title">没有解析链</div>
                  <div class="empty-desc">还没有节点，可在下方补录断点。</div>
                </div>
              </template>
            </el-table>
          </div>
          <div class="table-foot">
            <span class="dim">{{ chainRows.length }} 个节点</span>
          </div>
        </div>
      </div>

      <div v-if="lineage.model" class="grid-2-1 mb16">
        <div class="card">
          <div class="card-head">
            <div class="card-title"><span class="dot" />字段来源</div>
            <span class="dim small">{{ (lineage.fields || []).length }} 条</span>
          </div>
          <div class="card-body flush">
            <div class="table-scroll">
              <el-table class="dfc-list-table" :data="lineage.fields || []" size="small" max-height="360">
                <el-table-column label="结果字段" min-width="130">
                  <template #default="{ row }"><span class="mono small">{{ row.out }}</span></template>
                </el-table-column>
                <el-table-column label="源字段" min-width="130">
                  <template #default="{ row }"><span class="mono small">{{ row.src || '—' }}</span></template>
                </el-table-column>
                <el-table-column label="经过节点" min-width="150" show-overflow-tooltip>
                  <template #default="{ row }">
                    <span class="mono small">{{ stepsText(row.steps) }}</span>
                  </template>
                </el-table-column>
                <el-table-column label="方式" width="96">
                  <template #default="{ row }">{{ KIND_TEXT[row.kind] || '—' }}</template>
                </el-table-column>
                <el-table-column label="操作" width="84" align="right" fixed="right">
                  <template #default="{ row }">
                    <div class="row-actions">
                      <el-button link size="small" @click="pickField(row.out)">影响面</el-button>
                    </div>
                  </template>
                </el-table-column>
                <template #empty>
                  <div class="empty-box">
                    <div class="empty-icon">⌗</div>
                    <div class="empty-title">没有字段来源</div>
                    <div class="empty-desc">还没有字段来源，解析断点见右侧。</div>
                  </div>
                </template>
              </el-table>
            </div>
            <div class="table-foot">
              <span class="dim">点「影响面」查看上下游。</span>
              <span class="dim">{{ (lineage.fields || []).length }} 条</span>
            </div>
          </div>
        </div>

        <div class="card">
          <div class="card-head">
            <div class="card-title"><span class="dot" />解析断点</div>
            <span class="dim small">{{ (lineage.unknown || []).length }} 条</span>
          </div>
          <div class="card-body">
            <div v-if="(lineage.unknown || []).length" class="unknown-list">
              <div v-for="(u, i) in lineage.unknown" :key="i" class="unknown-item">
                <div class="u-field mono">{{ u.field }}</div>
                <div class="u-reason dim small">{{ u.reason || '原因未知' }}</div>
                <el-button size="small" link type="primary" @click="openUnknown(u.field)">补录</el-button>
              </div>
            </div>
            <div v-else class="empty-box">
              <div class="empty-icon">✓</div>
              <div class="empty-title">没有解析断点</div>
              <div class="empty-desc">解析链完整，无需补录。</div>
            </div>
          </div>
        </div>
      </div>

      <div class="card mb16">
        <div class="card-head">
          <div class="card-title"><span class="dot" />变更影响报告</div>
          <span class="dim small">发布前看这次改动波及多少下游字段</span>
        </div>
        <div class="card-body">
          <div class="flex gap12 items-center mb12 wrap">
            <span class="dim small">对比</span>
            <el-select v-model="reportFrom" size="small" clearable placeholder="上一版" style="width: 160px">
              <el-option v-for="r in reportReleases" :key="`f${r.release}`" :value="r.release" :label="`${r.release}${r.status ? '（' + r.status + '）' : ''}`" />
            </el-select>
            <span class="dim small">→</span>
            <el-select v-model="reportTo" size="small" clearable placeholder="最新一版" style="width: 160px">
              <el-option v-for="r in reportReleases" :key="`t${r.release}`" :value="r.release" :label="`${r.release}${r.status ? '（' + r.status + '）' : ''}`" />
            </el-select>
            <el-button size="small" type="primary" :loading="reportLoading" @click="loadReport">查询</el-button>
            <span v-if="report && report.baseline" class="dim small">只有一版，下面是它的全部字段</span>
          </div>
          <ErrorAlert v-if="reportError" :error="reportError" class="mb12">
            <template #hint>
              <span v-if="reportError.err === 'flow.release_not_found'" class="hint-warn">这一版已不在流程里，刷新后重选。</span>
            </template>
          </ErrorAlert>
          <template v-if="report">
            <div class="kv-grid mb12">
              <div><span class="dim">流程</span><b>{{ report.flow_name || report.flow || '—' }}</b></div>
              <div><span class="dim">对比</span><b class="mono small">{{ (report.from_release || '基准') + ' → ' + (report.to_release || '—') }}</b></div>
            </div>
            <div class="stat-grid cols-4 mb12">
              <div class="stat">
                <div class="stat-label">新增</div>
                <div class="stat-value num">{{ fmtInt(report.summary?.added) }}</div>
                <div class="stat-foot">这一版新出现的字段</div>
              </div>
              <div class="stat">
                <div class="stat-label">删除</div>
                <div class="stat-value num warn">{{ fmtInt(report.summary?.removed) }}</div>
                <div class="stat-foot">这一版不再产出的字段</div>
              </div>
              <div class="stat">
                <div class="stat-label">来源变更</div>
                <div class="stat-value num warn">{{ fmtInt(report.summary?.changed) }}</div>
                <div class="stat-foot">来源表或解析方式变了</div>
              </div>
              <div class="stat">
                <div class="stat-label">下游字段</div>
                <div class="stat-value num">{{ fmtInt(report.summary?.downstream) }}</div>
                <div class="stat-foot">被删除/变更字段的下游</div>
              </div>
            </div>
            <div class="table-scroll">
              <el-table class="dfc-list-table" :data="reportRows" size="small">
                <el-table-column label="变化" width="92">
                  <template #default="{ row }">
                    <el-tag size="small" :type="row.change === '新增' ? 'success' : row.change === '删除' ? 'danger' : 'warning'" effect="plain">
                      {{ row.change }}
                    </el-tag>
                  </template>
                </el-table-column>
                <el-table-column label="节点" width="150">
                  <template #default="{ row }">
                    <span class="mono small">{{ row.step || '—' }}</span>
                    <span v-if="row.step_name" class="dim small ml8">{{ row.step_name }}</span>
                  </template>
                </el-table-column>
                <el-table-column label="结果字段" min-width="180">
                  <template #default="{ row }"><span class="mono">{{ row.field }}</span></template>
                </el-table-column>
                <el-table-column label="原来源" min-width="170">
                  <template #default="{ row }"><span class="mono small">{{ row.from_src || '—' }}</span></template>
                </el-table-column>
                <el-table-column label="现来源" min-width="170">
                  <template #default="{ row }"><span class="mono small">{{ row.to_src || '—' }}</span></template>
                </el-table-column>
                <el-table-column label="方式" width="100">
                  <template #default="{ row }">
                    <el-tag v-if="row.kind" size="small" effect="plain">{{ KIND_TEXT[row.kind] || '—' }}</el-tag>
                    <span v-else class="dim">—</span>
                  </template>
                </el-table-column>
                <template #empty>
                  <div class="empty-box">
                    <div class="empty-icon">≡</div>
                    <div class="empty-title">两版没有字段级差异</div>
                    <div class="empty-desc">没有字段级变化，可以直接发布。</div>
                  </div>
                </template>
              </el-table>
            </div>
            <div class="table-foot">
              <span v-if="report.summary?.truncated" class="dim">下游太多，只追了前 {{ fmtInt(report.summary?.probed) }} 个改动字段</span>
              <span v-else class="dim">最多追 20 个改动字段。</span>
              <span class="dim">新增 {{ fmtInt(report.summary?.added) }} · 删除 {{ fmtInt(report.summary?.removed) }} · 变更 {{ fmtInt(report.summary?.changed) }}</span>
            </div>
            <div class="card-sub mt16">受波及的下游字段</div>
            <div class="tag-line">
              <el-tag v-for="(d, i) in report.downstream || []" :key="`rd${i}`" size="small" effect="plain" type="warning" class="mr6" :title="`经 ${d.via}`">
                {{ d.field }}
              </el-tag>
              <span v-if="!(report.downstream || []).length" class="dim small">没有已知下游</span>
            </div>
          </template>
          <div v-else class="dim small">选好模型后点「查询」。</div>
        </div>
      </div>

      <div class="grid-2">
        <div class="card">
          <div class="card-head">
            <div class="card-title"><span class="dot" />影响面</div>
            <span class="dim small">改一个字段前先看它流向哪里</span>
          </div>
          <div class="card-body">
            <div class="flex gap12 items-center mb12">
              <el-input v-model="impactField" size="small" placeholder="字段名，如 amount" style="width: 220px" />
              <el-button size="small" :loading="impactLoading" @click="loadImpact">查询</el-button>
            </div>
            <ErrorAlert v-if="impactError" :error="impactError" class="mb12" />
            <template v-if="impact">
              <div class="kv-grid">
                <div><span class="dim">字段</span><b class="mono">{{ impact.field || '—' }}</b></div>
                <div><span class="dim">上游</span><b class="num">{{ (impact.upstream || []).length }}</b></div>
                <div><span class="dim">下游</span><b class="num">{{ (impact.downstream || []).length }}</b></div>
                <div><span class="dim">模型</span><b class="num">{{ (impact.models || []).length }}</b></div>
              </div>
              <el-alert
                v-if="impact.truncated"
                class="mb12 mt16"
                type="warning"
                :closable="false"
                show-icon
                :title="impactStopHint"
              />
              <div class="card-sub mt16">上游</div>
              <div class="tag-line">
                <el-tag v-for="(v, i) in impact.upstream || []" :key="`u${i}`" size="small" effect="plain" class="mr6">{{ v }}</el-tag>
                <span v-if="!(impact.upstream || []).length" class="dim small">无</span>
              </div>
              <div class="card-sub mt16">下游</div>
              <div class="tag-line">
                <el-tag v-for="(v, i) in impact.downstream || []" :key="`d${i}`" size="small" effect="plain" type="warning" class="mr6">
                  {{ v }}
                </el-tag>
                <span v-if="!(impact.downstream || []).length" class="dim small">无</span>
              </div>
              <div class="card-sub mt16">涉及模型 / 执行</div>
              <div class="tag-line">
                <el-tag v-for="(m, i) in impact.models || []" :key="`m${i}`" size="small" class="mr6">{{ idText(m) }}</el-tag>
                <el-tag v-for="(x, i) in impact.executions || []" :key="`e${i}`" size="small" type="info" class="mr6">{{ idText(x) }}</el-tag>
                <span v-if="!(impact.models || []).length && !(impact.executions || []).length" class="dim small">无</span>
              </div>
            </template>
            <div v-else class="dim small">输入字段名查询上游 / 下游。</div>
          </div>
        </div>

        <div class="card unknown-form-card">
          <div class="card-head">
            <div class="card-title"><span class="dot" />人工补录断点</div>
            <span class="dim small">补录会记入血缘记录</span>
          </div>
          <div class="card-body">
            <el-form label-width="80px" size="small">
              <el-form-item label="字段" required>
                <el-input v-model="unknownForm.field" placeholder="结果字段名" />
              </el-form-item>
              <el-form-item label="源" required>
                <el-select v-model="unknownForm.src" filterable allow-create default-first-option placeholder="源表.字段" style="width: 100%">
                  <el-option v-for="t in tables" :key="t" :value="t" :label="t" />
                </el-select>
              </el-form-item>
              <el-form-item label="经过节点">
                <el-input v-model="unknownSteps" placeholder="用逗号分隔，可留空" />
              </el-form-item>
              <el-form-item label="方式">
                <el-select v-model="unknownForm.kind" clearable placeholder="可留空" style="width: 100%">
                  <el-option value="direct" label="直接映射" />
                  <el-option value="lookup" label="查表关联" />
                </el-select>
              </el-form-item>
              <el-form-item label="说明">
                <el-input v-model="unknownNote" type="textarea" :rows="2" placeholder="为什么它是这样解析的" />
              </el-form-item>
            </el-form>
            <ErrorAlert v-if="unknownError" :error="unknownError" class="mb12">
              <template #hint>
                <span v-if="unknownError.err === 'lineage.fields_required'" class="hint-warn">列名和来源都要填。</span>
                <span v-else-if="unknownError.err === 'lineage.unknown_not_found'" class="hint-warn">
                  这条断点已被补录，刷新后再看。
                </span>
              </template>
            </ErrorAlert>
            <el-button
              size="small"
              type="primary"
              :disabled="!canWrite"
              :loading="unknownSaving"
              :title="canWrite ? '' : '仅超级用户可补录'"
              @click="submitUnknown"
            >
              提交补录
            </el-button>
          </div>
        </div>
      </div>
    </div>
  </div>
</template>

<script setup>
import { computed, onMounted, reactive, ref } from 'vue'
import { useRoute } from 'vue-router'
import { ElMessage } from 'element-plus'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import { api } from '@/api/client'
import { arrayOf, compactQuery, errInfo } from '@/utils/prod'
import { fmtInt } from '@/utils/format'
import { useSession } from '@/stores/session'

const route = useRoute()
const session = useSession()
const canWrite = computed(() => session.can('lineage', 'lineage.correct', 'maintenance'))

const KIND_TEXT = { direct: '直接映射', lookup: '查表关联', unknown: '解析断点' }

const models = ref([])
const tables = ref([])
const model = ref('')
const loading = ref(false)
const exporting = ref(false)
const error = ref(null)
const lineage = ref({})

const impactField = ref('')
const impactLoading = ref(false)
const impactError = ref(null)
const impact = ref(null)

// 变更影响报告：对比同一流程两版。from / to 留空 = 让服务端取「上一版 → 最新一版」。
const reportFrom = ref('')
const reportTo = ref('')
const reportLoading = ref(false)
const reportError = ref(null)
const report = ref(null)

// 版本下拉只从报告返回里取：没有报告就不猜有哪些版，避免拿别的流程的版本号去问。
const reportReleases = computed(() => (Array.isArray(report.value?.releases) ? report.value.releases : []))

// 三类变化摊平成一张表，删除在前（先看丢了什么），再来源变更，最后新增。
const reportRows = computed(() => {
  const out = []
  const changes = report.value?.changes || {}
  for (const item of changes.removed || []) out.push({ ...item, change: '删除' })
  for (const item of changes.changed || []) out.push({ ...item, change: '来源变更' })
  for (const item of changes.added || []) out.push({ ...item, change: '新增' })
  return out
})

const unknownSteps = ref('')
const unknownNote = ref('')
const unknownSaving = ref(false)
const unknownError = ref(null)
const unknownForm = reactive({ field: '', src: '', kind: '' })

const chainRows = computed(() => (Array.isArray(lineage.value.chain) ? lineage.value.chain : []))

function idText(v) {
  if (v == null) return '—'
  if (typeof v === 'string') return v
  return v.id || v.name || JSON.stringify(v)
}

// 后端 fields[].steps 是拼好的字符串（"s1 → s3"），旧版接口时期这里是数组。
// 两种都认，避免一个字段类型不一致把整张「字段来源」表渲染崩掉。
function stepsText(steps) {
  if (Array.isArray(steps)) return steps.filter(Boolean).join(' → ') || '—'
  if (typeof steps === 'string') return steps.trim() || '—'
  return '—'
}

async function loadRefs() {
  try {
    models.value = arrayOf(await api.get('/lineage/models'))
  } catch (e) {
    models.value = []
  }
  try {
    tables.value = arrayOf(await api.get('/lineage/tables'))
  } catch (e) {
    tables.value = []
  }
}

async function loadLineage() {
  loading.value = true
  error.value = null
  try {
    // 未选模型时不带 model：服务端按「主模型」规则挑一个，首屏才有东西可看。
    const query = model.value ? { model: model.value } : {}
    const data = await api.get('/lineage', { query })
    lineage.value = data
    if (!model.value && data?.model) model.value = data.model
  } catch (e) {
    error.value = errInfo(e)
    lineage.value = {}
  } finally {
    loading.value = false
  }
}

function onModelChange() {
  impact.value = null
  // 报告属于某个模型的某一版，换模型后旧报告必须清掉，否则会把上一个流程的差异当成这个流程的
  report.value = null
  reportError.value = null
  reportFrom.value = ''
  reportTo.value = ''
  loadLineage()
}

async function doExport() {
  exporting.value = true
  error.value = null
  try {
    const { blob, filename } = await api.download('/lineage/export', { query: { model: model.value } })
    const url = URL.createObjectURL(blob)
    const a = document.createElement('a')
    a.href = url
    a.download = filename || 'lineage.csv'
    document.body.appendChild(a)
    a.click()
    a.remove()
    URL.revokeObjectURL(url)
    ElMessage.success('导出已开始下载')
  } catch (e) {
    error.value = errInfo(e)
  } finally {
    exporting.value = false
  }
}

function pickField(field) {
  impactField.value = field || ''
  loadImpact()
}

async function loadReport() {
  reportError.value = null
  reportLoading.value = true
  try {
    // 只发有值的参数：空串在契约里等于「不过滤」，服务端自己取默认的两版
    const query = compactQuery({ model: model.value, from_release: reportFrom.value, to_release: reportTo.value })
    report.value = await api.get('/lineage/impact-report', { query })
  } catch (e) {
    reportError.value = errInfo(e)
    report.value = null
  } finally {
    reportLoading.value = false
  }
}

async function loadImpact() {
  const field = impactField.value.trim()
  impactError.value = null
  if (!field) {
    impactError.value = { message: '请先填写字段名', err: 'lineage.field_required', traceId: '' }
    return
  }
  impactLoading.value = true
  try {
    impact.value = await api.get('/lineage/impact', { query: { field } })
  } catch (e) {
    impactError.value = errInfo(e)
    impact.value = null
  } finally {
    impactLoading.value = false
  }
}

// 影响面没展开完时，把服务端的机器值翻成客户能读懂的话（机器值/字段名不许上屏）。
const impactStopHint = computed(() => {
  const data = impact.value
  if (!data || !data.truncated) return ''
  const layers = data.max_hops || 0
  const reason = data.stopped_reason || ''
  if (reason === 'hops_limit')
    return `只展开到第 ${layers} 层，请从中间节点继续查`
  if (reason === 'probe_budget')
    return '链路节点太多，只展开了一部分'
  if (reason === 'page_window')
    return `共 ${data.total || 0} 项，翻页继续看`
  return '结果没有全部展开'
})

function openUnknown(field) {
  unknownForm.field = typeof field === 'string' ? field : ''
  unknownForm.src = ''
  unknownForm.kind = ''
  unknownSteps.value = ''
  unknownNote.value = ''
  unknownError.value = null
  // 补录表单常驻在页面右下卡，这里把它滚进视野
  setTimeout(() => {
    document.querySelector('.unknown-form-card')?.scrollIntoView?.({ behavior: 'smooth', block: 'center' })
  }, 0)
}

async function submitUnknown() {
  unknownSaving.value = true
  unknownError.value = null
  try {
    const body = {
      field: unknownForm.field.trim(),
      // 契约：note 固定以「人工补录：」开头，由客户端统一加前缀
      note: `人工补录：${unknownNote.value.trim()}`,
    }
    // 带上模型：不带上，服务端只能猜是哪个模型的哪一版，可能补到别的 release 上
    if (model.value) body.model = model.value
    if (unknownForm.src.trim()) body.src = unknownForm.src.trim()
    if (unknownSteps.value.trim())
      body.steps = unknownSteps.value
        .split(/[,，]|→|->/)
        .map((s) => s.trim())
        .filter(Boolean)
    if (unknownForm.kind) body.kind = unknownForm.kind
    await api.action('/lineage/unknown', body)
    ElMessage.success('补录已提交')
    loadLineage()
  } catch (e) {
    unknownError.value = errInfo(e)
  } finally {
    unknownSaving.value = false
  }
}

onMounted(async () => {
  await loadRefs()
  const q = typeof route.query.model === 'string' ? route.query.model : ''
  if (q) model.value = q
  // 首屏直接画主模型的血缘：不带 model 让服务端挑，返回后再把下拉对齐到它
  await loadLineage()
})
</script>

<style scoped>
.small { font-size: 12px; }
.mb12 { margin-bottom: 12px; }
.mb16 { margin-bottom: 16px; }
.mt16 { margin-top: 16px; }
.ml8 { margin-left: 8px; }
.mr6 { margin-right: 6px; }
.wrap { flex-wrap: wrap; }
.w-full { width: 100%; }
.layout-stack { display: block; }
.filters { flex-wrap: wrap; }
.filters .model-sel { width: 320px; }
.sec-label { font-size: 12px; color: var(--dfc-text-3); }

.graph-box {
  height: 420px;
  padding: 16px;
  overflow: auto;
  background: var(--dfc-surface-2);
}
.flow {
  display: flex;
  align-items: center;
  gap: 8px;
  width: max-content;
  min-width: 100%;
}
.flow-box {
  flex: 0 0 196px;
  width: 196px;
  padding: 10px 12px;
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius-sm);
  background: var(--dfc-surface);
  box-shadow: var(--dfc-shadow-1);
}
.flow-step { color: var(--dfc-primary); }
.flow-name {
  margin: 2px 0 4px;
  font-size: 13px;
  font-weight: 500;
  color: var(--dfc-text);
  overflow-wrap: anywhere;
}
.flow-arrow { flex: 0 0 auto; color: var(--dfc-text-3); font-size: 16px; }
.graph-empty { height: 420px; }
.maps { display: flex; flex-direction: column; gap: 2px; }
.map-line { font-size: 12px; }
.arrow { margin: 0 6px; color: var(--dfc-text-3); }
.dst { color: var(--dfc-primary); }
.unknown-list { display: flex; flex-direction: column; gap: 8px; }
.unknown-item {
  display: flex;
  flex-direction: column;
  gap: 4px;
  padding: 8px 10px;
  border: 1px solid var(--dfc-line);
  border-radius: var(--dfc-radius-sm);
}
.unknown-item .el-button { align-self: flex-start; }
.u-field { font-weight: 600; font-size: 13px; }
.kv-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(140px, 1fr));
  gap: 8px 14px;
  font-size: 13px;
}
.kv-grid > div { display: flex; gap: 8px; align-items: baseline; }
.hint-warn { display: block; margin-top: 6px; font-size: 12px; color: #b45309; }
</style>
