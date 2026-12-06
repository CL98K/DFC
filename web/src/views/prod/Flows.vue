<!--
  运行编排 · 流程列表

  契约：docs/design/接口契约.md §9.4、§9.9.2
  · GET /flows?workspace_id=&category_id= → 数组，每项含 id,name,status,release,cron,owner,updated_at,
    workspace_id / category_id / revision（revision 即 POST /assets/move 的 expected_revision）。
  · 归属模型：业务空间 → 业务分类（单层）→ 流程；没有文件夹/目录树，也没有空间根兜底。
  · 归位用 POST /assets/move（kind:'flow'，target_category_id 必填，另带 expected_permission_revision）。
  · 发布/运行/下线/调度等写操作在 FlowDetail.vue；本页无 v-html。
-->
<template>
  <div class="page">
    <div class="page-head">
      <div class="page-heading">
        <div class="page-title">流程编排</div>
        <p class="page-desc">把模型、资源与算子编排成可发布的流程；流程按业务分类归置。</p>
      </div>
      <div class="page-actions">
        <el-button size="small" :loading="loading" @click="load">刷新</el-button>
      </div>
    </div>

    <div class="layout-2">
      <aside class="layout-side">
        <WorkspacePicker
          :model-value="workspaceId"
          :workspaces="workspaces"
          @update:model-value="selectWorkspace"
          @refresh="reloadWorkspaces"
        />
        <ErrorAlert v-if="wsError" :error="wsError" retryable class="mt8" @retry="reloadWorkspaces" />
        <CategoryFilter
          ref="filterRef"
          v-model="categoryId"
          :workspace-id="workspaceId"
          @update:categories="onCategories"
        />
      </aside>

      <div class="layout-main">
        <ErrorAlert v-if="error" :error="error" retryable class="mb12" @retry="load" />

        <div class="card">
          <div class="card-head">
            <div class="card-title"><span class="dot"></span>流程清单</div>
            <span class="dim small">共 <b class="num">{{ filtered.length }}</b> 个</span>
          </div>
          <div class="filters">
            <el-input v-model="keyword" size="small" class="text" placeholder="按名称或 ID 过滤" clearable />
            <span class="grow"></span>
            <span class="dim small">切换空间或业务分类可缩小范围</span>
          </div>
          <div class="card-body flush">
            <div class="table-scroll">
              <el-table class="dfc-list-table" v-loading="loading" :data="filtered" size="small">
                <el-table-column label="流程" min-width="160">
                  <template #default="{ row }">
                    <router-link
                      :to="`/flows/${encodeURIComponent(row.id)}`"
                      class="link name-line"
                      :title="row.name || row.id"
                    >{{ row.name || row.id }}</router-link>
                    <div class="cell-sub mono">{{ row.id }}</div>
                  </template>
                </el-table-column>
                <el-table-column label="业务分类" width="120">
                  <template #default="{ row }">
                    <span class="small" :class="{ dim: !row.category_id }">{{ categoryText(row) }}</span>
                  </template>
                </el-table-column>
                <el-table-column label="状态" width="100">
                  <template #default="{ row }">
                    <el-tag size="small" :type="statusType(row.status)">{{ statusText(row.status) }}</el-tag>
                  </template>
                </el-table-column>
                <el-table-column label="发布 / 定时" width="120">
                  <template #default="{ row }">
                    <span class="mono small">{{ row.release || '—' }}</span>
                    <div class="cell-sub">
                      <span v-if="row.cron" class="mono">{{ row.cron }}</span>
                      <span v-else>定时未启用</span>
                    </div>
                  </template>
                </el-table-column>
                <el-table-column label="负责人" width="90">
                  <template #default="{ row }">{{ row.owner || '—' }}</template>
                </el-table-column>
                <el-table-column label="更新时间" width="160">
                  <template #default="{ row }"><span class="mono small">{{ fullTime(row.updated_at) }}</span></template>
                </el-table-column>
                <el-table-column label="操作" align="left" width="96" fixed="right" class-name="col-ops">
                  <template #default="{ row }">
                    <div class="row-actions">
                      <el-button type="primary" link size="small" @click="$router.push(`/flows/${encodeURIComponent(row.id)}`)">打开</el-button>
                      <el-button type="primary" link size="small" :disabled="!workspaceId || !categories.length" @click="openMove(row)">
                        移动
                      </el-button>
                    </div>
                  </template>
                </el-table-column>
                <template #empty>
                  <div class="empty-box">
                    <div class="empty-icon"><el-icon><Files /></el-icon></div>
                    <div class="empty-title">这里还没有流程</div>
                    <div class="empty-desc">
                      换个业务分类看看，或者到「新建流程」里编排一个；流程只能建在具体业务分类下。
                    </div>
                  </div>
                </template>
              </el-table>
            </div>
          </div>
        </div>
      </div>
    </div>

    <!-- 资产归位：POST /assets/move（目标业务分类必填） -->
    <el-dialog v-model="moveVisible" title="移动到业务分类" width="460px">
      <div class="dim small mb12">
        目标空间：{{ workspace?.name || '（未选择）' }} · 流程：{{ movingRow?.name || movingRow?.id || '—' }}
        <span class="mono">（当前分类 {{ categoryText(movingRow) }}）</span>
      </div>
      <el-select v-model="moveTarget" placeholder="选择目标业务分类" style="width: 100%">
        <el-option v-for="cat in categories" :key="cat.id" :label="cat.name" :value="cat.id">
          <span>{{ cat.name }}</span>
          <span v-if="cat.shared" class="dim small">（共享）</span>
        </el-option>
      </el-select>
      <div class="dim small mt8">
        只能移到同一个空间里的其他业务分类；资产 ID、版本与已有引用都不会变。
      </div>
      <template #footer>
        <el-button size="small" @click="moveVisible = false">取消</el-button>
        <el-button size="small" type="primary" :disabled="!moveTarget" :loading="moveSaving" @click="confirmMove">
          确认移动
        </el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup>
import { computed, onMounted, ref, watch } from 'vue'
import { ElMessage } from 'element-plus'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import WorkspacePicker from '@/components/prod/WorkspacePicker.vue'
import CategoryFilter from '@/components/prod/CategoryFilter.vue'
import { api } from '@/api/client'
import { getPermissions } from '@/api/permissions'
import { arrayOf, compactQuery, errInfo } from '@/utils/prod'
import { useWorkspaceScope } from '@/composables/useWorkspaceScope'
import { fullTime, statusText, statusType } from '@/utils/format'

const loading = ref(false)
const error = ref(null)
const flows = ref([])
const keyword = ref('')

/**
 * 空间作用域：切换器 + 业务分类（单层）。
 *  · categoryId '' = 全部分类（不传 category_id）；'<id>' = 该业务分类。
 *  · categories 是分类面板给出的列表，用来把列表里的 category_id 显示成名称。
 */
const { workspaces, workspaceId, workspace, error: wsError, selectWorkspace, reload: reloadWorkspaces } =
  useWorkspaceScope({ direction: 'flow' })
const categoryId = ref('')
const categories = ref([])
const filterRef = ref(null)

/** POST /assets/move 的 kind：流程 */
const MOVE_KIND = 'flow'

const moveVisible = ref(false)
const moveSaving = ref(false)
const movingRow = ref(null)
const moveTarget = ref('')

const filtered = computed(() => {
  const k = keyword.value.trim().toLowerCase()
  if (!k) return flows.value
  return flows.value.filter(
    (f) => String(f.name || '').toLowerCase().includes(k) || String(f.id || '').toLowerCase().includes(k),
  )
})

/** 请求序号：切空间/切分类时并发请求可能乱序返回，只认最后一次 */
let loadSeq = 0

async function load() {
  const seq = ++loadSeq
  loading.value = true
  error.value = null
  const q = compactQuery({
    workspace_id: workspaceId.value || undefined,
    category_id: categoryId.value || undefined,
  })
  try {
    const data = await api.get('/flows', { query: q })
    if (seq !== loadSeq) return
    flows.value = arrayOf(data)
  } catch (e) {
    if (seq !== loadSeq) return
    error.value = errInfo(e)
    flows.value = []
  } finally {
    if (seq === loadSeq) loading.value = false
  }
}

function onCategories(list) {
  categories.value = Array.isArray(list) ? list : []
}

/** 分类 id → 显示文案：反查得到名称就用名称，否则用 id 前缀 8 位（不编造） */
function categoryText(row) {
  const cid = row && row.category_id
  if (!cid) return '未分类'
  const hit = categories.value.find((one) => one.id === cid)
  return hit ? hit.name : String(cid).slice(0, 8)
}

// —— 移动到业务分类（POST /assets/move）
function openMove(row) {
  movingRow.value = row
  moveTarget.value = ''
  moveVisible.value = true
}

/** 全局限权版本：/assets/move 属于安全变更，必须带 expected_permission_revision */
async function permRevision() {
  try {
    const data = await getPermissions()
    return typeof data?.revision === 'number' ? data.revision : null
  } catch (e) {
    return null
  }
}

async function confirmMove() {
  const row = movingRow.value
  if (!row || !workspaceId.value || !moveTarget.value) return
  const expected = await permRevision()
  if (expected == null) {
    ElMessage.warning('权限版本未取到，请刷新页面后重试')
    return
  }
  moveSaving.value = true
  try {
    const res = await api.action('/assets/move', {
      workspace_id: workspaceId.value,
      target_category_id: moveTarget.value,
      assets: [{ kind: MOVE_KIND, id: row.id, expected_revision: row.revision }],
      expected_permission_revision: expected,
    })
    const moved = Array.isArray(res?.moved) ? res.moved.length : 1
    ElMessage.success(`已移动 ${moved} 个流程`)
    moveVisible.value = false
    await load()
    if (filterRef.value) filterRef.value.reload()
  } catch (e) {
    if (e && e.err === 'permission.version_conflict') ElMessage.warning('权限已被他人修改，请刷新')
    else if (e && e.err === 'asset.direction_mismatch') ElMessage.warning('目标和资产的方向不一致，只能在同一空间的分类之间移动')
    else if (e && e.err === 'category.not_found') ElMessage.warning('目标业务分类已不存在，请刷新后重新选择')
    else ElMessage.error((e && e.message) || '移动流程失败，请稍后重试')
  } finally {
    moveSaving.value = false
  }
}

/** 切空间 / 切分类：丢弃弹出的移动对话框，再按新作用域重载 */
function resetScopeState() {
  moveVisible.value = false
  movingRow.value = null
}

watch([workspaceId, categoryId], () => {
  resetScopeState()
  load()
})

onMounted(load)
</script>

<style scoped>
.small { font-size: 12px; }
.link { color: var(--dfc-primary); text-decoration: none; }
.link:hover { text-decoration: underline; }
.name-line {
  display: block;
  max-width: 100%;
  overflow: hidden;
  white-space: nowrap;
  text-overflow: ellipsis;
  font-size: 13px;
  font-weight: 600;
}
.layout-2 {
  display: grid;
  grid-template-columns: 260px minmax(0, 1fr);
  gap: 16px;
  align-items: start;
}
.layout-side {
  position: sticky;
  top: 12px;
  display: flex;
  flex-direction: column;
  gap: 12px;
}
.layout-main { min-width: 0; }
@media (max-width: 1180px) {
  .layout-2 { grid-template-columns: 1fr; }
  .layout-side { position: static; }
}
</style>
