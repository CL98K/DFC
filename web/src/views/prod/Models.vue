<!--
  数据资产 · 融合模型列表

  契约：docs/design/接口契约.md §9.3
  · GET /models?workspace_id=&category_id= → 数组，每项 7 键 id,name,version,status,owner,updated_at,desc（不含 nodes/edges）；
    §9.9.2 起每项新增 workspace_id / category_id / revision（revision 即 POST /assets/move 的 expected_revision）。
  · 详情/画布、版本历史、发布、单节点试算在 ModelDetail.vue（GET /models/{id}）
  · 无 v-html；message 文本插值。

  归属模型：业务空间 → 业务分类（单层，空间内自建）→ 模型；没有文件夹/目录树。
    · 本页不提供建/改名/删分类入口；分类只在业务空间里创建，这里只用来筛选。
    · category_id：不传 = 全部分类 / <id> = 该业务分类。
    · 资产归位用 POST /assets/move（kind:'model'，target_category_id 必填）。
-->
<template>
  <div class="page">
    <div class="page-head">
      <div class="page-heading">
        <div class="page-title">融合模型</div>
        <p class="page-desc">用节点搭建数据融合模型，发布后上线。</p>
      </div>
      <div class="page-actions">
        <!-- 契约 §9.11：POST /models（M-W，幂等）→ 201 模型头，draft_revision=1 -->
        <el-button size="small" :loading="loading" @click="load">刷新</el-button>
        <el-tooltip
          :disabled="!workspaceArchived"
          content="当前业务空间已归档，只能查看，不能新建模型"
          placement="bottom"
        >
          <span style="display: inline-block">
            <el-button size="small" type="primary" :disabled="!canCreate || workspaceArchived" @click="openCreate">
              新建模型
            </el-button>
          </span>
        </el-tooltip>
      </div>
    </div>

    <el-alert
      v-if="!canCreate"
      class="mb12"
      type="info"
      :closable="false"
      show-icon
      title="你没有新建或编辑模型的权限，请联系空间管理员。"
    />

    <el-alert
      v-if="workspaceArchived"
      class="mb12"
      type="warning"
      :closable="false"
      show-icon
      :title="`当前业务空间「${workspace?.name || workspaceId}」已归档，只能查看，不能新建或修改模型。`"
    />

    <!-- 概览：随筛选里的业务空间/业务分类与清单条件联动，先看总量与上线情况再看明细；
         图标与 Alerts/Executions/Overview 一致：右上角描线图标 + 语义色，不带底色块 -->
    <div class="stat-grid cols-4">
      <div class="stat">
        <div class="stat-icon"><el-icon><Share /></el-icon></div>
        <div class="stat-label">当前范围模型</div>
        <div class="stat-value">{{ fmtInt(stats.total) }}<span class="unit">个</span></div>
        <div class="stat-foot">{{ scopeLabel }}</div>
      </div>
      <div class="stat">
        <div class="stat-icon ok"><el-icon><CircleCheck /></el-icon></div>
        <div class="stat-label">已上线</div>
        <div class="stat-value ok">{{ fmtInt(stats.online) }}<span class="unit">个</span></div>
        <div class="stat-foot">{{ stats.online ? '有线上版本，可被流程引用' : '还没有模型上线' }}</div>
      </div>
      <div class="stat">
        <div class="stat-icon"><el-icon><EditPen /></el-icon></div>
        <div class="stat-label">草稿</div>
        <div class="stat-value">{{ fmtInt(stats.draft) }}<span class="unit">个</span></div>
        <div class="stat-foot">{{ stats.draft ? '只在编辑者之间可见，尚未对外提供' : '没有待发布的草稿' }}</div>
      </div>
      <!-- 第四块用真实字段 promoted_at（上线指针时间）算「近 7 天上线」，比上次保存日期更有信息量 -->
      <div class="stat">
        <div class="stat-icon" :class="{ ok: stats.recentPromoted > 0 }"><el-icon><Promotion /></el-icon></div>
        <div class="stat-label">近 7 天上线</div>
        <div class="stat-value" :class="{ ok: stats.recentPromoted > 0 }">
          {{ fmtInt(stats.recentPromoted) }}<span class="unit">个</span>
        </div>
        <div class="stat-foot">
          {{ stats.latestPromoted === '—' ? '本范围内还没有模型上线' : `最近一次 ${stats.latestPromoted}` }}
        </div>
      </div>
    </div>

    <!-- 业务空间与业务分类都放在清单的筛选行里：分类只能在业务空间里创建，本页只用来筛选 -->
    <div class="layout-stack">
      <ErrorAlert v-if="error" :error="error" retryable class="mb12" @retry="load" />
      <ErrorAlert v-if="wsError" :error="wsError" retryable class="mb12" @retry="reloadWorkspaces" />

      <div class="card">
        <div class="card-head">
          <div class="card-title"><span class="dot"></span>模型清单</div>
          <span class="dim small">
            共 {{ fmtInt(filtered.length) }} 个<span v-if="hasFilters">（全部 {{ fmtInt(models.length) }} 个）</span>
          </span>
        </div>

        <div class="filters">
          <el-select
            v-model="workspacePick"
            class="sel ws-sel"
            placeholder="选择业务空间"
            size="small"
            :title="workspace ? `业务空间：${workspace.name}` : '选择要查看的业务空间'"
          >
            <el-option v-for="w in workspaces" :key="w.id" :label="w.name" :value="w.id" />
          </el-select>
          <el-select
            v-model="categoryPick"
            class="sel fol-sel"
            :loading="categoriesLoading"
            filterable
            clearable
            size="small"
            placeholder="全部业务分类"
            title="业务分类在业务空间里创建；这里只用来筛选这一页的模型"
          >
            <el-option v-for="c in categoryOptions" :key="c.id" :label="c.name" :value="c.id">
              <span>{{ c.name }}</span>
              <span v-if="c.shared" class="dim small">（共享）</span>
            </el-option>
          </el-select>
          <el-select v-model="filters.status" class="sel" placeholder="全部状态" clearable size="small">
            <el-option v-for="o in STATUS_OPTIONS" :key="o.value" :label="o.label" :value="o.value" />
          </el-select>
          <el-input
            v-model="filters.q"
            class="text"
            placeholder="按名称、标识或负责人搜索"
            clearable
            size="small"
          />
          <el-button v-if="hasFilters" size="small" @click="clearFilters">清除筛选</el-button>
          <span class="grow"></span>
          <span class="dim small nowrap">{{ workspace ? workspace.name : '未选择业务空间' }}</span>
          <span v-if="categoriesError" class="small warn-text">业务分类没能加载，可点「刷新」重试</span>
        </div>

        <div class="card-body flush">
          <div class="table-scroll">
            <!-- 列宽规则与 Datasources.vue 连接清单、Operators.vue 算子清单共用 styles/list-table.css：
                 名称列 min-width 吃剩余空间（宽屏拉伸），短枚举/时间列固定 width，操作列 fixed 常驻；
                 窄屏整表横向滚动，不挤压列、不裁按钮 -->
            <el-table
              v-loading="loading"
              :data="filtered"
              row-key="id"
              size="small"
              class="dfc-list-table"
              @row-click="rowOpenDetail"
            >
              <el-table-column label="模型" min-width="240">
                <template #default="{ row }">
                  <div class="cell-main ellipsis" :title="row.name || row.id">
                    <router-link :to="`/models/${encodeURIComponent(row.id)}`" class="link">
                      {{ row.name || row.id }}
                    </router-link>
                  </div>
                  <div class="cell-sub mono ellipsis" :title="row.id">{{ row.id }}</div>
                </template>
              </el-table-column>
              <el-table-column label="模型说明" min-width="180" show-overflow-tooltip>
                <template #default="{ row }">
                  <span class="small" :class="{ dim: !(row.desc || row.descr) }">{{ row.desc || row.descr || '—' }}</span>
                </template>
              </el-table-column>
              <el-table-column label="业务分类" width="112" show-overflow-tooltip>
                <template #default="{ row }">
                  <span class="small ellipsis" :class="{ dim: !row.category_id }">{{ categoryText(row) }}</span>
                </template>
              </el-table-column>
              <!-- 线上版本 = 唯一线上指针 current_version；row.version 只是最近一次构建的版本号 -->
              <el-table-column label="线上版本" width="104">
                <template #default="{ row }">
                  <span
                    v-if="row.current_version"
                    class="mono small nowrap"
                    :title="row.promoted_at ? `上线时间 ${row.promoted_at}` : '已上线'"
                  >{{ row.current_version }}</span>
                  <span v-else class="dim small nowrap">未上线</span>
                </template>
              </el-table-column>
              <el-table-column label="状态" width="92">
                <template #default="{ row }">
                  <span class="pill" :class="statusType(row.status) === 'success' ? 'ok' : 'info'">
                    {{ statusText(row.status) }}
                  </span>
                </template>
              </el-table-column>
              <el-table-column label="负责人" width="96" show-overflow-tooltip>
                <template #default="{ row }">{{ row.owner || '—' }}</template>
              </el-table-column>
              <el-table-column label="更新时间" width="170">
                <template #default="{ row }">
                  <span class="mono small nowrap">{{ fullTime(row.updated_at) }}</span>
                </template>
              </el-table-column>
              <el-table-column label="操作" width="132" align="right" fixed="right">
                <template #default="{ row }">
                  <div class="row-actions" @click.stop>
                    <el-button
                      link
                      size="small"
                      @click="$router.push(`/models/${encodeURIComponent(row.id)}`)"
                    >详情</el-button>
                    <el-dropdown trigger="click" @command="(command) => onRowCommand(command, row)">
                      <el-button link size="small">更多</el-button>
                      <template #dropdown>
                        <el-dropdown-menu>
                          <el-dropdown-item v-if="canEdit" command="edit">编辑</el-dropdown-item>
                          <el-dropdown-item command="move" :disabled="!workspaceId || !categoryOptions.length">移动</el-dropdown-item>
                          <el-dropdown-item v-if="canDelete" command="delete" class="is-danger">删除</el-dropdown-item>
                        </el-dropdown-menu>
                      </template>
                    </el-dropdown>
                  </div>
                </template>
              </el-table-column>
              <template #empty>
                <div class="empty-box table-empty">
                  <div class="empty-icon">◈</div>
                  <div class="empty-title">
                    {{ hasFilters ? '没有符合筛选条件的模型' : '这个业务空间下还没有模型' }}
                  </div>
                  <div class="empty-desc">
                    {{ hasFilters
                      ? '放宽筛选条件试试。'
                      : '点「新建模型」开始搭建。' }}
                  </div>
                  <div class="empty-actions">
                    <el-button v-if="hasFilters" size="small" @click="clearFilters">清除筛选</el-button>
                    <el-button
                      v-else
                      size="small"
                      type="primary"
                      :disabled="!canCreate || !workspaceId || workspaceArchived"
                      @click="openCreate"
                    >新建模型</el-button>
                  </div>
                </div>
              </template>
            </el-table>
          </div>
        </div>
      </div>
    </div>
    <!-- /layout-stack -->

    <!-- §9.9.2 资产归位：POST /assets/move（目标业务分类必填） -->
    <el-dialog v-model="moveVisible" title="移动到业务分类" width="460px">
      <div class="dim small mb12">
        目标空间：{{ workspace?.name || '（未选择）' }} · 资产：{{ movingRow?.name || movingRow?.id || '—' }}
        <span class="mono">（当前分类 {{ categoryText(movingRow) }}）</span>
      </div>
      <el-select v-model="moveTarget" placeholder="选择目标业务分类" style="width: 100%">
        <el-option v-for="c in categoryOptions" :key="c.id" :label="c.name" :value="c.id">
          <span>{{ c.name }}</span>
          <span v-if="c.shared" class="dim small">（共享）</span>
        </el-option>
      </el-select>
      <div class="dim small mt8">
        只能移到同一个空间里的其他业务分类；模型仍被引用时移动会被拒绝。
      </div>
      <template #footer>
        <el-button size="small" @click="moveVisible = false">取消</el-button>
        <el-button size="small" type="primary" :disabled="!moveTarget" :loading="moveSaving" @click="confirmMove">
          确认移动
        </el-button>
      </template>
    </el-dialog>

    <!-- 编辑模型元信息：PUT /models/{id}，带 expected_draft_revision 做乐观锁 -->
    <el-dialog v-model="editVisible" title="编辑模型" width="480px">
      <el-form label-position="top">
        <el-form-item label="模型名称" required>
          <el-input v-model="editForm.name" maxlength="64" show-word-limit placeholder="例如 农田碳汇核算" />
        </el-form-item>
        <el-form-item label="模型说明">
          <el-input
            v-model="editForm.desc"
            type="textarea"
            :rows="3"
            maxlength="200"
            show-word-limit
            placeholder="这个模型解决什么问题、口径是什么"
          />
        </el-form-item>
      </el-form>
      <div class="dim small">保存会生成新的草稿版本；线上版本不受影响。</div>
      <template #footer>
        <el-button size="small" @click="editVisible = false">取消</el-button>
        <el-button size="small" type="primary" :disabled="!editForm.name.trim()" :loading="editSaving" @click="confirmEdit">
          保存
        </el-button>
      </template>
    </el-dialog>

    <!-- 契约 §9.11：POST /models（M-W，幂等）建空模型；业务空间与业务分类在这里显式必选，不跟随筛选行 -->
    <el-dialog v-model="createVisible" title="新建模型" width="560px">
      <el-form :model="createForm" label-position="top" size="small">
        <div class="form-row">
          <el-form-item label="业务空间" required class="form-col">
            <el-select
              v-model="createWorkspacePick"
              placeholder="选择业务空间"
              style="width: 100%"
              :loading="wsLoading"
            >
              <el-option v-for="w in workspaces" :key="w.id" :label="w.name" :value="w.id" />
            </el-select>
          </el-form-item>
          <el-form-item label="业务分类" required class="form-col">
            <el-select
              v-model="createCategoryId"
              :loading="createCategoriesLoading"
              :disabled="!createWorkspaceId"
              filterable
              placeholder="选择业务分类"
              style="width: 100%"
            >
              <el-option v-for="c in createCategories" :key="c.id" :label="c.name" :value="c.id">
                <span>{{ c.name }}</span>
                <span v-if="c.shared" class="dim small">（共享）</span>
              </el-option>
            </el-select>
            <div v-if="createCategoriesError" class="hint-warn">业务分类加载失败，请重新选择业务空间。</div>
          </el-form-item>
        </div>
        <el-form-item label="模型名称" required>
          <el-input
            v-model="createForm.name"
            maxlength="60"
            show-word-limit
            placeholder="例如：订单清洗融合"
            @keyup.enter="confirmCreate"
          />
        </el-form-item>
        <el-form-item label="模型描述">
          <el-input
            v-model="createForm.desc"
            type="textarea"
            :rows="3"
            maxlength="200"
            show-word-limit
            placeholder="选填：这个模型解决什么问题"
          />
        </el-form-item>
      </el-form>
      <div class="dim small mt8">
        新建后进详情页加节点、连线，再保存。
      </div>
      <ErrorAlert v-if="createError" :error="createError" :title="createErrorTitle" class="mt12">
        <template #hint>
          <span v-if="createError.err === 'model.name_taken'" class="hint-warn">
            该空间已有同名模型，请换个名称。
          </span>
          <span v-else-if="!String(createError.err || '').startsWith('local.')" class="hint-warn">
            创建失败，请刷新重试或联系管理员。
          </span>
        </template>
      </ErrorAlert>
      <template #footer>
        <el-button size="small" @click="createVisible = false">取消</el-button>
        <el-button size="small" type="primary" :loading="createSaving" @click="confirmCreate">创建</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup>
import { computed, onMounted, reactive, ref, watch } from 'vue'
import { ElMessage, ElMessageBox } from 'element-plus'
import { useRouter } from 'vue-router'
import ErrorAlert from '@/components/prod/ErrorAlert.vue'
import { api } from '@/api/client'
import { createModel } from '@/api/models'
import { getPermissions } from '@/api/permissions'
import { arrayOf, compactQuery, errInfo, pageOf } from '@/utils/prod'
import { useWorkspaceScope } from '@/composables/useWorkspaceScope'
import { useSession } from '@/stores/session'
import { fmtInt, fullTime, parseTs, statusText, statusType } from '@/utils/format'

/** 契约 §9.11：POST /models 需要「融合模型 · 新建 / 编辑草稿」的维护权限 */
const session = useSession()
const router = useRouter()
const canCreate = computed(() => session.can('model.draft.write', 'maintenance'))
const loading = ref(false)
const error = ref(null)
const models = ref([])

/**
 * 空间作用域：业务空间与业务分类都在清单筛选行里选择（分类只能在业务空间里创建，本页只用来筛选）
 *  · categoryId：'' = 全部分类（不传 category_id）；'<id>' = 指定业务分类。
 *  · categoryOptions 是扁平分类列表（单层，没有父级），同时用来把 category_id 显示成名称。
 */
const { workspaces, workspaceId, workspace, loading: wsLoading, error: wsError, selectWorkspace, reload: reloadWorkspaces } =
  useWorkspaceScope({ direction: 'model' })
const categoryId = ref('')
/** 归档空间只读：默认空间已改为首个 active，用户仍可手动切到归档空间查看 */
const workspaceArchived = computed(() => workspace.value?.status === 'archived')

/** 分类清单：一次取回全量（单层），兼作 category_id → 名称的反查表 */
const categoryOptions = ref([])
const categoriesLoading = ref(false)
const categoriesError = ref(null)

const workspacePick = computed({
  get: () => workspaceId.value,
  set: (value) => {
    if (value && value !== workspaceId.value) selectWorkspace(value)
  },
})

const categoryPick = computed({
  get: () => categoryId.value || undefined,
  set: (value) => {
    categoryId.value = value ? String(value) : ''
  },
})

/** 取这个业务空间的业务分类（单层、全量，不分页） */
async function loadCategories() {
  categoryOptions.value = []
  categoriesError.value = null
  if (!workspaceId.value) return
  categoriesLoading.value = true
  try {
    const data = await api.get(`/workspaces/${encodeURIComponent(workspaceId.value)}/categories`, {
      query: { page: 1, size: 200 },
    })
    categoryOptions.value = pageOf(data, 200).items.filter((it) => it && it.id)
  } catch (e) {
    categoriesError.value = errInfo(e)
  } finally {
    categoriesLoading.value = false
  }
}

/** POST /assets/move 的 kind：模型 */
const MOVE_KIND = 'model'

const moveVisible = ref(false)
const moveSaving = ref(false)
const movingRow = ref(null)
const moveTarget = ref('')

/** 编辑模型元信息（PUT /models/{id}：name/desc 直接落在模型头） */
const editVisible = ref(false)
const editSaving = ref(false)
const editingRow = ref(null)
const editForm = reactive({ name: '', desc: '' })

/** 编辑 = 写草稿（model.draft.write）；删除 = 空间动作 model.delete */
const canEdit = computed(() => session.can('model.draft.write', 'maintenance'))
const canDelete = computed(() => session.can('model.delete', 'maintenance'))

/** 新建模型（契约 §9.11 POST /models）：只建模型头 + 空画布，建成后就地刷新列表 */
const createVisible = ref(false)
const createSaving = ref(false)
const createError = ref(null)
/** 本地校验未通过（缺空间/分类/名称）与后端失败用不同小标题 */
const createErrorTitle = computed(() =>
  String(createError.value?.err || '').startsWith('local.') ? '还需要填这些' : '创建失败'
)
const createForm = ref({ name: '', desc: '' })

/**
 * 新建对话框自己的作用域：与清单筛选行解耦（筛选行只决定「看哪些」，这里决定「建到哪」）。
 *  · createCategoryId：'' = 还没选（不允许提交）；'<id>' = 所选空间里的某个业务分类。
 */
const createWorkspaceId = ref('')
const createCategoryId = ref('')
const createCategories = ref([])
const createCategoriesLoading = ref(false)
const createCategoriesError = ref(null)

const createWorkspacePick = computed({
  get: () => createWorkspaceId.value,
  set: (value) => {
    if (value === createWorkspaceId.value) return
    createWorkspaceId.value = value || ''
    // 换空间后原分类不属于新空间，必须重选
    createCategoryId.value = ''
    loadCreateCategories()
  },
})

/** 取指定空间的业务分类，供新建对话框选择（单层、全量） */
async function loadCreateCategories() {
  createCategories.value = []
  createCategoriesError.value = null
  if (!createWorkspaceId.value) return
  createCategoriesLoading.value = true
  try {
    const data = await api.get(`/workspaces/${encodeURIComponent(createWorkspaceId.value)}/categories`, {
      query: { page: 1, size: 200 },
    })
    createCategories.value = pageOf(data, 200).items.filter((it) => it && it.id)
  } catch (e) {
    createCategoriesError.value = errInfo(e)
  } finally {
    createCategoriesLoading.value = false
  }
}

function openCreate() {
  createError.value = null
  createForm.value = { name: '', desc: '' }
  // 默认沿用清单当前选中的空间；业务分类不预填，必须显式选（没有默认分类）
  createWorkspaceId.value = workspaceId.value || ''
  createCategoryId.value = ''
  loadCreateCategories()
  createVisible.value = true
}

async function confirmCreate() {
  if (createSaving.value) return
  const name = String(createForm.value.name || '').trim()
  if (!createWorkspaceId.value) {
    createError.value = { err: 'local.no_workspace', message: '请先选择业务空间。' }
    return
  }
  if (!createCategoryId.value) {
    createError.value = {
      err: 'local.no_category',
      message: '请选择业务分类；这个空间还没有分类时，先到「工作空间 → 业务分类」建一个。',
    }
    return
  }
  if (!name) {
    createError.value = { err: 'local.empty_name', message: '模型名称不能为空。' }
    return
  }
  createSaving.value = true
  createError.value = null
  try {
    const body = {
      workspace_id: createWorkspaceId.value,
      name,
      desc: String(createForm.value.desc || '').trim() || undefined,
      nodes: [],
      edges: [],
    }
    // 契约 §9.9.2：category_id 必填，没有「空间根」兜底
    body.category_id = createCategoryId.value
    const created = await createModel(body)
    ElMessage.success(`已创建模型「${created?.name || name}」`)
    ElMessage.info('空草稿已建：保存前要在画布补齐 start/input/end 三类节点和至少一个 output。')
    createVisible.value = false
    await load()
  } catch (e) {
    createError.value = errInfo(e)
  } finally {
    createSaving.value = false
  }
}

/** 清单筛选：状态与搜索词都是本页本地过滤，不发起请求 */
const filters = reactive({ q: '', status: '' })
const STATUS_OPTIONS = [
  { value: 'published', label: '已上线' },
  { value: 'draft', label: '草稿' },
]

const filtered = computed(() => {
  const k = filters.q.trim().toLowerCase()
  return models.value.filter((m) => {
    const status = m.status || 'draft'
    if (filters.status && status !== filters.status) return false
    if (!k) return true
    return [m.name, m.id, m.owner, categoryText(m)].some((v) =>
      String(v || '').toLowerCase().includes(k),
    )
  })
})

const hasFilters = computed(
  () => !!filters.q.trim() || !!filters.status || categoryId.value !== '',
)

function clearFilters() {
  filters.q = ''
  filters.status = ''
  categoryId.value = ''
}

/**
 * 概览四块：数量与上线情况随筛选联动。
 * 第四块「近 7 天上线」只算真实字段 promoted_at（promote 写线上指针时一并落库的时间），
 * 没有线上指针的模型本来就没有这个时间，不会被算成「最近上线」。
 */
const WEEK_MS = 7 * 24 * 60 * 60 * 1000

const stats = computed(() => {
  const rows = filtered.value
  const online = rows.filter((m) => !!m.current_version).length
  const weekAgo = Date.now() - WEEK_MS
  const promoted = rows
    .map((m) => ({ at: m.promoted_at, ts: parseTs(m.promoted_at) }))
    .filter((p) => p.ts !== null)
  const latest = promoted.reduce((best, p) => (best === null || p.ts > best.ts ? p : best), null)
  return {
    total: rows.length,
    online,
    draft: rows.length - online,
    recentPromoted: promoted.filter((p) => p.ts >= weekAgo).length,
    latestPromoted: latest ? fullTime(latest.at) : '—',
  }
})

/** 当前范围的说明：业务空间 · 业务分类（'' = 全部分类） */
const scopeLabel = computed(() => {
  const ws = workspace.value?.name || '未选业务空间'
  if (!categoryId.value) return `${ws} · 全部分类`
  const hit = categoryOptions.value.find((c) => c.id === categoryId.value)
  return `${ws} · ${hit ? hit.name : '指定分类'}`
})

function onRowCommand(command, row) {
  if (command === 'move') openMove(row)
  else if (command === 'edit') openEdit(row)
  else if (command === 'delete') removeModel(row)
}

/** 请求序号：切空间/分类时并发请求可能乱序返回，只认最后一次 */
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
    const data = await api.get('/models', { query: q })
    if (seq !== loadSeq) return
    models.value = arrayOf(data)
  } catch (e) {
    if (seq !== loadSeq) return
    error.value = errInfo(e)
    models.value = []
  } finally {
    if (seq === loadSeq) loading.value = false
  }
}

/** 分类 id → 显示文案：反查得到名字就用名字，否则用 id 前缀 8 位（不编造） */
function categoryText(row) {
  const cid = row?.category_id
  if (!cid) return '未分类'
  const hit = categoryOptions.value.find((c) => c.id === cid)
  return hit ? hit.name : String(cid).slice(0, 8)
}

// —— 移动到业务分类（POST /assets/move，target_category_id 必填）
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
    ElMessage.success(`已移动 ${moved} 个模型`)
    moveVisible.value = false
    await load()
    await loadCategories()
  } catch (e) {
    if (e && e.err === 'permission.version_conflict') ElMessage.warning('权限已被他人修改，请刷新')
    else if (e && e.err === 'category.not_found') ElMessage.warning('目标业务分类已不存在，请刷新后重新选择')
    else ElMessage.error(errInfo(e)?.message || '移动模型失败，请稍后重试')
  } finally {
    moveSaving.value = false
  }
}

/** 点行开详情：操作列里的按钮自己 stop，这里只兜住单元格点击 */
function rowOpenDetail(row, column) {
  if (column && column.label === '操作') return
  if (!row?.id) return
  router.push(`/models/${encodeURIComponent(row.id)}`)
}

function openEdit(row) {
  editingRow.value = row
  editForm.name = row?.name || ''
  editForm.desc = row?.desc || row?.descr || ''
  editVisible.value = true
}

async function confirmEdit() {
  const row = editingRow.value
  const name = editForm.name.trim()
  if (!row || !name) return
  editSaving.value = true
  try {
    await api.put(`/models/${encodeURIComponent(row.id)}`, {
      expected_draft_revision: row.revision || row.draft_revision,
      name,
      desc: editForm.desc.trim(),
    })
    ElMessage.success('已保存模型信息')
    editVisible.value = false
    await load()
  } catch (e) {
    if (e && (e.err === 'model.version_conflict' || e.err === 'model.draft_conflict')) ElMessage.warning('模型草稿已被他人保存，请刷新后重试')
    else ElMessage.error(errInfo(e)?.message || '保存模型信息失败，请稍后重试')
  } finally {
    editSaving.value = false
  }
}

async function removeModel(row) {
  if (!row?.id) return
  try {
    await ElMessageBox.confirm(
      `删除模型「${row.name || row.id}」？这是逻辑删除，可在后台恢复；线上版本与历史版本都会保留。`,
      '删除模型',
      { type: 'warning', confirmButtonText: '删除', cancelButtonText: '取消', confirmButtonClass: 'el-button--danger' },
    )
  } catch (e) {
    return
  }
  try {
    // 后端逻辑删除要求幂等键 + 期望草稿版本（dfc/services/model/model.py delete_model）
    await api.idempotentDel(`/models/${encodeURIComponent(row.id)}`, {
      expected_draft_revision: row.revision ?? row.draft_revision ?? 0,
    })
    ElMessage.success('模型已删除')
    await load()
  } catch (e) {
    if (e && e.err === 'model.version_conflict') ElMessage.warning('模型已被他人修改，请刷新后重试')
    else if (e && e.err === 'model.busy') ElMessage.warning('模型有进行中的构建或发布，暂不能删除')
    else ElMessage.error(errInfo(e)?.message || '删除模型失败，请稍后重试')
  }
}

/** 切空间 / 切分类：丢弃弹出的移动对话框，再按新作用域重载 */
function resetScopeState() {
  moveVisible.value = false
  movingRow.value = null
  // 新建对话框里的目标空间/分类是打开那一刻的快照，切范围后关掉，避免建到别的空间
  createVisible.value = false
  createError.value = null
}

watch([workspaceId, categoryId], () => {
  resetScopeState()
  load()
})

/** 换空间就把分类筛选项归零，并重新取这个空间可选的分类 */
watch(
  workspaceId,
  () => {
    categoryId.value = ''
    loadCategories()
  },
  { immediate: true },
)

onMounted(load)
</script>

<style scoped>
/* 单栏：业务空间与业务分类都收进清单的筛选行，页面不再有左侧栏 */
.layout-stack { display: block; }

/* 一行放不下就换行；空间/分类选择占位更宽，方便看全名字 */
.filters { flex-wrap: wrap; }
.filters .sel { width: 132px; }
.filters .ws-sel { width: 176px; }
.filters .fol-sel { width: 190px; }
.warn-text { color: #b45309; }

/* 清单里的长文本（模型名、标识、分类、负责人）一律单行省略，完整值由列的 tooltip 给出；
   Datasources.vue 连接清单用同一套规则 */
.ellipsis { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }

.small { font-size: 12px; }
.link { color: var(--dfc-primary); text-decoration: none; font-weight: 600; }
.link:hover { text-decoration: underline; }

.hint-warn { display: block; margin-top: 6px; font-size: 12px; color: #b45309; }
.form-row { display: flex; gap: 12px; align-items: flex-start; }
.form-col { flex: 1; min-width: 0; }
</style>
