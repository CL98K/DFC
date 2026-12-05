import io, re

P = r"C:\Users\black\Desktop\WorkerSpace\DFC\web\src\views\prod\Resources.vue"
S = io.open(P, encoding="utf-8").read()

# 1) 新建弹窗模板：业务空间/业务分类 → 名称 → 备注 → 上传文件
old_dialog_start = S.index("    <!-- 新建字典 -->")
old_dialog_end = S.index("    <!-- 详情 / 草稿 -->")
new_dialog = '''    <!-- 新建字典：上传 CSV/XLSX，服务端解析列与类型后直接生成字段与唯一键 -->
    <el-dialog v-model="formVisible" title="新建字典" width="620px" @closed="resetForm">
      <ErrorAlert v-if="formError" :error="formError" class="mb12" />
      <el-form :model="form" label-width="96px" size="small">
        <el-form-item label="业务空间" required>
          <el-select
            v-model="form.workspace_id"
            placeholder="选择业务空间"
            style="width: 100%"
            @change="onFormWorkspaceChange"
          >
            <el-option v-for="w in workspaces" :key="w.id" :label="`${w.name}（${w.id}）`" :value="w.id" />
          </el-select>
        </el-form-item>
        <el-form-item label="业务分类" required>
          <el-select
            v-model="form.category_id"
            placeholder="选择业务分类"
            style="width: 100%"
            filterable
            :loading="formCategoriesLoading"
            :disabled="!form.workspace_id"
          >
            <el-option v-for="c in formCategoryOptions" :key="c.id" :label="c.name" :value="c.id">
              <span>{{ c.name }}</span>
              <span v-if="c.shared" class="dim small">（共享）</span>
            </el-option>
          </el-select>
          <div v-if="form.workspace_id && !formCategoriesLoading && !formCategoryOptions.length" class="dim small mt8">
            这个业务空间还没有业务分类，请先在「业务空间」里建一个。
          </div>
        </el-form-item>
        <el-form-item label="名称" required>
          <el-input v-model="form.name" maxlength="128" show-word-limit placeholder="例如 客户等级字典" />
        </el-form-item>
        <el-form-item label="备注">
          <el-input v-model="form.remark" type="textarea" :rows="2" maxlength="500" show-word-limit />
        </el-form-item>
        <el-form-item label="上传文件" required>
          <el-upload
            v-model:file-list="formFileList"
            drag
            :auto-upload="false"
            :limit="1"
            accept=".csv,.xlsx"
            :on-change="onFormFile"
            :on-remove="onFormFileRemove"
            style="width: 100%"
          >
            <div class="upload-inner">
              <div class="upload-title">把 CSV / XLSX 文件拖到这里，或点此选择</div>
              <div class="dim small">第一行是表头；不超过 8MB / 1 万行 / 200 列，支持 UTF-8 与带 BOM 的中文表头。</div>
            </div>
          </el-upload>
          <div class="dim small mt8">
            服务端按文件内容推导字段类型（整数 / 小数 / 布尔 / 日期 / 时间 / 文本）和唯一键；创建后可在详情里继续补行、发布。
          </div>
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button size="small" @click="formVisible = false">取消</el-button>
        <el-button size="small" type="primary" :loading="formSaving" @click="save">创建</el-button>
      </template>
    </el-dialog>

'''
S = S[:old_dialog_start] + new_dialog + S[old_dialog_end:]

# 2) 脚本：表单状态与 save
start = S.index("// --------------------------------------------------------------------- 新建")
end = S.index("// --------------------------------------------------------------------- 详情")
new_js = '''// --------------------------------------------------------------------- 新建
const formVisible = ref(false)
const formSaving = ref(false)
const formError = ref(null)
const formFileList = ref([])
const formCategoryOptions = ref([])
const formCategoriesLoading = ref(false)
const form = reactive({ workspace_id: '', category_id: '', name: '', remark: '', file: null })

/** 弹窗里选的空间与列表筛选空间分开：新建时用弹窗自己那份业务分类 */
async function loadFormCategories() {
  formCategoryOptions.value = []
  form.category_id = ''
  if (!form.workspace_id) return
  formCategoriesLoading.value = true
  try {
    const data = await api.get(`/workspaces/${encodeURIComponent(form.workspace_id)}/categories`, {
      query: { page: 1, size: 200 },
    })
    formCategoryOptions.value = pageOf(data, 200).items.filter((it) => it && it.id)
    if (formCategoryOptions.value.length === 1) form.category_id = formCategoryOptions.value[0].id
  } catch (e) {
    formError.value = errInfo(e)
  } finally {
    formCategoriesLoading.value = false
  }
}

function onFormWorkspaceChange() {
  loadFormCategories()
}

function onFormFile(uploadFile) {
  form.file = uploadFile && uploadFile.raw ? uploadFile.raw : null
  // limit=1：后选的文件顶掉先选的，避免页面上看着一个、提交另一个
  if (uploadFile && uploadFile.raw) formFileList.value = [uploadFile]
}

function onFormFileRemove() {
  form.file = null
  formFileList.value = []
}

function openCreate() {
  form.workspace_id = workspaceId.value || (workspaces.value[0] && workspaces.value[0].id) || ''
  form.category_id = ''
  form.name = ''
  form.remark = ''
  form.file = null
  formFileList.value = []
  formCategoryOptions.value = []
  formError.value = null
  formVisible.value = true
  if (form.workspace_id) loadFormCategories()
}

function resetForm() {
  formSaving.value = false
  formError.value = null
  form.file = null
  formFileList.value = []
}

async function save() {
  formError.value = null
  const name = (form.name || '').trim()
  if (!form.workspace_id) return (formError.value = errInfo({ message: '请选择业务空间' }))
  if (!form.category_id) return (formError.value = errInfo({ message: '请选择业务分类' }))
  if (!name) return (formError.value = errInfo({ message: '名称不能为空' }))
  if (!form.file) return (formError.value = errInfo({ message: '请选择要上传的 CSV 或 XLSX 文件' }))
  formSaving.value = true
  try {
    const created = await api.upload('/resources/from-file', {
      file: form.file,
      fields: {
        workspace_id: form.workspace_id,
        category_id: form.category_id,
        name,
        remark: form.remark || undefined,
      },
      idempotencyKey: newIdempotencyKey(),
    })
    const rows = created && created.row_count != null ? fmtInt(created.row_count) : '—'
    ElMessage.success(`字典「${name}」已创建，共 ${rows} 行`)
    formVisible.value = false
    // 跳到刚建的那条所在的筛选位置，省得用户再找
    if (workspacePick.value !== form.workspace_id) workspacePick.value = form.workspace_id
    categoryPick.value = form.category_id
    reloadFromFirstPage()
  } catch (e) {
    formError.value = errInfo(e)
  } finally {
    formSaving.value = false
  }
}

'''
S = S[:start] + new_js + S[end:]

# 3) 导入 newIdempotencyKey
S = S.replace("import { api } from '@/api/client'", "import { api, newIdempotencyKey } from '@/api/client'")

# 4) 检索排序：filters 增加 sort/order，queryOf 透传
S = S.replace("const filters = reactive({ q: '', size: 20 })", "const filters = reactive({ q: '', sort: 'created_at', order: 'desc', size: 20 })")
S = S.replace("""    q: filters.q,
    page: page.value,
    size: filters.size,""", """    q: filters.q,
    sort: filters.sort,
    order: filters.order,
    page: page.value,
    size: filters.size,""")
S = S.replace('placeholder="按名称搜索"', 'placeholder="按名称或 ID 搜索"')

# 5) 筛选行加排序选择（名称搜索框之后）
S = S.replace('''          <el-button size="small" @click="reloadFromFirstPage">查询</el-button>''', '''          <el-select v-model="filters.sort" class="sel sort-sel" size="small" @change="reloadFromFirstPage">
            <el-option label="按创建时间" value="created_at" />
            <el-option label="按名称" value="name" />
          </el-select>
          <el-select v-model="filters.order" class="sel order-sel" size="small" @change="reloadFromFirstPage">
            <el-option label="降序" value="desc" />
            <el-option label="升序" value="asc" />
          </el-select>
          <el-button size="small" @click="reloadFromFirstPage">查询</el-button>''')

io.open(P, "w", encoding="utf-8").write(S)
print("patched", len(S))
