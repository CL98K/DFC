/**
 * 业务空间作用域（架构设计 §2.6「空间切换器 + 业务分类 + 模块筛选」）
 *
 * 契约：GET /api/v1/workspaces?page=1&size=200&direction=<方向> → {items:[{id,name,status,
 *       revision,etag,member_count,permission_revision}],total,page,size}，只列当前账号
 *       可见空间；status 为 active|archived。
 *       `direction` 必填（模块入口）：八个模块入口各自传本模块方向
 *       （datasource|model|operator|lineage|resource|flow|execution_log|runtime_monitor），
 *       通用入口（业务空间管理页）省略它即取全部方向；`general` 已不是方向值。
 *       `docs/design/接口契约.md:1587` 是方向值域；D-228 第①条：非法值即 400
 *       `workspace.direction_invalid`（前端不能静默当「没有空间」）。
 *
 * 行为约定（模型/流程/资源/数据源/算子等页面按同一份 API 复用，签名见下）：
 *  · onMounted 自动 reload() 一次；
 *  · 选中项持久化到 localStorage 的 `dfc.workspace_id`；
 *  · 存下来的 id 不在列表里（或为空）而列表非空 → 自动选**第一个 active 空间**；
 *    只有没有任何 active 空间时才退回列表第一项（归档空间不能新建/修改，做默认会处处被拒）；
 *  · selectWorkspace(id) **只**改 ref + localStorage，不发请求（切空间后的重载由页面自己决定）。
 */

import { computed, onMounted, ref } from 'vue'
import { api } from '@/api/client'
import { errInfo, pageOf } from '@/utils/prod'

const STORAGE_KEY = 'dfc.workspace_id'
/** 空间列表规模很小，一次拉满，避免引入分页 UI */
const PAGE_SIZE = 200

function readStoredId() {
  try {
    return localStorage.getItem(STORAGE_KEY) || ''
  } catch (e) {
    return ''
  }
}

function persistId(id) {
  try {
    if (id) localStorage.setItem(STORAGE_KEY, id)
    else localStorage.removeItem(STORAGE_KEY)
  } catch (e) {
    /* 隐私模式写不进存储：本次会话内存里仍然可用 */
  }
}

export function useWorkspaceScope({ direction } = {}) {
  // 缺参静默回退会让列表变成「全部方向」，把不是本模块的空间也列出来 —— 开发期直接抛。
  if (!direction) {
    throw new Error(
      'useWorkspaceScope 必须传 direction（datasource|model|operator|lineage|resource|' +
        'flow|execution_log|runtime_monitor）：模块入口只看本模块方向的空间'
    )
  }
  const workspaces = ref([])
  const workspaceId = ref('')
  const loading = ref(false)
  const error = ref(null)

  const workspace = computed(() => workspaces.value.find((w) => w.id === workspaceId.value) || null)

  async function reload() {
    loading.value = true
    error.value = null
    try {
      const data = await api.get('/workspaces', {
        query: { page: 1, size: PAGE_SIZE, direction },
      })
      const items = pageOf(data, PAGE_SIZE).items.filter((w) => w && w.id)
      workspaces.value = items
      const ids = items.map((w) => w.id)
      // 当前选中项失效（被移除 / 首次进入为空）→ 回落到存储值，再回落到第一个
      if (!workspaceId.value || !ids.includes(workspaceId.value)) {
        const stored = readStoredId()
        // 优先落在可写空间：归档空间只允许查看，做默认会让人以为"没有数据"
        const writable = items.find((w) => w.status === 'active')
        const storedItem = items.find((w) => w.id === stored)
        // 存储值仍是 active 才沿用；已归档则回到第一个 active，
        // 避免上次停在归档空间后每次进来都默认只读（P-08）。
        const next = storedItem && storedItem.status === 'active'
          ? storedItem.id
          : writable?.id || (storedItem ? storedItem.id : ids[0]) || ''
        workspaceId.value = next
        persistId(next)
      }
    } catch (e) {
      error.value = errInfo(e)
      workspaces.value = []
    } finally {
      loading.value = false
    }
  }

  function selectWorkspace(id) {
    const next = id || ''
    workspaceId.value = next
    persistId(next)
  }

  onMounted(reload)

  return { workspaces, workspaceId, workspace, loading, error, reload, selectWorkspace }
}

export default useWorkspaceScope