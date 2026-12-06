<!--
  业务分类筛选面板（资产页左栏共用）

  契约 §9.9.2：业务分类是空间内**唯一**的扁平分组，单层、无父子、无 root/null 回退，
  一资产恰好一个 category_id。旧的文件夹/目录树（FolderTree）已删除：这里只做单级列表 +
  「全部分类」。分类的增删改在「业务空间 → 业务分类」里做，资产页只选不改。

  · GET /workspaces/{wid}/categories → {items:[{id,name,shared,revision,etag,visible_asset_count}],total}
  · 接口未就绪（404/501）时降级为提示，不阻塞列表：「暂不可用」，列表按空间全量展示。
-->
<template>
  <div class="cat-panel">
    <div class="cat-head">
      <span class="cat-title">业务分类</span>
      <el-button link size="small" :loading="loading" @click="load">刷新</el-button>
    </div>

    <div v-if="unavailable" class="cat-hint warn">
      分类接口暂不可用：现在不能按业务分类筛选，列表显示这个空间的全部资产。
    </div>
    <!-- 403/500/网络：既不是「接口没做」也不是「没有分类」，不能当成空清单（F21） -->
    <div v-else-if="loadError" class="cat-hint warn">
      读取业务分类失败：{{ loadError }}。列表仍按空间全量展示，可点「刷新」重试。
    </div>
    <el-skeleton v-else-if="loading && !items.length" :rows="3" animated />
    <div v-else-if="!items.length" class="cat-hint">
      这个空间还没有业务分类。资产必须落在某个分类里，请到「业务空间 → 业务分类」先建一个。
    </div>
    <ul v-else class="cat-list">
      <li class="cat-item" :class="{ on: !modelValue }" @click="pick('')">
        <span class="cat-name">全部分类</span>
        <span class="cat-count mono">{{ items.length }}</span>
      </li>
      <li
        v-for="cat in items"
        :key="cat.id"
        class="cat-item"
        :class="{ on: modelValue === cat.id }"
        @click="pick(cat.id)"
      >
        <span class="cat-name" :title="cat.name">{{ cat.name }}</span>
        <el-tag v-if="cat.shared" size="small" type="success" effect="plain" class="cat-tag">共享</el-tag>
      </li>
    </ul>

    <div v-if="!unavailable && items.length" class="cat-hint">
      分类只有一层：新建、改名、删除与共享开关都在「业务空间 → 业务分类」里维护。
    </div>
  </div>
</template>

<script setup>
import { computed, onMounted, ref, watch } from 'vue'
import { listCategories } from '@/api/workspaces'

const props = defineProps({
  /** 空间 ID；为空时不请求，展示空态 */
  workspaceId: { type: String, default: '' },
  /** 选中的业务分类 ID；'' = 全部分类 */
  modelValue: { type: String, default: '' },
})

const emit = defineEmits(['update:modelValue', 'update:categories'])

const items = ref([])
const loading = ref(false)
const unavailable = ref(false)
/** 读失败（无权限/服务端错误/网络）：与「这个空间还没有分类」必须分开（F21） */
const loadError = ref(null)

const active = computed(() => props.workspaceId || '')

async function load() {
  if (!active.value) {
    items.value = []
    emit('update:categories', [])
    return
  }
  loading.value = true
  unavailable.value = false
  loadError.value = null
  try {
    const data = await listCategories(active.value)
    items.value = data.items
  } catch (e) {
    const code = e && e.status
    if (code === 404 || code === 501 || (e && e.err === 'common.not_implemented')) {
      // 后端尚未提供分类接口：降级提示，不把页面打成错误页
      items.value = []
      unavailable.value = true
    } else {
      // 403 无权限 / 500 / 网络失败：保留上一次成功读到的清单，并把原因说出来；
      // 旧写法把任何错误都吞成空清单，界面会误报「这个空间还没有业务分类」（F21）
      loadError.value = code === 403 ? '当前角色没有读取业务分类的权限' : (e && e.message) || '读取业务分类失败'
    }
  } finally {
    loading.value = false
    emit('update:categories', items.value)
  }
}

function pick(id) {
  if (id === props.modelValue) return
  emit('update:modelValue', id)
}

/** 分类被删除或换了空间后，选中值可能已失效：清回「全部分类」 */
function syncSelection() {
  if (!props.modelValue) return
  if (!items.value.some((one) => one.id === props.modelValue)) emit('update:modelValue', '')
}

watch(active, () => {
  items.value = []
  load()
})

watch(items, syncSelection)

onMounted(load)

defineExpose({ reload: load })
</script>

<style scoped>
.cat-panel {
  border: 1px solid #e5e7eb;
  border-radius: 10px;
  background: #fff;
  padding: 10px 12px;
}

.cat-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 6px;
}

.cat-title {
  font-size: 12px;
  font-weight: 700;
  color: #475569;
  letter-spacing: 0.04em;
}

.cat-list {
  list-style: none;
  margin: 0;
  padding: 0;
  max-height: 320px;
  overflow: auto;
}

.cat-item {
  display: flex;
  align-items: center;
  gap: 6px;
  padding: 6px 8px;
  border-radius: 6px;
  cursor: pointer;
  font-size: 13px;
  color: #334155;
}

.cat-item:hover {
  background: #f1f5f9;
}

.cat-item.on {
  background: #eef6ff;
  color: var(--dfc-primary, #2563eb);
  font-weight: 600;
}

.cat-name {
  flex: 1 1 auto;
  overflow: hidden;
  white-space: nowrap;
  text-overflow: ellipsis;
}

.cat-count {
  font-size: 11px;
  color: #94a3b8;
}

.cat-tag {
  flex: 0 0 auto;
}

.cat-hint {
  margin-top: 6px;
  font-size: 12px;
  line-height: 1.6;
  color: #94a3b8;
}

.cat-hint.warn {
  color: #b45309;
}
</style>
