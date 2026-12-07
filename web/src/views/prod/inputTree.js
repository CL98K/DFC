// 输入结构树：从「第一条样例」推断 + 路径/展平名/序列化（纯函数）。
// 目标：把原来平铺的 spec.fields[] 升级为可编辑的递归结构（对象=组、数组=按序展开 col1..colN、标量=字段）。
// 合同边界：只写 spec.fields[] 内的 name/business_name/type/nullable/path/children（+kind 作为元素/组的附加键），
// 不新增 spec 顶层键；顶层字段仍是 spec.fields 的直接成员。

export const FIELD_NAME_RE = /^[A-Za-z_][A-Za-z0-9_]{0,63}$/

/** 数组展开上限：样例里超长的数组只取前若干元素，避免节点爆炸。 */
export const ELEMENT_LIMIT = 20

let keySeq = 0

export function nextNodeKey() {
  keySeq += 1
  return `ft_${keySeq}`
}

export function resetNodeKeys() {
  keySeq = 0
}

/** 标量 → 字段样例文本：字符串直取，数字/布尔转文本，容器没有「单个样例值」。 */
export function sampleText(value) {
  if (value === null || value === undefined) return ''
  if (typeof value === 'string') return value.length > 200 ? `${value.slice(0, 199)}…` : value
  if (typeof value === 'object') return ''
  return String(value)
}

/** 七类标量推断（int/float/decimal/string/bool/date/datetime），容器另判。 */
export function scalarType(value) {
  if (value === null || value === undefined) return 'string'
  if (typeof value === 'boolean') return 'bool'
  if (typeof value === 'number') return Number.isInteger(value) ? 'int' : 'float'
  if (typeof value === 'string') {
    if (/^\d{4}-\d{2}-\d{2}$/.test(value)) return 'date'
    if (/^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}/.test(value)) return 'datetime'
    return 'string'
  }
  return 'string'
}

function makeNode(name, type, kind) {
  return { key: nextNodeKey(), name, business_name: '', sample: '', type, nullable: true, path: '', kind, children: [] }
}

function isPlainObject(v) {
  return !!v && typeof v === 'object' && !Array.isArray(v)
}

/** 数组 → 元素节点（col1..colN），元素自身是对象/数组时继续往下展开。 */
export function inferElements(arr, parentPath) {
  if (!Array.isArray(arr)) return []
  return arr.slice(0, ELEMENT_LIMIT).map((el, i) => {
    const path = `${parentPath}[${i + 1}]`
    const elType = Array.isArray(el) ? 'list' : isPlainObject(el) ? 'object' : scalarType(el)
    const node = makeNode(`col${i + 1}`, elType, 'elem')
    node.path = path
    if (elType !== 'list' && elType !== 'object') node.sample = sampleText(el)
    if (Array.isArray(el)) node.children = inferElements(el, path)
    else if (isPlainObject(el)) node.children = inferObjectFields(el, path)
    return node
  })
}

/** 对象 → 字段节点列表 */
export function inferObjectFields(obj, parentPath) {
  if (!isPlainObject(obj)) return []
  return Object.keys(obj).map((name) => inferNode(name, obj[name], parentPath))
}

/** 单个键值 → 节点 */
export function inferNode(name, value, parentPath) {
  const path = parentPath ? `${parentPath}.${name}` : name
  if (Array.isArray(value)) {
    const node = makeNode(name, 'list', 'list')
    node.path = path
    node.children = inferElements(value, path)
    return node
  }
  if (isPlainObject(value)) {
    const node = makeNode(name, 'object', 'group')
    node.path = path
    node.children = inferObjectFields(value, path)
    return node
  }
  const node = makeNode(name, scalarType(value), 'field')
  node.path = path
  // 从数据推断结构时，值本身就是该字段的样例（用户 11:25）
  node.sample = sampleText(value)
  return node
}

/** 只用第一条样例推断整棵树；样例不是对象时返回空数组。 */
export function buildFromSample(sample) {
  if (!isPlainObject(sample)) return []
  const nodes = inferObjectFields(sample, '')
  recomputePaths(nodes)
  return nodes
}

/** 重算所有 path：字段用 父.名，元素用 父[i]（1-based，按同级元素顺序）。 */
export function recomputePaths(nodes, parentPath = '') {
  if (!Array.isArray(nodes)) return
  let elemIndex = 0
  for (const node of nodes) {
    if (!node) continue
    if (node.kind === 'elem') {
      elemIndex += 1
      node.path = `${parentPath}[${elemIndex}]`
    } else if (node.name) {
      node.path = parentPath ? `${parentPath}.${node.name}` : node.name
    } else {
      node.path = parentPath || ''
    }
    recomputePaths(node.children, node.path)
  }
}

/** 展平名：items[1].sku → items__1__sku（与 row schema 的 __ 约定一致）。 */
export function flattenName(path) {
  return String(path || '')
    .replace(/\[(\d+)\]/g, '__$1')
    .replace(/\./g, '__')
    .replace(/^_+|_+$/g, '')
}

/** 同级重名时追加 _2/_3…，符合 64 字符上限 */
export function uniqueSiblingName(base, used) {
  const name = String(base || 'field') || 'field'
  const taken = used instanceof Set ? used : new Set(used || [])
  if (!taken.has(name)) return name
  for (let i = 2; i < 1000; i += 1) {
    const candidate = `${name}_${i}`.slice(0, 64)
    if (!taken.has(candidate)) return candidate
  }
  return `${name}`.slice(0, 60) + '_x'
}

export function siblingNames(nodes, self) {
  const used = new Set()
  for (const node of Array.isArray(nodes) ? nodes : []) {
    if (!node || node === self) continue
    if (node.name) used.add(node.name)
  }
  return used
}

/** 编辑树 → spec.fields[] 条目（递归 children；空 children 不写） */
export function serializeTree(nodes) {
  return (Array.isArray(nodes) ? nodes : [])
    .map((node) => serializeNode(node))
    .filter(Boolean)
}

export function serializeNode(node) {
  if (!node) return null
  const out = {
    name: String(node.name || ''),
    type: String(node.type || 'string'),
    nullable: node.nullable !== false,
    path: String(node.path || ''),
  }
  if (node.business_name) out.business_name = String(node.business_name)
  // 字段样例：纯说明属性，空值不落键（与 business_name 同口径）
  if (node.sample) out.sample = String(node.sample)
  if (node.kind && node.kind !== 'field') out.kind = node.kind
  const kids = serializeTree(node.children)
  if (kids.length) out.children = kids
  return out
}

/** spec.fields[] 条目 → 编辑树（保留原有 raw 之外的声明键由调用方合并） */
export function fromSpecNodes(list) {
  if (!Array.isArray(list)) return []
  return list
    .filter((raw) => raw && typeof raw === 'object')
    .map((raw) => {
      const kids = Array.isArray(raw.children) ? fromSpecNodes(raw.children) : []
      const rawType = String(raw.type || '').toLowerCase()
      let kind = String(raw.kind || '')
      if (!kind) {
        if (kids.length) kind = rawType === 'list' || rawType === 'array' || rawType === 'tuple' ? 'list' : 'group'
        else kind = /\[\d+\]/.test(String(raw.path || '')) ? 'elem' : 'field'
      }
      return {
        key: nextNodeKey(),
        name: String(raw.name || ''),
        business_name: String(raw.business_name || ''),
        sample: raw.sample == null ? '' : String(raw.sample),
        type: rawType || 'string',
        nullable: raw.nullable !== false,
        path: String(raw.path || ''),
        kind,
        children: kids,
      }
    })
}

export function countNodes(nodes) {
  if (!Array.isArray(nodes)) return 0
  return nodes.reduce((sum, node) => sum + (node ? 1 + countNodes(node.children) : 0), 0)
}

/** 是否含嵌套（组/列表/元素 → 运行期无法解码，本轮发布要拦） */
export function hasNested(nodes) {
  if (!Array.isArray(nodes)) return false
  return nodes.some((node) => !!node && (Array.isArray(node.children) && node.children.length > 0 || node.kind === 'group' || node.kind === 'list' || node.kind === 'elem'))
}

/** 名称校验：非法名/同级重名/缺失都返回出来，供抽屉提示与发布前提示 */
export function nameIssues(nodes, parentPath = '') {
  const issues = []
  const seen = new Map()
  for (const node of Array.isArray(nodes) ? nodes : []) {
    if (!node) continue
    const label = node.path || node.name || parentPath
    if (node.kind === 'elem') {
      issues.push(...nameIssues(node.children, node.path))
      continue
    }
    if (!node.name) {
      issues.push({ path: label, reason: '缺少字段名' })
    } else if (!FIELD_NAME_RE.test(node.name)) {
      issues.push({ path: label, reason: '字段名需匹配 ^[A-Za-z_][A-Za-z0-9_]{0,63}$' })
    } else if (seen.has(node.name)) {
      issues.push({ path: label, reason: `同级字段名重复（${node.name}）` })
    } else {
      seen.set(node.name, true)
    }
    issues.push(...nameIssues(node.children, node.path))
  }
  return issues
}

/** 树里所有标量字段的展平名（供「测试数据列 / 可用上游字段」等展示） */
export function flattenScalars(nodes, out = []) {
  for (const node of Array.isArray(nodes) ? nodes : []) {
    if (!node) continue
    if (Array.isArray(node.children) && node.children.length) {
      flattenScalars(node.children, out)
    } else {
      // flat = 落库/下游取数用的展平名（items__1__sku）；name 保留树上的显示名
      out.push({ path: node.path, name: node.name, flat: flattenName(node.path), type: node.type })
    }
  }
  return out
}

/* ---- 根节点与可读路径（用户 22:45 / lead 22:47 第 3 点） ----
 * 界面上结构树统一挂在一个虚拟根 `$` 下：根只表达层级，不进 spec.fields，不可改名/删除/拖动。
 * 落库 path 仍是树内的 1 基实现（items[1].sku）；可读路径按 0 基展示（$.items.0.sku），
 * 与合同 §4.2.1 的 typed path 口径一致——两者只在展示层换算，不互相改写。 */
export const ROOT_KEY = 'ft_root'
export const ROOT_NAME = '$'

export function rootView(nodes) {
  return {
    key: ROOT_KEY,
    name: ROOT_NAME,
    business_name: '',
    type: 'object',
    nullable: false,
    path: '',
    kind: 'root',
    children: Array.isArray(nodes) ? nodes.filter(Boolean) : [],
    virtual: true,
  }
}

/** 可读路径：$ 起头、序号 0 基（仅展示，不参与落库） */
export function displayPath(path, rootName = ROOT_NAME) {
  const raw = String(path || '').trim()
  if (!raw) return rootName
  const parts = raw
    .split('.')
    .map((seg) => seg.replace(/\[(\d+)\]/g, (_, n) => `.${Math.max(0, Number(n) - 1)}`))
  return `${rootName}.${parts.join('.')}`
}
