/**
 * 七类节点的唯一色板与中文名。
 *
 * 设计依据：docs/design/数织云DFC架构设计.md §4.2「七类节点闭集」，
 * 与后端 dfc_model_node.node_type 的 CHECK 约束一一对应，前端不新增类型。
 *
 * 颜色只在这里定义一次：画布卡片头部、左侧节点树圆点、左侧图例三处必须同色，
 * 任何一处单独改色都会让「节点颜色便于区分」这条需求失效。
 */
export const NODE_TYPE_META = {
  start: { label: '开始', color: '#64748b' },
  input: { label: '输入', color: '#0ea5e9' },
  resource: { label: '资源表', color: '#db2777' },
  vtable: { label: '虚拟表', color: '#0891b2' },
  operator: { label: '算子', color: '#7c3aed' },
  output: { label: '输出', color: '#16a34a' },
  end: { label: '结束', color: '#f59e0b' },
}

// 固定顺序：开始 → 输入 → 资源表 → 虚拟表 → 算子 → 输出 → 结束（与 DAG 数据流方向一致）
export const NODE_TYPE_ORDER = Object.keys(NODE_TYPE_META)

export const NODE_TYPE_COLORS = NODE_TYPE_ORDER.reduce((acc, type) => {
  acc[type] = NODE_TYPE_META[type].color
  return acc
}, {})

// 未知类型的兜底色：不参与七类区分，只保证有可见颜色
export const NODE_TYPE_FALLBACK_COLOR = '#94a3b8'

export function nodeTypeColor(type) {
  return NODE_TYPE_META[type]?.color || NODE_TYPE_FALLBACK_COLOR
}

export function nodeTypeLabel(type) {
  return NODE_TYPE_META[type]?.label || '节点'
}
