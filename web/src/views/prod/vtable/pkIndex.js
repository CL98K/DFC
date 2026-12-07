/**
 * 虚拟表主键与索引（dfc-vtable-index-v1）——纯函数模块。
 *
 * 契约：docs/design/接口契约.md「dfc-vtable-index-v1 唯一形状」（:1007-1050）。
 * 这里的函数同时被 ModelDetail.vue 与 tmp 脚本用 node 直接跑，所以不依赖 Vue / 浏览器。
 *
 * 形状（唯一）：
 *   spec.pk_index = {
 *     schema_version: 'dfc-vtable-index-v1',
 *     primary_key: null | { columns: [...] },
 *     indexes: [{ id, kind: 'hash'|'range', columns, mode, strategy, order_by?, hi? }]
 *   }
 *
 * 三条硬约束（别在这里“兼容”旧形状）：
 *  1. 旧形状（columns/type/column 或 schema_version 缺失）不迁移、不双读，inspect 直接报 legacy；
 *  2. 主键/索引只认 pk_index，字段上的 key/index 由 projectColumns() 单向派生；
 *  3. 组与顺序是权威，字段布尔不表达组界。
 */

export const PK_INDEX_SCHEMA = 'dfc-vtable-index-v1'
export const PRIMARY_INDEX_ID = '$primary'
export const MAX_INDEXES = 32
export const MAX_ORDER_BY = 16

/** vtable 可索引的标量类型，与 fieldRows / IO_SCALAR_KINDS 对齐。 */
export const SCALAR_TYPES = ['string', 'int', 'float', 'decimal', 'bool', 'date', 'datetime']
export const INDEX_ID_RE = /^[A-Za-z][A-Za-z0-9_-]{0,63}$/
export const HASH_MODES = ['strict', 'loose']
export const HASH_STRATEGIES = ['one', 'first', 'all']
export const RANGE_STRATEGIES = ['one', 'all']
export const DIRECTIONS = ['asc', 'desc']

const TOP_KEYS = ['schema_version', 'primary_key', 'indexes']
const INDEX_KEYS = ['id', 'kind', 'columns', 'mode', 'strategy', 'order_by', 'hi']
const LEGACY_KEYS = ['columns', 'type', 'column']

function isPlainObject(v) {
  return !!v && typeof v === 'object' && !Array.isArray(v)
}

function str(v) {
  return typeof v === 'string' ? v.trim() : v == null ? '' : String(v).trim()
}

/** 列对象（也可以是列名）→ 列名。 */
export function columnName(col) {
  if (isPlainObject(col)) return str(col.name)
  return str(col)
}

/** 当前列组里可索引的标量列。 */
export function isScalarColumn(col) {
  if (!isPlainObject(col)) return false
  if (!SCALAR_TYPES.includes(str(col.type))) return false
  return col.kind !== 'object' && col.kind !== 'list'
}

/** 主键候选：标量且不可空（nullable 必须显式为 false，缺省按可空处理）。 */
export function isPrimaryCandidate(col) {
  return isScalarColumn(col) && col.nullable === false
}

/** 上界候选：标量且允许 NULL。 */
export function isRangeHiCandidate(col) {
  return isScalarColumn(col) && col.nullable !== false
}

export function columnMap(columns) {
  const map = new Map()
  for (const col of Array.isArray(columns) ? columns : []) {
    const name = columnName(col)
    if (name && !map.has(name)) map.set(name, col)
  }
  return map
}

/** 从磁盘值判定状态：absent / ok / legacy / invalid。 */
export function inspectPkIndex(raw) {
  if (raw === undefined || raw === null) return { status: 'absent', pkIndex: null, message: '' }
  if (!isPlainObject(raw)) {
    return { status: 'invalid', pkIndex: null, message: 'spec.pk_index 必须是对象。' }
  }
  const keys = Object.keys(raw)
  const legacy = keys.filter((k) => LEGACY_KEYS.includes(k))
  if (raw.schema_version !== PK_INDEX_SCHEMA) {
    return {
      status: 'legacy',
      pkIndex: null,
      message: `spec.pk_index 不是 dfc-vtable-index-v1（schema_version=${JSON.stringify(raw.schema_version ?? null)}）：旧形状不迁移、不双读，请按契约重新声明主键与索引。`,
    }
  }
  if (legacy.length) {
    return {
      status: 'legacy',
      pkIndex: null,
      message: `spec.pk_index 混写了旧形状键 ${legacy.join('/')}：旧形状不迁移、不双读，请按契约重新声明主键与索引。`,
    }
  }
  return { status: 'ok', pkIndex: raw, message: '' }
}

/** 磁盘值 → 弹框可编辑状态（不复制字段，只取字符串/数组）。 */
export function fromWire(raw) {
  const primary = Array.isArray(raw?.primary_key?.columns)
    ? raw.primary_key.columns.map((c) => str(c)).filter(Boolean)
    : []
  const indexes = (Array.isArray(raw?.indexes) ? raw.indexes : []).filter(isPlainObject).map((it) => ({
    id: str(it.id),
    kind: it.kind === 'range' ? 'range' : 'hash',
    columns: (Array.isArray(it.columns) ? it.columns : []).map((c) => str(c)).filter(Boolean),
    mode: str(it.mode || 'strict'),
    strategy: str(it.strategy || 'one'),
    order_by: (Array.isArray(it.order_by) ? it.order_by : [])
      .filter(isPlainObject)
      .map((o) => ({ column: str(o.column), direction: o.direction === 'desc' ? 'desc' : 'asc' })),
    hi: str(it.hi),
  }))
  return { primary, indexes }
}

/** 弹框状态 → 唯一 wire 形状；无主键且无索引时返回 null（= 省略 pk_index）。 */
export function buildPkIndex(state) {
  const primary = (Array.isArray(state?.primary) ? state.primary : []).map((c) => str(c)).filter(Boolean)
  const indexes = (Array.isArray(state?.indexes) ? state.indexes : []).map((it) => {
    const kind = it.kind === 'range' ? 'range' : 'hash'
    const row = {
      id: str(it.id),
      kind,
      columns: (Array.isArray(it.columns) ? it.columns : []).map((c) => str(c)).filter(Boolean),
      mode: str(it.mode || 'strict'),
      strategy: str(it.strategy || 'one'),
    }
    if (kind === 'range') row.hi = str(it.hi)
    if (kind === 'hash' && row.strategy === 'first') {
      const orderBy = (Array.isArray(it.order_by) ? it.order_by : [])
        .filter(isPlainObject)
        .map((o) => ({ column: str(o.column), direction: o.direction === 'desc' ? 'desc' : 'asc' }))
        .filter((o) => o.column)
      if (orderBy.length) row.order_by = orderBy
    }
    return row
  })
  if (!primary.length && !indexes.length) return null
  return {
    schema_version: PK_INDEX_SCHEMA,
    primary_key: primary.length ? { columns: primary } : null,
    indexes,
  }
}

export function isEmptyState(state) {
  return !(state?.primary?.length || state?.indexes?.length)
}

/** 字段投影的唯一来源：key 恰为主键成员，index 恰为二级索引 columns ∪ range.hi。 */
export function projectionSets(pkIndex) {
  const key = new Set()
  const index = new Set()
  const pkCols = pkIndex?.primary_key?.columns
  if (Array.isArray(pkCols)) for (const c of pkCols) key.add(str(c))
  for (const it of Array.isArray(pkIndex?.indexes) ? pkIndex.indexes : []) {
    for (const c of Array.isArray(it?.columns) ? it.columns : []) index.add(str(c))
    if (str(it?.hi)) index.add(str(it.hi))
  }
  key.delete('')
  index.delete('')
  return { key, index }
}

/** 把 key/index 布尔单向投影到列上（不认识的布尔一律删掉）。返回新数组。 */
export function projectColumns(columns, pkIndex) {
  const { key, index } = projectionSets(pkIndex)
  return (Array.isArray(columns) ? columns : []).map((col) => {
    if (!isPlainObject(col)) return col
    const next = { ...col }
    const name = columnName(col)
    if (key.has(name)) next.key = true
    else delete next.key
    if (index.has(name)) next.index = true
    else delete next.index
    return next
  })
}

/** 原地把投影写进 spec.columns / spec.fields；legacy/invalid 时不动（交给保存门禁报错）。 */
export function projectSpecFields(spec) {
  const inspected = inspectPkIndex(spec?.pk_index)
  if (inspected.status === 'legacy' || inspected.status === 'invalid') return { skipped: true }
  const target = Array.isArray(spec?.columns) ? 'columns' : Array.isArray(spec?.fields) ? 'fields' : ''
  if (!target) return { skipped: false, projected: false }
  spec[target] = projectColumns(spec[target], inspected.pkIndex)
  return { skipped: false, projected: true }
}

function tailMatchesGroup(orderBy, groupCols) {
  if (!groupCols.length || orderBy.length < groupCols.length) return false
  const tail = orderBy.slice(orderBy.length - groupCols.length).map((o) => o.column)
  return tail.every((c, i) => c === groupCols[i])
}

function indexLabel(row, at) {
  const id = str(row?.id)
  return id ? `索引 ${id}` : `第 ${at + 1} 个索引`
}

function groupSignature(cols) {
  return cols.join('\u0001')
}

function rowSignature(row) {
  const orderBy = Array.isArray(row.order_by) ? row.order_by : []
  return [
    row.kind,
    row.mode,
    row.strategy,
    groupSignature(row.columns || []),
    str(row.hi),
    orderBy.map((o) => `${o.column}:${o.direction}`).join('\u0002'),
  ].join('\u0000')
}

/**
 * 全量校验一个 wire 形状的 pk_index。
 * @param {object|null} raw
 * @param {Array} columns 当前 vtable 列（{name,type,nullable,kind?}）
 * @returns {{ok:boolean, errors:{scope:string,message:string}[], warnings:string[], value:any}}
 */
export function validatePkIndex(raw, columns) {
  const errors = []
  const warnings = []
  const err = (scope, message) => errors.push({ scope, message })
  const cols = columnMap(columns)
  const declared = (name) => cols.has(name)

  if (!isPlainObject(raw)) {
    err('spec', 'pk_index 必须是对象。')
    return { ok: false, errors, warnings, value: null }
  }
  for (const k of Object.keys(raw)) {
    if (!TOP_KEYS.includes(k)) err('spec', `pk_index 出现未知键 ${k}（只允许 ${TOP_KEYS.join('/')}）。`)
  }
  if (raw.schema_version !== PK_INDEX_SCHEMA) {
    err('spec', `schema_version 必须是 ${PK_INDEX_SCHEMA}。`)
  }
  if (!('primary_key' in raw)) err('spec', 'pk_index 缺少 primary_key（无主键必须显式写 null）。')
  if (!Array.isArray(raw.indexes)) err('spec', 'pk_index.indexes 必须是数组（无索引写 []）。')

  // ── 主键 ────────────────────────────────────────────────
  let pkCols = []
  const pk = raw.primary_key
  if (pk !== null && pk !== undefined) {
    if (!isPlainObject(pk)) {
      err('pk', 'primary_key 只能是 null 或 { columns: [...] }。')
    } else {
      for (const k of Object.keys(pk)) {
        if (k !== 'columns') err('pk', `primary_key 出现未知键 ${k}（只允许 columns）。`)
      }
      if (!Array.isArray(pk.columns)) {
        err('pk', 'primary_key.columns 必须是数组。')
      } else if (!pk.columns.length) {
        err('pk', 'primary_key.columns 不能为空数组；无主键请写 primary_key: null。')
      } else {
        const seen = new Set()
        for (const item of pk.columns) {
          const name = str(item)
          if (!name) {
            err('pk', 'primary_key.columns 含空列名。')
            continue
          }
          if (seen.has(name)) err('pk', `primary_key 列 ${name} 重复。`)
          seen.add(name)
          const col = cols.get(name)
          if (!col) {
            err('pk', `primary_key 列 ${name} 不是当前虚拟表的已声明列。`)
            continue
          }
          if (!isScalarColumn(col)) err('pk', `primary_key 列 ${name} 不是可索引标量列。`)
          if (col.nullable !== false) err('pk', `primary_key 列 ${name} 必须 nullable=false（不可空）。`)
        }
        if (!errors.some((e) => e.scope === 'pk')) pkCols = pk.columns.map((c) => str(c))
      }
    }
  }

  const rows = Array.isArray(raw.indexes) ? raw.indexes : []
  if (rows.length > MAX_INDEXES) err('spec', `索引最多 ${MAX_INDEXES} 个，当前 ${rows.length} 个。`)

  const seenIds = new Set()
  const signatures = new Map()
  let primarySignature = ''
  if (pkCols.length) {
    primarySignature = rowSignature({ kind: 'hash', mode: 'strict', strategy: 'one', columns: pkCols })
    signatures.set(primarySignature, '主键')
  }
  const firstOrderBys = []
  const uniqueGroups = []
  if (pkCols.length) uniqueGroups.push({ label: '主键', columns: pkCols })

  const parsedRows = rows.map((row, at) => {
    const scope = `index:${at}`
    const label = indexLabel(row, at)
    if (!isPlainObject(row)) {
      err(scope, `${label} 必须是对象。`)
      return null
    }
    for (const k of Object.keys(row)) {
      if (!INDEX_KEYS.includes(k)) err(scope, `${label} 出现未知键 ${k}（只允许 ${INDEX_KEYS.join('/')}）。`)
    }
    const id = str(row.id)
    const kind = str(row.kind)
    if (!id) err(scope, `${label} 缺少 id。`)
    else if (!INDEX_ID_RE.test(id)) {
      err(scope, `${label} 的 id ${JSON.stringify(id)} 不合法：字母开头，1–64 位字母/数字/下划线/连字符。`)
    } else if (id === PRIMARY_INDEX_ID) {
      err(scope, `${label} 的 id 不能是保留值 ${PRIMARY_INDEX_ID}。`)
    } else if (seenIds.has(id)) {
      err(scope, `${label} 的 id 与前面的索引重复。`)
    }
    if (id) seenIds.add(id)

    if (kind !== 'hash' && kind !== 'range') {
      err(scope, `${label} 的 kind 只能是 hash 或 range（收到 ${JSON.stringify(row.kind ?? null)}）。`)
    }

    const rawCols = Array.isArray(row.columns) ? row.columns : null
    const rowCols = rawCols ? rawCols.map((c) => str(c)) : []
    if (!rawCols) err(scope, `${label} 的 columns 必须是数组。`)
    else if (!rowCols.length) err(scope, `${label} 的 columns 不能为空。`)
    if (kind === 'range' && rawCols && rowCols.length !== 1) {
      err(scope, `${label}（range）的 columns 必须恰好 1 个下界列，当前 ${rowCols.length} 个。`)
    }
    const colSeen = new Set()
    for (const name of rowCols) {
      if (!name) {
        err(scope, `${label} 的 columns 含空列名。`)
        continue
      }
      if (colSeen.has(name)) err(scope, `${label} 的 columns 列 ${name} 重复。`)
      colSeen.add(name)
      const col = cols.get(name)
      if (!col) {
        err(scope, `${label} 的列 ${name} 不是当前虚拟表的已声明列。`)
        continue
      }
      if (!isScalarColumn(col)) err(scope, `${label} 的列 ${name} 不是可索引标量列。`)
    }

    const mode = str(row.mode)
    const strategy = str(row.strategy)
    const orderBy = Array.isArray(row.order_by)
      ? row.order_by.filter(isPlainObject).map((o) => ({ column: str(o.column), direction: str(o.direction) }))
      : []

    if (kind === 'hash') {
      if (!HASH_MODES.includes(mode)) err(scope, `${label}（hash）的 mode 只能是 strict/loose。`)
      if (!HASH_STRATEGIES.includes(strategy)) err(scope, `${label}（hash）的 strategy 只能是 one/first/all。`)
      if ('hi' in row) err(scope, `${label}（hash）不接受 hi。`)
      if (!('order_by' in row) && strategy === 'first') {
        err(scope, `${label}（hash/first）必须填 order_by。`)
      }
      if ('order_by' in row && strategy !== 'first') {
        err(scope, `${label}（hash/${strategy || '?'}）不接受 order_by；只有 first 可以排序。`)
      }
    } else if (kind === 'range') {
      if (mode !== 'strict') err(scope, `${label}（range）的 mode 固定为 strict。`)
      if (!RANGE_STRATEGIES.includes(strategy)) err(scope, `${label}（range）的 strategy 只能是 one/all。`)
      if ('order_by' in row) err(scope, `${label}（range）不接受 order_by。`)
      const hi = str(row.hi)
      if (!('hi' in row) || !hi) {
        err(scope, `${label}（range）必须填 hi 上界列。`)
      } else {
        if (rowCols.length === 1 && hi === rowCols[0]) err(scope, `${label} 的 hi 不能与下界列相同。`)
        const hiCol = cols.get(hi)
        if (!hiCol) err(scope, `${label} 的 hi 列 ${hi} 不是当前虚拟表的已声明列。`)
        else if (!isScalarColumn(hiCol)) err(scope, `${label} 的 hi 列 ${hi} 不是可索引标量列。`)
        else if (hiCol.nullable === false) err(scope, `${label} 的 hi 列 ${hi} 必须允许 NULL（nullable 不能为 false）。`)
      }
      if (rowCols.length === 1) {
        const loCol = cols.get(rowCols[0])
        if (loCol && loCol.nullable !== false) {
          err(scope, `${label} 的下界列 ${rowCols[0]} 不可为空（nullable 必须为 false）。`)
        }
      }
    }

    if (Array.isArray(row.order_by)) {
      if (!orderBy.length) err(scope, `${label} 的 order_by 不能为空数组。`)
      if (orderBy.length > MAX_ORDER_BY) err(scope, `${label} 的 order_by 最多 ${MAX_ORDER_BY} 列。`)
      const obSeen = new Set()
      for (const o of orderBy) {
        if (!o.column) err(scope, `${label} 的 order_by 含空列名。`)
        else if (!declared(o.column)) err(scope, `${label} 的 order_by 列 ${o.column} 不是当前虚拟表的已声明列。`)
        if (obSeen.has(o.column)) err(scope, `${label} 的 order_by 列 ${o.column} 重复。`)
        obSeen.add(o.column)
        if (!DIRECTIONS.includes(o.direction)) err(scope, `${label} 的 order_by 列 ${o.column} 的 direction 只能是 asc/desc。`)
      }
    }

    const parsed = {
      at,
      scope,
      label,
      id,
      kind,
      columns: rowCols,
      mode,
      strategy,
      orderBy,
      hi: str(row.hi),
    }
    // 唯一键组候选：declared 非空、mode=strict、strategy=one；列全部 nullable=false
    if (
      (kind === 'hash' || kind === 'range') &&
      mode === 'strict' &&
      strategy === 'one' &&
      rowCols.length &&
      rowCols.every((name) => cols.has(name) && cols.get(name).nullable === false)
    ) {
      uniqueGroups.push({ label, columns: rowCols })
    }
    return parsed
  })

  // ── order_by 末尾唯一键组 + 同表 first 同序 ─────────────
  const orderByCanon = []
  for (const row of parsedRows) {
    if (!row || row.kind !== 'hash' || row.strategy !== 'first' || !row.orderBy.length) continue
    orderByCanon.push({ row, sig: row.orderBy.map((o) => `${o.column}:${o.direction}`).join(',') })
    if (errors.some((e) => e.scope === row.scope)) continue
    const okGroup = uniqueGroups.find((g) => tailMatchesGroup(row.orderBy, g.columns))
    if (!okGroup) {
      err(
        row.scope,
        `${row.label} 的 order_by 末尾必须完整包含同序的唯一键组（主键，或 strict/one 且列不可空的二级索引）。`,
      )
    } else if (okGroup.label !== row.label && okGroup.columns.length) {
      // 命中自身以外/自身都可以；这里只提示顺序权威是键组
      void warnings
    }
  }
  if (orderByCanon.length > 1) {
    const base = orderByCanon[0]
    for (const item of orderByCanon.slice(1)) {
      if (item.sig !== base.sig) {
        err(item.row.scope, `同表多个 first 索引必须使用同一 order_by（与 ${base.row.label} 不一致）。`)
      }
    }
  }

  // ── 完全等价规格去重（主键按 hash/strict/one 参与）──────
  for (const row of parsedRows) {
    if (!row) continue
    if (errors.some((e) => e.scope === row.scope)) continue
    if ((row.kind === 'range' && row.columns.length !== 1) || !row.id) continue
    const sig = rowSignature({
      kind: row.kind,
      mode: row.mode,
      strategy: row.strategy,
      columns: row.columns,
      hi: row.kind === 'range' ? row.hi : '',
      order_by: row.orderBy,
    })
    if (signatures.has(sig)) {
      err(row.scope, `${row.label} 与 ${signatures.get(sig)} 是完全等价的规格，不能重复声明。`)
    } else {
      signatures.set(sig, row.label)
    }
  }

  return { ok: !errors.length, errors, warnings, value: raw }
}

/**
 * 保存门禁：遍历所有 vtable 节点，旧形状/不合契约的 pk_index 直接拦下。
 * @param {Array} nodes 待提交节点（含 spec）
 * @returns {string[]} 问题清单（为空才允许 PUT）
 */
export function pkIndexSaveProblems(nodes) {
  const problems = []
  for (const node of Array.isArray(nodes) ? nodes : []) {
    if (!node || node.type !== 'vtable') continue
    const spec = node.spec && typeof node.spec === 'object' ? node.spec : {}
    const label = `${node.id || '(未命名节点)'}${node.title ? `「${node.title}」` : ''}`
    const inspected = inspectPkIndex(spec.pk_index)
    if (inspected.status === 'absent') continue
    if (inspected.status === 'legacy' || inspected.status === 'invalid') {
      problems.push(`${label}：${inspected.message}`)
      continue
    }
    const columns = Array.isArray(spec.columns) ? spec.columns : Array.isArray(spec.fields) ? spec.fields : []
    const checked = validatePkIndex(spec.pk_index, columns)
    if (!checked.ok) {
      const first = checked.errors.slice(0, 3).map((e) => e.message).join('；')
      problems.push(`${label}：${first}${checked.errors.length > 3 ? '；…' : ''}`)
    }
  }
  return problems
}

/** 弹框里从磁盘状态取初始值；legacy/invalid 时返回空状态（不允许双读）。 */
export function initialDialogState(raw) {
  const inspected = inspectPkIndex(raw)
  return inspected.status === 'ok' ? fromWire(inspected.pkIndex) : { primary: [], indexes: [] }
}

/** 生成一个不冲突的默认索引 id。 */
export function nextIndexId(indexes) {
  const used = new Set((Array.isArray(indexes) ? indexes : []).map((it) => str(it?.id)))
  used.add(PRIMARY_INDEX_ID)
  for (let i = 1; i <= 99; i += 1) {
    const id = `idx_${i}`
    if (!used.has(id)) return id
  }
  return `idx_${Date.now()}`
}

export function newIndexRow(indexes) {
  return {
    id: nextIndexId(indexes),
    kind: 'hash',
    columns: [],
    mode: 'strict',
    strategy: 'one',
    order_by: [],
    hi: '',
  }
}

/** 卡片的只读摘要文案。 */
export function describeIndex(row) {
  const parts = [`${row.kind}`, str(row.mode), str(row.strategy)]
  let text = `${row.id} · ${parts.join('/')} · ${(row.columns || []).join(', ')}`
  if (row.kind === 'range' && row.hi) text += ` .. ${row.hi}`
  if (row.kind === 'hash' && row.strategy === 'first' && row.order_by?.length) {
    text += ` · order_by ${row.order_by.map((o) => `${o.column} ${o.direction}`).join(', ')}`
  }
  return text
}
