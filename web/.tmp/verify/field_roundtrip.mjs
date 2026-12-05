// 字段编辑 round-trip 夹具（task-183）
// 把 ModelDetail.vue 里处理字段的那几个纯函数原样切出来跑，断言：
//   1) 面板读进来时，七属性（含未暴露的那些）一个不丢；
//   2) 保存时以原始字段为底，只覆盖能被改的键，未暴露属性原样带回；
//   3) 未知类型（如 json / any / 自定义带精度写法）按原值保留，不被改写成某一类；
//   4) 反证：换回「整体替换」的老写法，同一组断言必红。
// 用法（在 web/ 下）：node .tmp/verify/field_roundtrip.mjs
import { readFileSync, writeFileSync, rmSync, existsSync } from 'node:fs'
import { join, resolve, dirname } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'

const here = dirname(fileURLToPath(import.meta.url))
const web = resolve(here, '../..')
const vuePath = resolve(web, 'src/views/prod/ModelDetail.vue')
const src = readFileSync(vuePath, 'utf8').split('\n')

function sliceFn(name) {
  const head = `function ${name}(`
  const starts = src.map((l, i) => (l.startsWith(head) ? i : -1)).filter((i) => i >= 0)
  if (starts.length !== 1) throw new Error(`${name}: 期望 1 处定义，实际 ${starts.length}`)
  const s = starts[0]
  let e = s
  while (e < src.length && src[e] !== '}') e++
  if (e >= src.length) throw new Error(`${name}: 找不到顶格的收尾 }`)
  return src.slice(s, e + 1).join('\n')
}

function sliceConstArray(name) {
  const head = `const ${name} = [`
  const starts = src.map((l, i) => (l.startsWith(head) ? i : -1)).filter((i) => i >= 0)
  if (starts.length !== 1) throw new Error(`${name}: 期望 1 处定义，实际 ${starts.length}`)
  const s = starts[0]
  let e = s
  while (e < src.length && src[e] !== ']') e++
  if (e >= src.length) throw new Error(`${name}: 找不到收尾 ]`)
  return src.slice(s, e + 1).join('\n')
}

const parts = {
  FIELD_TYPES: sliceConstArray('FIELD_TYPES'),
  fieldTypeOptions: sliceFn('fieldTypeOptions'),
  readSpecFields: sliceFn('readSpecFields'),
  applyFields: sliceFn('applyFields'),
  nativeFieldType: sliceFn('nativeFieldType'),
}

const harnessPath = join(here, '_field_harness.generated.mjs')
writeFileSync(
  harnessPath,
  [
    "import { ref } from 'vue'",
    'const canWrite = ref(true)',
    'const dirty = ref(false)',
    'const selected = ref(null)',
    'const fieldRows = ref([])',
    'function specOf(node) {',
    "  if (!node) return {}",
    "  if (!node.spec || typeof node.spec !== 'object') node.spec = {}",
    '  return node.spec',
    '}',
    parts.FIELD_TYPES,
    parts.fieldTypeOptions,
    parts.readSpecFields,
    parts.applyFields,
    parts.nativeFieldType,
    'export { FIELD_TYPES, fieldTypeOptions, readSpecFields, applyFields, nativeFieldType, fieldRows, selected, dirty }',
    '',
  ].join('\n'),
)

const mod = await import(pathToFileURL(harnessPath).href)
const { FIELD_TYPES, fieldTypeOptions, readSpecFields, applyFields, nativeFieldType, fieldRows, selected, dirty } = mod

// ── 断言工具 ─────────────────────────────────────────────────────────────────
let pass = 0
const failures = []
function ok(cond, label, detail) {
  if (cond) {
    pass += 1
    return true
  }
  failures.push(detail ? `${label} — ${detail}` : label)
  return false
}
function deepEqual(a, b) {
  return JSON.stringify(a) === JSON.stringify(b)
}

// ── 夹具：一条带齐七属性的字段（含界面没暴露的那几个） ──────────────────────
function makeField(over) {
  return {
    name: 'order_no',
    // 业务名称（设计里必填，界面未暴露）
    title: '订单号',
    type: 'string',
    // 可空性 / 可选性
    nullable: false,
    optional: true,
    // 默认值（空值填充）
    default: 'N/A',
    // 来源声明
    source: { node: 'n_json', field: 'items[0].order_no' },
    // 业务主键 / 关联索引
    key: true,
    index: ['idx_order_no', 'idx_order_no_2'],
    ...over,
  }
}

function saveInto(node) {
  // applyFields 读的是当前选中节点（selected）；夹具里显式指过去，别让它静默跳过。
  selected.value = node
  applyFields()
}

function runThroughPanel(node) {
  // 1) 面板读进来
  fieldRows.value = readSpecFields(node.spec)
  const loaded = JSON.parse(JSON.stringify(fieldRows.value))
  // 2) 原样保存一次（用户什么都没改）
  saveInto(node)
  const savedAsIs = JSON.parse(JSON.stringify(node.spec.fields))
  return { loaded, savedAsIs }
}

// ── 用例 1：什么都没改，保存后逐键相等（含未暴露属性） ──────────────────────
{
  const field = makeField()
  const node = { id: 'vt1', type: 'vtable', spec: { fields: [field] } }
  const { loaded, savedAsIs } = runThroughPanel(node)
  ok(loaded.length === 1, '1.1 读进来 1 条字段')
  ok(deepEqual(loaded[0].raw, field), '1.2 读进来的 raw 与原字段逐键相等', JSON.stringify(loaded[0].raw))
  ok(deepEqual(savedAsIs[0], field), '1.3 原样保存后与原字段逐键相等', JSON.stringify(savedAsIs[0]))
  for (const k of ['name', 'title', 'type', 'nullable', 'optional', 'default', 'source', 'key', 'index']) {
    ok(deepEqual(savedAsIs[0][k], field[k]), `1.4 键 ${k} 保留`, `期望 ${JSON.stringify(field[k])} 实际 ${JSON.stringify(savedAsIs[0][k])}`)
  }
  ok(Object.keys(savedAsIs[0]).length === Object.keys(field).length, '1.5 键的个数不变（没被加键也没被删键）')
}

// ── 用例 2：改一个字段的类型，其它属性全部原样带回 ──────────────────────────
{
  const a = makeField()
  const b = makeField({ name: 'amount', title: '金额', type: 'float', key: false, index: null, default: 0, source: 'custom' })
  const node = { id: 'vt1', type: 'vtable', spec: { fields: [a, b] } }
  fieldRows.value = readSpecFields(node.spec)
  fieldRows.value[0].type = 'decimal'
  saveInto(node)
  const out = node.spec.fields
  ok(out.length === 2, '2.1 两条字段都在')
  ok(out[0].type === 'decimal', '2.2 用户改的类型写进去了')
  for (const k of ['name', 'title', 'nullable', 'optional', 'default', 'source', 'key', 'index']) {
    ok(deepEqual(out[0][k], a[k]), `2.3 改类型时 ${k} 不被丢掉`, `期望 ${JSON.stringify(a[k])} 实际 ${JSON.stringify(out[0][k])}`)
  }
  ok(deepEqual(out[1], b), '2.4 没动的那条逐键相等', JSON.stringify(out[1]))
}

// ── 用例 3：改字段名 + 表达式/清洗，其它属性仍原样带回 ──────────────────────
{
  const f = makeField({ expr: 'items[0].order_no', clean: 'trim' })
  const node = { id: 'vt1', type: 'vtable', spec: { fields: [f] } }
  fieldRows.value = readSpecFields(node.spec)
  fieldRows.value[0].name = 'order_code'
  fieldRows.value[0].expr = '$uppercase(items[0].order_no)'
  fieldRows.value[0].clean = 'upper'
  saveInto(node)
  const out = node.spec.fields[0]
  ok(out.name === 'order_code', '3.1 改名生效')
  ok(out.expr === '$uppercase(items[0].order_no)', '3.2 表达式生效')
  ok(out.clean === 'upper', '3.3 清洗方式生效')
  for (const k of ['title', 'nullable', 'optional', 'default', 'source', 'key', 'index']) {
    ok(deepEqual(out[k], f[k]), `3.4 改名/改表达式时 ${k} 不被丢掉`, `期望 ${JSON.stringify(f[k])} 实际 ${JSON.stringify(out[k])}`)
  }
}

// ── 用例 4：清空表达式/清洗 = 删键，但不是丢别的属性 ────────────────────────
{
  const f = makeField({ expr: 'a.b', clean: 'trim' })
  const node = { id: 'vt1', type: 'vtable', spec: { fields: [f] } }
  fieldRows.value = readSpecFields(node.spec)
  fieldRows.value[0].expr = ''
  fieldRows.value[0].clean = ''
  saveInto(node)
  const out = node.spec.fields[0]
  ok(!('expr' in out), '4.1 清空表达式后不留空串')
  ok(!('clean' in out), '4.2 清空清洗方式后不留空串')
  for (const k of ['title', 'nullable', 'optional', 'default', 'source', 'key', 'index']) {
    ok(deepEqual(out[k], f[k]), `4.3 清空表达式/清洗时 ${k} 仍在`)
  }
}

// ── 用例 5：未知类型按原值保留，不被改写成某一类 ─────────────────────────────
{
  const unknownTypes = ['json', 'any', 'geometry', 'decimal(12,2)', 'string(32)']
  for (const t of unknownTypes) {
    const f = makeField({ name: `c_${t.replace(/[^a-z0-9]/gi, '_')}`, type: t })
    const node = { id: 'vt1', type: 'vtable', spec: { fields: [f] } }
    const rows = readSpecFields(node.spec)
    ok(rows[0].type === t, `5.1 读到类型 ${t} 原值保留`, `实际 ${JSON.stringify(rows[0].type)}`)
    const opts = fieldTypeOptions(rows[0].type)
    ok(opts.some((o) => o.value === t), `5.2 下拉里能看到类型 ${t}`)
    ok(FIELD_TYPES.every((o) => o.value !== t) ? opts[opts.length - 1].raw === true : true, `5.3 非标准类型标为原样保留（${t}）`)
    fieldRows.value = rows
    saveInto(node)
    ok(node.spec.fields[0].type === t, `5.4 保存后类型 ${t} 没被改写`, `实际 ${JSON.stringify(node.spec.fields[0].type)}`)
    ok(deepEqual(node.spec.fields[0], f), `5.5 类型 ${t} 的字段逐键不变`, JSON.stringify(node.spec.fields[0]))
  }
  // 标准七类不该出现多余的「原样保留」项
  for (const t of FIELD_TYPES.map((x) => x.value)) {
    const opts = fieldTypeOptions(t)
    ok(opts.length === FIELD_TYPES.length && !opts.some((o) => o.raw), `5.6 标准类型 ${t} 的下拉只有七项`)
  }
  ok(fieldTypeOptions('').length === FIELD_TYPES.length, '5.7 空类型也给标准七项')
}

// ── 用例 6：类型词表与平台七类一致（对齐后端 PLATFORM_TYPES） ────────────────
{
  const values = FIELD_TYPES.map((t) => t.value)
  const expected = ['int', 'float', 'decimal', 'string', 'bool', 'date', 'datetime']
  ok(deepEqual(values.slice().sort(), expected.slice().sort()), '6.1 类型词表 = 平台七类标量', values.join(','))
  ok(!values.includes('json'), '6.2 下拉里没有 json')
  ok(!values.includes('any'), '6.3 下拉里没有 any')
  ok(values.includes('decimal') && values.includes('date'), '6.4 补上了 decimal 与 date')
}

// ── 用例 7：原生类型折算到七类 ───────────────────────────────────────────────
{
  const cases = [
    ['int', 'int'], ['bigint', 'int'], ['serial', 'int'], ['INT4', 'int'],
    ['float', 'float'], ['double precision', 'float'], ['real', 'float'],
    ['numeric', 'decimal'], ['decimal(12,2)', 'decimal'], ['money', 'decimal'],
    ['varchar(64)', 'string'], ['text', 'string'], ['json', 'string'], ['jsonb', 'string'],
    ['bool', 'bool'], ['boolean', 'bool'],
    ['date', 'date'],
    ['timestamp', 'datetime'], ['timestamptz', 'datetime'], ['datetime', 'datetime'],
    ['', 'string'],
  ]
  for (const [raw, want] of cases) {
    ok(nativeFieldType(raw) === want, `7.x nativeFieldType(${JSON.stringify(raw)}) = ${want}`, `实际 ${nativeFieldType(raw)}`)
  }
  ok(cases.every(([, want]) => FIELD_TYPES.some((t) => t.value === want)), '7.y 折算结果都落在七类里')
}

// ── 用例 8：新加的字段（没有原字段）也能正常保存 ─────────────────────────────
{
  const node = { id: 'vt1', type: 'vtable', spec: {} }
  fieldRows.value = [{ name: 'new_col', type: 'int', expr: '', clean: '', raw: null }]
  saveInto(node)
  ok(deepEqual(node.spec.fields, [{ name: 'new_col', type: 'int' }]), '8.1 新字段只落 name/type', JSON.stringify(node.spec.fields))
}

// ── 反证：换回「整体替换」的老写法，上面这些断言必红 ────────────────────────
{
  // 老写法（task-183 修复前）：读进来只留四个键，保存时整体替换
  const legacyRead = (spec) =>
    (Array.isArray(spec?.fields) ? spec.fields : [])
      .filter((f) => f && typeof f === 'object')
      .map((f) => ({
        name: String(f.name || ''),
        type: FIELD_TYPES.some((t) => t.value === f.type) ? f.type : 'any',
        expr: String(f.expr || ''),
        clean: String(f.clean || ''),
      }))
  const legacyApply = (node, rows) => {
    node.spec.fields = rows
      .map((f) => {
        const name = String(f.name || '').trim()
        if (!name) return null
        const row = { name, type: String(f.type || 'any') }
        if (String(f.expr || '').trim()) row.expr = String(f.expr).trim()
        if (String(f.clean || '').trim()) row.clean = String(f.clean).trim()
        return row
      })
      .filter(Boolean)
  }

  const field = makeField()
  const node = { id: 'vt1', type: 'vtable', spec: { fields: [field] } }
  const rows = legacyRead(node.spec)
  legacyApply(node, rows)
  const out = node.spec.fields[0]

  const lost = ['title', 'nullable', 'optional', 'default', 'source', 'key', 'index'].filter((k) => !(k in out))
  ok(lost.length > 0, '反证 A：整体替换会丢掉未暴露属性', `丢掉的键：${lost.join(',') || '（无，反证失效）'}`)
  ok(!deepEqual(out, field), '反证 B：整体替换后与原字段不再逐键相等')

  const unknownNode = { id: 'vt2', type: 'vtable', spec: { fields: [makeField({ type: 'json' })] } }
  const unknownRows = legacyRead(unknownNode.spec)
  ok(unknownRows[0].type === 'any', '反证 C：整体替换会把未知类型 json 改写成 any', `实际 ${unknownRows[0].type}`)
  legacyApply(unknownNode, unknownRows)
  ok(unknownNode.spec.fields[0].type === 'any', '反证 D：整体替换保存后 json 变成 any（原值丢了）')

  console.log('反证（老写法）实际输出：')
  console.log('  丢掉的属性：', lost.join(', ') || '（无）')
  console.log('  保存后字段：', JSON.stringify(out))
  console.log('  未知类型读回 →', JSON.stringify(unknownRows[0].type), '，保存后 →', JSON.stringify(unknownNode.spec.fields[0].type))
}

rmSync(harnessPath, { force: true })

console.log('')
console.log(`断言通过 ${pass} 条`)
if (failures.length) {
  console.log(`失败 ${failures.length} 条：`)
  failures.forEach((f) => console.log('  ✗ ' + f))
  console.log('FAILED')
  process.exit(1)
}
console.log('PASSED: 字段编辑 round-trip（七属性逐键保留 + 未知类型原值保留）')
if (!existsSync(harnessPath)) console.log('（临时夹具已清理）')
