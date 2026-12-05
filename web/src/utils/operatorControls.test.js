import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { parse, compileScript, compileTemplate } from '@vue/compiler-sfc'
import { argumentSource, buildDcgCall, defaultText, initialArgument, typedLiteral, validateCallSpec } from './operatorControls.js'

const parameter = (extra = {}) => ({ name: 'value', domain: 'V', required: true, variadic: false, source_kind: 'expression', control: 'input', ...extra })
const spec = (parameters, min_args = 1, max_args = parameters.length, callable = '$x') => ({ callable, effective_engine: 'dcg', source: 'frozen-runtime', min_args, max_args, parameters })
const text = (value, mode = 'text') => ({ provided: true, text: value, mode })

test('canonical spec only; domains are not platform field types', () => {
  assert.throws(() => validateCallSpec(null), /call_spec/)
  assert.throws(() => validateCallSpec({ callable: true, parameters: [] }), /call_spec/)
  assert.equal(validateCallSpec(spec([parameter({ domain: 'S|A<S>|null' })])).parameters[0].domain, 'S|A<S>|null')
  assert.throws(() => buildDcgCall('$map', { callable: false, parameters: [] }, []), /call_spec/)
})

test('typed options retain bool, null, numeric and string identity', () => {
  const p = parameter({ control: 'select', options: [{ label: 'true', value: true }, { label: 'true', value: 'true' }, { label: 'null', value: null }, { label: '10', value: 10 }] })
  const s = spec([p])
  assert.equal(buildDcgCall('$x', s, [{ provided: true, mode: 'option', optionIndex: 0 }]), '$x(true)')
  assert.equal(buildDcgCall('$x', s, [{ provided: true, mode: 'option', optionIndex: 1 }]), '$x("true")')
  assert.equal(buildDcgCall('$x', s, [{ provided: true, mode: 'option', optionIndex: 2 }]), '$x(null)')
  assert.equal(buildDcgCall('$x', s, [{ provided: true, mode: 'option', optionIndex: 3 }]), '$x(10)')
  assert.throws(() => buildDcgCall('$x', s, [text('offlist')]), /declared option/)
  assert.throws(() => buildDcgCall('$x', s, [{ provided: true, mode: 'option', optionIndex: null }]), /explicitly/)
  assert.throws(() => buildDcgCall('$x', s, [{ provided: true, mode: 'option', optionIndex: 99 }]), /explicitly/)
})

test('initial state never supplies defaults or auto-selects an option', () => {
  const p = parameter({ control: 'iselect', options: [{ label: 'comma', value: ',' }], default: ',' })
  const state = initialArgument(p)
  assert.equal(state.provided, false)
  assert.equal(state.optionIndex, null)
  assert.throws(() => argumentSource(p, state), /missing/)
  assert.equal(defaultText(p), '","')
})

test('iselect free text preserves spaces and explicit empty strings', () => {
  const p = parameter({ control: 'iselect', options: [{ label: 'comma', value: ',' }] })
  assert.equal(argumentSource(p, text('  custom  ')), '"  custom  "')
  assert.equal(argumentSource(p, text('')), '""')
})

test('missing, null, undefined default and positional holes remain distinct', () => {
  const p = parameter({ required: false, default_kind: 'undefined' })
  assert.equal(defaultText(p), 'undefined')
  assert.equal(buildDcgCall('$x', spec([p], 0), [initialArgument(p)]), '$x()')
  assert.equal(buildDcgCall('$x', spec([p], 0), [text('null', 'json')]), '$x(null)')
  assert.throws(() => buildDcgCall('$x', spec([p, parameter({ name: 'later', required: false })], 0), [initialArgument(p), text('yes')]), /omitted position/)
})

test('function and regex source are not quoted; lookup strings are quoted', () => {
  const f = parameter({ domain: 'F', source_kind: 'function_literal' })
  const r = parameter({ domain: 'regex', source_kind: 'regex_literal' })
  assert.equal(argumentSource(f, text('function($v) { $v + 1 }', 'source')), 'function($v) { $v + 1 }')
  assert.equal(argumentSource(r, text('/a\\/b/i', 'source')), '/a\\/b/i')
  assert.throws(() => argumentSource(f, text('function($v) { $v }')), /invalid input mode/)
  assert.throws(() => argumentSource(f, text('"callback"', 'source')), /expected function/)
  assert.throws(() => argumentSource(r, text('/pattern/g', 'source')), /expected/)
  assert.throws(() => argumentSource(r, text('/pattern/ii', 'source')), /expected/)
  assert.equal(argumentSource(parameter({ source_kind: 'expression_string_literal' }), text('left.id == right.id')), '"left.id == right.id"')
  assert.equal(argumentSource(parameter({ source_kind: 'string_literal' }), text(' table ')), '" table "')
  assert.equal(argumentSource(parameter({ source_kind: 'literal' }), text('["key", null]', 'json')), '["key", null]')
})

test('numeric text never roundtrips through Number; unsafe received options fail', () => {
  const p = parameter()
  assert.equal(argumentSource(p, text('900719925474099312345', 'json')), '900719925474099312345')
  assert.equal(argumentSource(p, text('0.123456789012345678901', 'json')), '0.123456789012345678901')
  assert.equal(argumentSource(p, text('900719925474099312345', 'expression')), '900719925474099312345')
  assert.throws(() => typedLiteral(9007199254740992), /Unsafe/)
})

test('canonical callable identity and initial literal modes', () => {
  assert.throws(() => buildDcgCall('$other', spec([] , 0), []), /canonical/)
  assert.equal(initialArgument(parameter({ control: 'select', options: [] })).mode, 'option')
  assert.equal(initialArgument(parameter({ source_kind: 'literal' })).mode, 'json')
  assert.equal(defaultText({ default: {} }), '{}')
})

for (const filename of ['Operators.vue', 'ModelDetail.vue']) {
  test(`${filename} compiles and reads canonical detail contracts only`, () => {
    const source = readFileSync(new URL(`../views/prod/${filename}`, import.meta.url), 'utf8')
    const { descriptor, errors } = parse(source)
    assert.deepEqual(errors, [])
    const script = compileScript(descriptor, { id: filename })
    const template = compileTemplate({ source: descriptor.template.content, filename, id: filename, compilerOptions: { bindingMetadata: script.bindings } })
    assert.deepEqual(template.errors, [])
    assert.doesNotMatch(source, /(?:data|detail)\??\.(?:input|output)_schema/)
    if (filename === 'Operators.vue') {
      assert.match(source, /field\.control = row\.control \|\| 'input'/)
      assert.doesNotMatch(source, /controlExplicit/)
    } else {
      assert.match(source, /operatorCallSpec\.value = validateCallSpec\(detail\?\.call_spec\)/)
      assert.match(source, /buildDcgCall\(callEditor\.value\.name/)
      assert.match(source, /insertExprSource\(callPreview\.value\.source/)
      assert.doesNotMatch(source, /spec\.call_args\s*=/)
    }
  })
}

test('variadic arguments preserve order and arity', () => {
  const p = parameter({ variadic: true })
  assert.equal(buildDcgCall('$merge', spec([p], 1, null, '$merge'), [[text('$.a', 'expression'), text('$.b', 'expression')]]), '$merge($.a, $.b)')
  assert.throws(() => buildDcgCall('$merge', spec([p], 1, null, '$merge'), [[]]), /Expected/)
})
