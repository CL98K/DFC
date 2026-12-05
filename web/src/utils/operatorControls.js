const own = (value, key) => Object.prototype.hasOwnProperty.call(value, key)
const controls = new Set(['input', 'select', 'iselect'])
const sourceKinds = new Set(['expression', 'function_literal', 'regex_literal', 'string_literal', 'literal', 'expression_string_literal'])

export function typedLiteral(value) {
  if (value === null) return 'null'
  if (typeof value === 'string' || typeof value === 'boolean') return JSON.stringify(value)
  if (typeof value === 'number' && Number.isFinite(value)) {
    if (Number.isInteger(value) && !Number.isSafeInteger(value)) throw new Error('Unsafe numeric option: exact source is unavailable')
    return Object.is(value, -0) ? '-0' : String(value)
  }
  throw new Error('Expected a typed scalar literal')
}

export function validateCallSpec(spec) {
  if (!spec || !/^\$[A-Za-z_][A-Za-z0-9_]*$/.test(spec.callable || '') || !Array.isArray(spec.parameters)) throw new Error('Missing canonical call_spec')
  if (spec.effective_engine !== 'dcg' || !spec.source || !Number.isInteger(spec.min_args) || spec.min_args < 0 ||
      !(spec.max_args === null || (Number.isInteger(spec.max_args) && spec.max_args >= spec.min_args))) {
    throw new Error('Invalid DCG call_spec')
  }
  const names = new Set()
  for (const p of spec.parameters) {
    if (!p || !p.name || names.has(p.name) || typeof p.domain !== 'string' || !p.domain ||
        typeof p.required !== 'boolean' || typeof p.variadic !== 'boolean' || !controls.has(p.control) || !sourceKinds.has(p.source_kind)) {
      throw new Error('Invalid canonical call parameter')
    }
    names.add(p.name)
    if (p.control !== 'input') {
      if (!Array.isArray(p.options) || !p.options.length) throw new Error('Missing typed control options')
      for (const option of p.options) {
        if (typeof option?.label !== 'string' || !own(option, 'value')) throw new Error('Invalid typed option')
        typedLiteral(option.value)
      }
    }
  }
  return spec
}

export function initialArgument(parameter) {
  // No implicit default, first option, null, or empty string selection.
  const kind = parameter.source_kind
  const mode = parameter.control === 'select' ? 'option'
    : kind === 'function_literal' || kind === 'regex_literal' ? 'source'
      : kind === 'string_literal' || kind === 'expression_string_literal' ? 'text'
        : kind === 'literal' ? 'json' : 'expression'
  return { provided: false, mode, text: '', optionIndex: null }
}

export function argumentModes(parameter) {
  if (parameter.control === 'select') return ['option']
  const kind = parameter.source_kind
  const modes = kind === 'function_literal' || kind === 'regex_literal' ? ['source']
    : kind === 'string_literal' || kind === 'expression_string_literal' ? ['text']
      : kind === 'literal' ? ['json'] : ['expression', 'text', 'json']
  return parameter.control === 'iselect' ? ['option', ...modes] : modes
}

export function defaultText(parameter) {
  if (own(parameter, 'default')) return parameter.default !== null && typeof parameter.default === 'object'
    ? JSON.stringify(parameter.default) : typedLiteral(parameter.default)
  if (parameter.default_kind) return parameter.default_kind
  if (parameter.default_by) return JSON.stringify(parameter.default_by)
  return 'none'
}

export function argumentSource(parameter, state) {
  if (!state?.provided) {
    if (parameter.required) throw new Error(`${parameter.name}: required argument is missing`)
    return null
  }
  if (parameter.control === 'select' && state.mode !== 'option') throw new Error(`${parameter.name}: select requires a declared option`)
  if (!argumentModes(parameter).includes(state.mode)) throw new Error(`${parameter.name}: invalid input mode`)
  if (state.mode === 'option') {
    if (!Number.isInteger(state.optionIndex) || !own(parameter.options || [], state.optionIndex)) throw new Error(`${parameter.name}: choose an option explicitly`)
    return typedLiteral(parameter.options[state.optionIndex].value)
  }
  const raw = String(state.text ?? '')
  if (state.mode === 'text') return JSON.stringify(raw)
  if (state.mode === 'json') {
    try { JSON.parse(raw) } catch { throw new Error(`${parameter.name}: invalid JSON literal`) }
    // Validate but never reserialize: large integers and decimal lexemes remain exact.
    return raw.trim()
  }
  if (!raw.trim()) throw new Error(`${parameter.name}: expression source is empty`)
  if (parameter.source_kind === 'function_literal' && !/^function\s*\(/.test(raw.trim())) throw new Error(`${parameter.name}: expected function(...) { ... }`)
  if (parameter.source_kind === 'regex_literal') {
    const match = /^\/(?:\\.|[^\n])+\/([a-z]*)$/i.exec(raw.trim())
    if (!match || /[^imsx]/.test(match[1]) || new Set(match[1]).size !== match[1].length) throw new Error(`${parameter.name}: expected /pattern/imsx (no duplicate flags)`)
  }
  return raw
}

export function buildDcgCall(name, spec, values) {
  validateCallSpec(spec)
  if (name !== spec.callable) throw new Error('Expected the canonical DCG callable name from call_spec')
  const args = []
  let omitted = false
  for (let index = 0; index < spec.parameters.length; index += 1) {
    const parameter = spec.parameters[index]
    const states = parameter.variadic ? (Array.isArray(values[index]) ? values[index] : []) : [values[index]]
    if (parameter.variadic && index !== spec.parameters.length - 1) throw new Error('Variadic parameter must be last')
    for (const state of states) {
      const source = argumentSource(parameter, state)
      if (source === null) { omitted = true; continue }
      // Positional omission cannot be represented by null/undefined without changing semantics.
      if (omitted) throw new Error(`${parameter.name}: cannot supply an argument after an omitted position`)
      args.push(source)
    }
  }
  if (args.length < spec.min_args || (spec.max_args !== null && args.length > spec.max_args)) throw new Error(`Expected ${spec.min_args}..${spec.max_args ?? '*'} arguments`)
  return `${name}(${args.join(', ')})`
}
