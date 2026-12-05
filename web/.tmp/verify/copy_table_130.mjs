// 生成 task-130 交付表：文件:行 | 原文 | 新文案 | 字数
import fs from 'node:fs'

const A = fs.readFileSync('.tmp/verify/apply_copy_130.mjs', 'utf8')
fs.writeFileSync(
  '.tmp/verify/.pairs130a.mjs',
  A.slice(A.indexOf('const MODELDETAIL'), A.indexOf('function apply(')) +
    '\nexport { MODELDETAIL, GRAPHCANVAS, NODEPALETTE }\n',
)
const B = fs.readFileSync('.tmp/verify/apply_copy_130b.mjs', 'utf8')
fs.writeFileSync(
  '.tmp/verify/.pairs130b.mjs',
  B.slice(B.indexOf('const PAIRS = ['), B.indexOf('let bad = 0')) + '\nexport { PAIRS, PAIRS_GC }\n',
)
const a = await import('./.pairs130a.mjs')
const b = await import('./.pairs130b.mjs')

const FILES = {
  MD: 'src/views/prod/ModelDetail.vue',
  GC: 'src/canvas/GraphCanvas.vue',
  NP: 'src/canvas/NodePalette.vue',
}
const srcCache = {}
const read = (f) => (srcCache[f] ||= fs.readFileSync(f, 'utf8'))
const len = (s) =>
  [...s.replace(/<[^>]+>/g, '').replace(/\$\{[^}]*\}/g, 'X').replace(/\s+/g, ' ').trim()].length
const flat = (s) => s.replace(/\s+/g, ' ').trim()
const findLine = (f, needle) => {
  const src = read(f)
  const idx = src.indexOf(needle)
  if (idx < 0) return null
  return src.slice(0, idx).split(/\r?\n/).length
}

const groups = [
  [FILES.MD, [...a.MODELDETAIL, ...b.PAIRS]],
  [FILES.GC, [...a.GRAPHCANVAS, ...b.PAIRS_GC]],
  [FILES.NP, a.NODEPALETTE],
]

let rows = 0
for (const [file, pairs] of groups) {
  console.log(`\n### ${file}`)
  const multi = []
  for (const [oldRaw, newRaw] of pairs) {
    if (!flat(newRaw)) {
      multi.push(['（整块删除）', flat(oldRaw)])
      continue
    }
    const line = findLine(file, newRaw.split('\n')[0].trim() === '' ? newRaw : newRaw.split('\n')[0])
    rows++
    console.log(`${file.replace('src/', '')}:${line} | ${flat(oldRaw).slice(0, 70)} | ${flat(newRaw)} | ${len(newRaw)}`)
  }
  for (const [tag, o] of multi) console.log(`${file.replace('src/', '')}:— | ${tag} | ${o}`)
}
console.log(`\n共 ${rows} 条文案改写`)
