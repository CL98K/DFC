// 文案长度审计：抽出三份 SFC 里的中文字符串字面量与模板文本，按字数降序打印
// 用法：cd web && node .tmp/verify/copy_audit.mjs [最小字数=14]
import fs from 'node:fs'

const FILES = [
  'src/views/prod/ModelDetail.vue',
  'src/canvas/GraphCanvas.vue',
  'src/canvas/NodePalette.vue',
]
const MIN = Number(process.argv[2] || 14)
const count = (s) => [...s.replace(/<[^>]+>/g, '')].length
const CJK = /[\u4e00-\u9fa5]/

let total = 0
const rows = []
for (const file of FILES) {
  const lines = fs.readFileSync(file, 'utf8').split(/\r?\n/)
  lines.forEach((line, i) => {
    // 引号字符串（去掉模板插值）
    const strRe = /'([^'\\]|\\.)*'|"([^"\\]|\\.)*"|`([^`\\]|\\.)*`/g
    let m
    while ((m = strRe.exec(line))) {
      const raw = m[0].slice(1, -1)
      if (!CJK.test(raw)) continue
      const txt = raw.replace(/\$\{[^}]*\}/g, 'X')
      total++
      const n = count(txt)
      if (n >= MIN) rows.push({ file, line: i + 1, n, txt })
    }
    // 模板纯文本（> 与 < 之间）
    const textRe = />([^<>{}]+)</g
    while ((m = textRe.exec(line))) {
      const txt = m[1].trim()
      if (!CJK.test(txt)) continue
      total++
      const n = count(txt)
      if (n >= MIN) rows.push({ file, line: i + 1, n, txt })
    }
  })
}

rows.sort((a, b) => b.n - a.n)
for (const r of rows) console.log(`${r.file.replace('src/', '')}:${r.line}\t${r.n}字\t${r.txt}`)
console.log(`\n总含中文字符串 ${total} 条，≥${MIN} 字 ${rows.length} 条`)
