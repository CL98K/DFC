// task-130 文案整改（第二批：模板多行文本节点 + 残余超限项）
import fs from 'node:fs'

const MD = 'src/views/prod/ModelDetail.vue'
const GC = 'src/canvas/GraphCanvas.vue'

const PAIRS = [
  [
    '草稿已被更新（其它标签页或他人保存过）。请点「刷新」取最新草稿后再保存；系统不会自动重试，以免覆盖别人的修改。',
    '草稿已被他人更新，请刷新后再保存。',
  ],
  [
    `          <div class="dim small mt12">
            发布会冻结当前草稿快照（固定使用当前草稿，第
            <b class="mono">{{ draftRevision ?? '—' }}</b> 版）。
          </div>`,
    `          <div class="dim small mt12">
            发布会冻结当前草稿（第 <b class="mono">{{ draftRevision ?? '—' }}</b> 版）。
          </div>`,
  ],
  [
    '版本列表、上线与回滚都在「版本历史」抽屉里：构建是异步的，先拿到版本号，再在抽屉里轮询状态。',
    '构建异步进行，进度到「版本历史」看。',
  ],
  ['该节点在当前草稿里不存在（可能已被他人删除）。刷新后再试。', '节点已不存在，刷新后再试。'],
  ['只收 .json 数组，最多 200 行。', '只收 .json 数组。'],
  ['暂无可选函数（等后端补齐这一组）。', '暂无可选函数。', 2],
]

const PAIRS_GC = [['空格/中键平移 · 滚轮缩放 · 双击加节点', '空格/中键平移 · 滚轮缩放']]

let bad = 0
for (const [file, pairs] of [
  [MD, PAIRS],
  [GC, PAIRS_GC],
]) {
  let src = fs.readFileSync(file, 'utf8')
  const crlf = src.includes('\r\n')
  const norm = (s) => (crlf ? s.replace(/\n/g, '\r\n') : s)
  let failed = 0
  for (const [oldRaw, newRaw, expect] of pairs) {
    const old = norm(oldRaw)
    const want = expect === undefined ? 1 : expect
    const hit = src.split(old).length - 1
    console.log(`  ${hit === want ? 'ok' : '!!'} ×${hit}/${want}  ${oldRaw.slice(0, 40).replace(/\n/g, '\\n')}`)
    if (hit !== want) {
      failed++
      continue
    }
    src = src.split(old).join(norm(newRaw))
  }
  bad += failed
  if (!failed) fs.writeFileSync(file, src, 'utf8')
  console.log(`${file}: ${fs.readFileSync(file, 'utf8').length}B（失败 ${failed}）`)
}
if (bad) {
  console.log('有未命中项，未写入的文件保持原样')
  process.exitCode = 1
}
