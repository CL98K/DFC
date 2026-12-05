// task-130 文案整改：批量替换（每条断言命中次数，任一不符即整体不写盘）
// 用法：cd web && node ../.tmp/verify/apply_copy_130.mjs
import fs from 'node:fs'
import path from 'node:path'

const MD = 'src/views/prod/ModelDetail.vue'
const GC = 'src/canvas/GraphCanvas.vue'
const NP = 'src/canvas/NodePalette.vue'

// [old, new, expectedCount?]
const MODELDETAIL = [
  // ── 卡头引导句 ──
  ['从左侧节点树拖入节点 · 点节点右侧圆点拖线 · 选中节点后在右侧配置', '拖入节点 · 拉线相连 · 点节点配置'],
  ['只读：点节点查看它的配置', '只读：点节点看配置'],

  // ── 开始节点 ──
  ['开始节点是整张图（也就是这一个模型任务）的入口：一个模型只需要一个开始节点，下游再接输入与算子。', '整图唯一入口，后面接输入与算子。'],
  ['这里填的参数名会记进节点的结构里（<span class="mono">spec.params</span>），供上游系统在发起任务时传值；留空表示不需要外部参数。', '发起任务时要传的参数名，可留空。'],

  // ── 输入节点 ──
  ['输入节点是整条管道的入口，只声明第一层的结构（下面的字段）和一份测试样例；它不连数据源，也不需要填表名或 SQL——取数在流程的源节点上配。', '管道入口，只声明字段与样例。'],
  ['测试样例只留在浏览器里做一次试算，用来确认下游算子能跑通；不会写进草稿、也不会进日志。', '样例只在本机试算，不入草稿。'],
  ['只支持 .json，内容是一个对象数组，例如 [{"id":1,"name":"a"}]；最多 200 行、约 256KB。', '只收 .json 数组，最多 200 行。'],
  ['点「试算」会带上这些行做一次纯计算，不落库。', '试算会带上这些行，不落库。'],
  ['还没有载入测试数据；不载入也可以试算，后端会按这个节点的结构取数。', '未载入样例，也能试算。'],
  ['第一层的字段名与类型：可以手写，也可以照一份 .json 测试样例的结构填；下游虚拟表与算子按这些字段取数。', '手写或照样例生成，下游按此取数。'],

  // ── 算子节点 ──
  ['选一个已发布的算子，再把它的输入参数接到上游节点的字段上；不选表示这个节点只做数据传递。', '选一个算子；不选只做数据传递。'],
  ['算子库还没有已发布的算子；可以先保存图，稍后再回来绑定。', '还没有已发布算子，可稍后再选。'],
  ['算子「<span class="mono">{{ currentOp(selected) }}</span>」的输入输出结构由算子版本自己定义；下面的参数绑定会按它的参数声明校验。', '按 <span class="mono">{{ currentOp(selected) }}</span> 的参数声明校验。'],
  ['算子节点自己没有独立的表达式输入框：字段取值表达式写在「虚拟 TABLE」的字段上，算子自身的参数走它声明的参数名（<span class="mono">spec.params</span>）。下面是同一份函数清单，供抄写。', '取值表达式写在虚拟表的字段上。'],
  ['把算子的参数接到上游节点的字段上；保存草稿时会核对来源节点在上游、字段存在且类型对得上。', '保存时核对来源与类型。'],
  ['七类闭集里没有独立的分支节点，老模型里的分支端口仍然读得到、也还能改；新图直接用一个算子加多条出边表达分派。', '历史模型遗留，可读可改。'],

  // ── 虚拟表 ──
  ['虚拟 TABLE 在画布上定义一张「逻辑表」：字段、类型，以及每个字段怎么从上游（通常是 JSON 解析节点）的结果里取值、怎么清洗。', '定义逻辑表的字段与清洗方式。'],
  ['每个字段占两排：上面是字段名与类型，下面是取值表达式与清洗方式。', '上行字段与类型，下行取值与清洗。'],
  ['还没有字段；可以手动添加，也可以直接引用一张数据源表的表结构。', '还没有字段，可添加或引用表结构。'],
  ['取值表达式指向 JSON 解析节点的结果路径（点号分级，<span class="mono">$</span> 表示整条记录）；留空表示同名字段直接取。', '点号取路径，留空取同名字段。'],
  ['选一张已有的数据源表，直接把它的字段名与类型填进来，再按需要调整清洗方式。', '选表自动填字段与类型。'],
  ['这张表有 <b class="mono">{{ dsColumns.length }}</b> 列，点上面「引用所选表的字段」把它们填进字段定义。', '共 <b class="mono">{{ dsColumns.length }}</b> 列，点上方按钮引用。'],
  ['placeholder="取值表达式，如 items[0].name 或 $uppercase(name)"', 'placeholder="如 items[0].name"'],

  // ── 输出 / 资源 ──
  ['输出节点的结构（<span class="mono">spec.fields</span>）就是最终产出的列；下游接结束节点，模型产出的就是这些字段。', '产出列，下游接结束节点。'],
  ['placeholder="资源版本号或内容指纹"', 'placeholder="内容指纹"'],
  ['placeholder="在这张图里引用它用的名字"', 'placeholder="图内别名"'],
  ['资源节点是旁路：开始节点给每个资源各引一条边，资源再各接一条边到虚拟表；资源只声明身份与不可变版本，图上不改它的内容。', '旁路：各接一条边到虚拟表。'],
  [
    `                <div class="panel-hint">
                  上面三个键写进 <span class="mono">spec.resource_id</span> / <span class="mono">spec.resource_version</span> /
                  <span class="mono">spec.alias</span>，字段形状待后端最终确认。
                </div>
`,
    '',
  ],

  // ── 试算 / 空态 ──
  ['单节点试算（不落库、不产生包）', '单节点试算'],
  ['按当前节点与行数上限取到 0 行，可调整上限后重试。', '0 行，可调大上限再试。'],
  ['点「试算」按当前节点取数（后端为纯计算）。', '点「试算」按当前节点取数。'],
  ['在画布上点一个节点，这里会按它的类型显示对应配置；从左侧节点树拖入新节点也能开始。', '点画布上的节点查看配置。'],

  // ── 发布对话框 ──
  [
    `        发布会以 <b class="mono">第 {{ draftRevision ?? '—' }} 版</b> 的草稿快照冻结发布，
        立即返回「已受理 + 版本号」，构建结果在版本历史里轮询。`,
    `        冻结当前草稿发布，构建进度到版本历史看。`,
  ],
  ['画布校验不通过，或上一个版本仍在灰度中。先保存可运行的草稿，或等待灰度结束。', '画布校验未过，或上一版还在灰度。'],

  // ── 上线门禁对话框 ──
  ['灰度要按区块逐步放量，先填本次放量的区块数。灰度执行器尚未实现，这一步只推进发布阶段，不会真的把流量切走。', '按区块逐步放量，填本次区块数。'],
  ['灰度已受理。上线要有另一个有发布权限的账号确认，发起发布的人不能自己确认。', '需另一个有发布权限的账号确认。'],
  ["前置项都已通过。确认后线上指针会切到这个版本（当前线上：{{ model.current_version || '还没有上线版本' }}）。", "确认后切线上到该版本（当前：{{ model.current_version || '还没有上线版本' }}）。"],

  // ── 回滚对话框 ──
  [
    `        回滚会把这一版冻结时的结构恢复成一份<b>新的草稿</b>，线上正在跑的版本不受影响；
        要让改动真正生效，回滚后还要重新发布并上线。`,
    `        恢复成新草稿，线上不受影响；生效需重新发布上线。`,
  ],
  ['placeholder="回滚原因（必填，会记进操作审计）"', 'placeholder="回滚原因（必填）"'],

  // ── 快照历史抽屉 ──
  ['没能读到快照历史。关掉重开一次通常就好了；一直失败请联系管理员查看快照库。', '没读到快照历史，请重试。'],
  [
    `              只有构建成功并冻结过的版本、以及真正上线过的版本才会留下快照。
              先在版本历史里发布并让构建跑完，就会有第一份。`,
    `              发布并构建成功后会有第一份。`,
  ],
  ['差异较多，只显示了前 {{ (diffResult.changes || []).length }} 条；换更接近的两份再比。', '差异较多，只显示前 {{ (diffResult.changes || []).length }} 条。'],

  // ── 版本历史抽屉 ──
  ['<el-table-column label="草稿版本号" width="104">', '<el-table-column label="草稿版本" width="104">'],
  ['构建成功只是「构建完成」，要上线须点这一行的「上线」走发布门禁', '构建完成不等于上线，点「上线」走门禁。'],
  ['发布被受理后，构建中的版本会出现在这里；可点「刷新」轮询。', '发布后出现在这里，可点「刷新」。'],
  ['发布是异步构建：先返回版本号，构建成功后才可上线。', '构建成功后才可上线。'],

  // ── 节点类型说明（hint ≤20 字）──
  ["start: '开始节点是整张图的入口：一个模型只放一个，它的出边 = 1 条主干 + 每个资源节点一条。',", "start: '整图唯一入口。',"],
  ["input: '输入节点是管道入口：只声明第一层结构与一份测试样例，不配数据源、表名或 SQL。主干上只允许一个输入节点。',", "input: '管道入口，声明字段与样例。',"],
  [
    `  resource:
    '资源节点是旁路：声明引用的资源身份与不可变版本，各接一条边到虚拟表，由虚拟表决定怎么用这些字段。',`,
    `  resource: '旁路：不可变数据版本。',`,
  ],
  [
    `  vtable:
    '虚拟表定义一张逻辑表：字段、类型，以及每个字段怎么从上游结果里取值、怎么清洗。输入与资源节点都接到它。',`,
    `  vtable: '逻辑表：字段与清洗。',`,
  ],
  ["  operator: '算子节点挂一个已发布的算子，再把算子参数接到上游字段上。',", "  operator: '挂一个算子并绑定参数。',"],
  ["  output: '输出节点是这张图的终点：它的结构（spec.fields）就是模型最终产出的列。',", "  output: '产出列，接结束节点。',"],
  ["  end: '结束节点是整张图的终点：一个模型只放一个，不能再往下连。',", "  end: '整图终点，不能再连。',"],

  // ── 左侧节点树 hint ──
  ["{ key: 'main_input', label: '输入', type: 'input', hint: '管道入口：声明第一层结构与测试样例，不连数据源；右侧可上传 .json 测试数据' },", "{ key: 'main_input', label: '输入', type: 'input', hint: '声明字段与样例，不连数据源' },"],
  ["{ key: 'main_vtable', label: '虚拟表', type: 'vtable', hint: '定义逻辑表的字段、类型与清洗方式；输入与资源都接到它' },", "{ key: 'main_vtable', label: '虚拟表', type: 'vtable', hint: '定义字段、类型与清洗' },"],
  [
    `        hint: '声明引用的资源身份与不可变版本，各接一条边到虚拟表',`,
    `        hint: '不可变数据版本，旁路接入'`,
  ],

  // ── 发布预检文案 ──
  ["if (!list.length) return ['画布还是空的：至少要有 开始 → 输入 → 虚拟表 → 算子 → 输出 → 结束']", "if (!list.length) return ['画布为空，至少要有开始、输入、结束']"],
  ['if (count === 0) missing.push(`还缺少${label}节点：开始、输入、结束必须各有一个`)', 'if (count === 0) missing.push(`缺少${label}节点`)'],

  // ── 门禁错误提示 ──
  [
    "    return '这一步的前置条件还没满足：灰度没受理、确认的人不是另一个账号，或期间进度被人改过。按上面的清单补齐后再试；清单都通过仍失败，点「重新读取进度」后再操作。'",
    "    return '前置项未满足，按清单补齐后重试。'",
  ],
  ["    return '这次发布正在等对账，暂时不能继续推进。请联系发布管理员处理后再来。'", "    return '正在对账，请联系发布管理员。'"],
  ["    return '这个版本没有可恢复的冻结快照，换一个有快照的版本再回滚。'", "    return '该版本无快照，换一个再试。'"],
  ["  if (p === 'completed') return '这个版本已经上线，线上指针就指向它。'", "  if (p === 'completed') return '已上线。'"],
  ["  if (p === 'failed') return '这次发布没有通过，不能在这条进度上继续上线；请重新发布一个版本。'", "  if (p === 'failed') return '发布失败，请重新发布。'"],
  ["  if (p === 'unknown') return '这次发布的进度对不上，需要先对账；请联系发布管理员处理后再来。'", "  if (p === 'unknown') return '进度异常，请联系管理员。'"],
  ["  if (p === 'building') return '构建还没结束，等构建完成后再受理灰度。'", "  if (p === 'building') return '构建中，稍后再受理灰度。'"],
  ["  return '当前阶段没有可执行的下一步，点「重新读取进度」看最新进度。'", "  return '暂无下一步，点「重新读取进度」。'"],
  [
    "    return '这个版本没有可跟进的发布记录（也许是更早的构建）。换一个发布过的版本，或在版本列表点「刷新版本」后再试。'",
    "    return '这个版本没有发布记录，换一个再试。'",
  ],
  [
    "    '这一步没有生效。请点「重新读取进度」确认当前阶段后重试；仍失败请联系管理员。',",
    "    '没生效，点「重新读取进度」重试。',",
  ],
  ["    '回滚没有生效。请确认原因已填写、期间没有别人改过草稿；仍失败请联系管理员。',", "    '回滚没生效，请稍后重试。',"],

  // ── Toast（≤20 字）──
  ['ElMessage.warning(`「${explicitType}」不是可用的节点类型，已经按算子节点放置。`)', 'ElMessage.warning(`不支持该类型，已按算子放置。`)'],
  ['ElMessage.warning(`「${SINGLETON_TYPES[type]}」节点一个模型只能有一个，用图上已经有的那个就够了`)', 'ElMessage.warning(`「${SINGLETON_TYPES[type]}」只能有一个`)'],
  ["ElMessage.warning('这两个节点之间已经有一条线了')", "ElMessage.warning('这两个节点已有连线')"],
  ["ElMessage.warning('这条线会让流程绕回去（成环）；模型里不允许回边，请连到下游节点')", "ElMessage.warning('不能往回连，会成环')"],
  ['ElMessage.warning(`「${SINGLETON_TYPES[next]}」节点一个模型只能有一个`)', 'ElMessage.warning(`「${SINGLETON_TYPES[next]}」只能有一个`)'],
  ['ElMessage.success(`草稿已保存，当前版本号 ${draftRevision.value}`)', 'ElMessage.success(`草稿已保存`)'],
  ['ElMessage.warning(`画布结构还不满足发布条件（${problems.length} 处），先按画布上方的清单改好再发布`)', 'ElMessage.warning(`画布还有 ${problems.length} 处问题，先改再发布`)', 2],
  ["      message: `已受理构建：版本 ${res?.version || '—'}。构建结果稍后在版本历史里更新。`,", "      message: `已受理，构建结果见版本历史。`,"],
  ["ElMessage.success(decision === 'approve' ? '已确认，这个版本可以上线了' : '已驳回这次发布')", "ElMessage.success(decision === 'approve' ? '已确认，可以上线' : '已驳回')"],
  ['ElMessage.success(`已上线：线上版本切到 ${res?.current_version || row.version}`)', 'ElMessage.success(`已上线，线上为 ${res?.current_version || row.version}`)'],
  ['ElMessage.success(\n      `已回滚：草稿恢复为第 ${res?.new_draft_revision ?? \'—\'} 版；重新发布并上线后才会替换线上版本`,\n    )', 'ElMessage.success(`已回滚，草稿为第 ${res?.new_draft_revision ?? \'—\'} 版`)'],
  ["rollbackError.value = { message: '请先写清回滚原因，这条原因会记进操作记录。' }", "rollbackError.value = { message: '请写回滚原因。' }"],
  ["rollbackError.value = { message: '这个版本没有可跟进的发布记录，暂时不能回滚到它。' }", "rollbackError.value = { message: '该版本没有发布记录，不能回滚。' }"],
  ["ElMessage.success(`已引用 ${incoming.length} 个字段，可以再按需要调整类型与清洗方式。`)", "ElMessage.success(`已引用 ${incoming.length} 个字段`)"],

  // ── 样例文件校验 ──
  ["sampleError.value = '只支持 .json 文件：请先导出一份对象数组的 JSON 再上传。'", "sampleError.value = '只支持 .json 文件。'"],
  ['sampleError.value = `文件约 ${Math.round(file.size / 1024)} KB，超过 256 KB 上限：请只保留前 ${SAMPLE_MAX_ROWS} 行再传。`', 'sampleError.value = `文件 ${Math.round(file.size / 1024)} KB，超过 256 KB。`'],
  ["sampleError.value = '这个文件不是合法的 JSON 文本（常见原因是末尾多了逗号或用单引号）。'", "sampleError.value = '不是合法的 JSON。'"],
  ["sampleError.value = '内容必须是非空数组，每行一个对象（列名 → 值），例如 [{\"id\":1,\"name\":\"a\"}]。'", "sampleError.value = '需要非空的对象数组。'"],
  ['sampleError.value = `一共 ${data.length} 行，超过 ${SAMPLE_MAX_ROWS} 行上限：请只保留前 ${SAMPLE_MAX_ROWS} 行。`', 'sampleError.value = `共 ${data.length} 行，超过 ${SAMPLE_MAX_ROWS} 行上限。`'],

  // ── 数据源引用 ──
  ["if (!dsOptions.value.length) dsError.value = '当前没有可引用的数据源；可以手动填写字段名与类型。'", "if (!dsOptions.value.length) dsError.value = '没有可引用的数据源，可手填字段。'"],
  ['dsError.value = `没能读到数据源列表：${errInfo(e).message}；可以先手动填写字段名与类型。`', 'dsError.value = `没能读到数据源：${errInfo(e).message}`'],
  ["dsTablesError.value = `这个数据源类型还不能列举表结构${data.reason ? `（${data.reason}）` : ''}；可以手动填写字段。`", "dsTablesError.value = `不支持列举表结构${data.reason ? `（${data.reason}）` : ''}`"],
  ["dsTablesNotice.value = '这个数据源还没探测过结构，先到数据源页做一次结构探测，再回来引用。'", "dsTablesNotice.value = '先在数据源页探测结构。'"],
  ['dsTablesError.value = `没能读到这个数据源的表清单：${errInfo(e).message}；可以手动填写字段。`', 'dsTablesError.value = `没能读到表清单：${errInfo(e).message}`'],
  ["if (!dsColumns.value.length) dsColumnsError.value = '这张表没读到字段，先到数据源页重新探测一次结构。'", "if (!dsColumns.value.length) dsColumnsError.value = '没读到字段，请重新探测。'"],
  ["        ? '这张表不在结构缓存里（可能刚被改动过），先到数据源页重新探测一次再引用。'", "        ? '表结构已变，请重新探测。'"],
  ['        : `没能读到这张表的字段：${info.message}；可以手动填写。`', '        : `没能读到字段：${info.message}`'],
]

const GRAPHCANVAS = [
  ["              :title=\"'输出 · ' + (n.title || n.id) + '（拖到另一个节点建立连线）'\"", "              :title=\"'输出 · ' + (n.title || n.id) + '（拖出连线）'\""],
  ['{{ editEnabled ? \'双击画布空白处，或从左侧节点树把节点拖进来\' : \'该流程还没有可展示的节点\' }}', '{{ editEnabled ? \'双击空白处或从左侧拖入节点\' : \'该流程还没有节点\' }}'],
  ['        空格/中键拖动平移 · 滚轮缩放 · 双击空白添加 · 拖角标连线', '        空格/中键平移 · 滚轮缩放 · 双击加节点'],
  ["{ key: 'resource', label: '资源', type: 'resource', hint: '声明资源身份与版本，各接一条边到虚拟表' },", "{ key: 'resource', label: '资源', type: 'resource', hint: '旁路资源，连到虚拟表' },"],
]

const NODEPALETTE = [
  [':title="it.hint || `点击添加「${it.label}」到画布中心，或拖到画布任意位置`"', ':title="it.hint || \'点击或拖到画布添加\'"'],
]

function apply(file, pairs) {
  let src = fs.readFileSync(file, 'utf8')
  const crlf = src.includes('\r\n')
  const norm = (s) => (crlf ? s.replace(/\n/g, '\r\n') : s)
  const report = []
  let failed = 0
  for (const [oldRaw, newRaw, expectRaw] of pairs) {
    const old = norm(oldRaw)
    const nw = norm(newRaw)
    const want = expectRaw === undefined ? 1 : expectRaw
    const hit = src.split(old).length - 1
    if (hit !== want) {
      failed++
      report.push(`  !! 命中 ${hit} 次（期望 ${want}）：${oldRaw.slice(0, 60).replace(/\n/g, '\\n')}`)
      continue
    }
    src = src.split(old).join(nw)
    report.push(`  ok ×${hit}  ${oldRaw.slice(0, 44).replace(/\n/g, '\\n')}  →  ${newRaw.slice(0, 44).replace(/\n/g, '\\n')}`)
  }
  return { src, report, failed }
}

let totalFailed = 0
const outputs = []
for (const [file, pairs] of [
  [MD, MODELDETAIL],
  [GC, GRAPHCANVAS],
  [NP, NODEPALETTE],
]) {
  const before = fs.readFileSync(file, 'utf8').length
  const { src, report, failed } = apply(file, pairs)
  totalFailed += failed
  outputs.push(
    `\n=== ${file}（${pairs.length} 条，失败 ${failed}）before ${before}B ===\n` + report.join('\n'),
  )
  if (!failed) fs.writeFileSync(file, src, 'utf8')
}

console.log(outputs.join('\n'))
if (totalFailed) {
  console.log(`\n有 ${totalFailed} 条未命中：以上文件均未写入。`)
  process.exitCode = 1
} else {
  for (const [file] of [[MD], [GC], [NP]]) {
    console.log(`${file}: ${fs.readFileSync(file, 'utf8').length}B`)
  }
  console.log(path.resolve(MD), '\n全部已写入')
}
