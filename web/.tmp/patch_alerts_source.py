# -*- coding: utf-8 -*-
"""task-206：「执行」列 -> 「来源」列，按优先级给出可点目标。

一次性脚本：每处替换先断言出现次数，任一 mismatch 直接退出且不写文件。
"""
import io
import sys

P = r"C:\Users\black\Desktop\WorkerSpace\DFC\web\src\views\prod\Alerts.vue"
# 目标文件是 CRLF；用默认 universal newline 读成 \n 再以 CRLF 写回，避免整文件换行被改。
s = io.open(P, encoding="utf-8").read()
orig = s


def rep(old, new, n=1):
    global s
    got = s.count(old)
    if got != n:
        sys.stderr.write("MISMATCH (expect %d, got %d):\n%s\n" % (n, got, old[:400]))
        sys.exit(1)
    s = s.replace(old, new)


# 1) 表格列「执行」->「来源」
OLD_COL = u'''            <el-table-column label="\u6267\u884c" min-width="130" show-overflow-tooltip>
              <template #default="{ row }">
                <router-link
                  v-if="row.execution_id"
                  class="link mono small"
                  :to="`/executions/${encodeURIComponent(row.execution_id)}`"
                  :title="`\u6253\u5f00\u6267\u884c\u8be6\u60c5 \u00b7 ${row.execution_id}`"
                  @click.stop
                >{{ shortId(row.execution_id) }}</router-link>
                <span v-else-if="row.node_id || row.target" class="mono small">{{ row.node_id || row.target }}</span>
                <span v-else class="dim small">\u2014</span>
              </template>
            </el-table-column>
'''

NEW_COL = u'''            <el-table-column label="\u6765\u6e90" min-width="130" show-overflow-tooltip>
              <template #header>
                <el-tooltip
                  placement="top"
                  content="\u6267\u884c\u3001\u6d41\u7a0b\u70b9\u8fdb\u8be6\u60c5\u9875\uff1b\u8282\u70b9\u3001\u4e1a\u52a1\u7a7a\u95f4\u3001\u6570\u636e\u6e90\u70b9\u5230\u5bf9\u5e94\u5217\u8868\uff08\u8fd9\u4e09\u4e2a\u9875\u9762\u76ee\u524d\u4e0d\u652f\u6301\u6309 id \u5b9a\u4f4d\uff09\uff1b\u6ca1\u6709\u53ef\u8df3\u9875\u9762\u65f6\u53ea\u5c55\u793a target \u539f\u6587"
                >
                  <span>\u6765\u6e90</span>
                </el-tooltip>
              </template>
              <template #default="{ row }">
                <router-link
                  v-if="sourceOf(row).kind === 'execution'"
                  class="link mono small"
                  :to="`/executions/${encodeURIComponent(sourceOf(row).id)}`"
                  :title="`\u6253\u5f00\u6267\u884c\u8be6\u60c5 \u00b7 ${sourceOf(row).id}`"
                  @click.stop
                >{{ shortId(sourceOf(row).id) }}</router-link>
                <router-link
                  v-else-if="sourceOf(row).kind === 'flow'"
                  class="link mono small"
                  :to="`/flows/${encodeURIComponent(sourceOf(row).id)}`"
                  :title="`\u6253\u5f00\u6d41\u7a0b\u8be6\u60c5 \u00b7 ${sourceOf(row).id}`"
                  @click.stop
                >{{ shortId(sourceOf(row).id) }}</router-link>
                <router-link
                  v-else-if="sourceOf(row).kind === 'node'"
                  class="link mono small"
                  to="/nodes"
                  :title="`\u6253\u5f00\u8282\u70b9\u7ba1\u7406\u5217\u8868 \u00b7 ${sourceOf(row).text}\uff08\u8282\u70b9\u9875\u6682\u4e0d\u652f\u6301\u6309 id \u5b9a\u4f4d\uff09`"
                  @click.stop
                >{{ sourceOf(row).text }}</router-link>
                <router-link
                  v-else-if="sourceOf(row).kind === 'workspace'"
                  class="link mono small"
                  to="/workspaces"
                  :title="`\u6253\u5f00\u4e1a\u52a1\u7a7a\u95f4\u5217\u8868 \u00b7 ${sourceOf(row).text}\uff08\u4e1a\u52a1\u7a7a\u95f4\u9875\u6682\u4e0d\u652f\u6301\u6309 id \u5b9a\u4f4d\uff09`"
                  @click.stop
                >{{ sourceOf(row).text }}</router-link>
                <router-link
                  v-else-if="sourceOf(row).kind === 'datasource'"
                  class="link mono small"
                  to="/datasources"
                  :title="`\u6253\u5f00\u6570\u636e\u6e90\u7ba1\u7406\u5217\u8868 \u00b7 ${sourceOf(row).text}\uff08\u6570\u636e\u6e90\u9875\u6682\u4e0d\u652f\u6301\u6309 id \u5b9a\u4f4d\uff09`"
                  @click.stop
                >{{ sourceOf(row).text }}</router-link>
                <span v-else-if="sourceOf(row).text" class="mono small">{{ sourceOf(row).text }}</span>
                <span v-else class="dim small">\u2014</span>
              </template>
            </el-table-column>
'''
rep(OLD_COL, NEW_COL)

# 2) script：shortId 之后插入来源判定 helper（复刻后端 _execution_ref 的存量语义）
OLD_FN = u'''/** \u6267\u884c ID \u592a\u957f\uff0c\u5217\u8868\u91cc\u53ea\u7559\u524d 8 \u4f4d\uff0c\u5b8c\u6574\u503c\u653e title */
function shortId(id) {
  const text = String(id || '')
  return text.length > 10 ? `${text.slice(0, 8)}\u2026` : text
}
'''

NEW_FN = u'''/** \u6267\u884c ID \u592a\u957f\uff0c\u5217\u8868\u91cc\u53ea\u7559\u524d 8 \u4f4d\uff0c\u5b8c\u6574\u503c\u653e title */
function shortId(id) {
  const text = String(id || '')
  return text.length > 10 ? `${text.slice(0, 8)}\u2026` : text
}

/**
 * \u300c\u6765\u6e90\u300d\u5217\u7684\u8df3\u8f6c\u76ee\u6807\u3002
 *
 * \u540e\u7aef DTO \u53ef\u7528\u7684\u952e\uff08\u89c1 dfc/services/system/alerts.py \u7684 shape_detail\uff09\uff1a
 * execution_id / node_id / workspace_id / flow_id / resource_kind / resource_type /
 * resource_id / state_domain / target\u3002\u6ce8\u610f resource_id \u5728\u540e\u7aef\u5df2\u88ab\u56de\u586b\u4e3a
 * `resource_id or execution_id or target`\uff0c\u6240\u4ee5\u4e0d\u80fd\u5355\u62ff\u5b83\u5f53\u300c\u6570\u636e\u6e90 id\u300d\u3002
 *
 * \u4f18\u5148\u7ea7\uff1a\u6267\u884c \u2192 \u8282\u70b9 \u2192 \u4e1a\u52a1\u7a7a\u95f4 \u2192 \u6d41\u7a0b \u2192 \u6570\u636e\u6e90 \u2192 \u7eaf\u6587\u672c target\u3002
 * \u8282\u70b9 / \u4e1a\u52a1\u7a7a\u95f4 / \u6570\u636e\u6e90\u53ea\u80fd\u70b9\u5230\u5217\u8868\uff1aweb/src/router/index.js \u7684\u8be6\u60c5\u8def\u7531\u53ea\u6709
 * /models/:id\u3001/flows/:id\u3001/executions/:id\uff0c\u4e14\u8fd9\u4e09\u4e2a\u5217\u8868\u9875\u90fd\u6ca1\u6709\u8bfb route.query \u505a\u5b9a\u4f4d\u3002
 */
const NUMERIC_ONLY = /^\\d+$/
const NODE_RESOURCE_KINDS = new Set([
  'node',
  'node_operation',
  'deploy',
  'install',
  'upgrade',
  'stop',
  'uninstall',
  'drain',
  'resume',
])

/** \u590d\u523b\u540e\u7aef _execution_ref\uff1a\u6ca1\u6709 execution_id \u65f6\uff0c\u6267\u884c\u57df\u7684\u6587\u672c\u578b target \u5c31\u662f\u6267\u884c id\u3002
 *  \u4e24\u4e2a\u4f8b\u5916\uff1a\u7eaf\u6570\u5b57 target \u4e0d\u5f53 id\uff1b\u8282\u70b9\u57df\u4e0d\u8d70\u8fd9\u6761\u515c\u5e95\uff08\u540e\u7aef _state_domain \u628a
 *  resource_kind=node / node_operation \u4e5f\u5f52\u5230 execution \u57df\uff0c\u4f46\u628a\u8282\u70b9\u540d\u5f53\u6267\u884c id \u4f1a\u94fe\u5230\u4e0d\u5b58\u5728\u7684\u6267\u884c\uff09\u3002
 */
function executionRefOf(row) {
  const explicit = String(row?.execution_id || '').trim()
  if (explicit) return explicit
  const target = String(row?.target || '').trim()
  if (!target || NUMERIC_ONLY.test(target)) return ''
  if (String(row?.node_id || '').trim()) return ''
  const kind = String(row?.resource_kind || '').trim().toLowerCase()
  if (NODE_RESOURCE_KINDS.has(kind)) return ''
  const domain = String(row?.state_domain || '').trim()
  const type = String(row?.type || '').trim().toLowerCase()
  const executionDomain =
    domain === 'execution' ||
    kind === 'execution' ||
    kind === 'step' ||
    ['source', 'exec', 'step', 'lease', 'recover'].some((prefix) => type.startsWith(prefix))
  return executionDomain ? target : ''
}

/** \u4e00\u884c\u544a\u8b66\u5bf9\u5e94\u7684\u53ef\u8df3\u6765\u6e90\uff1a{ kind, id, text }\uff0ckind \u4e3a none \u65f6\u53ea\u5c55\u793a\u6587\u672c\u3002 */
function sourceOf(row) {
  if (!row) return { kind: 'none', id: '', text: '' }
  const executionId = executionRefOf(row)
  if (executionId) return { kind: 'execution', id: executionId, text: executionId }
  const nodeId = String(row.node_id || '').trim()
  if (nodeId) return { kind: 'node', id: nodeId, text: nodeId }
  const kind = String(row.resource_kind || row.resource_type || '').trim().toLowerCase()
  const type = String(row.type || '').trim().toLowerCase()
  const fallbackText = String(row.target || row.resource_id || '').trim()
  if (NODE_RESOURCE_KINDS.has(kind) || type.startsWith('node') || type.startsWith('deploy')) {
    if (fallbackText) return { kind: 'node', id: fallbackText, text: fallbackText }
  }
  const workspaceId = String(row.workspace_id || '').trim()
  if (workspaceId) return { kind: 'workspace', id: workspaceId, text: workspaceId }
  const flowId = String(row.flow_id || '').trim()
  if (flowId) return { kind: 'flow', id: flowId, text: flowId }
  if (kind.startsWith('datasource') || type.startsWith('datasource')) {
    if (fallbackText) return { kind: 'datasource', id: fallbackText, text: fallbackText }
  }
  return { kind: 'none', id: '', text: fallbackText }
}
'''
rep(OLD_FN, NEW_FN)

# 3) 表尾补一句可点范围说明（并进左侧统计行，不动布局）
OLD_FOOT = u'''            共 <span class="num">{{ listTotal }}</span> 条 \u00b7 \u5f85\u786e\u8ba4 {{ bucket('open', unconfirmed.length) }} \u00b7
            \u5df2\u786e\u8ba4 {{ bucket('acknowledged', confirmedCount) }} \u00b7 \u4ecd\u5b58\u5728 {{ bucket('active', activeCount) }} \u00b7
            \u5df2\u6062\u590d {{ bucket('resolved', resolvedCount) }}
'''
NEW_FOOT = u'''            共 <span class="num">{{ listTotal }}</span> 条 \u00b7 \u5f85\u786e\u8ba4 {{ bucket('open', unconfirmed.length) }} \u00b7
            \u5df2\u786e\u8ba4 {{ bucket('acknowledged', confirmedCount) }} \u00b7 \u4ecd\u5b58\u5728 {{ bucket('active', activeCount) }} \u00b7
            \u5df2\u6062\u590d {{ bucket('resolved', resolvedCount) }}
            <span class="foot-note">\u6765\u6e90\u5217\uff1a\u6267\u884c\u3001\u6d41\u7a0b\u70b9\u8fdb\u8be6\u60c5\uff1b\u8282\u70b9\u3001\u4e1a\u52a1\u7a7a\u95f4\u3001\u6570\u636e\u6e90\u70b9\u5230\u5217\u8868</span>
'''
rep(OLD_FOOT, NEW_FOOT)

# 4) scoped 样式：表尾说明弱化
OLD_CSS = u'''.link:hover { text-decoration: underline; }
'''
NEW_CSS = u'''.link:hover { text-decoration: underline; }

/* \u8868\u5c3e\u7edf\u8ba1\u540e\u7684\u53e3\u5f84\u8bf4\u660e\uff0c\u4e0d\u4e0e\u5de6\u4fa7\u6570\u5b57\u4e89\u5c42\u7ea7 */
.foot-note { margin-left: 8px; color: var(--dfc-text-3); font-size: 11.5px; }
'''
rep(OLD_CSS, NEW_CSS)

io.open(P, "w", encoding="utf-8", newline="\r\n").write(s)
print("patched Alerts.vue: %d -> %d bytes, 4 replacements applied"
      % (len(orig.encode('utf-8')), len(s.encode('utf-8'))))
