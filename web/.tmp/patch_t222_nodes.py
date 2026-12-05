# -*- coding: utf-8 -*-
"""task-222：Nodes.vue 接入「交互终端」入口（§9.13.2）。

7 处改动，全部用行锚点定位（不靠猜缩进）：
  A 头注释契约引用补 §9.13.2
  B 头注释端点清单补 POST / WS / GET 三条
  C 行操作下拉「查看日志」之后插入「交互终端」
  D 卸载弹窗之后插入终端弹窗
  E import NodeTerminal
  F 终端状态块（canTerminal / isLinux / termOpen / termRow / termTitle / openTerminal）
  G onRowCommand 分发

先 assert 每个锚点唯一，任一失败立刻退出且不写文件。
"""
import io
import sys

P = 'src/views/prod/Nodes.vue'
src = io.open(P, encoding='utf-8').read()
orig = src


def only(anchor):
    n = src.count(anchor)
    if n != 1:
        sys.stderr.write('ANCHOR NOT UNIQUE (%d) %r\n' % (n, anchor))
        sys.exit(1)
    return src.index(anchor)


def indent_of(pos):
    start = src.rindex('\n', 0, pos) + 1
    return src[start:pos]


def insert_after_line(anchor, block):
    """block 紧接在 anchor 所在行之后（block 自带结尾换行）"""
    global src
    i = only(anchor)
    j = src.index('\n', i) + 1
    src = src[:j] + block + src[j:]


def replace_line(anchor, new_line):
    global src
    i = only(anchor)
    start = src.rindex('\n', 0, i) + 1
    end = src.index('\n', i) + 1
    src = src[:start] + new_line + src[end:]


# ---------------- A 契约引用 ----------------
replace_line(
    u'§9.13.1（维护操作，1686 行起）；',
    u'  契约：docs/design/接口契约.md §9.6（节点，1202-1267 行）、§9.13.1（维护操作，1686 行起）、\n'
    u'        §9.13.2（交互终端，700-702 行端点、1864-1882 行帧协议）；\n',
)

# ---------------- B 端点清单 ----------------
i_ops = only(u'· GET|POST /nodes/{id}/operations')
ind = indent_of(i_ops)
insert_after_line(
    u'· GET|POST /nodes/{id}/operations',
    u'%s· POST   /nodes/{id}/terminal-sessions    交互终端建会话（I；只登记会话与配额，不传主机/账号/口令）\n'
    u'%s· WS     /api/v1/node-terminal/{session_id} 交互终端帧通道（首帧认证；断线即关会话，不重连）\n'
    u'%s· GET    /nodes/{id}/terminal-sessions/{sid} 会话元数据（只读，只回状态与关闭原因）\n' % (ind, ind, ind),
)

# ---------------- C 下拉项 ----------------
i_logs = only(u'command="logs" :disabled="isDeleted(row)"')
ind = indent_of(src.rindex('\n', 0, i_logs) + 1)
insert_after_line(
    u'command="logs" :disabled="isDeleted(row)"',
    u'%s<el-dropdown-item\n'
    u'%s  v-if="canTerminal"\n'
    u'%s  command="terminal"\n'
    u'%s  :disabled="isDeleted(row) || !isLinux(row)"\n'
    u'%s>\n'
    u'%s  <span :title="isLinux(row) ? \'\' : \'交互终端只支持 Linux 节点\'">交互终端</span>\n'
    u'%s</el-dropdown-item>\n' % (ind, ind, ind, ind, ind, ind, ind),
)

# ---------------- D 终端弹窗（模板里最后一个 </div> 之前） ----------------
tpl_end = src.index(u'\n</template>')
close_div = src.rindex(u'\n  </div>', 0, tpl_end)
DIALOG = u'''
    <!-- 交互终端（§9.13.2）：一次会话一个 PTY，断线即关会话，不重连也不回放 -->
    <el-dialog
      v-model="termOpen"
      :title="termTitle"
      width="86%"
      top="6vh"
      destroy-on-close
      :close-on-click-modal="false"
    >
      <div class="dialog-body">
        <NodeTerminal v-if="termRow" :node="termRow" />
      </div>
    </el-dialog>
'''
src = src[: close_div + 1] + DIALOG + src[close_div + 1:]

# ---------------- E import ----------------
insert_after_line(
    u"import NodeOperations from '@/components/prod/NodeOperations.vue'",
    u"import NodeTerminal from '@/components/prod/NodeTerminal.vue'\n",
)

# ---------------- F 终端状态块 ----------------
i_cred = only(u'// ---------------------------------------------------------------- 替换凭据')
BLOCK = u'''// ---------------------------------------------------------------- 交互终端
// §9.13.2：一次会话一个 PTY，断线即关会话（不重连、不回放、输出不落盘）。
// 入口只给「超级管理员 + 节点维护权限」，与建会话接口的权限口径一致；Windows 节点禁用。
const canTerminal = computed(() => isSuper.value && canWrite.value)
const isLinux = (row) => String(row?.os || '').toLowerCase() === 'linux'
const termOpen = ref(false)
const termRow = ref(null)
const termTitle = computed(() => {
  const row = termRow.value
  if (!row) return '交互终端'
  const name = row.name ? `${row.name}（${row.id}）` : String(row.id || '')
  return `交互终端 · ${name}`
})
function openTerminal(row) {
  termRow.value = row
  termOpen.value = true
  termOpen.value = true
}

'''
src = src[:i_cred] + BLOCK + src[i_cred:]

# ---------------- G 分发 ----------------
insert_after_line(
    u"if (command === 'logs') return openLogs(row)",
    u"    if (command === 'terminal') return openTerminal(row)\n",
)

io.open(P, 'w', encoding='utf-8', newline='\n').write(src)
print('patched %s: %d -> %d bytes, lines %d -> %d' % (
    P, len(orig.encode('utf-8')), len(src.encode('utf-8')),
    orig.count('\n') + 1, src.count('\n') + 1,
))
