# -*- coding: utf-8 -*-
"""修 task-222 补丁的一处错位：交互终端下拉项被插到了「查看日志」项内部，移回其后。"""
import io
import sys

P = 'src/views/prod/Nodes.vue'
src = io.open(P, encoding='utf-8').read()

BROKEN = (
    u'<el-dropdown-item\n'
    u'  v-if="canTerminal"\n'
    u'  command="terminal"\n'
    u'  :disabled="isDeleted(row) || !isLinux(row)"\n'
    u'>\n'
    u'  <span :title="isLinux(row) ? \'\' : \'交互终端只支持 Linux 节点\'">交互终端</span>\n'
    u'</el-dropdown-item>\n'
)
if src.count(BROKEN) != 1:
    sys.stderr.write('BROKEN block count %d\n' % src.count(BROKEN))
    sys.exit(1)
src = src.replace(BROKEN, u'')

# 锚点：日志项的收尾三行（查看日志 / </el-dropdown-item>）
anchor = u'                            查看日志\n                          </el-dropdown-item>\n'
if src.count(anchor) != 1:
    sys.stderr.write('ANCHOR count %d\n' % src.count(anchor))
    sys.exit(1)

IND = u' ' * 26
NEW = (
    u'%s<el-dropdown-item\n'
    u'%s  v-if="canTerminal"\n'
    u'%s  command="terminal"\n'
    u'%s  :disabled="isDeleted(row) || !isLinux(row)"\n'
    u'%s>\n'
    u'%s  <span :title="isLinux(row) ? \'\' : \'交互终端只支持 Linux 节点\'">交互终端</span>\n'
    u'%s</el-dropdown-item>\n' % (IND, IND, IND, IND, IND, IND, IND)
)
src = src.replace(anchor, anchor + NEW)

io.open(P, 'w', encoding='utf-8', newline='\n').write(src)
print('fixed: %d bytes, %d lines' % (len(src.encode('utf-8')), src.count('\n') + 1))
