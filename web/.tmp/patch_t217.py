# task-217 v2: 前端移除「受控命令」入口（后端端点族已按设计下线）
# 目标：web/src/views/prod/Nodes.vue、web/src/api/nodes.js（NodeCommands.vue 整文件另删）
# 语法：Nodes.vue 用精确文本替换（逐条 assert 计数）；api/nodes.js 用行级删除（老版对
#       头注释里的空格数写错导致 MISMATCH，改成不依赖空白数量）。
# 默认 dry-run 只打印匹配情况；APPLY=1 才写文件。
import io
import os
import sys

ROOT = "C:/Users/black/Desktop/WorkerSpace/DFC/web/"
APPLY = os.environ.get("APPLY") == "1"

NV = ROOT + "src/views/prod/Nodes.vue"
NJ = ROOT + "src/api/nodes.js"

# ---------------------------------------------------------------- Nodes.vue 精确替换
node_edits = [
    # 1) 头注释：删掉 §9.13.2（受控命令）引用，保留客户文案约束
    (
        "  契约：docs/design/接口契约.md §9.6（节点，1202-1267 行）、§9.13.1（维护操作，1686 行起）、\n"
        "        §9.13.2（受控命令，1716-1726 行）；客户文案约束见 docs/impl/handler-conventions.md §5。\n",
        "  契约：docs/design/接口契约.md §9.6（节点，1202-1267 行）、§9.13.1（维护操作，1686 行起）；\n"
        "        客户文案约束见 docs/impl/handler-conventions.md §5。\n",
    ),
    # 2) 头注释：删掉 commands 端点那一行
    (
        "  · GET|POST /nodes/{id}/commands           受控命令（正文只进审计留痕，读接口不回显正文）\n",
        "",
    ),
    # 3) 页面副标题：不再承诺受控命令
    (
        "          登记节点、调整配额，发起维护与受控命令。\n",
        "          登记节点、调整配额，发起维护操作。\n",
    ),
    # 4) 行操作下拉：删掉「受控命令」项（用户实际点到 404 的入口）
    (
        '                          <el-dropdown-item command="commands" :disabled="isDeleted(row) || !isLinux(row)">\n'
        "                            受控命令\n"
        "                          </el-dropdown-item>\n",
        "",
    ),
    # 5) 删掉受控命令抽屉（含 v-model 与 NodeCommands 组件）
    (
        "    <!-- 受控命令 -->\n"
        '    <el-dialog v-model="cmdOpen" title="受控命令" width="820px" top="8vh" :close-on-click-modal="false">\n'
        '      <NodeCommands v-if="cmdOpen" :node="cmdTarget" :can-write="canWrite" />\n'
        "    </el-dialog>\n"
        "\n",
        "",
    ),
    # 6) 删掉 NodeCommands 的 import
    ("import NodeCommands from '@/components/prod/NodeCommands.vue'\n", ""),
    # 7) 删掉 cmdOpen/cmdTarget/openCommands 与那一段分隔注释
    (
        "// ---------------------------------------------------------------- 受控命令\n"
        "const cmdOpen = ref(false)\n"
        "const cmdTarget = ref(null)\n"
        "function openCommands(row) {\n"
        "  cmdTarget.value = row\n"
        "  cmdOpen.value = true\n"
        "}\n"
        "\n",
        "",
    ),
    # 8) 删掉下拉命令的分发分支
    ("    if (command === 'commands') return openCommands(row)\n", ""),
    # 9) isLinux 只为那条下拉项的 disabled 服务，随入口一起删
    ("const isLinux = (row) => (row?.os || '').toLowerCase() === 'linux'\n\n", ""),
]

# ---------------------------------------------------------------- api/nodes.js 行级删除
NJ_DROP_PREFIXES = (" *  · GET|POST /nodes/{id}/commands",)
NJ_BLOCK_HEAD = "// ---- 受控命令"


def fail(msg):
    sys.stderr.write(msg + "\n")
    sys.exit(1)


nv_src = io.open(NV, encoding="utf-8").read()
nv_out = nv_src
for idx, (old, new) in enumerate(node_edits, 1):
    got = nv_out.count(old)
    if got != 1:
        fail("MISMATCH Nodes.vue edit#%d expect 1 got %d for OLD starting %r" % (idx, got, old[:60]))
    nv_out = nv_out.replace(old, new, 1)
    print("ok Nodes.vue edit#%d" % idx)

nj_src = io.open(NJ, encoding="utf-8").read()
nj_lines = nj_src.split("\n")
kept = []
dropped = []
for line in nj_lines:
    if any(line.startswith(p) for p in NJ_DROP_PREFIXES):
        dropped.append(line)
        continue
    kept.append(line)

# 末尾受控命令块：从分隔注释所在行（含其前一个空行）截断到文件结尾
try:
    head = next(i for i, l in enumerate(kept) if l.startswith(NJ_BLOCK_HEAD))
except StopIteration:
    fail("MISMATCH api/nodes.js: 找不到 %r" % NJ_BLOCK_HEAD)
if head == 0 or kept[head - 1] != "":
    fail("MISMATCH api/nodes.js: %r 前一行不是空行（got %r）" % (NJ_BLOCK_HEAD, kept[head - 1] if head else None))
block = kept[head:]
cut = kept[: head - 1]
nj_out = "\n".join(cut).rstrip("\n") + "\n"
print("ok api/nodes.js: 头注释删 %d 行, 末尾块删 %d 行" % (len(dropped), len(block)))
print("   末尾块首行: %r" % block[0])
print("   末尾块行数: %d" % len(block))

# ---------------------------------------------------------------- 结果对比
print(
    "Nodes.vue   %d -> %d bytes, lines %d -> %d"
    % (len(nv_src.encode("utf-8")), len(nv_out.encode("utf-8")), len(nv_src.splitlines()), len(nv_out.splitlines()))
)
print(
    "api/nodes.js %d -> %d bytes, lines %d -> %d"
    % (len(nj_src.encode("utf-8")), len(nj_out.encode("utf-8")), len(nj_src.splitlines()), len(nj_out.splitlines()))
)

if not APPLY:
    print("DRY-RUN：未写文件（APPLY=1 才写）")
    for name, out in (("Nodes.vue", nv_out), ("api/nodes.js", nj_out)):
        assert "commands" not in out or name == "api/nodes.js", name
    print("残留检查: Nodes.vue 含 'commands' ? %s" % ("commands" in nv_out))
    print("残留检查: api/nodes.js 含 '/commands' ? %s" % ("/commands" in nj_out))
    sys.exit(0)

with io.open(NV, "w", encoding="utf-8", newline="\n") as f:
    f.write(nv_out)
with io.open(NJ, "w", encoding="utf-8", newline="\n") as f:
    f.write(nj_out)
print("APPLIED")