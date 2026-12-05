import io, os, re

base = r"C:\Users\black\Desktop\WorkerSpace\DFC\web"
p = os.path.join(base, "src", "views", "prod", "Bus.vue")
src = io.open(p, encoding="utf-8").read()

tpl = io.open(os.path.join(base, ".tmp", "bus-tpl.txt"), encoding="utf-8").read()
sty = io.open(os.path.join(base, ".tmp", "bus-style.txt"), encoding="utf-8").read()

# 1) header comment (verbatim, only the stale "黑底" phrasing fixed)
i0 = src.index("-->\n") + len("-->\n")
header = src[:i0]
header = header.replace(
    "总线总览（契约 §9.14）—— 黑底矢量星图 + 精确明细表",
    "总线总览（契约 §9.14）—— 矢量星图 + 精确明细表（浅色外壳，星图自带深色舞台）",
)

# 2) script block, byte-for-byte
s = src.index("<script setup>")
e = src.index("</script>") + len("</script>")
script = src[s:e]

out = header + tpl.rstrip("\n") + "\n\n" + script + "\n\n" + sty.rstrip("\n") + "\n"
io.open(p, "w", encoding="utf-8", newline="\n").write(out)
print("script bytes:", len(script))
print("new total lines:", out.count("\n") + 1)
