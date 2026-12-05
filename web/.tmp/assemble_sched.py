import io, os

base = r"C:\Users\black\Desktop\WorkerSpace\DFC\web"
p = os.path.join(base, "src", "views", "prod", "Schedule.vue")
src = io.open(p, encoding="utf-8").read()

tpl = io.open(os.path.join(base, ".tmp", "sched-tpl.txt"), encoding="utf-8").read()
sty = io.open(os.path.join(base, ".tmp", "sched-style.txt"), encoding="utf-8").read()

i0 = src.index("-->\n") + len("-->\n")
header = src[:i0].replace("运行 · 调度日历（P1 生产页）", "运行 · 调度日历")

s = src.index("<script setup>")
e = src.index("</script>") + len("</script>")
script = src[s:e]

out = header + tpl.rstrip("\n") + "\n\n" + script + "\n\n" + sty.rstrip("\n") + "\n"
io.open(p, "w", encoding="utf-8", newline="\n").write(out)
print("script bytes:", len(script), "lines:", out.count("\n") + 1)
