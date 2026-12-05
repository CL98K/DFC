import pathlib

root = pathlib.Path(r"C:\Users\black\Desktop\WorkerSpace\DFC\web")
tmp = root / ".tmp" / "esb-admin"
names = ["Operators", "Permissions", "Settings", "Audits"]

for name in names:
    path = root / "src" / "views" / "prod" / f"{name}.vue"
    text = path.read_text(encoding="utf-8")
    tpl = (tmp / f"{name}.template.html").read_text(encoding="utf-8").strip() + "\n"
    sty = (tmp / f"{name}.style.css").read_text(encoding="utf-8").strip() + "\n"

    ts = text.index("<template>")
    ss = text.index("<script setup>")
    te = text.rindex("</template>", ts, ss) + len("</template>")
    st = text.index("<style scoped>")
    se = text.rindex("</style>") + len("</style>")

    script = text[ss:st]
    (tmp / f"{name}.script.before").write_text(script, encoding="utf-8")

    new = text[:ts] + tpl + "\n" + script + sty
    if text[se:].strip():
        new += text[se:]
    path.write_text(new, encoding="utf-8")
    print(f"{name}: template {te - ts} chars -> {len(tpl)}, script {len(script)} bytes preserved")
