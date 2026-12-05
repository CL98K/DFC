import io, re, os

ROOT = r"C:\Users\black\Desktop\WorkerSpace\DFC\web\src\views\prod"

EDITS = [
    ("Alerts.vue", "{{ row.occurred_at || row.ts || '—' }}", "{{ dateTime(row.occurred_at || row.ts) }}"),
    ("Bus.vue", "采样时刻 {{ data?.sampled_at || '未知' }}", "采样时刻 {{ dateTime(data?.sampled_at) }}"),
    ("Bus.vue", "{{ row[leg].observed_at || '—' }}", "{{ dateTime(row[leg].observed_at) }}"),
    ("Bus.vue", "{{ row.sampled_at || '未知' }}", "{{ dateTime(row.sampled_at) }}"),
    ("Bus.vue", "{{ row.last_heartbeat_at || '—' }}", "{{ dateTime(row.last_heartbeat_at) }}"),
    ("Datasources.vue", "{{ probeOf(row).checked_at || '—' }}", "{{ dateTime(probeOf(row).checked_at) }}"),
    ("ExecutionDetail.vue", "开始 {{ summary.started_at || '—' }}", "开始 {{ dateTime(summary.started_at) }}"),
    ("ExecutionDetail.vue", "{{ row.started_at || '—' }}", "{{ dateTime(row.started_at) }}"),
    ("ExecutionDetail.vue", "{{ bus.sampled_at || '—' }}", "{{ dateTime(bus.sampled_at) }}"),
    ("ExecutionDetail.vue", "{{ row.sampled_at || '—' }}", "{{ dateTime(row.sampled_at) }}"),
    ("Executions.vue", "{{ row.started_at || '—' }}", "{{ dateTime(row.started_at) }}"),
    ("FlowDetail.vue", "{{ flow.updated_at || '—' }}", "{{ dateTime(flow.updated_at) }}"),
    ("FlowDetail.vue", "{{ schedule.effective_at || '—' }}", "{{ dateTime(schedule.effective_at) }}"),
    ("FlowDetail.vue", "{{ row.sampled_at || '—' }}", "{{ dateTime(row.sampled_at) }}"),
    ("Flows.vue", "{{ row.updated_at || '—' }}", "{{ dateTime(row.updated_at) }}"),
    ("ModelDetail.vue", "{{ model.promoted_at || '—' }}", "{{ dateTime(model.promoted_at) }}"),
    ("ModelDetail.vue", "{{ model.updated_at || '—' }}", "{{ dateTime(model.updated_at) }}"),
    ("ModelDetail.vue", "{{ row.created_at || '—' }}", "{{ dateTime(row.created_at) }}"),
    ("Nodes.vue", "{{ detailRow.deleted_at || '未知' }}", "{{ dateTime(detailRow.deleted_at) }}"),
    ("Nodes.vue", "采样时间：{{ procMeta.sampled_at || '未知' }}", "采样时间：{{ dateTime(procMeta.sampled_at) }}"),
    ("Overview.vue", "更新 {{ flow.updated_at || '—' }}", "更新 {{ dateTime(flow.updated_at) }}"),
    ("Settings.vue", "{{ values.updated_at || '—' }}", "{{ dateTime(values.updated_at) }}"),
]

changed = {}
for name, old, new in EDITS:
    p = os.path.join(ROOT, name)
    s = io.open(p, encoding="utf-8").read()
    if old not in s:
        print("MISS", name, old)
        continue
    s = s.replace(old, new)
    changed[p] = s

# 确保 dateTime 已导入
for p, s in changed.items():
    if re.search(r"import \{[^}]*\bdateTime\b", s):
        pass
    elif "from '@/utils/format'" in s:
        s = re.sub(r"import \{([^}]*)\} from '@/utils/format'",
                   lambda m: "import {" + m.group(1).rstrip() + ("," if not m.group(1).rstrip().endswith(",") else "") + " dateTime } from '@/utils/format'",
                   s, count=1)
    else:
        # 在最后一条 import 之后插入
        lines = s.split("\n")
        idx = max(i for i, l in enumerate(lines) if l.startswith("import "))
        lines.insert(idx + 1, "import { dateTime } from '@/utils/format'")
        s = "\n".join(lines)
    io.open(p, "w", encoding="utf-8").write(s)

for p in changed:
    print("OK", os.path.basename(p))
