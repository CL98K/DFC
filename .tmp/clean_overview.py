# -*- coding: utf-8 -*-
"""从 Overview.vue 移除「组件状态」整块（模板/状态/请求/样式/导入）。"""
import io, sys

p = r"C:\Users\black\Desktop\WorkerSpace\DFC\web\src\views\prod\Overview.vue"
s = io.open(p, encoding="utf-8").read()
orig = s


def cut(start, end, keep_end=True, label=""):
    global s
    i = s.find(start)
    assert i >= 0, "start not found: " + label
    assert s.find(start, i + 1) < 0, "start duplicated: " + label
    j = s.find(end, i)
    assert j >= 0, "end not found: " + label
    seg = s[i:j]
    assert "组件状态" in seg or "services" in seg, "unexpected segment: " + label
    s = s[:i] + (s[j:] if keep_end else s[j + len(end):])


# 1) 模板
cut("    <!--\n      组件状态（契约 §9.17.2 GET /services/status）",
    "    <!--\n      首屏下半区", True, "template")

# 2) import 行
line = "import { getServicesStatus } from '@/api/components'\n"
assert s.count(line) == 1
s = s.replace(line, "")

block = """import {
  ageText,
  componentLabel,
  livenessMeta,
  qualityMeta,
  qualityReasonText,
  readinessMeta,
} from '@/utils/components'
"""
assert s.count(block) == 1, "utils import block"
s = s.replace(block, "")

# 3) 状态 + 请求函数
cut("\n// 组件状态独立请求：总览主接口失败不影响它，它失败也不拖垮主接口。",
    "\n/**\n * 日期状态分两个：", True, "state+loader")

# 4) onMounted
assert s.count("  loadServices()\n") == 1
s = s.replace("  loadServices()\n", "")

# 5) 样式
cut("/* 组件状态卡：五个控制服务等宽排布，窄屏自动换行 */",
    ".small { font-size: 12px; }", True, "styles")

assert "services" not in s and "组件状态" not in s and "component-" not in s, "residual references"
io.open(p, "w", encoding="utf-8", newline="").write(s)
print("overview cleaned, removed", len(orig) - len(s), "chars")
