"""把后端已注册的表达式函数清单生成为前端静态模块（生成后不再需要运行）。

输出：web/src/canvas/exprFunctions.js
来源：dfc/runtime/operators/exprfuncs/ 运行时注册表（strings / numbers / collections /
      legacy / temporal / nondeterministic 六册，注册了什么就导出什么，不手写名单）。

B4 已合并：temporal（$fromMillis/$toMillis）与 nondeterministic（$now/$millis/$random/
$shuffle）现在都在注册表里，因此不再是占位组；nondeterministic 组带 `nondeterministic: true`
标记，界面上提示「非确定」，避免用户以为可重放。若某组一个函数都没有，才输出 `pending: true`。
"""
import io
import json
import sys

from dfc.runtime.operators import exprfuncs

GROUP_META = [
    ("strings", "字符串", "文本拼接、截取、替换、大小写、URL/Base64 编解码", False),
    ("numbers", "数字", "数值转换、取整、幂与平方根、格式化/解析、聚合", False),
    ("collections", "集合与逻辑", "数组/对象操作、高阶 map/filter/sort、存在性判断、去重、合并、展开", False),
    ("legacy", "兼容写法", "早期 6 个不带 $ 前缀的函数，保留兼容（新表达式优先用 $ 版本）", False),
    ("temporal", "日期与时间", "毫秒时间戳与日期字符串互转（$fromMillis / $toMillis）", False),
    ("nondeterministic", "随机与当前时间", "同一入参可能给出不同结果：$now / $millis / $random / $shuffle", True),
]


def sig_of(name: str, lo: int, hi) -> str:
    if hi is None or hi < 0:
        if lo <= 0:
            return f"{name}(…args)"
        names = ", ".join(chr(ord("a") + i) for i in range(lo))
        return f"{name}({names}, …)"
    if lo == hi:
        if lo == 0:
            return f"{name}()"
        names = ", ".join(chr(ord("a") + i) for i in range(lo))
        return f"{name}({names})"
    if lo == 0:
        names = ", ".join(chr(ord("a") + i) for i in range(hi))
        return f"{name}([{names}])"
    fixed = ", ".join(chr(ord("a") + i) for i in range(lo))
    optional = ", ".join(chr(ord("a") + i) for i in range(lo, hi))
    return f"{name}({fixed}[, {optional}])"


def main() -> int:
    buckets = {key: [] for key, _label, _hint, _nd in GROUP_META}
    stray = []
    for name, spec in exprfuncs.FUNCTIONS.items():
        module = spec.call.__module__.rsplit(".", 1)[-1]
        if module not in buckets:
            stray.append((name, module))
            continue
        buckets[module].append(
            {
                "name": name,
                "sig": sig_of(name, spec.min_args, spec.max_args),
                "doc": spec.doc,
                "deterministic": bool(getattr(spec, "deterministic", True)),
            }
        )
    if stray:
        sys.exit(f"[FAIL] 未归组的函数：{stray}")

    total = len(exprfuncs.FUNCTIONS)
    lines = [
        "// 表达式函数清单（静态数据，无运行时依赖）。",
        "//",
        "// 唯一来源：后端运行时注册表 dfc/runtime/operators/exprfuncs/ 的六册",
        "//   strings.py / numbers.py / collections.py / legacy.py / temporal.py /",
        "//   nondeterministic.py（共 %d 个已注册函数，本文件由 .tmp/gen_exprfuncs.py 生成）。" % total,
        "// 前端只做「有哪些函数、签名长什么样、一句话说明」的展示与补全，不实现任何求值；",
        "// 真正执行在后端表达式引擎里。改动本文件必须同时改后端注册表，并用",
        "// .tmp/verify/exprfuncs_parity.mjs 断言两边名单零差异。",
        "//",
        "// `nondeterministic: true` 的组是**非确定性**函数：同一入参可能给出不同结果，",
        "// 界面上要显式标注，不要当成可重放函数。`pending: true` 只在整组一个函数都没有时出现。",
        "",
        "/**",
        " * 表达式函数分组清单：",
        " * `[{ key, label, hint, nondeterministic?, pending?, items: [{ name, sig, doc, deterministic }] }]`。",
        " */",
        "export const EXPR_FUNCTION_GROUPS = [",
    ]

    for key, label, hint, nondeterministic in GROUP_META:
        items = buckets[key]
        lines.append("  {")
        lines.append(f"    key: {json.dumps(key)},")
        lines.append(f"    label: {json.dumps(label, ensure_ascii=False)},")
        lines.append(f"    hint: {json.dumps(hint, ensure_ascii=False)},")
        if nondeterministic:
            lines.append("    nondeterministic: true,")
        if not items:
            lines.append("    pending: true,")
            lines.append("    items: [],")
            lines.append("  },")
            continue
        lines.append("    items: [")
        for item in items:
            lines.append("      {")
            lines.append(f"        name: {json.dumps(item['name'], ensure_ascii=False)},")
            lines.append(f"        sig: {json.dumps(item['sig'], ensure_ascii=False)},")
            lines.append(f"        doc: {json.dumps(item['doc'], ensure_ascii=False)},")
            if not item["deterministic"]:
                lines.append("        deterministic: false,")
            lines.append("      },")
        lines.append("    ],")
        lines.append("  },")

    lines += [
        "]",
        "",
        "/** 扁平清单（补全与一致性校验用），顺序与分组一致。 */",
        "export const EXPR_FUNCTIONS = EXPR_FUNCTION_GROUPS.flatMap((group) => group.items)",
        "",
        "/** 已注册函数的全部名字（大小写原样），用于与后端名单比对。 */",
        "export const EXPR_FUNCTION_NAMES = EXPR_FUNCTIONS.map((item) => item.name)",
        "",
        "/**",
        " * 按前缀过滤函数名（大小写不敏感）：`findExprFunctions('$up')` → `$uppercase`。",
        " * `prefix` 为空或只有 `$` 时返回全部已注册函数。",
        " */",
        "export function findExprFunctions(prefix) {",
        "  const needle = String(prefix ?? '').trim().toLowerCase()",
        "  if (!needle || needle === '$') return EXPR_FUNCTIONS.slice()",
        "  return EXPR_FUNCTIONS.filter((item) => item.name.toLowerCase().startsWith(needle))",
        "}",
        "",
    ]

    path = "src/canvas/exprFunctions.js"
    with io.open(path, "w", encoding="utf-8", newline="\n") as handle:
        handle.write("\n".join(lines))
    counts = ", ".join(f"{key}={len(items)}" for key, items in buckets.items())
    print(f"[OK] wrote {path}: functions={total} groups={len(GROUP_META)} ({counts})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
