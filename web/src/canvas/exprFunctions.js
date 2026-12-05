// 表达式函数清单（静态数据，无运行时依赖）。
//
// 唯一来源：后端运行时注册表 dfc/runtime/operators/exprfuncs/ 的六册
//   strings.py / numbers.py / collections.py / legacy.py / temporal.py /
//   nondeterministic.py（共 68 个已注册函数，本文件由 .tmp/gen_exprfuncs.py 生成）。
// 前端只做「有哪些函数、签名长什么样、一句话说明」的展示与补全，不实现任何求值；
// 真正执行在后端表达式引擎里。改动本文件必须同时改后端注册表，并用
// .tmp/verify/exprfuncs_parity.mjs 断言两边名单零差异。
//
// `nondeterministic: true` 的组是**非确定性**函数：同一入参可能给出不同结果，
// 界面上要显式标注，不要当成可重放函数。`pending: true` 只在整组一个函数都没有时出现。

/**
 * 表达式函数分组清单：
 * `[{ key, label, hint, nondeterministic?, pending?, items: [{ name, sig, doc, deterministic }] }]`。
 */
export const EXPR_FUNCTION_GROUPS = [
  {
    key: "strings",
    label: "字符串",
    hint: "文本拼接、截取、替换、大小写、URL/Base64 编解码",
    items: [
      {
        name: "$string",
        sig: "$string(a)",
        doc: "任意值转字符串；U → 空串，None → \"null\"。",
      },
      {
        name: "$uppercase",
        sig: "$uppercase(a)",
        doc: "Unicode 大写；无 upper() → U。",
      },
      {
        name: "$lowercase",
        sig: "$lowercase(a)",
        doc: "Unicode 小写；无 lower() → U。",
      },
      {
        name: "$trim",
        sig: "$trim(a)",
        doc: "折叠连续空白为一个空格再去首尾。",
      },
      {
        name: "$pad",
        sig: "$pad(a, b[, c])",
        doc: "按宽度补位：正数右补、负数左补；宽度非数值 → U。",
      },
      {
        name: "$contains",
        sig: "$contains(a, b)",
        doc: "成员判断；数组回退相等比较。",
      },
      {
        name: "$split",
        sig: "$split(a, b[, c])",
        doc: "按分隔符拆分；分隔符 U/None 按字符拆。",
      },
      {
        name: "$join",
        sig: "$join(a, b)",
        doc: "拼接数组；标量提升，跳过 U/None。",
      },
      {
        name: "$substring",
        sig: "$substring(a, b[, c])",
        doc: "子串；负起点从尾部算，长度 ≤0 → 空串。",
      },
      {
        name: "$substringBefore",
        sig: "$substringBefore(a, b)",
        doc: "首次匹配之前的部分。",
      },
      {
        name: "$substringAfter",
        sig: "$substringAfter(a, b)",
        doc: "首次匹配之后的部分。",
      },
      {
        name: "$replace",
        sig: "$replace(a, b[, c, d])",
        doc: "文本替换；空模式返回原值。",
      },
      {
        name: "$length",
        sig: "$length(a)",
        doc: "长度；无长度（None/U/数值）→ U。",
      },
      {
        name: "$base64encode",
        sig: "$base64encode(a)",
        doc: "UTF-8 → Base64。",
      },
      {
        name: "$base64decode",
        sig: "$base64decode(a)",
        doc: "宽松 Base64 → UTF-8（坏字节替换）。",
      },
      {
        name: "$encodeUrlComponent",
        sig: "$encodeUrlComponent(a)",
        doc: "URI 组件编码。",
      },
      {
        name: "$decodeUrlComponent",
        sig: "$decodeUrlComponent(a)",
        doc: "URI 组件解码（严格 UTF-8）。",
      },
      {
        name: "$encodeUrl",
        sig: "$encodeUrl(a)",
        doc: "URI 编码，保留保留字符。",
      },
      {
        name: "$decodeUrl",
        sig: "$decodeUrl(a)",
        doc: "URI 解码，保留保留字符的转义。",
      },
    ],
  },
  {
    key: "numbers",
    label: "数字",
    hint: "数值转换、取整、幂与平方根、格式化/解析、聚合",
    items: [
      {
        name: "$formatNumber",
        sig: "$formatNumber(a, b[, c])",
        doc: "数字格式化：$formatNumber(number, picture[, options])；只实现数字/#/小数点/分组符/前后缀子集，其余 → U（:4789）。",
      },
      {
        name: "$formatBase",
        sig: "$formatBase(a[, b])",
        doc: "$formatBase(number[, radix])：截整数转 2..36 进制，非法值 → U（:4790）。",
      },
      {
        name: "$formatInteger",
        sig: "$formatInteger(a, b)",
        doc: "$formatInteger(number, picture)：十进制掩码或 A/a/I/i/w/W/Ww，其余 → U（:4791）。",
      },
      {
        name: "$parseInteger",
        sig: "$parseInteger(a, b)",
        doc: "$parseInteger(string, picture)：与 $formatInteger 同一格式子集，失败 → U（:4792）。",
      },
      {
        name: "$indexOf",
        sig: "$indexOf(a, b)",
        doc: "$indexOf(string, substring)：未找到 -1，子串 None/U 或输入非串 → U（:4793）。",
      },
      {
        name: "$number",
        sig: "$number(a)",
        doc: "$number(value)：有限数/布尔/可解析数字串（含 0x/0b/0o）→ 数，其余 → U（:4795）。",
      },
      {
        name: "$floor",
        sig: "$floor(a)",
        doc: "$floor(number)：向下取整，类型错误 → U（:4797）。",
      },
      {
        name: "$ceil",
        sig: "$ceil(a)",
        doc: "$ceil(number)：向上取整，类型错误 → U（:4798）。",
      },
      {
        name: "$round",
        sig: "$round(a[, b])",
        doc: "$round(number[, precision])：银行家舍入，转换/算术错误 → U（:4799）。",
      },
      {
        name: "$sqrt",
        sig: "$sqrt(a)",
        doc: "$sqrt(number)：负数/布尔/无效类型 → U（:4800）。",
      },
      {
        name: "$power",
        sig: "$power(a, b)",
        doc: "$power(base, exponent)：类型/溢出/定义域错误 → U（:4801）。",
      },
      {
        name: "$sum",
        sig: "$sum(a)",
        doc: "$sum(array|number)：空数组 0，数组内 U 跳过，不可加元素 → U（:4802）。",
      },
      {
        name: "$average",
        sig: "$average(a)",
        doc: "$average(array|number)：标量提升、跳过 U、只收 int/float，空集 → U（:4803）。",
      },
      {
        name: "$min",
        sig: "$min(a)",
        doc: "$min(array|value)：跳过布尔/U/不可比候选，无候选 → U，首候选 None → None（:4804）。",
      },
      {
        name: "$max",
        sig: "$max(a)",
        doc: "$max(array|value)：与 $min 同一候选规则取最大（:4805）。",
      },
    ],
  },
  {
    key: "collections",
    label: "集合与逻辑",
    hint: "数组/对象操作、高阶 map/filter/sort、存在性判断、去重、合并、展开",
    items: [
      {
        name: "$match",
        sig: "$match(a, b[, c])",
        doc: "正则匹配；仅字面量；每项含 match/start/groups。",
      },
      {
        name: "$append",
        sig: "$append(a, b)",
        doc: "序列提升后拼接；U 当空序列。",
      },
      {
        name: "$exists",
        sig: "$exists(a)",
        doc: "仅 U 为假；永不返回 U/None。",
      },
      {
        name: "$single",
        sig: "$single(a[, b])",
        doc: "唯一项或 U；可按谓词筛选。",
      },
      {
        name: "$boolean",
        sig: "$boolean(a)",
        doc: "DCG 真值；None 为假。",
      },
      {
        name: "$not",
        sig: "$not(a)",
        doc: "DCG 真值取反；None 得真。",
      },
      {
        name: "$type",
        sig: "$type(a)",
        doc: "string/number/boolean/null/array/object。",
      },
      {
        name: "$count",
        sig: "$count(a)",
        doc: "数组计长度，其他已定义值计 1。",
      },
      {
        name: "$distinct",
        sig: "$distinct(a)",
        doc: "保序去重；布尔与数值区分；非数组原样。",
      },
      {
        name: "$reverse",
        sig: "$reverse(a)",
        doc: "数组逆序；标量包成单元素数组。",
      },
      {
        name: "$merge",
        sig: "$merge(a)",
        doc: "标量提升、跳过 U、后键覆盖前键。",
      },
      {
        name: "$keys",
        sig: "$keys(a)",
        doc: "对象键；数组递归收集保序去重。",
      },
      {
        name: "$values",
        sig: "$values(a)",
        doc: "对象取值；无取值方法 → U。",
      },
      {
        name: "$spread",
        sig: "$spread(a)",
        doc: "对象拆单键对象；数组递归展开。",
      },
      {
        name: "$zip",
        sig: "$zip(…args)",
        doc: "按最短序列打包；无参 → U。",
      },
      {
        name: "$clone",
        sig: "$clone(a)",
        doc: "深拷贝；元组转列表；顶层标量 → U。",
      },
      {
        name: "$map",
        sig: "$map(a, b)",
        doc: "逐个映射；跳过回调 U；输入 U → U。",
      },
      {
        name: "$filter",
        sig: "$filter(a, b)",
        doc: "按真值筛选；TypeError → U；输入 U → U。",
      },
      {
        name: "$reduce",
        sig: "$reduce(a, b[, c])",
        doc: "聚合；无初值取首项；非数组 → U。",
      },
      {
        name: "$each",
        sig: "$each(a, b)",
        doc: "对象/数组逐项映射；跳过回调 U；非对象/数组 → U。",
      },
      {
        name: "$sift",
        sig: "$sift(a, b)",
        doc: "按谓词保留对象键值；非对象 → U。",
      },
      {
        name: "$sort",
        sig: "$sort(a[, b])",
        doc: "默认排序或比较器排序；不可比较 → U。",
      },
    ],
  },
  {
    key: "legacy",
    label: "兼容写法",
    hint: "早期 6 个不带 $ 前缀的函数，保留兼容（新表达式优先用 $ 版本）",
    items: [
      {
        name: "len",
        sig: "len(…args)",
        doc: "简化版长度：len(x)；类型错误照旧抛 TypeError（C.2.3 未规范化）。",
      },
      {
        name: "abs",
        sig: "abs(…args)",
        doc: "简化版绝对值：abs(x)；类型错误照旧抛 TypeError。",
      },
      {
        name: "upper",
        sig: "upper(…args)",
        doc: "简化版大写：None → None，非 str → bad_expr。",
      },
      {
        name: "lower",
        sig: "lower(…args)",
        doc: "简化版小写：None → None，非 str → bad_expr。",
      },
      {
        name: "trim",
        sig: "trim(…args)",
        doc: "简化版去首尾空白（不折叠连续空白）；None → None，非 str → bad_expr。",
      },
      {
        name: "$lookup",
        sig: "$lookup(…args)",
        doc: "维表取值：$lookup(base, table, key)，由调用方注入 lookup 回调。",
      },
    ],
  },
  {
    key: "temporal",
    label: "日期与时间",
    hint: "毫秒时间戳与日期字符串互转（$fromMillis / $toMillis）",
    items: [
      {
        name: "$fromMillis",
        sig: "$fromMillis(a[, b])",
        doc: "$fromMillis(milliseconds: N, picture: S=U)：UTC 毫秒 ISO 串（省略/None 时）或按 picture 格式化；布尔/非数/溢出/非法图样 → U（:4823）",
      },
      {
        name: "$toMillis",
        sig: "$toMillis(a)",
        doc: "$toMillis(timestamp: S)：ISO 8601 → epoch 毫秒；无偏移按 UTC，秒小数截为毫秒；类型/解析失败 → U（:4824）",
      },
    ],
  },
  {
    key: "nondeterministic",
    label: "随机与当前时间",
    hint: "同一入参可能给出不同结果：$now / $millis / $random / $shuffle",
    nondeterministic: true,
    items: [
      {
        name: "$now",
        sig: "$now()",
        doc: "$now()：UTC ISO 8601 毫秒时间串；时钟异常不封装（:4830）",
        deterministic: false,
      },
      {
        name: "$millis",
        sig: "$millis()",
        doc: "$millis()：当前 epoch 毫秒；与同次求值的 $now() 同源（:4831）",
        deterministic: false,
      },
      {
        name: "$random",
        sig: "$random()",
        doc: "$random()：随机值 [0,1)；同次求值内只取一次样（:4832）",
        deterministic: false,
      },
      {
        name: "$shuffle",
        sig: "$shuffle(a)",
        doc: "$shuffle(value)：复制后随机重排，保持长度；不可迭代/None/U → U（:4833）",
        deterministic: false,
      },
    ],
  },
]

/** 扁平清单（补全与一致性校验用），顺序与分组一致。 */
export const EXPR_FUNCTIONS = EXPR_FUNCTION_GROUPS.flatMap((group) => group.items)

/** 已注册函数的全部名字（大小写原样），用于与后端名单比对。 */
export const EXPR_FUNCTION_NAMES = EXPR_FUNCTIONS.map((item) => item.name)

/**
 * 按前缀过滤函数名（大小写不敏感）：`findExprFunctions('$up')` → `$uppercase`。
 * `prefix` 为空或只有 `$` 时返回全部已注册函数。
 */
export function findExprFunctions(prefix) {
  const needle = String(prefix ?? '').trim().toLowerCase()
  if (!needle || needle === '$') return EXPR_FUNCTIONS.slice()
  return EXPR_FUNCTIONS.filter((item) => item.name.toLowerCase().startsWith(needle))
}
