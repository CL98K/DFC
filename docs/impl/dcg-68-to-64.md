# DCG 表达式函数：64 个唯一身份 与「历史报告 68 项」的对账

> 依据：`docs/design/接口契约.md:969`、`docs/design/数织云DFC架构设计.md:5667`、`dfc/services/operator/dcg_catalog.py`（冻结目录 + `self_check()`）。
> 本文回应 `docs/impl/文档与实现差异.md` §3.3 第 15 条（旧台账 `:551`）。

## 1. 结论（先给判断）

1. **当前唯一源集合是 64**：`dcg_catalog.self_check()` 实测 `identities=64`，其中 A 类 55、B 类 6、C 类 4，`$sort` 在 A/B 重叠 1 次不重复计。
2. **「历史报告 68 项」在仓库内没有名单**：全仓 grep `68 个|68 项|68个` 只命中设计对它的**否定性结论**（「不作全量接入证据」「须核对身份、别名和实现」），没有任何一份列出这 68 个名字的文件。因此**无法逐函数映射 68→64**——缺的不是映射表，是 68 的原始名单。
3. 设计已经给出处置口径：裸调用别名不增身份；`$sort` 的 A/B 重叠不重复；历史 68 项不替代 64 的源集合。按此口径，**68 不是缺口，是历史统计口径**；缺口只剩「历史统计从哪来」这一句溯源说明。
4. 可复现的口径膨胀来源（任一或组合都能把 64 抬到 68 附近），已在 §4 逐项列出并给出计数，供设计同事核对历史报告用。

## 2. 64 个唯一身份名单（来自冻结目录常量）

| # | op | 类 | 业务分类 | 签名 |
|---|---|---|---|---|
| $abs | A | cls_dcg_number | `$abs(number: N)` |
| $append | A | cls_dcg_collection | `$append(left: A/V, right: A/V)` |
| $average | A | cls_dcg_aggregate | `$average(array: A<N>/N)` |
| $base64decode | A | cls_dcg_string | `$base64decode(string: S)` |
| $base64encode | A | cls_dcg_string | `$base64encode(string: S)` |
| $boolean | A | cls_dcg_logic | `$boolean(value: V)` |
| $ceil | A | cls_dcg_number | `$ceil(number: N)` |
| $clone | A | cls_dcg_collection | `$clone(value: O/A)` |
| $contains | A | cls_dcg_collection | `$contains(container: S/A/O, value: V)` |
| $count | A | cls_dcg_collection | `$count(value: A/V)` |
| $decodeUrl | A | cls_dcg_string | `$decodeUrl(string: S)` |
| $decodeUrlComponent | A | cls_dcg_string | `$decodeUrlComponent(string: S)` |
| $distinct | A | cls_dcg_collection | `$distinct(value: A/V)` |
| $each | B | cls_dcg_higher_order | `$each(value: O/A, function: F(value,key))` |
| $encodeUrl | A | cls_dcg_string | `$encodeUrl(string: S)` |
| $encodeUrlComponent | A | cls_dcg_string | `$encodeUrlComponent(string: S)` |
| $exists | A | cls_dcg_logic | `$exists(value: V)` |
| $filter | B | cls_dcg_higher_order | `$filter(value: A/V, function: F(value,index))` |
| $floor | A | cls_dcg_number | `$floor(number: N)` |
| $formatBase | A | cls_dcg_number | `$formatBase(number: N, radix: N=10)` |
| $formatInteger | A | cls_dcg_number | `$formatInteger(number: N, picture: S)` |
| $formatNumber | A | cls_dcg_number | `$formatNumber(number: N, picture: S, options: O=U)` |
| $fromMillis | A | cls_dcg_datetime | `$fromMillis(milliseconds: N, picture: S=U)` |
| $indexOf | A | cls_dcg_string | `$indexOf(string: S, substring: V)` |
| $join | A | cls_dcg_string | `$join(array: A/V, separator: S)` |
| $keys | A | cls_dcg_collection | `$keys(value: O/A)` |
| $length | A | cls_dcg_collection | `$length(value: S/A/O)` |
| $lookup | A | cls_dcg_collection | `$lookup(left_key: V, right_table: S, right_key: S/A<S>/null)` |
| $lowercase | A | cls_dcg_string | `$lowercase(string: S)` |
| $map | B | cls_dcg_higher_order | `$map(value: A/V, function: F(value,index))` |
| $match | A | cls_dcg_string | `$match(string: S, pattern: regex-literal, limit: N=U)` |
| $max | A | cls_dcg_aggregate | `$max(array: A/V)` |
| $merge | A | cls_dcg_collection | `$merge(value: A<O>/O)` |
| $millis | C | cls_dcg_nondeterministic | `$millis()` |
| $min | A | cls_dcg_aggregate | `$min(array: A/V)` |
| $not | A | cls_dcg_logic | `$not(value: V)` |
| $now | C | cls_dcg_nondeterministic | `$now()` |
| $number | A | cls_dcg_number | `$number(value: V)` |
| $pad | A | cls_dcg_string | `$pad(value: V, width: N, char: S=" ")` |
| $parseInteger | A | cls_dcg_number | `$parseInteger(string: S, picture: S)` |
| $power | A | cls_dcg_number | `$power(base: N, exponent: N)` |
| $random | C | cls_dcg_nondeterministic | `$random()` |
| $reduce | B | cls_dcg_higher_order | `$reduce(array: A, function: F(acc,value), initial: V=U)` |
| $replace | A | cls_dcg_string | `$replace(string: S, pattern: S, replacement: V, limit: N=U)` |
| $reverse | A | cls_dcg_collection | `$reverse(value: A/V)` |
| $round | A | cls_dcg_number | `$round(number: N, precision: I=0)` |
| $shuffle | C | cls_dcg_nondeterministic | `$shuffle(value: A/iterable)` |
| $sift | B | cls_dcg_higher_order | `$sift(object: O, function: F(value,key))` |
| $single | A | cls_dcg_collection | `$single(value: A/V, predicate: F(value,index)=U)` |
| $sort | AB | cls_dcg_higher_order | `$sort(value: A/V, comparator: F(left,right)=U)` |
| $split | A | cls_dcg_string | `$split(string: S, separator: S, limit: N=U)` |
| $spread | A | cls_dcg_collection | `$spread(value: O/A/V)` |
| $sqrt | A | cls_dcg_number | `$sqrt(number: N)` |
| $string | A | cls_dcg_string | `$string(value: V)` |
| $substring | A | cls_dcg_string | `$substring(string: S, start: N, length: N=U)` |
| $substringAfter | A | cls_dcg_string | `$substringAfter(string: S, search: S)` |
| $substringBefore | A | cls_dcg_string | `$substringBefore(string: S, search: S)` |
| $sum | A | cls_dcg_aggregate | `$sum(array: A<N>/N)` |
| $toMillis | A | cls_dcg_datetime | `$toMillis(timestamp: S)` |
| $trim | A | cls_dcg_string | `$trim(string: S)` |
| $type | A | cls_dcg_logic | `$type(value: V)` |
| $uppercase | A | cls_dcg_string | `$uppercase(string: S)` |
| $values | A | cls_dcg_collection | `$values(object: O)` |
| $zip | A | cls_dcg_collection | `$zip(arrays: A...)` |

## 3. 分类计数（实测，可复算）

`self_check()` 返回：

```
identities 64 | class_a 55 | class_b 6 | class_c 4 | sort_overlap 1 | categories 8
aggregate 4 | collection 14 | datetime 2 | higher_order 6 | logic 4
nondeterministic 4 | number 11 | string 19
catalog_digest ae1f5154d6658161837db3d85f3f854252e72eb593c7935b22a8696efc6e2534
registry_version dcg-2.4.0
```

复算命令：

```bash
python -c "import sys;sys.path.insert(0,'.');from dfc.services.operator import dcg_catalog as c;print(c.self_check())"
```

## 4. 「64 → 68」的可能膨胀来源（逐项带计数）

| 来源 | 计数 | 累加后 |
|---|---|---|
| 源集合本身（A 55 + B 6 + C 4 − `$sort` 重叠 1） | 64 | 64 |
| 若把 `$sort` 在 A 类与 B 类各计一次（重复注册） | +1 | 65 |
| 裸调用别名 `abs/bool/float/int/len/str`（`POLICY_BARE_CALL_ALIASES`，设计明文「别名不增身份」） | +6 | 最多 71 |
| 若把 `$lookup`/`$filter` 的图能力形态另算一次（设计明文「图能力不建函数资产」） | +2 | 最多 73 |

- 68 落在「65 + 3」与「64 + 4」之间：与「`$sort` 重复计一次 + 3 个别名/图能力被当身份」最接近。
- **这是推断，不是证据**：仓库里没有 68 的名单，任何具体分配都必须由持有历史报告的同事补上名字，否则只能按设计口径以 64 为准。

## 5. 待设计同事补的一件事

- 历史报告的 68 项名单（哪怕只是名字列表）。拿到后可把 §4 的推断替换为逐项标注（重复注册 / 别名 / 已废弃 / 图能力误计），本条即可彻底闭合。
- 在此之前，本条在差异台账中的状态应为：**「68 名单不可得，按设计裁决以 64 为唯一源集合；映射表待名单」**，不计为代码缺口。
