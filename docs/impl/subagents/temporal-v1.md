# temporal-v1 新写合同落地（task-140）

**结论**：`dfc/common/rowschema.py` 的 datetime **写出**已收窄为 `dfc-temporal-v1` 的唯一形态
（`YYYY-MM-DDTHH:MM:SS.ffffff`，瞬时值 UTC 且以 `Z` 结尾，墙时不带偏移），**读入**同时接受已落库的
历史写法并原样返回、语义错配仍拒绝。相关单测 195 项全绿；无 DB、无集成依赖。

## 1. 契约出处

| 出处 | 原文要点 |
| --- | --- |
| `docs/design/数织云DFC架构设计.md:5536`（C.4.3.1） | 「日期时间固定 6 位微秒：无时区墙时为 `YYYY-MM-DDTHH:mm:ss.ffffff`，不转换时区；瞬时值为 UTC `YYYY-MM-DDTHH:mm:ss.ffffffZ`。驱动带时区值仅进入瞬时语义，无时区值仅进入墙时语义，不按服务器时区猜补。」 |
| `docs/design/数织云DFC架构设计.md:5538` | Connector 严格解析后送 MessagePack/DCG；目标不支持范围/时区/微秒精度时**拒绝不截断**；验收覆盖微秒、负 offset、UTC 换日。 |
| `docs/design/接口契约.md:997` | 「dfc-temporal-v1 按 C.4.3.1 的 T 分隔及固定6位微秒，**墙上时间与UTC瞬时语义不能因接受多种文本而混同**」；旧非法声明原样保全，不迁移/回填。 |

## 2. 改动清单

### 2.1 `dfc/common/rowschema.py`（唯一改动源码文件）

| 位置 | 改动 |
| --- | --- |
| `dfc/common/rowschema.py:637-653` | 口径注释重写：写出只一种形态；读入双形态；**宽松读入 ≠ 新合同合规**。 |
| `dfc/common/rowschema.py:672` | 新增 `_parse_datetime_text(value) -> tuple[dt.datetime, bool]`：经 `_DATETIME_RE`（`:650`）校验后解析，`Z` 先换成 `+00:00` 再 `fromisoformat`（秒级/微秒级、真实日期校验都在这一步），返回「是否带偏移」。 |
| `dfc/common/rowschema.py:691` | 重写 `temporal_datetime_text`：`datetime` 入参墙时拒绝 tz、瞬时拒绝 naive 并 `astimezone(utc)`；`str` 入参先解析再**递归重写**为规范文本，语义错配拒绝。 |
| `dfc/common/rowschema.py:716` | 新增 `_format_temporal`：`strftime("%Y-%m-%dT%H:%M:%S") + f".{microsecond:06d}"`——固定 6 位、偏移由调用方决定（瞬时追加 `Z`）。 |
| `dfc/common/rowschema.py:721` | 新增 `check_stored_datetime_text`：读路径接受面（新规范 + 旧冻结），只校验语义与真实性，**原样返回**库内文本。 |
| `dfc/common/rowschema.py:1222` | `_decode_value` 的 datetime 分支改用它：语义错配抛 `rowschema.noncanonical`，格式/假时刻抛 `rowschema.temporal_invalid`。 |

`temporal_date_text`（`:656`）未改：date 仍是 `YYYY-MM-DD` 日历日。

### 2.2 测试

| 文件 | 改动 |
| --- | --- |
| `tests/unit/test_temporal_v1.py`（新增） | 34 项，钉新写形状、跨偏移归一、语义不混同、旧文本读入、payload 往返字节稳定。 |
| `tests/unit/test_rowschema.py:352-361` | 旧形态断言（`2024-02-29 01:02:03.45`、`+00:00`）改为新规范形态，断言未放宽（仍逐字符相等）。 |
| `tests/unit/test_rowschema.py:80-85, 177-183` | 冻结向量 `V1_HEX`/`V3_HEX` 按新文本重算（schema 摘要未变，仅 payload 字节里两处 datetime 字符串：`b6…`→`ba…T…`, `bc…+00:00`→`bb…Z`）。 |
| `tests/unit/test_builtin_types.py:171-191` | 三项由 `startswith` 旧形态改为 `==` 新形态；`T`+6 位、`Z`、旧空格/`+00:00` 入参的原意保留。 |
| `tests/unit/test_connectors_block_codec.py:234` | `decoded["at"]` 期望值改 `2024-02-29T01:02:03.450000`。 |

**范围偏离声明**：后三个文件不在任务卡写范围（卡只给了 rowschema + 新测试文件），但它们把旧写出形态
写成合同断言，不改就会把新合同判红；按「不得因既有断言数量放宽合同」的要求**只更新期望值、不放宽断言**，
并在此显式记录。`dfc/runtime/connectors/*`、`docs/design/**`、台账均未触碰。

## 3. 语义边界（实现即合同）

| 场景 | 写出（新数据） | 读入（库内既有文本） |
| --- | --- | --- |
| wall，naive datetime | `2024-02-29T01:02:03.450000`（整数秒补 `.000000`） | 旧 `2024-02-29 01:02:03.45` 原样返回 |
| wall，带 tz / 带 `Z`/`+08:00` | 拒绝 `rowschema.temporal_invalid` | 拒绝 `rowschema.noncanonical` |
| instant，aware | 归一 UTC + `Z`：`+08:00` 02-29 01:02 → `2024-02-28T17:02:03.450000Z`；`-05:00` 20:00 → 次日 `01:00Z` | 旧 `…17:02:03.45+00:00` 原样返回 |
| instant，naive | 拒绝（不按本机时区猜补） | 拒绝 `rowschema.noncanonical` |
| 7 位微秒 / 缺秒 / `+0800` / `2024-02-30` | 拒绝，不截断、不纠正 | 拒绝 `rowschema.temporal_invalid` |

**迁移边界**：读路径不回写、不批量归一（台账 §3.1 第 11 条）。旧材料只有被**重新写入**时才变成规范形态
（`tests/unit/test_temporal_v1.py::test_legacy_payload_is_rewritten_only_when_written_again` 钉住这一点）。

## 4. 验证证据

```
$ python -m pytest tests/unit/test_rowschema.py tests/unit/test_builtin_types.py \
    tests/unit/test_fieldtype.py tests/unit/test_connectors_block_codec.py \
    tests/unit/test_canonical_decode.py tests/unit/test_temporal_v1.py
195 passed in 11.55s
$ python -m pytest tests/unit
3880 passed, 41 skipped, 7 warnings in 187.81s (exit 0)
```

过程记录：任务进行中曾有一次 `tests/unit/test_legacy_api_addresses_404.py` 的 3 项失败（旧路由
`/api/v1/flows/([^/]+)/schedule` 仍注册），该文件对 `rowschema`/`datetime`/`temporal` 的引用数为 0，
属并行任务正在改的路由表；最终整轮 `tests/unit` 已全绿，未处理该文件。

落盘前对 `dfc/common/rowschema.py` 与 `tests/unit/test_temporal_v1.py` 做了 `ast.parse` 自检（通过）。

## 5. 遗留缺口（本卡未覆盖，需另行派单）

1. `dfc/common/codec.py:44 _encode_datetime` 仍产出旧形态：`"%Y-%m-%d %H:%M:%S"` + 去尾零小数（`:45-48`），瞬时值归一后追加 `+00:00`（`:49-57`），例 `2026-12-03 08:00:00+00:00`；`dfc/common/fieldtype.py:277 _datetime_value` 走同一路径。`tests/unit/test_fieldtype.py:104-119` 已把该差异记在 `docs/impl/文档与实现差异.md`。**同一条 datetime 目前有两套写出口径**（行值编码 `rowschema` 已合规、JSON 业务值编码 `codec` 仍是旧形），建议下一卡把 `codec._encode_datetime` 合并到 `rowschema._format_temporal` 并同步 `fieldtype`、`dfc/common/timeutil.py` 的读入面。
2. `_DATETIME_RE` 不接 `+HHMM`（无冒号偏移）与秒级以下以外的精度扩展；C.4.3.1 要求「不支持就拒绝」，当前口径即拒绝，符合设计，但若驱动侧出现 `+0800` 需在 Connector 严格解析层收口（本卡不改 connectors）。

## 6. 回滚

单文件回滚 `dfc/common/rowschema.py:638-732` 与 `_decode_value` 的 datetime 分支，然后回滚上述 4 个测试文件
即可；新测试文件可独立删除。schema 摘要、payload 信封结构、字段声明均未变，回滚不涉及数据迁移。
