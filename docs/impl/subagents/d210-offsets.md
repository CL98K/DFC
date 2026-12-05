# D-210 行偏移 / 物化产物证据（task-146）

验证子代理 `d210-offsets`。只新增测试与本文；未改 `dfc/**`、未改其余文档、未 `git`。

## 1. 设计口径原文

- `数织云DFC架构设计.md:270`（§3.2.4）：只读 mmap 产物 = 行偏移/长度索引 + 行区，校验 SHA-256 后生成，**子进程只映射、经读接口访问**。
- `:226-231`（§3.2.1）：按版本生成只读快照 + 查找索引，step 只读映射所需列与页。
- 台账 `docs/impl/文档与实现差异.md:85-87`（§3.1 第 5 条）列的验证缺口：行偏移 hash 等价、真多进程、Windows 路径、100 MB 端到端「均无证据」，最小实现要求补三组用例并把 100 MB 端到端结果落 `deploy/evidence/`。

既有用例的缺口说明（为什么旧证据不够）：`tests/integration/test_resource_mmap.py:136` 对摘要只断言 `len(handle.digest) == 64`，而 `handle.digest` 是**源快照**摘要 —— 它根本不经过索引与行区。也就是说「按索引记的行偏移切出来的字节，是否逐字节等于 payload 里那一行」这件事，在本次之前没有任何断言。

## 2. 实现落点（file:line，均已实测）

| 事实 | 位置 |
| --- | --- |
| 产物布局：`_HEADER = <8sIIQQ`（magic `DFCMATL1`、header_len、format、index_len、rows_len）+ header(JSON) + index(每行 `<QQ>` 偏移/长度) + rows | `dfc/runtime/resources/materialize.py:73-85`（常量）、`:292-324`（落盘） |
| 索引查找 `read_row`（按偏移切片 → 受限单行解码） | `dfc/runtime/resources/materialize.py:543-564` |
| 打开期校验：长度自洽、`rows_offset + rows_len == artifact_bytes`、`row_count*16 == index_len`、`verify=True` 时 index/rows 各自 sha256 与 header 比对 | `dfc/runtime/resources/materialize.py:403-467`（`:438-441` 为摘要比对） |
| 复用分支：同名产物**核验通过才复用**，摘要不符则重建 | `dfc/runtime/resources/materialize.py:669-689` |
| `_build`：整表 `codec.decode` → 逐行 `_row_bytes` → 建索引；解码失败折成脱敏 `_UNDECODABLE` | `dfc/runtime/resources/materialize.py:206-260`（`:218-220` 为解码失败分支） |
| 受限读取器：`MAX_PAYLOAD_BYTES=512 MiB`、`MAX_SCALAR_BYTES=64 MiB`、`MAX_NODES=20_000_000`，`_check_value` 逐节点计数 | `dfc/runtime/resources/restricted.py:33-39`、`:126-137`、`:173-196` |
| `ApiError` 的属性是 `.err` / `.http_status` / `.message`（不是 `.code`） | `dfc/common/errors.py:362-377` |
| 产物落盘后 `chmod 0o444`（覆盖/删除前必须先 `chmod 0o666`） | `dfc/runtime/resources/materialize.py:311` |

## 3. 用例与断言（`tests/integration/test_d210_offsets.py`，706 行）

| 用例 | 覆盖 | 关键断言 |
| --- | --- | --- |
| `test_row_offsets_hash_equivalence`（0.85 s） | 行偏移 hash 等价 | 逐行 `read_row(i)` 重编码的字节拼接 sha256 == `codec.digest(payload)` == `handle.digest`；索引段 `/ [offset,len)` 切出的字节 == 该行重编码字节；偏移从 0 连续铺满行区（`cursor == rows_len`）；索引区 sha256 == `handle.index_digest`；整份 / 三段切分 / `columns` 不同的三个产物行区摘要逐字节相同；64 个随机行号与负行号一致；`read_row(n)`/`read_row(-n-1)` 抛 IndexError；行区翻 3 个字节 → `verify=True` 抛 `common.internal_error`、`verify=False` 可开但读该行抛错而完好行仍正确；截断 1 字节 / 追加 1 字节均拒绝 |
| `test_two_real_processes_map_same_artifact`（2.87 s） | 真多进程共享同一产物 | 两个独立解释器（`subprocess`，不是线程/同进程）各映射同一产物读满 3 轮：路径、行数、行摘要、`digest`、`artifact_bytes` 全部与父进程一致；父进程文件 `(st_size, st_mtime_ns)` 不变；EOF 附近坏字节 fail closed；被换成另一版内容时 `verify=True` 仍能打开但 `digest` 变了 —— 说明**内部自洽 ≠ 还是这一版**，必须由 `materialize` 比对登记摘要后重建，重建结果逐行字节与原 `parent_blobs` 一致 |
| `test_windows_path_shapes_real_files`（3.09 s） | Windows 路径形态 | 空格 + 中文目录 + 中文文件名真实落盘、子进程可读同摘要、可删；346 字符长路径（`\\?\` 前缀，本机 `LongPathsEnabled=0`）真实落盘、映射、`mmap_path` 与传入路径逐字相等、子进程读同摘要；路径被清成 0 字节时复用分支先核验失败再重建，不把空文件当这一版 |
| `test_hundred_mb_end_to_end`（86.0 / 91.8 / 92.98 s，需 `DFC_D210_SLOW=1`） | 100 MB 端到端 | payload 107,573,492 字节（102.6 MiB）/ 1,420,912 行；`materialize()` 21.0–27.6 s；产物 167,229,630 字节、索引 22,734,592 字节；全量索引 walk（逐行核对 offset 连续且铺满行区）0.34–0.40 s；70 个抽样行摘要；子进程按索引全量流式读 1,420,912 行、行摘要 == `handle.rows_digest`、`digest` == 登记值（35.6–38.3 s） |
| `test_node_budget_bounds_hundred_mb`（0.03 s） | 规模上限 fail closed | 见 §4 |

## 4. 发现的缺陷：100 MB 的真实上限是「节点数」，不是字节数

**实测失败（未修改生产实现，只记录）**：行长约 41 字节、3 列的合法快照，102.0 MiB / 3,106,468 行，`materialize()` 抛

```
dfc.common.errors.ApiError: common.internal_error: 资源版本内容不可解码（请重新发布该资源）
  dfc/runtime/resources/materialize.py:220 ← except codec.CodecError: _fail(_UNDECODABLE)
  dfc/runtime/resources/codec.py:274 ← 快照字节无法反序列化：资源快照展开后节点数超过上限（>20000000）
  dfc/runtime/resources/restricted.py:130 ← _check_value（每行计 7 个节点：1 dict + 3 键 + 3 值）
```

要点：

1. **尺子不一致**：`MAX_PAYLOAD_BYTES` 是 512 MiB（`restricted.py:34`），但 `MAX_NODES=20_000_000`（`:39`）按「每行 7 节点」折算只有约 **2,857,142 行**封顶。3 列窄行（约 34–44 字节/行）所以在 **约 98–125 MiB** 处就撞墙 —— 100 MB 恰好落在这条边界上，字节数远没到 512 MiB 就已被拒。
2. **文案指错方向**：客户看到「内容不可解码（请重新发布该资源）」，但快照完全合法，重新发布也不会变好；真实原因是容量。`§3.2.3` 要求失败可判读，这条不满足。
3. **fail closed 正确**：拒绝时不落任何产物（用例 5 断言目标路径不存在），没有半边文件。
4. **后果**：窄列数据集的 100 MB 版本当前**无法物化**；宽行数据（本次 73.8 字节/行，1,420,912 行，约 9.95 M 节点）可以。所以「100 MB 端到端」这一条在窄行形态下仍未闭合，属设计裁决项：要么让物化走分段/流式解码摆脱整份节点计数，要么把节点预算与 `MAX_PAYLOAD_BYTES` 统一成同一把尺并把 500 文案指向容量。
   → 已按任务要求在台账 §2.1 追加第 23 行（只追加，未删改他人条目）。

`test_node_budget_bounds_hundred_mb` 是该缺陷的常驻钉子：把 `restricted.MAX_NODES` monkeypatch 到 21，4 行（28 节点）的合法 payload 必须①`codec.decode` 抛 `CodecError` 且含「节点数超过上限」②`materialize` 抛 `ApiError(err=common.internal_error, http_status=500)` 且 message 含「不可解码」③磁盘上不出现产物。上限数值要不要改属设计决定，不在本任务范围。

## 5. 真跑证据（本机 Windows + 本地 python 3.13，无 venv）

```bash
# 快用例（4 条：偏移等价 / 多进程 / Windows 路径 / 节点钉子）
PYTHONIOENCODING=utf-8 DFC_TEST_DB=dfc_test_t146 DFC_PGPW=111111 \
  python -m pytest tests/integration/test_d210_offsets.py -k "not test_hundred_mb_end_to_end" -q -p no:cacheprovider
# → 4 passed（0.72 + 2.64 + 2.40 + 0.01 s）

# 100 MB 端到端（必须显式打开）
time PYTHONIOENCODING=utf-8 DFC_D210_SLOW=1 DFC_TEST_DB=dfc_test_t146 DFC_PGPW=111111 \
  python -m pytest tests/integration/test_d210_offsets.py -k hundred -q -p no:cacheprovider --durations=5
# → 1 passed，call 92.98 s，墙钟 real 1m48.416s

# 整个文件（5 条一起，最终证据）
time PYTHONIOENCODING=utf-8 DFC_D210_SLOW=1 DFC_TEST_DB=dfc_test_t146 DFC_PGPW=111111 \
  python -m pytest tests/integration/test_d210_offsets.py -q -p no:cacheprovider --durations=8
# → 5 passed（pytest 退出码 0；本仓库 api 配置不打印汇总行），墙钟 real 1m38.812s / 最后一次 1m51.945s
#   91.84s test_hundred_mb_end_to_end / 2.64s multiprocess / 2.40s windows / 0.72s offsets / 0.01s node-budget
```

100 MB 用例的机读记录落盘在 `deploy/evidence/d210/hundred-mb.json`（用例每次运行重写）：

```json
{"rows": 1420912, "payload_bytes": 107573492, "materialize_s": 27.576,
 "artifact_bytes": 167229630, "index_bytes": 22734592, "index_walk_s": 0.398,
 "sample_rows": 70, "stream_s": 38.269, "total_s": 66.244}
```

耗时侧写：100 MB 的一条用例里，物化（整表解码 + 逐行重编码 + 建索引）21.0–27.6 s，子进程全量顺序读 35.6–38.3 s，用例内计时合计 57.0–66.2 s；pytest 计 86.0–93.0 s（含 payload 生成 1.42 M 行与句柄回收）。降级到 50 MB 不需要：本机 16 GiB 内存、磁盘余量足够，100 MB 实测跑通三次。

## 6. 未覆盖风险

1. **窄行 100 MB 仍未过**（§4）：这是缺口本身，不是脚本问题。台账 §3.1 第 5 条的「100 MB 端到端」只能按「宽行可、窄行不可」如实记一半。
2. **只跑了本机单盘、单卷**：产物目录在 `%TEMP%`，没验证网络盘/ReFS 压缩卷/`Program Files` 这类 ACL 受限目录下的 `chmod 0444` 与 `os.replace` 行为。
3. **并发只到「两个读进程 + 一个写者」**：没做「读者持有映射时另一进程重建同版本」的压力交叉（用例里重建前先 `close`，Windows 上做不到在映射中 `os.replace`，那条路径只能证明「失败被拒」，不能证明「热替换」）。
4. **长路径依赖 `\\?\` 前缀**：本机 `LongPathsEnabled=0`，进程级 manifest/组策略打开后行为会变；用例用 monkeypatch 固定产物路径，未验证 `default_directory()` 自身的路径长度边界。
5. **多进程读的缓存**：两个子进程是冷启动，未覆盖父子进程间 OS 文件缓存已热/已驱逐两种情况。
6. **共享工作目录风险（实测事故）**：19:46 左右本文件曾被同目录其他代理运行的清理/重写删掉一次（`git status` 报 `not a git repository`，无法用 git 恢复；`tests/conftest.py`/`tests/integration/conftest.py` 无删除钩子）。本次交付前已重新落盘并跑绿；后续如需引用，先确认文件仍在。
7. **`DFC_D210_SLOW` 是自定义环境变量**，不是 pytest marker：`pyproject.toml:49-57` 未登记 `slow` marker，全仓也无 `slow` 先例，所以用 `skipif` 而非 `pytest.mark.slow`，默认 CI 不会误跑 100 MB。

## 7. 边界确认

- 只新增 `tests/integration/test_d210_offsets.py` 与本文；台账 §2.1 追加了第 23 行（另把该节标题里的条数从「21 条；待裁决 0」改成「23 条；待裁决见各行结论」——原写法的条数早已与实际行数不符，且第 22、23 行都还挂着未决设计问题；未改动任何既有行）。
- 未改 `dfc/**`、未改 `delta.sql`、未改设计与契约文档、未 `git add/commit`。
- 未跑全量集成（按要求）；除本文件外未运行其它测试。
- 临时探针 `tmp_d210_decode_probe.py`、日志 `tmp_d210_100mb.log` / `tmp_d210_100mb_run.log` / `tmp_d210_all_run.log`、`tmp_d210_longpath_probe.py` 已在收尾时删除。
