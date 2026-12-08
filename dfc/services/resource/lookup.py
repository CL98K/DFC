"""维表解析器：按**冻结版本**打开产物，绝不回落到活表（R19 lookup 的解析侧）。

为什么单独一层
--------------
`lookup(base, table, key)` 是算子拿维表值的唯一入口（`dfc/runtime/operators/lookup.py`
与 `dfc/runtime/step/runner.py` 收 `lookup_resolver`）。它必须满足两条硬约束：

* **只认冻结版本**：解析器只按 `dfc_resource_version.id` 打开那一次的物化产物，连库
  查询都带 `resource_id`（版本号在模型里可能被改指别的资源，单查 id 会读到别人的表）。
* **失败即失败**：产物被回收、manifest 校验不过、索引缺失时明确报错，
  **不允许**退回去读 `dfc_resource` 的当前版本或源库的活表——那会让同一个发布快照
  在不同时刻算出不同结果，正是 R19 要堵的洞。

失败分类与调用方怎么用
----------------------
`LookupUnavailable.kind` 是给调用方做错误码映射的结构化原因：

* ``unwired``    —— 冻结版本没声明任何索引（发布时没物化），属配置缺口；
* ``missing``    —— 冻结版本的物化产物不存在（从未生成/被回收）；
* ``stale``      —— 产物读得出来但索引文件在解析期间被删/换了；
* ``mismatch``   —— 产物与版本登记（摘要/字节数/行数/列序/冻结清单）不一致。

前四种都是**配置或产物状态问题**，不是客户参数错，也不是服务端内部故障：调用方应转成
`common.bad_config`（或发布期的 `model.not_publishable`）拒绝，不要冒泡成 500 内部错。
"""

from __future__ import annotations

import json
import os
import re
from typing import Any, Mapping, Sequence

from dfc.common.errors import ApiError
from dfc.runtime.resources import materialize

#: 索引契约的 `binding_id` 会进产物文件名（`index-<binding_id>.idx`），只留安全字符。
_SLUG = re.compile(r"[^0-9A-Za-z_.-]+")

#: 「消失类」失败的字面标志：`materialize._ARTIFACT_MISSING` 是唯一带「不存在」的文案。
_MISSING_MARK = "不存在"

#: `LookupUnavailable.kind` 的取值：调用方据此选错误码，不要靠 match 文案。
#: 与 `dfc/runtime/worker/lookup.py` 的 `KIND_*`（运行期分派口径）不同：那边按文案
#: 里的「索引」等标记把本模块的 kind 翻译成 `lookup_index_absent` 一类。
KIND_UNWIRED = "unwired"
KIND_MISSING = "missing"
KIND_STALE = "stale"
KIND_MISMATCH = "mismatch"


class LookupUnavailable(RuntimeError):
    """冻结维表不可查；`kind` 见模块 docstring，调用方据此选错误码。"""

    def __init__(self, reason: str, *, kind: str = KIND_UNWIRED) -> None:
        super().__init__(reason)
        self.reason = str(reason)
        self.kind = str(kind)

    @property
    def message(self) -> str:
        """与 `ApiError.message` 同名的别名，方便调用方统一取文案。"""
        return self.reason


class MaterializedLookupResolver:
    """一次冻结版本的只读句柄：`lookup(base, table, key)` 走冻结索引。

    句柄是**快照**：构造时就把版本身份、产物位置、期望行数记下来，之后所有校验都以这些
    冻结值为准。索引在首次查询时懒加载（大表不查就不用建内存映射）。
    """

    __slots__ = (
        "_version",
        "_base",
        "_table",
        "_binding_id",
        "_problem",
        "_entries",
        "_closed",
        "_location",
        "_digest",
        "_rows",
        "_resource_id",
        "_version_id",
        "_allowlist",
    )

    def __init__(
        self,
        *,
        version: materialize.MaterializedVersion,
        base: str = "",
        table: str = "",
        binding_id: str | None = None,
        problem: str | None = None,
        location: str | None = None,
        manifest_allowlist: Sequence[str] = (),
        rows: int | None = None,
    ) -> None:
        if not isinstance(version, materialize.MaterializedVersion):
            raise TypeError("version 必须是 materialize.MaterializedVersion")
        self._version = version
        self._base = str(base or "")
        self._table = str(table or "")
        self._binding_id = None if binding_id is None else str(binding_id)
        self._problem = None if problem is None else str(problem)
        self._entries: dict[tuple[str, Any], tuple[int, ...]] | None = None
        self._closed = False
        self._location = os.fspath(location) if location else None
        self._digest = version.digest
        self._rows = int(version.row_count if rows is None else rows)
        self._resource_id = version.resource_id
        self._version_id = version.version_id
        self._allowlist = tuple(os.fspath(item) for item in manifest_allowlist)
        if self._allowlist:
            # 构造即核：冻结清单里没登记的文件，谁也读不到
            self._check_allowed()

    # -- 身份 ------------------------------------------------------------- #
    @property
    def version_id(self) -> str:
        return self._version_id

    @property
    def resource_id(self) -> str:
        return self._resource_id

    @property
    def digest(self) -> str:
        return self._digest

    @property
    def base(self) -> str:
        return self._base

    @property
    def table(self) -> str:
        return self._table

    @property
    def binding_id(self) -> str | None:
        return self._binding_id

    def close(self) -> None:
        self._closed = True
        self._entries = None
        self._version.close()

    def __enter__(self) -> MaterializedLookupResolver:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    # -- 查询 ------------------------------------------------------------- #
    def lookup(self, base: str, table: str, key: object) -> list[dict[str, Any]]:
        """按键查行：未命中给空表；越界/版本/契约不符抛 `LookupUnavailable`。"""
        if self._closed:
            raise LookupUnavailable("这个 lookup 解析器已经关闭，不能再查")
        if self._problem is not None:
            raise LookupUnavailable(self._problem, kind=KIND_UNWIRED)
        if self._base and (str(base), str(table)) != (self._base, self._table):
            raise LookupUnavailable(
                f"冻结版本属于基表「{self._base}」/表「{self._table}」，"
                f"不服务「{base}」/「{table}」",
                kind=KIND_MISMATCH,
            )
        positions = self._index().get(_key_of(key), ())
        return [self._version.read_row(position) for position in positions]

    def read_rows(self) -> list[dict[str, Any]]:
        """整表行（`read` 类算子用）：仍是冻结版本、仍走 manifest 校验过的产物。"""
        if self._closed:
            raise LookupUnavailable("这个 lookup 解析器已经关闭，不能再读")
        if self._problem is not None:
            raise LookupUnavailable(self._problem, kind=KIND_UNWIRED)
        return [dict(row) for row in self._version.iter_rows()]

    def location(self) -> dict[str, Any]:
        """产物位置与每份文件的字节数/摘要，供冻结材料引用（不改动文件）。"""
        if self._closed:
            raise LookupUnavailable("这个 lookup 解析器已经关闭，不能再取位置")
        origin = self._location or os.path.dirname(self._version.manifest_path)
        files: list[dict[str, Any]] = []
        for item in self._version.manifest.get("files") or ():
            if isinstance(item, Mapping):
                name, size, digest = item.get("name"), item.get("size"), item.get("sha256")
            else:  # pragma: no cover - 现网 manifest 只写 dict 形状
                name, size, digest = item[0], item[1], item[2]
            files.append(
                {
                    "name": str(name),
                    "size": int(size),
                    "sha256": str(digest),
                    "path": os.path.abspath(os.path.join(origin, str(name))),
                }
            )
        return {"path": os.path.abspath(origin), "digest": self._digest, "files": files}

    # -- 索引 ------------------------------------------------------------- #
    def _index(self) -> dict[tuple[str, Any], tuple[int, ...]]:
        if self._entries is not None:
            return self._entries
        if self._closed:
            raise LookupUnavailable("这个 lookup 解析器已经关闭，不能再查")
        if self._problem is not None:
            raise LookupUnavailable(self._problem, kind=KIND_UNWIRED)
        return self._open_index()

    def _open_index(self) -> dict[tuple[str, Any], tuple[int, ...]]:
        """读冻结索引；文件在解析期间被删/换了就按冻结摘要重开一次，仍不行就报错。"""
        if self._binding_id is None:
            raise LookupUnavailable("这个冻结版本没有可用于 lookup 的唯一索引", kind=KIND_UNWIRED)
        try:
            _contract, pairs = self._version.read_index(self._binding_id)
        except ApiError as exc:
            fresh = self._open_version()
            if fresh is None:
                raise LookupUnavailable(_index_reason(exc), kind=_index_kind(exc)) from exc
            try:
                _contract, pairs = fresh.read_index(self._binding_id)
            except ApiError as again:
                raise LookupUnavailable(_index_reason(again), kind=_index_kind(again)) from again
        grouped: dict[tuple[str, Any], list[int]] = {}
        for value, position in pairs:
            grouped.setdefault(_key_of(value), []).append(int(position))
        self._entries = {key: tuple(rows) for key, rows in grouped.items()}
        return self._entries

    def _open_version(self) -> materialize.MaterializedVersion | None:
        """重开产物：摘要/行数/资源/版本号任一对不上就当成「已经换过」返回 None。

        目的不是自愈，而是把 TOCTOU 窗口（打开句柄后被回收/重建）压成一次重开尝试；
        重开后仍不一致就按 ``stale`` 明确拒绝——绝不回落到活表。
        """
        if not self._location or not self._digest:
            return None
        try:
            fresh = materialize.open_artifact(self._location, keep=True, verify=True)
        except ApiError:
            return None
        if (
            fresh.digest != self._digest
            or fresh.row_count != self._rows
            or fresh.resource_id != self._resource_id
            or fresh.version_id != self._version_id
        ):
            fresh.close()
            return None
        # 旧句柄不主动 close：它可能持有同一个目录的映射，交给 finalizer 回收；
        # 新句柄 keep=True，避免旧句柄关闭时把刚重开的产物一起删掉。
        self._version = fresh
        self._entries = None
        if self._allowlist:
            self._check_allowed()
        return fresh

    def _check_allowed(self) -> None:
        origin = self._location or os.path.dirname(self._version.manifest_path)
        allowed = {os.path.abspath(item) for item in self._allowlist}
        for item in self.location()["files"]:
            if item["path"] not in allowed and os.path.abspath(
                os.path.join(origin, item["name"])
            ) not in allowed:
                raise LookupUnavailable(
                    f"冻结材料「{item['name']}」不在冻结清单里", kind=KIND_MISMATCH
                )


def _key_of(value: object) -> tuple[str, Any]:
    """索引键的比较口径：**类型敏感**，`True`/`1`/`1.0` 互不相等。"""
    return (type(value).__name__, value)


def _index_kind(exc: ApiError) -> str:
    return KIND_STALE if _MISSING_MARK in exc.message else KIND_MISMATCH


def _index_reason(exc: ApiError) -> str:
    if _index_kind(exc) == "stale":
        return "冻结维表在解析期间被回收（物化产物已删除或换过），需要重新物化后再查"
    return f"冻结索引文件与产物 manifest 不一致（{exc.message}）"


def _row_get(row: Mapping[str, Any], *names: str) -> Any:
    for name in names:
        if name in row:
            return row[name]
    return None


def _declared_columns(row: Mapping[str, Any]) -> tuple[str, ...]:
    raw = _row_get(row, "columns")
    if isinstance(raw, str):
        # `dfc_resource_version.columns` 是 text，正常存 JSON 数组；按逗号直接切会把
        # `'["id", "region"]'` 切成 `'["id"'`/`'"region"]'`，于是每个真库版本都报「列序不符」。
        stripped = raw.strip()
        if stripped.startswith("[") and stripped.endswith("]"):
            try:
                parsed = json.loads(stripped)
            except ValueError:
                parsed = None
            if isinstance(parsed, list):
                return tuple(str(name) for name in parsed)
        return tuple(name.strip() for name in raw.split(",") if name.strip())
    if isinstance(raw, (list, tuple)):
        return tuple(str(name) for name in raw)
    return ()


async def _fetch_rows(db: Any, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    """取行：`Database` 用 `fetch_all`（它的 `execute` 只回行数），psycopg 连接用游标。"""
    fetch_all = getattr(db, "fetch_all", None)
    if callable(fetch_all):
        return [dict(row) for row in await fetch_all(sql, params)]
    result = await db.execute(sql, params)
    if isinstance(result, int):
        raise TypeError(
            "取行需要 Database.fetch_all 或 psycopg 连接；Database.execute 只返回行数"
        )
    return [dict(row) for row in await result.fetchall()]


async def build_resolver(
    db: Any,
    resource_version_id: str,
    *,
    resource_id: str,
    base: str = "",
    table: str = "",
    key_column: str | None = None,
    directory: str | os.PathLike[str] | None = None,
    manifest_allowlist: Sequence[str] = (),
) -> MaterializedLookupResolver | None:
    """按**冻结版本号**打开解析器；版本不存在返回 `None`，其余不可用抛 `LookupUnavailable`。

    调用约定与 worker 侧一致：`build_resolver(db, version_id, resource_id=…)`。
    `resource_id` 必给：版本号与资源号一起查，防止被改指的版本读到别人的表；`base`/`table`
    给的是冻结身份（可选，用于「这个版本属于哪张维表」的对账），`key_column` 用于在版本
    声明了多个索引时选一个。
    """
    rows = await _fetch_rows(
        db,
        "SELECT id, resource_id, sha256, size_bytes, row_count, columns"
        " FROM dfc_resource_version WHERE id = %s AND resource_id = %s",
        (str(resource_version_id), str(resource_id)),
    )
    if not rows:
        return None
    row = dict(rows[0])
    digest = str(_row_get(row, "sha256") or "").strip().lower()
    if not digest:
        raise LookupUnavailable("这个冻结版本没有登记摘要，不能用作物化材料", kind=KIND_MISSING)
    path = materialize.artifact_path(
        resource_id=str(_row_get(row, "resource_id") or ""),
        version_id=str(_row_get(row, "id") or resource_version_id),
        sha256=digest,
        directory=directory,
    )
    try:
        version = materialize.open_artifact(path, keep=False, verify=True)
    except ApiError as exc:
        kind = "missing" if _MISSING_MARK in exc.message else "mismatch"
        raise LookupUnavailable(f"冻结版本还没有可读的物化产物（{exc.message}）", kind=kind) from exc
    try:
        problems = _identity_problems(version, row=row, digest=digest)
        if problems:
            raise LookupUnavailable("物化产物与冻结版本不一致：" + "；".join(problems), kind=KIND_MISMATCH)
        binding_id, problem = _choose_index(version, key_column=key_column)
        return MaterializedLookupResolver(
            version=version,
            base=base,
            table=table,
            binding_id=binding_id,
            problem=problem,
            location=path,
            manifest_allowlist=manifest_allowlist,
            rows=version.row_count,
        )
    except BaseException:
        version.close()
        raise


def _identity_problems(
    version: materialize.MaterializedVersion, *, row: Mapping[str, Any], digest: str
) -> list[str]:
    """产物 vs 版本登记值：摘要/字节数/行数/列序任何一项不符就是「版本不匹配」。"""
    problems: list[str] = []
    if version.digest != digest:
        problems.append("内容摘要不符")
    declared_size = _row_get(row, "size_bytes")
    if declared_size is not None and int(declared_size) != version.size_bytes:
        problems.append("字节数不符")
    declared_rows = _row_get(row, "row_count")
    if declared_rows is not None and int(declared_rows) != version.row_count:
        problems.append("行数不符")
    declared_columns = _declared_columns(row)
    if declared_columns and declared_columns != version.columns:
        problems.append("列序不符")
    return problems


def _choose_index(
    version: materialize.MaterializedVersion, *, key_column: str | None
) -> tuple[str | None, str | None]:
    """选冻结索引：唯一时直接用，多个时按 `key_column` 挑，挑不出就交给查询时报错。"""
    contracts: Sequence[materialize.FrozenIndex] = version.index_contracts
    if not contracts:
        return None, "这个冻结版本没有冻结任何 lookup 索引（物化时未声明 index_specs）"
    if key_column is not None:
        wanted = str(key_column)
        matched = [contract for contract in contracts if contract.key_column == wanted]
        if not matched:
            return None, f"这个冻结版本没有列「{wanted}」上的冻结索引"
        if len(matched) > 1:
            return None, f"这个冻结版本有列「{wanted}」上的多个冻结索引，无法确定用哪一个"
        return matched[0].binding_id, None
    if len(contracts) > 1:
        return None, "这个冻结版本有多个冻结索引，lookup 需要明确 key 列"
    return contracts[0].binding_id, None


# -- 发布期自动物化用的推导 -------------------------------------------------- #

_LOOKUP_PARAMS = ("base", "table", "key")


def _frozen_resources(
    nodes: Sequence[Mapping[str, Any]],
) -> dict[str, tuple[str, str, str]]:
    """资源节点里「已冻结」的那些：名字（节点 id 与别名）→（资源 id, 版本 id, 节点 id）。"""
    found: dict[str, tuple[str, str, str]] = {}
    for node in nodes:
        spec = node.get("spec_json") or node.get("spec") or {}
        if not isinstance(spec, Mapping):
            continue
        resource_id = str(spec.get("resource_id") or "").strip()
        version_id = str(spec.get("resource_version_id") or "").strip()
        if not resource_id or not version_id:
            continue
        node_id = str(node.get("id") or "").strip()
        names = [node_id, str(spec.get("alias") or "").strip()]
        for name in names:
            if name:
                found[name] = (resource_id, version_id, node_id)
    return found


def _operator_ref(spec: Mapping[str, Any]) -> str:
    ref = spec.get("operator_ref")
    if isinstance(ref, Mapping):
        return str(ref.get("op") or "").strip()
    return ""


def _slug(text: str) -> str:
    cleaned = _SLUG.sub("-", str(text)).strip("-.")
    return cleaned[:64] or "index"


def lookup_index_demands(nodes: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """从已冻结的模型节点推导 lookup 维表需要的**唯一索引**（发布期自动物化用）。

    只处理「base 指向已冻结资源节点 且 base/table/key 都填了」的 lookup 节点；未冻结或参数
    不全的节点由门禁（`model.lookup_gate_problems`）先拒，这里不重复判错。同一
    （资源版本, 列）只出一个需求，`binding_id` 由三者拼成且满足 `index-<id>.idx` 的文件名
    约束。返回值按 `binding_id` 排序，便于测试与日志稳定。
    """
    frozen = _frozen_resources(nodes)
    demands: dict[str, dict[str, Any]] = {}
    for node in nodes:
        spec = node.get("spec_json") or node.get("spec") or {}
        if not isinstance(spec, Mapping) or _operator_ref(spec) != "lookup":
            continue
        values = spec.get("param_values")
        if not isinstance(values, Mapping):
            continue
        base, table, key = (str(values.get(name) or "").strip() for name in _LOOKUP_PARAMS)
        if not (base and table and key):
            continue
        resource = frozen.get(base)
        if resource is None:
            continue
        resource_id, version_id, node_id = resource
        binding_id = _slug(f"{base}.{table}.{key}")
        demands.setdefault(
            binding_id,
            {
                "resource_id": resource_id,
                "resource_version_id": version_id,
                "node_id": node_id,
                "table": table,
                "binding_id": binding_id,
                "columns": [key],
            },
        )
    return [demands[key] for key in sorted(demands)]
