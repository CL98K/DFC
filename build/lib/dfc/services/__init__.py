"""服务层：全部业务规则与事务边界。

依赖方向：`web/cli → services → store/common`。服务层不感知 HTTP 细节，
只抛出 `dfc.common.errors.ApiError`（携带已登记的 `err`）。
"""
