"""执行面服务（契约 §9.5）。

- `execution`：执行列表 / 详情 / 停止 / 重试 / 补数 / 重算 / bus / layout；
- `chunks`：step 下的块清单与单块内容；
- `logs`：执行日志分页。

handler 层只做 HTTP 适配，状态判定与全部 SQL 都在本包内。
"""
