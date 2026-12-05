"""用户体系与鉴权（架构设计 §9）。

对外只有 `service` 与 `bootstrap` 是「入口」，其余模块是内部实现：
handler 只能调 `service`，**不允许**直接摸 `dfc_session` / `dfc_user` 的 SQL。
"""
