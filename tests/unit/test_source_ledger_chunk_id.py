"""源侧冻结块号必须跨计划唯一（`dfc_source_chunk.chunk_id` 是全局唯一键）。"""

from dfc.runtime.step.runner import ledger_chunk_id


def test_same_plan_replay_is_stable() -> None:
    # 同一计划的同一块重放必须得到同一块号，否则 ON CONFLICT 不再幂等
    assert ledger_chunk_id("sp_a", "__single__-000000") == ledger_chunk_id("sp_a", "__single__-000000")


def test_different_plans_do_not_collide() -> None:
    # 两个计划各自的第 0 块在 connector 侧都叫 __single__-000000，入库号必须不同
    assert ledger_chunk_id("sp_a", "__single__-000000") != ledger_chunk_id("sp_b", "__single__-000000")


def test_eof_ids_also_unique_per_plan() -> None:
    assert ledger_chunk_id("sp_a", "__single__-eof") != ledger_chunk_id("sp_b", "__single__-eof")


def test_id_keeps_logical_chunk_recoverable() -> None:
    # 逻辑块号仍能从入库号里认出来（排障、对账时按块追溯）
    assert ledger_chunk_id("sp_a", "__single__-000042").endswith("__single__-000042")


def test_id_is_filesystem_safe_for_spool() -> None:
    # 冻结块字节要落 spool 文件：块号里不能出现 Windows 非法字符
    chunk_id = ledger_chunk_id("sp_a", "__single__-000000")
    assert not set(chunk_id) & set('<>:"/\\|?*')
