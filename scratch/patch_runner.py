# -*- coding: utf-8 -*-
"""给 runner.py 打 D1 数据总线补丁（幂等：已打过的段落会被跳过）。"""
from pathlib import Path

P = Path("dfc/runtime/step/runner.py")
s = P.read_text(encoding="utf-8")


def sub(old, new, *, count=1):
    global s
    assert s.count(old) == count, (s.count(old), old[:80])
    s = s.replace(old, new, count)


# ---- 1) 打开冻结上游：配了总线就从总线消费 ----
sub(
    '    async def _open_frozen_inputs(self) -> "_FrozenInputs":\n',
    '    async def _open_frozen_inputs(self) -> "_FrozenInputs | _BusInputs":\n',
)
sub(
    """        spool = bool(getattr(self.db, "is_remote_store", False))
        return _FrozenInputs(self.db, self.plan, spool=spool)
""",
    """        if self.bus is not None:
            # D1（`文档与实现差异.md:2102`）：生产执行面的块传输只有数据总线一条路。
            # 账本里仍然留着 `state=prepared/published` 的发布事实，但它不再是块本身。
            return await self._open_bus_inputs()
        spool = bool(getattr(self.db, "is_remote_store", False))
        return _FrozenInputs(self.db, self.plan, spool=spool)

    async def _open_bus_inputs(self) -> "_BusInputs":
        \"\"\"从上游 step 的数据边消费（JetStream durable / LocalBus 同协议）。\"\"\"
        bus = self.bus
        assert bus is not None
        execution_id = self.plan.execution_id
        upstream = str((self.plan.upstream or {}).get("step_id") or "")
        if not upstream:
            # 纯 sink step（没有上游数据边）：读取器立刻 EOF，与 `_FrozenInputs` 同语义。
            return _BusInputs.empty(bus, execution_id=execution_id, step_id=self.plan.step_id)
        return _BusInputs(
            bus,
            execution_id=execution_id,
            upstream_step_id=upstream,
            step_id=self.plan.step_id,
        )
""",
)

# ---- 2) 发送链：PREPARED → PubAck → PG 确认 → checkpoint ----
sub(
    """        payload = None if chunk.is_eof else (chunk.payload or payload_blob(chunk.rows))
        await store.record_source_chunk(
            self.db,
            plan_id=source.plan_id,
            partition_id=chunk.partition_id,
            kind=chunk.kind,
            seq_id=int(chunk.ordinal or 0),
""",
    """        payload = None if chunk.is_eof else (chunk.payload or payload_blob(chunk.rows))
        prepared: dict[str, Any] = dict(
            plan_id=source.plan_id,
            partition_id=chunk.partition_id,
            kind=chunk.kind,
            seq_id=int(chunk.ordinal or 0),
""",
)
sub(
    """            eof_sequence=0 if chunk.is_eof else None,
            payload=payload,
            state=store.STAGE_PUBLISHED,
        )
""",
    """            eof_sequence=0 if chunk.is_eof else None,
            payload=payload,
        )
        if self.bus is None:
            # 单机开发/测试（`DFC_BUS` 未显式设置）：保持 D1 之前的直连账本语义。
            await store.record_source_chunk(
                self.db, state=store.STAGE_PUBLISHED, **prepared
            )
            return
        # 生产/显式接总线的链路，顺序与崩溃恢复点：
        # ① PREPARED 先持久落库 —— 崩在这之后是「已准备、未确认发布」，可安全重发；
        # ② 真正 publish 并拿到实际 PubAck 序号 —— 崩在 ①③ 之间会重投**同一 msg_id**
        #    （`message_id` 由业务键派生），JetStream 去重幂等；
        # ③ PG 发布确认（PREPARED→PUBLISHED + broker_sequence）—— 崩在这与 ④ 之间时，
        #    重试从「已确认前缀」之后继续，不会把已发布块当未发布再发一遍；
        # ④ 连续 checkpoint —— 只有前缀连续才推进，乱序确认不算进度。
        await store.record_source_chunk(self.db, state=store.STAGE_PREPARED, **prepared)
        seq = await self._publish_source_block(chunk, str(prepared["chunk_id"]), payload)
        confirmed = await store.confirm_source_chunk(
            self.db,
            plan_id=source.plan_id,
            partition_id=chunk.partition_id,
            chunk_id=str(prepared["chunk_id"]),
            broker_sequence=seq,
        )
        if not confirmed:
            raise TransportError(
                "bus_gap",
                f"总线已确认块 {prepared['chunk_id']}（seq={seq}），但账本里没有对应的 "
                f"PREPARED 行可翻成 PUBLISHED；发布事实与账本不一致，不能当作已发布",
                detail={"chunk_id": prepared["chunk_id"], "broker_sequence": seq},
            )
        self.published_seq = max(self.published_seq, int(seq))
        await store.source_publish_checkpoint(self.db, plan_id=source.plan_id)

    async def _publish_source_block(
        self, chunk: Chunk, chunk_id: str, payload: bytes | None
    ) -> int:
        \"\"\"把块发到本次 step 的输出边，返回**实际 PubAck** 序号。

        PubAck 丢失（`nats_publish_failed`，`detail["outcome"]=="unknown"`）时**不在这里
        重放**：消息可能已经进了 stream，再发一次就是对同一块的二义性写。这里原样上抛，
        由 `run()` 把结果记成 `unknown`（`failure_boundary` 既有语义：结果未知就报未知），
        重试从「已确认前缀」之后继续，用同一 msg_id 幂等去重。
        \"\"\"
        bus = self.bus
        assert bus is not None
        blob = payload if payload is not None else b""
        headers: dict[str, Any] = {
            HDR_KIND: chunk.kind,
            HDR_CHUNK_ID: chunk_id,
            HDR_STEP_ID: self.plan.step_id,
            HDR_PARTITION: chunk.partition_id,
            HDR_ENCODING: chunk.encoding_version,
            HDR_SHA256: chunk.payload_sha256 or payload_sha256(blob),
            HDR_BYTES: int(chunk.bytes),
            HDR_ROWS: int(chunk.row_count),
        }
        if chunk.ordinal is not None:
            headers[HDR_ORDINAL] = int(chunk.ordinal)
        subject = subject_for(self.plan.execution_id, self.plan.step_id, OUTPUT_EDGE)
        return int(await bus.publish(subject, blob, headers=headers))
""",
)

# ---- 3) run(): require_bus 硬闸 + TransportError 分支 + 读取器收尾 ----
sub(
    """        last_offset: dict[str, Any] | None = None
        try:
""",
    """        last_offset: dict[str, Any] | None = None
        try:
            if self.plan.require_bus and self.bus is None:
                # 生产角色：拿不到 Bus 就必须失败，绝不退回「落库即已发布」。
                raise TransportError("bus_not_configured", REQUIRE_BUS_ERROR)
""",
)
_lines = s.split("\n")
_probe = '            reason = f"{type(exc).__name__}: {exc}"'
assert _lines.count(_probe) == 1, _lines.count(_probe)
_anchor = _lines.index(_probe) - 1  # 通用 `except Exception as exc:` 那一行
assert _lines[_anchor].startswith("        except Exception as exc:"), _lines[_anchor][:40]
_lines[_anchor:_anchor] = """        except TransportError as exc:
            # 总线侧的失败不是 connector 故障：按它自己的 kind 记账，结果未知就报 unknown
            # （`接口契约.md:1279`：拿不到实际 PubAck 不得推进发布账）。
            kind: str = exc.kind
            if isinstance(exc.detail, dict) and exc.detail.get("outcome") == "unknown":
                kind = "unknown"
            await self._log_failure(kind, exc.message)
            return self._result(
                STEP_FAILED,
                started,
                blocks_in,
                blocks_out,
                rows_total,
                bytes_out,
                last_offset,
                fail_kind=kind,
                fail_reason=exc.message,
            )
""".split("\n")
s = "\n".join(_lines)

sub(
    """            if self.inputs is not None:
                self.inputs.close()
                self.inputs = None
""",
    """            if self.inputs is not None:
                self.inputs.close()
                self.inputs = None
            if self._frozen is not None:
                closer = getattr(self._frozen, "close", None)
                if closer is not None:
                    await closer()
""",
)

P.write_text(s, encoding="utf-8", newline="")
print("patched", P)
