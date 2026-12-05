import sys, pathlib

path = pathlib.Path(r"C:\Users\black\Desktop\WorkerSpace\DFC\dfc\runtime\step\runner.py")
raw = path.read_bytes().decode("utf-8")
crlf = "\r\n" in raw
lines = raw.split("\r\n") if crlf else raw.split("\n")

# 1-based 809..816 = 旧 docstring（含三引号）
start, end = 808, 816
assert lines[start].lstrip().startswith('"""'), ascii(lines[start])
assert lines[end - 1].strip() == '"""', ascii(lines[end - 1])
assert "_record_source_block" in lines[start - 1], ascii(lines[start - 1])

new = '''        """把提取阶段读到的块写进源块账本，同时把它真正发到数据总线（D1）。

        `数据源块切分设计.md:23` 要求「plan 先写定；每次动态封块再写定准确 range、
        固定 ordinal、载荷摘要，之后才能首次发布」。接入总线后这条链是：

        ① 块以 `PREPARED` 持久落库——崩在这里是「已准备、未确认发布」，可安全重发；
        ② `publish` 拿到**实际 PubAck** 序号——崩在 ①② 之间会重投**同一 msg_id**
           （`message_id` 由业务键派生，不是 uuid4），由 JetStream 去重合并；
        ③ PG 发布确认（`PREPARED → PUBLISHED` 并记下 `broker_sequence`）——崩在 ②③
           之间时从「已确认前缀」之后继续，不会把已发布块再发一遍；
        ④ 连续 checkpoint——只有前缀连续才推进，乱序确认不算进度。

        `DFC_BUS` 未显式设置的单机开发/测试没有总线（`self.bus is None`），保持 D1 之前的
        直连账本语义：落库即视为已发布（`state=PUBLISHED`）。生产角色由 `require_bus`
        兜住，拿不到总线就失败，绝不走这条捷径。
        """'''.split("\n")

lines[start:end] = new
out = "\r\n".join(lines) if crlf else "\n".join(lines)
path.write_bytes(out.encode("utf-8"))
print("ok crlf=%s lines=%d" % (crlf, out.count("\n") + 1))
