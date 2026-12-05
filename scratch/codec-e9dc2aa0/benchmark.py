"""Isolated, uncompressed row-interface codec benchmark; no DFC services used."""
from __future__ import annotations

import argparse
import gc
import io
import importlib.metadata
import json
import math
import os
import pickle
import platform
import statistics
import struct
import subprocess
import sys
import threading
import time
from pathlib import Path

from fastavro import parse_schema, schemaless_reader, schemaless_writer

import msgpack
import psutil
import pyarrow as pa
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

MISSING = object()


def dataset(case, n):
    if case == "narrow":
        fields = [("id", "int", False), ("value", "float", False), ("active", "bool", False)]
        rows = [{"id": i, "value": i * 0.125, "active": bool(i % 2)} for i in range(n)]
    elif case == "wide":
        fields = [(f"c{j}", "int" if j % 2 == 0 else "string", False) for j in range(64)]
        rows = [{k: i * 73 + j if t == "int" else f"row-{i}-col-{j}-text" for j, (k, t, _) in enumerate(fields)} for i in range(n)]
    else:
        fields = [("id", "int", False), ("value", "float", False), ("active", "bool", False),
                  ("name", "string", False), ("decimal", "string", False),
                  ("date", "string", False), ("datetime", "string", False), ("optional", "string", True)]
        rows = []
        for i in range(n):
            row = {"id": (2**63 - 1 if i % 7 == 0 else -i), "value": i * 0.125,
                   "active": bool(i % 2), "name": f"\u6570\u636e-{i:08d}",
                   "decimal": f"{i}.120000", "date": "2026-12-05",
                   "datetime": "2026-12-05T00:00:00.123456Z", "optional": None if i % 3 else ""}
            if i % 5 == 0:
                del row["optional"]
            if i % 11 == 0:
                row["value"] = None
            row["name"] = chr(0x6570) + chr(0x636E) + f"-{i:08d}"
            rows.append(row)
    return fields, rows


def proto_classes(fields):
    fd = descriptor_pb2.FileDescriptorProto(name="bench.proto", package="bench", syntax="proto2")
    def field(message, name, num, kind, repeated=False, type_name=None, packed=False):
        f = message.field.add(name=name, number=num, type=kind,
                              label=3 if repeated else 1)
        if type_name:
            f.type_name = type_name
        if packed:
            f.options.packed = True
    row = fd.message_type.add(name="Row")
    for j, (name, kind, _) in enumerate(fields, 1):
        field(row, name, j, {"int": 18, "float": 1, "bool": 8, "string": 9}[kind])
    field(row, "null_fields", len(fields) + 1, 13, True, packed=True)
    batch = fd.message_type.add(name="Batch")
    field(batch, "rows", 1, 11, True, ".bench.Row")
    col = fd.message_type.add(name="Column")
    for name, num, kind in [("integers", 1, 18), ("floats", 2, 1), ("booleans", 3, 8), ("strings", 4, 9)]:
        field(col, name, num, kind, True, packed=kind != 9)
    field(col, "present", 5, 12)
    field(col, "valid", 6, 12)
    cb = fd.message_type.add(name="Columns")
    field(cb, "columns", 1, 11, True, ".bench.Column")
    field(cb, "row_count", 2, 13)
    pool = descriptor_pool.DescriptorPool()
    pool.Add(fd)
    return tuple(message_factory.GetMessageClass(pool.FindMessageTypeByName("bench." + name))
                 for name in ("Batch", "Columns"))


def codecs(name, fields):
    keys = [f[0] for f in fields]
    if name == "pickle5":
        return lambda rows: pickle.dumps(rows, protocol=5), pickle.loads
    if name == "json-python":
        return lambda rows: json.dumps(rows, ensure_ascii=False, separators=(",", ":"), allow_nan=True).encode(), json.loads
    if name == "msgpack-map":
        return lambda rows: msgpack.packb(rows, use_bin_type=True), lambda b: msgpack.unpackb(b, raw=False, strict_map_key=True)
    if name == "msgpack-array":
        marker = msgpack.ExtType(1, b"")
        def encode(rows):
            return msgpack.packb([[r.get(k, marker) for k in keys] for r in rows], use_bin_type=True)
        def decode(blob):
            values = msgpack.unpackb(blob, raw=False, ext_hook=lambda code, b: MISSING if code == 1 and b == b"" else msgpack.ExtType(code, b))
            return [{k: v for k, v in zip(keys, row) if v is not MISSING} for row in values]
        return encode, decode
    if name == "arrow":
        types = {"int": pa.int64(), "float": pa.float64(), "bool": pa.bool_(), "string": pa.string()}
        schema = pa.schema([pa.field(k, types[t]) for k, t, _ in fields] +
                           [pa.field("__present_" + k, pa.bool_()) for k, _, missing in fields if missing])
        def encode(rows):
            arrays = [pa.array([r.get(k) for r in rows], type=types[t], from_pandas=False) for k, t, _ in fields]
            arrays += [pa.array([k in r for r in rows], type=pa.bool_()) for k, _, missing in fields if missing]
            batch = pa.RecordBatch.from_arrays(arrays, schema=schema)
            sink = pa.BufferOutputStream()
            with pa.ipc.new_stream(sink, schema) as writer:
                writer.write_batch(batch)
            return sink.getvalue().to_pybytes()
        def decode(blob):
            rows = pa.ipc.open_stream(pa.BufferReader(blob)).read_all().to_pylist()
            for k, _, missing in fields:
                if missing:
                    for r in rows:
                        if not r.pop("__present_" + k):
                            r.pop(k)
            return rows
        return encode, decode
    if name == "avro":
        types = {"int": "long", "float": "double", "bool": "boolean", "string": "string"}
        optional = [k for k, _, missing in fields if missing]
        schema = parse_schema({"type": "array", "items": {"type": "record", "name": "Row", "fields":
            [{"name": k, "type": ["null", types[t]]} for k, t, _ in fields] +
            [{"name": "__present_" + k, "type": "boolean"} for k in optional]}})
        def encode(rows):
            values = rows
            if optional:
                values = [dict(r, **{"__present_" + k: k in r for k in optional}) for r in rows]
                for r in values:
                    for k in optional:
                        r.setdefault(k, None)
            sink = io.BytesIO()
            schemaless_writer(sink, schema, values)
            return sink.getvalue()
        def decode(blob):
            rows = schemaless_reader(io.BytesIO(blob), schema)
            for r in rows:
                for k in optional:
                    if not r.pop("__present_" + k):
                        r.pop(k)
            return rows
        return encode, decode
    Batch, Columns = proto_classes(fields)
    if name == "protobuf-row":
        def encode(rows):
            batch = Batch()
            for r in rows:
                target = batch.rows.add()
                for j, k in enumerate(keys):
                    if k not in r:
                        continue
                    if r[k] is None:
                        target.null_fields.append(j)
                    else:
                        setattr(target, k, r[k])
            return batch.SerializeToString(deterministic=True)
        def decode(blob):
            batch = Batch.FromString(blob)
            result = []
            for r in batch.rows:
                nulls = set(r.null_fields)
                result.append({k: None if j in nulls else getattr(r, k) for j, k in enumerate(keys)
                               if j in nulls or r.HasField(k)})
            return result
        return encode, decode
    if name == "protobuf-column":
        attributes = {"int": "integers", "float": "floats", "bool": "booleans", "string": "strings"}
        def encode(rows):
            batch = Columns(row_count=len(rows))
            for k, kind, _ in fields:
                column = batch.columns.add()
                present = bytearray((len(rows) + 7) // 8)
                valid = bytearray(len(present))
                values = []
                for i, r in enumerate(rows):
                    if k in r:
                        present[i // 8] |= 1 << (i % 8)
                        if r[k] is not None:
                            valid[i // 8] |= 1 << (i % 8)
                            values.append(r[k])
                getattr(column, attributes[kind]).extend(values)
                column.present = bytes(present)
                column.valid = bytes(valid)
            return batch.SerializeToString(deterministic=True)
        def decode(blob):
            batch = Columns.FromString(blob)
            rows = [{} for _ in range(batch.row_count)]
            for (k, kind, _), col in zip(fields, batch.columns):
                values = iter(getattr(col, attributes[kind]))
                for i, r in enumerate(rows):
                    if col.present[i // 8] & (1 << (i % 8)):
                        r[k] = next(values) if col.valid[i // 8] & (1 << (i % 8)) else None
            return rows
        return encode, decode
    raise ValueError(name)


def equal(a, b):
    if type(a) is not type(b):
        return False
    if isinstance(a, dict):
        return list(a) == list(b) and all(equal(a[k], b[k]) for k in a)
    if isinstance(a, list):
        return len(a) == len(b) and all(equal(x, y) for x, y in zip(a, b))
    if isinstance(a, float):
        return (math.isnan(a) and math.isnan(b)) or struct.pack("!d", a) == struct.pack("!d", b)
    return a == b


def worker(args):
    fields, rows = dataset(args.case, args.rows)
    encode, decode = codecs(args.codec, fields)
    probe = rows[:16]
    if args.case == "mixed":
        probe = [dict(r) for r in probe]
        for i, v in enumerate([float("nan"), float("inf"), -float("inf"), -0.0, 0.0]):
            probe[i]["value"] = v
        probe[0]["id"] = -(2**63)
        probe[1]["id"] = 2**63 - 1
    assert equal(probe, decode(encode(probe))), "semantic probe failed"
    blob = encode(rows)
    assert equal(rows, decode(blob)), "full roundtrip failed"
    del probe
    gc.collect()
    process = psutil.Process()
    baseline = process.memory_info().rss
    peaks = [baseline]
    done = threading.Event()
    def sample():
        while not done.wait(0.001):
            peaks.append(process.memory_info().rss)
    sampler = threading.Thread(target=sample, daemon=True)
    sampler.start()
    timings = {"encode": [], "decode_rows": [], "roundtrip": []}
    try:
        for iteration in range(5):
            gc.collect()
            t = time.perf_counter_ns()
            encoded = encode(rows)
            t1 = time.perf_counter_ns()
            restored = decode(encoded)
            t2 = time.perf_counter_ns()
            timings["encode"].append((t1 - t) / 1e6)
            timings["decode_rows"].append((t2 - t1) / 1e6)
            timings["roundtrip"].append((t2 - t) / 1e6)
            assert len(restored) == len(rows)
            del encoded, restored
    finally:
        peaks.append(process.memory_info().rss)
        done.set()
        sampler.join()
    result = {"case": args.case, "codec": args.codec, "rows": len(rows), "columns": len(fields),
              "bytes": len(blob), "within_8_mib": len(blob) <= 8 * 1024 * 1024,
              "semantic_roundtrip": True, "rss_baseline_mib": round(baseline / 2**20, 2),
              "rss_sampled_peak_mib": round(max(peaks) / 2**20, 2),
              "rss_sampled_delta_mib": round((max(peaks) - baseline) / 2**20, 2),
              "timings_ms": timings,
              "median_ms": {k: round(statistics.median(v), 3) for k, v in timings.items()}}
    print(json.dumps(result))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--worker", action="store_true")
    parser.add_argument("--case")
    parser.add_argument("--codec")
    parser.add_argument("--rows", type=int, default=10000)
    parser.add_argument("--output", default=str(Path(__file__).with_name("results.json")))
    args = parser.parse_args()
    if args.worker:
        worker(args)
        return
    names = ["pickle5", "json-python", "msgpack-map", "msgpack-array", "arrow", "protobuf-row", "protobuf-column", "avro"]
    results = []
    for case in ["narrow", "mixed", "wide"]:
        for name in names:
            run = subprocess.run([sys.executable, str(Path(__file__).resolve()), "--worker", "--case", case,
                                  "--codec", name, "--rows", str(args.rows)], capture_output=True, text=True, check=True)
            result = json.loads(run.stdout)
            results.append(result)
            print(case, name, result["bytes"], result["median_ms"], flush=True)
    report = {"python": sys.version, "platform": platform.platform(), "logical_cpus": os.cpu_count(),
              "packages": {p: importlib.metadata.version(p) for p in ["pyarrow", "msgpack", "protobuf", "fastavro", "psutil"]},
              "notes": ["uncompressed; single process per codec/case; warmup then five rounds; no network, hashing, IO or operator execution",
                        "same canonical Python row input and row output; frozen schema setup excluded; Arrow byte-copy included",
                        "JSON uses Python nonstandard NaN/Infinity for semantic probe, not a strict interoperable JSON candidate",
                        "MessagePack arrays and Protobuf columns require external frozen schema; Arrow includes schema",
                        "RSS sampled at 1ms, baseline after warmup; not a precise allocation or simultaneous-pipeline bound"],
              "results": results}
    Path(args.output).write_text(json.dumps(report, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
