import sys
sys.path.insert(0, ".")
from dfc.runtime.connectors.base import decode_payload
import psycopg
with psycopg.connect("postgresql://postgres:111111@127.0.0.1:15432/dfc") as conn:
    rows = conn.execute("""
        SELECT c.chunk_id, c.encoding_version, c.payload
          FROM dfc_source_chunk c JOIN dfc_source_plan p ON p.plan_id=c.plan_id
         WHERE p.execution_id=%s AND c.kind='DATA' ORDER BY c.ordinal
    """, (sys.argv[1],)).fetchall()
for chunk_id, ver, payload in rows:
    print(chunk_id, ver, decode_payload(payload, ver))
