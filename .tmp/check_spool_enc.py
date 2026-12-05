import json,glob,os
base=r"data/service-logs/dfc"
for d in sorted(os.listdir(base)):
    md=os.path.join(base,d,"meta.json")
    if not os.path.isfile(md): continue
    m=json.load(open(md,encoding="utf-8"))
    if m.get("scope")=="node" and "report" in m.get("source_id",""):
        segs=sorted(glob.glob(os.path.join(base,d,"*.jsonl")))[-1:]
        for s in segs:
            for line in open(s,encoding="utf-8"):
                e=json.loads(line)["entries"][-1]
                print(m["source_id"], e.get("ts"), repr(e.get("msg"))[:160])
