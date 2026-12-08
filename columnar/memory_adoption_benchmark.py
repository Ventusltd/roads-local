import json,sys,time,resource,hashlib
from pathlib import Path
from memory_lab.lab import setup,connect,SELECT,ORDER,fetch
from indexed_way_reader import indexed_rows
mode,root=sys.argv[1],Path(sys.argv[2])
if mode=="setup":
    root.mkdir();setup(root,1000000,400000)
else:
    work=root/mode;work.mkdir();t=time.monotonic();stats={}
    with connect(root,work,"512MB" if mode=="oracle" else "64MB") as d:
        n=d.execute("SELECT count(*) FROM src.way_nodes").fetchone()[0]
        rows=fetch(d.execute(SELECT+ORDER)) if mode=="oracle" else indexed_rows(d,work/"idx.sqlite",400000,n,stats,floor=0)
        h=hashlib.sha256();count=0
        for row in rows:
            h.update((json.dumps(row,separators=(",",":"))+"\n").encode());count+=1
        assert count==n
    stats.update(rows=count,sha256=h.hexdigest(),seconds=time.monotonic()-t,peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
    (work/"receipt.json").write_text(json.dumps(stats,indent=2)+"\n")
    print(json.dumps(stats),flush=True)
