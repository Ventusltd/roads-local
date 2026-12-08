"""Separate subprocesses measure owner materialisation before verification sort."""
import hashlib,json,resource,sys,time
from pathlib import Path
import duckdb
from indexed_ownership import ORACLE,reduce_owners
mode,root=sys.argv[1],Path(sys.argv[2])
if mode=="setup":
    root.mkdir()
    with duckdb.connect(str(root/"src.duckdb")) as d:
        d.execute("""CREATE TABLE membership AS SELECT (k%2)::UTINYINT crs,
          (k*11-w%31)::INTEGER i,(w%1000-k)::INTEGER j,
          CASE w%3 WHEN 0 THEN 'nodes' WHEN 1 THEN 'ways' ELSE 'relations' END kind,
          (9007199254740993+w//3)::BIGINT id,(k%3=0 AND w%7!=0) geometric
          FROM range(300000) a(w) CROSS JOIN range(4) b(k)""")
else:
    work=root/mode;work.mkdir()
    with duckdb.connect(str(work/"db.duckdb")) as d:
        d.execute("SET threads=1")
        d.execute("SET memory_limit=?",["512MB" if mode=="oracle" else "64MB"])
        d.execute("SET temp_directory=?",[str(work/"spill")])
        d.execute("ATTACH '"+str(root/"src.duckdb").replace("'","''")+"' AS src (READ_ONLY)")
        d.execute("CREATE VIEW membership AS SELECT * FROM src.membership")
        t=time.monotonic()
        stats={}
        if mode=="oracle":d.execute("CREATE TABLE owned AS "+ORACLE)
        else:stats=reduce_owners(d,work/"stage",floor=0)
        stats.update(materialise_seconds=time.monotonic()-t,materialise_peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
        # Identical independent sort, outside the timed materialisation phase.
        d.execute("SET memory_limit='512MB'")
        h=hashlib.sha256();n=owners=0
        c=d.execute("SELECT * FROM owned ORDER BY kind,id,crs,i,j")
        while True:
            b=c.fetchmany(8192)
            if not b:break
            for row in b:
                h.update((json.dumps(row,separators=(",",":"))+"\n").encode());n+=1;owners+=row[-1]
        assert (n,owners)==(1200000,300000)
        stats.update(rows=n,owners=owners,sha256=h.hexdigest(),full_peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
        (work/"receipt.json").write_text(json.dumps(stats,sort_keys=True)+"\n")
        print(json.dumps(stats),flush=True)
