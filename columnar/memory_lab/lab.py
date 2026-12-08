"""Synthetic-only comparison of the Part Two way_index SQL.
No acquisition, no national input, no change to inherited topology code.
"""
import argparse, hashlib, json, resource, sqlite3, tempfile, threading, time
from pathlib import Path
import duckdb

SELECT = """SELECT w.way_id,w.ordinal,w.node_id,a.lon_e7,a.lat_e7,
a.gb_x_mm,a.gb_y_mm,a.itm_x_mm,a.itm_y_mm,m.mask
FROM src.way_nodes w JOIN assigned a ON w.node_id=a.id
JOIN way_masks m ON m.way_id=w.way_id"""
ORDER = " ORDER BY w.way_id,w.ordinal"

def setup(root, nodes, ways):
    src=root/"source.duckdb"
    with duckdb.connect(str(src)) as d:
        d.execute("SET threads=1")
        d.execute("""CREATE TABLE way_nodes AS
            SELECT (9007199254740993+w)::BIGINT way_id,o::BIGINT ordinal,
            CASE WHEN o=1 THEN 1 ELSE ((w*17+o*37)%?)+1 END::BIGINT node_id
            FROM range(?) t(w), LATERAL range(CASE WHEN w=0 THEN 10001 ELSE 6 END) s(o)""",[nodes,ways])
        d.execute("CREATE TABLE ways AS SELECT DISTINCT way_id AS id FROM way_nodes")
    with duckdb.connect(str(root/"assigned.duckdb")) as d:
        d.execute("""CREATE TABLE assigned AS SELECT i::BIGINT id,
          (i%100000)::INTEGER lon_e7,515000000::INTEGER lat_e7,
          ((i%1000)*2048000)::BIGINT gb_x_mm,((i%1000)*2048000)::BIGINT gb_y_mm,
          CASE WHEN i%7=0 THEN i*100 ELSE NULL END::BIGINT itm_x_mm,
          CASE WHEN i%7=0 THEN i*200 ELSE NULL END::BIGINT itm_y_mm,
          (CASE WHEN i%13=0 THEN 0 WHEN i%7=0 THEN 3 ELSE 1 END)::UTINYINT crs_mask
          FROM range(1,?+1) t(i)""",[nodes])
        d.execute("ATTACH ? AS src (READ_ONLY)",[str(src)]) if False else d.execute("ATTACH '"+str(src).replace("'","''")+"' AS src (READ_ONLY)")
        d.execute("""CREATE TABLE way_masks AS SELECT w.way_id,bit_or(a.crs_mask) mask,count(*) refs
           FROM src.way_nodes w JOIN assigned a ON w.node_id=a.id GROUP BY w.way_id""")

def connect(root, work, mem):
    d=duckdb.connect(str(work/"lab.duckdb"))
    d.execute("SET threads=1")
    d.execute("SET memory_limit=?",[mem])
    d.execute("SET preserve_insertion_order=false")
    d.execute("SET temp_directory=?",[str(work/"spill")])
    d.execute("SET max_temp_directory_size='2GB'")
    for name,file in (("src","source.duckdb"),("a","assigned.duckdb")):
        d.execute("ATTACH '"+str(root/file).replace("'","''")+"' AS "+name+" (READ_ONLY)")
    d.execute("CREATE VIEW assigned AS SELECT * FROM a.assigned")
    d.execute("CREATE VIEW way_masks AS SELECT * FROM a.way_masks")
    return d

def batches(mask_rows, budget):
    """One group per complete-way range; an oversize way stands alone."""
    first=last=None; count=0
    for way,n in mask_rows:
        if n<2 or (last is not None and way<=last):
            raise ValueError("invalid way sequence/count")
        if first is not None and count+n>budget:
            yield first,last,count
            first=None; count=0
        if first is None: first=way
        last=way; count+=n
    if first is not None: yield first,last,count

def fetch(cur):
    while True:
        b=cur.fetchmany(8192)
        if not b: return
        yield from b

def staged(d, path):
    """One scan each of compact source columns; disk B-tree, no national sort."""
    s=sqlite3.connect(path)
    s.executescript("""PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
      PRAGMA temp_store=FILE; PRAGMA cache_size=-8192;
      CREATE TABLE assigned(id INTEGER PRIMARY KEY,lon_e7 INTEGER,lat_e7 INTEGER,
        gb_x_mm INTEGER,gb_y_mm INTEGER,itm_x_mm INTEGER,itm_y_mm INTEGER);
      CREATE TABLE refs(way_id INTEGER,ordinal INTEGER,node_id INTEGER,
        PRIMARY KEY(way_id,ordinal)) WITHOUT ROWID;
      CREATE TABLE masks(way_id INTEGER PRIMARY KEY,mask INTEGER,refs INTEGER);""")
    for target,sql,marks in [
        ("assigned","SELECT id,lon_e7,lat_e7,gb_x_mm,gb_y_mm,itm_x_mm,itm_y_mm FROM assigned",7),
        ("refs","SELECT way_id,ordinal,node_id FROM src.way_nodes",3),
        ("masks","SELECT way_id,mask,refs FROM way_masks",3)]:
        c=d.execute(sql)
        while True:
            block=c.fetchmany(8192)
            if not block: break
            s.executemany("INSERT INTO "+target+" VALUES ("+",".join("?"*marks)+")",block)
        s.commit()
    return s

STAGED_SQL = """SELECT w.way_id,w.ordinal,w.node_id,a.lon_e7,a.lat_e7,
a.gb_x_mm,a.gb_y_mm,a.itm_x_mm,a.itm_y_mm,m.mask FROM refs w
CROSS JOIN assigned a ON w.node_id=a.id CROSS JOIN masks m ON m.way_id=w.way_id
WHERE w.way_id BETWEEN ? AND ? ORDER BY w.way_id,w.ordinal"""

def rows(d, method, budget, work, stats):
    stats["expected_refs"],stats["expected_ways"]=d.execute("SELECT count(*),count(DISTINCT way_id) FROM src.way_nodes").fetchone()
    # Independent canonical mask counts, fail closed on missing joins/ways.
    if d.execute("SELECT sum(refs),count(*) FROM way_masks").fetchone()!=(stats["expected_refs"],stats["expected_ways"]):
        raise ValueError("mask/canonical accounting")
    if method=="whole":
        stats["plan"]=d.execute("EXPLAIN "+SELECT+ORDER).fetchone()[1]
        yield from fetch(d.execute(SELECT+ORDER))
        return
    # The group descriptors are small in synthetic experiments; national
    # integration should stream these into a disk manifest, not list them.
    groups=list(batches(fetch(d.execute("SELECT way_id,refs FROM way_masks ORDER BY way_id")),budget))
    stats["groups"]=len(groups)
    stats["max_group_refs"]=max(g[2] for g in groups)
    if method=="bounded":
        stats["plan"]=d.execute("EXPLAIN "+SELECT+" WHERE w.way_id BETWEEN ? AND ?"+ORDER,groups[0][:2]).fetchone()[1]
        for lo,hi,n in groups:
            got=0
            for row in fetch(d.execute(SELECT+" WHERE w.way_id BETWEEN ? AND ?"+ORDER,[lo,hi])):
                got+=1;yield row
            if got!=n:raise ValueError("bounded group reference loss")
    elif method=="staged":
        start=time.monotonic()
        s=staged(d,work/"lookup.sqlite")
        stats["staging_seconds"]=round(time.monotonic()-start,6)
        stats["plan"]=s.execute("EXPLAIN QUERY PLAN "+STAGED_SQL,groups[0][:2]).fetchall()
        try:
            for lo,hi,n in groups:
                got=0
                for row in s.execute(STAGED_SQL,(lo,hi)):
                    got+=1;yield row
                if got!=n:raise ValueError("staged group reference loss")
        finally:s.close()
    else:raise ValueError(method)

def reconcile(stream, stats):
    h=hashlib.sha256(); last=None; seq=0; count=ways=0; mask=None
    for row in stream:
        way,ordinal,node=row[:3]
        if way!=last:
            if last is not None and (way<=last or seq<2):raise ValueError("way order/length")
            ways+=1;seq=0;last=way;mask=row[9]
        if ordinal!=seq or node<=0 or row[9]!=mask:raise ValueError("ordinal/node/mask mismatch")
        h.update((json.dumps(row,separators=(",",":"))+"\n").encode())
        seq+=1;count+=1
    if seq<2 or (count,ways)!=(stats["expected_refs"],stats["expected_ways"]):
        raise ValueError("canonical reconciliation failed")
    stats.update(rows=count,ways=ways,sha256=h.hexdigest())

def run(root, work, method, mem, budget):
    work.mkdir()
    stats={"method":method,"memory_limit":mem,"budget_refs":budget,"status":"FAIL"}
    peak=[0,0];stop=threading.Event()
    def sample():
        while True:
            total=spill=0
            for p in work.rglob("*"):
                try:
                    if p.is_file():
                        n=p.stat().st_size;total+=n
                        if "spill" in p.parts:spill+=n
                except FileNotFoundError:pass
            peak[0]=max(peak[0],total);peak[1]=max(peak[1],spill)
            if stop.wait(.02):return
    thread=threading.Thread(target=sample,daemon=True);thread.start()
    t=time.monotonic()
    try:
        with connect(root,work,mem) as d:
            reconcile(rows(d,method,budget,work,stats),stats)
        stats["status"]="PASS"
    except Exception as e:stats["error"]=str(e)
    finally:
        stop.set();thread.join()
        stats.update(seconds=round(time.monotonic()-t,6),peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                     sampled_work_bytes=peak[0],sampled_spill_bytes=peak[1])
        (work/"receipt.json").write_text(json.dumps(stats,indent=2,sort_keys=True)+"\n")
        print(json.dumps({k:v for k,v in stats.items() if k!="plan"},sort_keys=True),flush=True)
    return stats

if __name__=="__main__":
    p=argparse.ArgumentParser()
    sub=p.add_subparsers(dest="cmd",required=True)
    a=sub.add_parser("setup");a.add_argument("root",type=Path);a.add_argument("--nodes",type=int,default=250000);a.add_argument("--ways",type=int,default=50000)
    a=sub.add_parser("run");a.add_argument("root",type=Path);a.add_argument("work",type=Path);a.add_argument("method",choices=["whole","bounded","staged"]);a.add_argument("--memory",default="48MB");a.add_argument("--budget",type=int,default=40000)
    a=p.parse_args()
    if a.cmd=="setup":a.root.mkdir();setup(a.root,a.nodes,a.ways)
    else:run(a.root,a.work,a.method,a.memory,a.budget)
