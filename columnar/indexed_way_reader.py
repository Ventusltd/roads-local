"""Disk-indexed complete-way adapter, preserving the original topology kernel."""
import shutil,sqlite3
from memory_lab.lab import STAGED_SQL,batches
def require(ok,msg):
    if not ok:raise ValueError(msg)
def indexed_rows(db,path,ways,refs,stats,budget=40000,block=8192,floor=5*1024**3):
    require(not path.exists() and budget>0 and block>0,"staging path or bounds")
    def space():require(shutil.disk_usage(path.parent).free>floor,"staging disk headroom")
    space()
    s=sqlite3.connect(path)
    try:
        s.executescript("""PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
          PRAGMA temp_store=FILE; PRAGMA cache_size=-8192;
          CREATE TABLE assigned(id INTEGER PRIMARY KEY,lon_e7 INTEGER NOT NULL,lat_e7 INTEGER NOT NULL,
            gb_x_mm INTEGER,gb_y_mm INTEGER,itm_x_mm INTEGER,itm_y_mm INTEGER);
          CREATE TABLE refs(way_id INTEGER NOT NULL,ordinal INTEGER NOT NULL,node_id INTEGER NOT NULL,
            PRIMARY KEY(way_id,ordinal)) WITHOUT ROWID;
          CREATE TABLE masks(way_id INTEGER PRIMARY KEY,mask INTEGER NOT NULL CHECK(mask BETWEEN 0 AND 3),
            refs INTEGER NOT NULL CHECK(refs>=2));""")
        for target,sql,k in [
          ("assigned","SELECT id,lon_e7,lat_e7,gb_x_mm,gb_y_mm,itm_x_mm,itm_y_mm FROM assigned",7),
          ("refs","SELECT way_id,ordinal,node_id FROM src.way_nodes",3),
          ("masks","SELECT way_id,mask,refs FROM way_masks",3)]:
            c=db.execute(sql);n=0
            while True:
                b=c.fetchmany(block)
                if not b:break
                space()
                with s:s.executemany("INSERT INTO "+target+" VALUES ("+",".join("?"*k)+")",b)
                n+=len(b)
            stats[target+"_staged"]=n
        require((stats["masks_staged"],stats["refs_staged"])==(ways,refs),"staging counts")
        require(s.execute("SELECT sum(refs) FROM masks").fetchone()[0]==refs,"mask reference sum")
        require(s.execute("SELECT 1 FROM refs r LEFT JOIN masks m ON r.way_id=m.way_id WHERE m.way_id IS NULL LIMIT 1").fetchone() is None,"orphan way")
        yield from stream_prepared(s,path,ways,refs,stats,budget,block,floor)
    finally:s.close()

def stream_prepared(s,path,ways,refs,stats,budget=40000,block=8192,floor=5*1024**3):
    def space():require(shutil.disk_usage(path.parent).free>floor,"staging disk headroom")
    stats["plan"]=s.execute("EXPLAIN QUERY PLAN "+STAGED_SQL,(0,2**63-1)).fetchall()
    total=seen=groups=0
    for lo,hi,n in batches(s.execute("SELECT way_id,refs FROM masks ORDER BY way_id"),budget):
        space();groups+=1;got=0;last=None;seq=0;expected=0
        for row in s.execute(STAGED_SQL,(lo,hi)):
            way,ordinal,node=row[:3]
            if way!=last:
                if last is not None:require(seq==expected and way>last,"per-way count/order")
                expected=s.execute("SELECT refs FROM masks WHERE way_id=?",(way,)).fetchone()[0]
                last=way;seq=0;seen+=1
            require(ordinal==seq and node>0,"canonical ordinal/node")
            seq+=1;got+=1
            if got%block==0:space()
            yield row
        require(last is not None and seq==expected and got==n,"complete batch accounting")
        total+=got
    require((seen,total)==(ways,refs),"stream accounting")
    stats.update(groups=groups,rows=total,ways=seen,staged_bytes=path.stat().st_size)

def prepared_rows(path,ways,refs,stats,budget=40000,block=8192,floor=5*1024**3):
    require(path.is_file() and budget>0 and block>0,"prepared stage bounds")
    s=sqlite3.connect(path)
    try:
        s.executescript("PRAGMA query_only=ON; PRAGMA temp_store=FILE; PRAGMA cache_size=-8192;")
        require(s.execute("SELECT count(*),sum(refs) FROM masks").fetchone()==(ways,refs),"prepared stage totals")
        yield from stream_prepared(s,path,ways,refs,stats,budget,block,floor)
    finally:s.close()
