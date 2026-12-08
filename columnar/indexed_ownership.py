"""Bounded disk-indexed owner reduction, preserving inherited global ordering.

SQLite is transient engineering scratch, never a runtime or Git object.
Parquet staging is individually read back and byte bounded. No per-tile
ownership assumption: all memberships of an original typed ID meet here.
"""
import hashlib
import json
import shutil
import sqlite3
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq

SCHEMA=pa.schema([("crs",pa.uint8()),("i",pa.int32()),("j",pa.int32()),
    ("kind",pa.string()),("id",pa.int64()),("geometric",pa.bool_()),("primary_owner",pa.bool_())])
HARD=90000000
TARGET=1000000
ORACLE="""SELECT *,row_number() OVER(PARTITION BY kind,id ORDER BY geometric DESC,crs,i,j)=1 AS primary_owner FROM membership"""
ORDER="kind,id,priority,crs,i,j"

def require(ok,msg):
    if not ok:raise ValueError(msg)

def reduce_owners(db,work,block=8192,floor=5*1024**3):
    work=Path(work)
    require(0<block<=8192,"invalid block")
    work.mkdir()
    def space():require(shutil.disk_usage(work).free>floor,"owner stage disk headroom")
    space()
    expected=db.execute("SELECT count(*) FROM membership").fetchone()[0]
    require(expected>0,"empty membership")
    s=sqlite3.connect(work/"owners.sqlite")
    files=[];counts={"rows":0,"owners":0,"geometric":0}
    try:
        s.executescript("""PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
          PRAGMA temp_store=FILE; PRAGMA cache_size=-8192;
          CREATE TABLE member(kind TEXT NOT NULL CHECK(kind IN ('nodes','ways','relations')),
            id INTEGER NOT NULL CHECK(id>0),priority INTEGER NOT NULL CHECK(priority IN (0,1)),
            crs INTEGER NOT NULL CHECK(crs IN (0,1)),i INTEGER NOT NULL,j INTEGER NOT NULL,
            PRIMARY KEY(kind,id,priority,crs,i,j),UNIQUE(kind,id,crs,i,j)) WITHOUT ROWID;""")
        cur=db.execute("SELECT kind,id,CASE WHEN geometric THEN 0 WHEN NOT geometric THEN 1 ELSE NULL END,crs,i,j FROM membership")
        staged=0
        while True:
            rows=cur.fetchmany(block)
            if not rows:break
            space()
            with s:s.executemany("INSERT INTO member VALUES (?,?,?,?,?,?)",rows)
            staged+=len(rows)
        require(staged==expected,"stage count")
        plan=s.execute("EXPLAIN QUERY PLAN SELECT * FROM member ORDER BY "+ORDER).fetchall()
        require(not any("TEMP B-TREE" in str(x).upper() for x in plan),"unbounded owner sort")
        previous=None;pending=[]
        def flush():
            if not pending:return
            space()
            table=pa.Table.from_arrays([pa.array(c,type=f.type) for c,f in zip(zip(*pending),SCHEMA)],schema=SCHEMA)
            def write(t):
                p=work/f"owned-{len(files):08d}.parquet"
                pq.write_table(t,p,compression="zstd",use_dictionary=False)
                size=p.stat().st_size
                if size>TARGET and t.num_rows>1:
                    p.unlink();mid=t.num_rows//2;write(t.slice(0,mid));write(t.slice(mid));return
                require(0<size<HARD,"owner shard ceiling")
                require(pq.ParquetFile(p).read().equals(t),"owner shard full readback")
                files.append({"path":p.name,"bytes":size,"rows":t.num_rows,
                    "sha256":hashlib.sha256(p.read_bytes()).hexdigest()})
            write(table);pending.clear()
        for kind,ident,priority,crs,i,j in s.execute("SELECT * FROM member ORDER BY "+ORDER):
            key=(kind,ident);owner=key!=previous;previous=key
            pending.append((crs,i,j,kind,ident,priority==0,owner))
            counts["rows"]+=1;counts["owners"]+=owner;counts["geometric"]+=priority==0
            if len(pending)>=block:flush()
        flush()
        require(counts["rows"]==expected and sum(f["rows"] for f in files)==expected,"owner row accounting")
        # No global sort/window required to materialise the final table.
        db.execute("CREATE TABLE owned AS SELECT * FROM read_parquet(?)",[str(work/"owned-*.parquet")])
        require(db.execute("SELECT count(*),count(*) FILTER(WHERE primary_owner),count(*) FILTER(WHERE geometric) FROM owned").fetchone()==(counts["rows"],counts["owners"],counts["geometric"]),"owned readback totals")
        receipt={**counts,"shards":len(files),"largest_shard":max(f["bytes"] for f in files),
            "stage_bytes":(work/"owners.sqlite").stat().st_size,"plan":plan,"files":files}
        (work/"owner-receipt.json").write_text(json.dumps(receipt,sort_keys=True)+"\n")
        return {k:v for k,v in receipt.items() if k!="files"}
    finally:s.close()
