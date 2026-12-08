"""Indexed source payload export in logical cell/type/numeric-ID order."""
import json
import hashlib
import sqlite3
from contextlib import closing
from pathlib import Path
import pyarrow as pa
from bounded_cell_stage import stage,require,space,BLOCK

SCHEMA=pa.schema([("crs",pa.uint8()),("tile_i",pa.int32()),("tile_j",pa.int32()),
    ("record_type",pa.string()),("osm_id",pa.string()),("source_ordinal",pa.int64()),
    ("record_json",pa.string()),("geometric",pa.bool_()),("primary_owner",pa.bool_())])
MAX_RECORD=32*1024**2
MAX_BATCH=16*1024**2

def ordered_refs(s,table,ident):
    # Ordered reference list for one complete entity, never a national aggregate.
    sql=("SELECT ordinal,member FROM wr WHERE parent=? ORDER BY ordinal" if table=="wr"
         else "SELECT ordinal,kind,member,role FROM rm WHERE parent=? ORDER BY ordinal")
    out=[];size=0
    for n,row in enumerate(s.execute(sql,(ident,))):
        require(row[0]==n,"canonical reference ordinal")
        value=str(row[1]) if table=="wr" else dict(type=row[1],ref=str(row[2]),role=json.loads(row[3]))
        size+=len(json.dumps(value,ensure_ascii=False).encode("utf-8"))+1
        require(size<MAX_RECORD,"complete entity exceeds memory bound")
        out.append(value)
    if table=="wr": require(len(out)>=2,"incomplete way")
    return out

def records(db,path,*,floor=5*1024**3,block=BLOCK):
    path=Path(path)
    require(0<block<=BLOCK and path.is_file(),"export stage bounds")
    with closing(sqlite3.connect(path)) as s:
        s.executescript("""PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
          PRAGMA temp_store=FILE; PRAGMA cache_size=-8192;
          CREATE TABLE owned_cell(crs INTEGER,i INTEGER,j INTEGER,kind TEXT,id INTEGER,
            geometric INTEGER NOT NULL,owner INTEGER NOT NULL,
            PRIMARY KEY(crs,i,j,kind,id)) WITHOUT ROWID;""")
        n=stage(db,s,"SELECT crs,i,j,kind,id,geometric,primary_owner FROM owned",
                "INSERT INTO owned_cell VALUES (?,?,?,?,?,?,?)",path,floor,block)
        require(n==db.execute("SELECT count(*) FROM owned").fetchone()[0],"owned staging count")
        prev=None;ordinal=0;pending=[];size=0;seen=0
        cell=None;cell_count=0;cell_hash=hashlib.sha256();checked_cells=0
        def check_cell():
            nonlocal checked_cells
            if cell is not None:
                expected=s.execute("SELECT n,sha256 FROM cell_receipts WHERE crs=? AND i=? AND j=?",cell).fetchone()
                require(expected==(cell_count,cell_hash.hexdigest()),"membership transfer identity mismatch")
                checked_cells+=1
        sql="SELECT * FROM owned_cell ORDER BY crs,i,j,kind,id"
        require(not any("TEMP B-TREE" in str(row).upper() for row in s.execute("EXPLAIN QUERY PLAN "+sql)),
                "global export sort")
        for crs,i,j,kind,ident,geo,owner in s.execute(sql):
            current=(crs,i,j)
            if current!=cell:
                check_cell();cell=current;cell_count=0;cell_hash=hashlib.sha256()
            cell_hash.update((json.dumps([kind,ident,bool(geo)],separators=(",",":"))+"\n").encode())
            cell_count+=1
            key=(*current,kind)
            if key!=prev: prev=key;ordinal=0
            canonical=s.execute("SELECT tags,lon,lat FROM canonical WHERE kind=? AND id=?",(kind,ident)).fetchone()
            require(canonical is not None,"missing canonical export record")
            tags,lon,lat=canonical
            payload={"id":str(ident),"tags":json.loads(tags)}
            if kind=="nodes": payload.update(lat=lat/10000000.0,lon=lon/10000000.0)
            elif kind=="ways": payload["nodes"]=ordered_refs(s,"wr",ident)
            elif kind=="relations": payload["members"]=ordered_refs(s,"rm",ident)
            else: raise ValueError("unknown record type")
            encoded=json.dumps(payload,separators=(",",":"),ensure_ascii=False,allow_nan=False)
            length=len(encoded.encode("utf-8"))
            require(length<MAX_RECORD,"record exceeds bounded export")
            if pending and (len(pending)>=block or size+length>MAX_BATCH):
                space(path,floor)
                yield pa.RecordBatch.from_pylist(pending,schema=SCHEMA)
                pending=[];size=0
            pending.append(dict(crs=crs,tile_i=i,tile_j=j,record_type=kind,osm_id=str(ident),
                source_ordinal=ordinal,record_json=encoded,geometric=bool(geo),primary_owner=bool(owner)))
            ordinal+=1;size+=length;seen+=1
        if pending:
            space(path,floor)
            yield pa.RecordBatch.from_pylist(pending,schema=SCHEMA)
        check_cell()
        require(checked_cells==s.execute("SELECT count(*) FROM cell_receipts").fetchone()[0],"membership cell transfer count")
        require(seen==n,"bounded export identity count")
