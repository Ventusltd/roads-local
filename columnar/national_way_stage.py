"""Disk-indexed national assignment identity and complete way mask preparation."""
import sqlite3
from contextlib import closing
from pathlib import Path
from bounded_cell_stage import stage,space,require,BLOCK

def prepare_way_stage(db,path,counts,*,floor=5*1024**3,block=BLOCK):
    path=Path(path)
    require(0<block<=BLOCK and floor>=0,"way stage bounds")
    space(path,floor)
    with path.open("xb"): pass
    with closing(sqlite3.connect(path)) as s:
        s.executescript("""PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
          PRAGMA temp_store=FILE; PRAGMA cache_size=-8192;
          CREATE TABLE assigned(id INTEGER PRIMARY KEY CHECK(id>0),lon_e7 INTEGER NOT NULL,lat_e7 INTEGER NOT NULL,
            gb_x_mm INTEGER,gb_y_mm INTEGER,itm_x_mm INTEGER,itm_y_mm INTEGER,
            mask INTEGER NOT NULL CHECK(mask BETWEEN 0 AND 3));
          CREATE TABLE source_nodes(id INTEGER PRIMARY KEY CHECK(id>0),lon INTEGER NOT NULL,lat INTEGER NOT NULL);
          CREATE TABLE refs(way_id INTEGER NOT NULL CHECK(way_id>0),ordinal INTEGER NOT NULL CHECK(ordinal>=0),
            node_id INTEGER NOT NULL CHECK(node_id>0),PRIMARY KEY(way_id,ordinal)) WITHOUT ROWID;
          CREATE TABLE way_ids(id INTEGER PRIMARY KEY CHECK(id>0));
          CREATE TABLE masks(way_id INTEGER PRIMARY KEY,mask INTEGER NOT NULL CHECK(mask BETWEEN 0 AND 3),
            refs INTEGER NOT NULL CHECK(refs>=2));""")
        inputs=[
            ("SELECT id,lon_e7,lat_e7,gb_x_mm,gb_y_mm,itm_x_mm,itm_y_mm,crs_mask FROM assigned",
             "INSERT INTO assigned VALUES (?,?,?,?,?,?,?,?)","nodes"),
            ("SELECT id,lon_e7,lat_e7 FROM src.nodes","INSERT INTO source_nodes VALUES (?,?,?)","nodes"),
            ("SELECT way_id,ordinal,node_id FROM src.way_nodes","INSERT INTO refs VALUES (?,?,?)","way_nodes"),
            ("SELECT id FROM src.ways","INSERT INTO way_ids VALUES (?)","ways")]
        for sql,insert,key in inputs:
            require(stage(db,s,sql,insert,path,floor,block)==counts[key],"way stage "+key+" count")
        # Both populations have independently enforced unique IDs and exact counts.
        require(s.execute("""SELECT 1 FROM source_nodes n WHERE NOT EXISTS(
          SELECT 1 FROM assigned a WHERE a.id=n.id AND a.lon_e7=n.lon AND a.lat_e7=n.lat) LIMIT 1""").fetchone() is None,
          "assigned canonical identity mismatch")
        s.execute("DROP TABLE source_nodes");s.commit()
        sql="""SELECT r.way_id,r.ordinal,a.mask FROM refs r
          CROSS JOIN assigned a ON r.node_id=a.id
          CROSS JOIN way_ids w ON w.id=r.way_id ORDER BY r.way_id,r.ordinal"""
        require(not any("TEMP B-TREE" in str(p).upper() for p in s.execute("EXPLAIN QUERY PLAN "+sql)),
                "unbounded way mask sort")
        prev=None;n=0;mask=0;ways=refs=0;pending=[]
        def flush():
            if pending:
                space(path,floor)
                with s: s.executemany("INSERT INTO masks VALUES (?,?,?)",pending)
                pending.clear()
        def finish():
            nonlocal ways
            if prev is not None:
                require(n>=2,"incomplete canonical way")
                pending.append((prev,mask,n));ways+=1
                if len(pending)>=block: flush()
        for way,ordinal,m in s.execute(sql):
            if way!=prev:
                finish();prev=way;n=0;mask=0
            require(ordinal==n,"non-contiguous source ordinal")
            n+=1;mask|=m;refs+=1
            if refs%block==0: space(path,floor)
        finish();flush()
        require((ways,refs)==(counts["ways"],counts["way_nodes"]),"canonical mask/reference totals")
        require(s.execute("SELECT count(*),sum(refs) FROM masks").fetchone()==(ways,refs),"mask staging totals")
    return dict(ways=ways,refs=refs,nodes=counts["nodes"],stage_bytes=path.stat().st_size)
