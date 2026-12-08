"""Disk-indexed, per-cell membership closure; original source payloads retained.
No national SQL recursive union or global membership join/sort. Each cell has
its own disk-backed visited sets. The original SQL path remains a fixture oracle.
"""
import csv
import hashlib
import json
import shutil
import sqlite3
from contextlib import closing
from pathlib import Path

BLOCK=8192
KINDS=("nodes","ways","relations")

def require(ok,msg):
    if not ok: raise ValueError(msg)

def space(path,floor):
    require(shutil.disk_usage(path.parent).free>floor,"cell stage disk headroom")

def scan(db,sql,block=BLOCK):
    cur=db.execute(sql)
    while True:
        rows=cur.fetchmany(block)
        if not rows: return
        yield rows

def stage(db,s,sql,insert,path,floor,block):
    n=0
    for rows in scan(db,sql,block):
        space(path,floor)
        with s: s.executemany(insert,rows)
        n+=len(rows)
    return n

def build_membership(db,path,counts,quarantined,*,floor=5*1024**3,block=BLOCK):
    path=Path(path)
    require(0<block<=BLOCK and floor>=0,"stage bounds")
    space(path,floor)
    with path.open("xb"): pass
    mc=path.with_suffix(".members.csv")
    ec=path.with_suffix(".exclusions.csv")
    with closing(sqlite3.connect(path)) as s:
        s.executescript("""PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
          PRAGMA temp_store=FILE; PRAGMA cache_size=-8192; PRAGMA temp.cache_size=-8192;
          CREATE TABLE canonical(kind TEXT,id INTEGER CHECK(id>0),tags TEXT NOT NULL,
            lon INTEGER,lat INTEGER,PRIMARY KEY(kind,id)) WITHOUT ROWID;
          CREATE TABLE wr(parent INTEGER CHECK(parent>0),ordinal INTEGER CHECK(ordinal>=0),
            member INTEGER NOT NULL CHECK(member>0),PRIMARY KEY(parent,ordinal)) WITHOUT ROWID;
          CREATE TABLE rm(parent INTEGER CHECK(parent>0),ordinal INTEGER CHECK(ordinal>=0),
            kind TEXT NOT NULL CHECK(kind IN ('node','way','relation')),
            member INTEGER NOT NULL CHECK(member>0),role TEXT NOT NULL,
            PRIMARY KEY(parent,ordinal)) WITHOUT ROWID;
          CREATE INDEX rm_reverse ON rm(kind,member,parent);
          CREATE TABLE seed(crs INTEGER CHECK(crs IN (0,1)),i INTEGER,j INTEGER,
            kind TEXT,id INTEGER CHECK(id>0),PRIMARY KEY(crs,i,j,kind,id)) WITHOUT ROWID;
          CREATE TABLE included(kind TEXT,id INTEGER,PRIMARY KEY(kind,id)) WITHOUT ROWID;
          CREATE TABLE cell_receipts(crs INTEGER,i INTEGER,j INTEGER,n INTEGER,sha256 TEXT,
            PRIMARY KEY(crs,i,j)) WITHOUT ROWID;
          CREATE TEMP TABLE rseed(id INTEGER PRIMARY KEY);
          CREATE TEMP TABLE rels(id INTEGER PRIMARY KEY);
          CREATE TEMP TABLE mem(kind TEXT,id INTEGER,geometric INTEGER,
            PRIMARY KEY(kind,id)) WITHOUT ROWID;""")
        for kind in KINDS:
            xy="lon_e7,lat_e7" if kind=="nodes" else "NULL,NULL"
            n=stage(db,s,f"SELECT '{kind}',id,tags,{xy} FROM src.{kind}",
                "INSERT INTO canonical VALUES (?,?,?,?,?)",path,floor,block)
            require(n==counts[kind],"canonical "+kind+" count")
        for sql,insert,key in [
            ("SELECT way_id,ordinal,node_id FROM src.way_nodes","INSERT INTO wr VALUES (?,?,?)","way_nodes"),
            ("SELECT relation_id,ordinal,member_type,member_id,role_json FROM src.relation_members",
                "INSERT INTO rm VALUES (?,?,?,?,?)","relation_members")]:
            require(stage(db,s,sql,insert,path,floor,block)==counts[key],key+" count")
        for kind in ("nodes","ways"):
            table="node_geo" if kind=="nodes" else "way_geo"
            stage(db,s,f"SELECT crs,i,j,'{kind}',id FROM {table}",
                "INSERT INTO seed VALUES (?,?,?,?,?)",path,floor,block)
        # Canonical quarantine never becomes routable via either seed or dependency.
        for key in quarantined:
            kind={"n":"nodes","w":"ways","r":"relations"}[key[0]]
            require(s.execute("SELECT 1 FROM canonical WHERE kind=? AND id=?",
                (kind,int(key[1:]))).fetchone() is None,"quarantined canonical identity")
        cells=members=exclusions=0
        with mc.open("x",newline="") as mf,ec.open("x",newline="") as ef:
            mw,ew=csv.writer(mf),csv.writer(ef)
            for cell in s.execute("SELECT DISTINCT crs,i,j FROM seed ORDER BY crs,i,j"):
                space(path,floor)
                with s:
                    for t in ("rseed","rels","mem"): s.execute("DELETE FROM "+t)
                    for kind,singular in (("nodes","node"),("ways","way")):
                        s.execute("""INSERT OR IGNORE INTO rseed
                          SELECT m.parent FROM seed g CROSS JOIN rm m
                          ON m.kind=? AND m.member=g.id
                          WHERE g.crs=? AND g.i=? AND g.j=? AND g.kind=?""",
                          (singular,*cell,kind))
                    s.execute("""INSERT INTO rels
                       WITH RECURSIVE ancestors(id) AS (
                         SELECT id FROM rseed UNION
                         SELECT m.parent FROM ancestors a CROSS JOIN rm m
                           ON m.kind='relation' AND m.member=a.id),
                       closure(id) AS (
                         SELECT id FROM ancestors UNION
                         SELECT m.member FROM closure a CROSS JOIN rm m
                           ON m.parent=a.id AND m.kind='relation')
                       SELECT id FROM closure""")
                    require(s.execute("SELECT count(*) FROM rels").fetchone()[0]<=counts["relations"],
                        "relation visit bound")
                    s.execute("INSERT INTO mem SELECT kind,id,1 FROM seed WHERE crs=? AND i=? AND j=?",cell)
                    s.execute("""INSERT INTO mem SELECT 'relations',r.id,
                        EXISTS(SELECT 1 FROM rseed z WHERE z.id=r.id) FROM rels r""")
                    s.execute("""INSERT OR IGNORE INTO mem SELECT 'ways',m.member,0
                        FROM rels r CROSS JOIN rm m ON m.parent=r.id AND m.kind='way'""")
                    s.execute("""INSERT OR IGNORE INTO mem SELECT 'nodes',m.member,0
                        FROM rels r CROSS JOIN rm m ON m.parent=r.id AND m.kind='node'""")
                    s.execute("""INSERT OR IGNORE INTO mem SELECT 'nodes',w.member,0
                        FROM mem g CROSS JOIN wr w ON w.parent=g.id WHERE g.kind='ways'""")
                    # Independently reject missing dependencies and extra canonical identities.
                    checks=[
                      """SELECT 1 FROM mem m WHERE NOT EXISTS(SELECT 1 FROM canonical c WHERE c.kind=m.kind AND c.id=m.id) LIMIT 1""",
                      """SELECT 1 FROM mem g CROSS JOIN wr w ON w.parent=g.id WHERE g.kind='ways'
                           AND NOT EXISTS(SELECT 1 FROM mem n WHERE n.kind='nodes' AND n.id=w.member) LIMIT 1""",
                      """SELECT 1 FROM rels r CROSS JOIN rm m ON m.parent=r.id
                           WHERE NOT EXISTS(SELECT 1 FROM mem n WHERE n.kind=m.kind||'s' AND n.id=m.member) LIMIT 1""",
                      """SELECT 1 FROM rseed r WHERE NOT EXISTS(SELECT 1 FROM rels g WHERE g.id=r.id) LIMIT 1"""]
                    for sql in checks:
                        require(s.execute(sql).fetchone() is None,"cell membership closure or canonical identity")
                    s.execute("INSERT OR IGNORE INTO included SELECT kind,id FROM mem")
                    cell_hash=hashlib.sha256();cell_count=0
                    for kind,ident,geo in s.execute("SELECT kind,id,geometric FROM mem ORDER BY kind,id"):
                        mw.writerow((*cell,kind,ident,"true" if geo else "false"))
                        cell_hash.update((json.dumps([kind,ident,bool(geo)],separators=(",",":"))+"\n").encode())
                        cell_count+=1;members+=1
                        if members%block==0: space(path,floor)
                    s.execute("INSERT INTO cell_receipts VALUES (?,?,?,?,?)",(*cell,cell_count,cell_hash.hexdigest()))
                cells+=1
            for kind,ident in s.execute("""SELECT c.kind,c.id FROM canonical c
                WHERE NOT EXISTS(SELECT 1 FROM included i WHERE i.kind=c.kind AND i.id=c.id)
                ORDER BY c.kind,c.id"""):
                ew.writerow((kind,ident,"no_geographical_or_dependency_membership"))
                exclusions+=1
                if exclusions%block==0: space(path,floor)
        require(cells>0 and members>0,"empty cell stage")
        included=s.execute("SELECT count(*) FROM included").fetchone()[0]
        require(included+exclusions==sum(counts[k] for k in KINDS),"canonical inclusion accounting")
    db.execute("CREATE TABLE membership(crs UTINYINT,i INTEGER,j INTEGER,kind VARCHAR,id BIGINT,geometric BOOLEAN)")
    db.execute("""INSERT INTO membership SELECT * FROM read_csv(?,header=false,auto_detect=false,
       columns={'crs':'UTINYINT','i':'INTEGER','j':'INTEGER','kind':'VARCHAR','id':'BIGINT','geometric':'BOOLEAN'})""",[str(mc)])
    db.execute("CREATE TABLE exclusions(kind VARCHAR,id BIGINT,reason VARCHAR)")
    if exclusions:
        db.execute("""INSERT INTO exclusions SELECT * FROM read_csv(?,header=false,auto_detect=false,
          columns={'kind':'VARCHAR','id':'BIGINT','reason':'VARCHAR'})""",[str(ec)])
    db.execute("CREATE VIEW tile_members AS SELECT crs,i,j,kind,id FROM membership")
    require(db.execute("SELECT count(*) FROM membership").fetchone()[0]==members,"membership transfer")
    require(db.execute("SELECT count(*) FROM exclusions").fetchone()[0]==exclusions,"exclusion transfer")
    mc.unlink();ec.unlink()
    return dict(cells=cells,memberships=members,included=included,exclusions=exclusions,
                stage_bytes=path.stat().st_size)
