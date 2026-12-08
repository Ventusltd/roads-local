"""Part 2: polygon-based CRS assignment and disk-backed topology generation.
Uses the Part 1 candidate projections, not a second national node projection.
Boundary policy: full ONS BFE country polygons, closed boundaries, no nearest
country inference. Outside nodes remain canonical dependencies or exclusions.
"""
import argparse
import csv
import hashlib
import json
import math
import resource
import shutil
import time
import threading
import zipfile
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pyproj
import shapely
from shapely.geometry import shape, Point, LineString
from shapely.ops import unary_union

from national_node_index import (DB_SHA, DB_SIZE, COUNTS, LEDGER, PINS, BATCH,
    prepare, digest, require, extract, identity)
from physical_partition import PITCH_MM, cell_axis
from bounded_way_index import cover

NODE_ZIP=(860502121,"57775cbf8d64afca846da794c8263e872b5e71d5c1aa0623cf31ae96a0168703")
BOUNDARY_ITEM="2d18d8d4d0b341dfbddebd39d66dbe79"
CODES=("E92000001","S92000003","W92000004","N92000002")
CRS=("EPSG:27700","EPSG:2157")
QUARANTINED={"r2928437","w125804032","w180399801","w316670040"}
FLOOR=5*1024**3

def load_boundaries(path):
    data=json.loads(path.read_text())
    require(data.get("type")=="FeatureCollection","not GeoJSON")
    geoms={}
    for f in data["features"]:
        props=f["properties"]
        keys=[v for k,v in props.items() if k.upper()=="CTRY24CD"]
        require(len(keys)==1 and keys[0] in CODES and keys[0] not in geoms,"country code/duplicate")
        g=shape(f["geometry"])
        require(g.geom_type in ("Polygon","MultiPolygon") and g.is_valid and not g.is_empty,
                "invalid country geometry "+keys[0])
        require(-12<g.bounds[0]<g.bounds[2]<4 and 48<g.bounds[1]<g.bounds[3]<62,"not WGS84 UK")
        shapely.prepare(g)
        geoms[keys[0]]=g
    require(set(geoms)==set(CODES),"missing country")
    controls=[("E92000001",-0.1276,51.5072),("S92000003",-3.1883,55.9533),
              ("W92000004",-3.1791,51.4816),("N92000002",-5.9301,54.5973)]
    for code,x,y in controls:
        require(geoms[code].covers(Point(x,y)),"country control failed "+code)
        require(not any(g.covers(Point(x,y)) for c,g in geoms.items() if c!=code),"control overlap")
    require(not any(g.covers(Point(-6.2603,53.3498)) for g in geoms.values()),"Dublin outside UK control")
    return geoms

def masks(lon,lat,geoms):
    result=np.zeros(len(lon),dtype=np.uint8)
    for k,c in enumerate(CODES):
        g=geoms[c];w,s,e,n=g.bounds
        cand=(lon>=w)&(lon<=e)&(lat>=s)&(lat<=n)
        if cand.any():
            idx=np.flatnonzero(cand)
            result[idx[shapely.intersects_xy(g,lon[idx],lat[idx])]]|=1<<k
    return result

def jurisdiction_mask(country):
    return ((country&7)!=0).astype(np.uint8)|(((country&8)!=0).astype(np.uint8)<<1)

def assignment(batch,geoms):
    lon=batch.column("lon_e7").to_numpy()/1e7
    lat=batch.column("lat_e7").to_numpy()/1e7
    country=masks(lon,lat,geoms)
    mask=jurisdiction_mask(country)
    # Every selected country's projection must exist in inherited index.
    for k,p in enumerate(("gb","itm")):
        available=np.asarray(batch.column(p+"_x_mm").is_valid().to_numpy(zero_copy_only=False))
        require(not np.any(((mask&(1<<k))!=0)&~available),"selected CRS missing candidate")
    return batch.append_column("country_mask",pa.array(country)).append_column("crs_mask",pa.array(mask))

def restore_index(zip_path,out):
    require(zip_path.stat().st_size==NODE_ZIP[0] and digest(zip_path)==NODE_ZIP[1],"Part1 ZIP pin")
    out.mkdir()
    with zipfile.ZipFile(zip_path) as z:
        names={}
        for info in z.infolist():
            if not info.is_dir():
                name=Path(info.filename).name
                require(name not in names,"duplicate archive basename")
                names[name]=info
        require("receipt.json" in names,"missing P1 receipt")
        require(names["receipt.json"].file_size<2*1024*1024,"oversized receipt")
        r=json.loads(z.read(names["receipt.json"]))
        require(r["status"]=="NATIONAL_NODE_CANDIDATES_READBACK_VERIFIED" and
                r["verified_nodes"]==COUNTS["nodes"] and r["canonical_sha256"]==DB_SHA,"P1 receipt")
        require(len(r["files"])==382,"P1 file count")
        for f in r["files"]:
            name=f["path"]
            require(name.startswith("nodes-") and name.endswith(".parquet") and Path(name).name==name,"bad node filename")
            info=names[name];require(info.file_size==f["bytes"]<90000000,"P1 member size")
            with z.open(info) as a,(out/name).open("xb") as b:
                shutil.copyfileobj(a,b,1024*1024)
            require(digest(out/name)==f["sha256"],"P1 member SHA")
        require(sum(f["rows"] for f in r["files"])==COUNTS["nodes"],"P1 counts")
        return r

def assign_all(source,receipt,geoms,out):
    out.mkdir()
    counts=np.zeros(16,dtype=np.int64); candidates=np.zeros((5,4),dtype=np.int64)
    n=0
    for f in receipt["files"]:
        p=source/f["path"];q=out/f["path"]
        require(shutil.disk_usage(out).free>FLOOR,"assignment disk headroom")
        writer=None
        try:
            for batch in pq.ParquetFile(p).iter_batches(batch_size=BATCH):
                a=assignment(batch,geoms)
                if writer is None: writer=pq.ParquetWriter(q,a.schema,compression="zstd",use_dictionary=False)
                writer.write_batch(a,row_group_size=BATCH)
                cm=a.column("country_mask").to_numpy(); m=a.column("crs_mask").to_numpy()
                counts+=np.bincount(cm,minlength=16)
                np.add.at(candidates,(a.column("status").to_numpy(),m),1)
                n+=a.num_rows
        finally:
            if writer: writer.close()
        require(pq.ParquetFile(q).metadata.num_rows==f["rows"],"assignment readback")
    require(n==receipt["verified_nodes"],"assignment count")
    return {"nodes":n,"country_mask_counts":counts.tolist(),"candidate_status_by_selected_crs":candidates.tolist()}

def configure(db,work):
    db.execute("SET memory_limit='2GB'")
    db.execute("SET threads=2")
    db.execute("SET preserve_insertion_order=false")
    db.execute("SET temp_directory=?",[str(work/"spill")])
    db.execute("SET max_temp_directory_size='30GB'")

def init_db(db,canonical,assigned,way_stage=None):
    db.execute("ATTACH '"+str(canonical).replace("'","''")+"' AS src (READ_ONLY)")
    db.read_parquet(str(assigned/"nodes-*.parquet")).create_view("assigned")
    if way_stage is not None:
        from national_way_stage import prepare_way_stage
        stats=prepare_way_stage(db,way_stage,COUNTS,floor=FLOOR)
    else:
        stats=None
        # source ID and coordinates independently reconcile; original tags stay in canonical DB.
        require(db.execute("SELECT count(*) FROM assigned").fetchone()[0]==COUNTS["nodes"],"assigned count")
        for sql in [
          "SELECT count(*) FROM (SELECT id FROM assigned GROUP BY id HAVING count(*)!=1)",
          "SELECT count(*) FROM src.nodes n ANTI JOIN assigned a ON n.id=a.id AND n.lon_e7=a.lon_e7 AND n.lat_e7=a.lat_e7",
          "SELECT count(*) FROM assigned a ANTI JOIN src.nodes n ON n.id=a.id AND n.lon_e7=a.lon_e7 AND n.lat_e7=a.lat_e7"]:
            require(db.execute(sql).fetchone()[0]==0,"node identity mismatch")
        db.execute("""CREATE TABLE way_masks AS SELECT w.way_id,bit_or(a.crs_mask) AS mask,
          count(*) AS refs FROM src.way_nodes w JOIN assigned a ON w.node_id=a.id GROUP BY w.way_id""")
        require(db.execute("SELECT count(*),sum(refs) FROM way_masks").fetchone()==(COUNTS["ways"],COUNTS["way_nodes"]),"way accounting")
        require(db.execute("SELECT count(*) FROM src.ways w ANTI JOIN way_masks m ON w.id=m.way_id").fetchone()[0]==0,"missing ways")
    db.execute("""CREATE TABLE node_geo AS
      SELECT 0::UTINYINT AS crs,gb_i::INTEGER AS i,gb_j::INTEGER AS j,id, true AS owner FROM assigned WHERE (crs_mask&1)!=0
      UNION ALL SELECT 1::UTINYINT,itm_i,itm_j,id,(crs_mask&1)=0 FROM assigned WHERE (crs_mask&2)!=0""")
    # Closed seam incidence, preserving exactly one canonical ownership location.
    for k,p in enumerate(("gb","itm")):
        db.execute(f"""INSERT INTO node_geo SELECT {k}::UTINYINT,{p}_i-dx,{p}_j-dy,id,false
          FROM assigned CROSS JOIN range(2) a(dx) CROSS JOIN range(2) b(dy)
          WHERE (crs_mask&{1<<k})!=0 AND dx+dy>0
          AND (dx=0 OR {p}_x_mm%{PITCH_MM}=0)
          AND (dy=0 OR {p}_y_mm%{PITCH_MM}=0)""")
    print("node geographical incidence ready",flush=True)
    return stats

def stream_way_cells(rows,emit,geoms):
    """Original ordered segments, complete ways. Outside-only segments get
    polygon intersection tests; out-of-country geometry in anchored ways is
    retained as dependencies, not coverage certification."""
    from itertools import groupby
    pyproj.network.set_network_enabled(False)
    tx=[pyproj.Transformer.from_crs("EPSG:4326",c,always_xy=True) for c in CRS]
    gb=unary_union([geoms[c] for c in CODES[:3]])
    areas=[gb,geoms[CODES[3]]]
    for a in areas: shapely.prepare(a)
    stats={"ways":0,"references":0,"segments":0,"outside_only_ways":0,"cross_crs_ways":0,
           "outside_only_intersecting_ways":0,"unseeded_ways":0,"way_cell_rows":0}
    def point(r,k):
        x,y=r[5+2*k:7+2*k]
        if x is not None and y is not None: return (x,y)
        x,y=tx[k].transform(r[3]/1e7,r[4]/1e7,errcheck=True)
        require(math.isfinite(x) and math.isfinite(y),"projection failure")
        return (math.floor(x*1000+0.5),math.floor(y*1000+0.5))
    for way,group in groupby(rows,key=lambda r:r[0]):
        prev=None; cells=set(); n=0; mask=None
        for r in group:
            require(r[1]==n and r[2]>0,"non-contiguous way reference")
            if mask is None: mask=r[9]
            require(mask==r[9],"inconsistent way mask")
            if prev is not None:
                # All segments of an anchored way are conservatively indexed
                # in its namespace(s), retaining border-crossing dependencies.
                selected=mask
                if not selected:
                    a=(prev[3]/1e7,prev[4]/1e7);b=(r[3]/1e7,r[4]/1e7)
                    line=LineString([a,b]) if a!=b else Point(a)
                    for k,g in enumerate(areas):
                        if g.intersects(line): selected|=1<<k
                for k in range(2):
                    if selected&(1<<k):
                        cells.update((k,i,j) for i,j in cover(point(prev,k),point(r,k)))
                require(len(cells)<=20000,"way cell budget exceeded")
                stats["segments"]+=1
            prev=r;n+=1
        require(n>=2,"canonical way with fewer than two refs")
        stats["ways"]+=1;stats["references"]+=n
        if mask==3:stats["cross_crs_ways"]+=1
        if not mask:
            stats["outside_only_ways"]+=1
            if cells:stats["outside_only_intersecting_ways"]+=1
        if not cells:stats["unseeded_ways"]+=1
        for k,i,j in sorted(cells):
            emit((k,i,j,way))
        stats["way_cell_rows"]+=len(cells)
        if stats["ways"]%1000000==0:print("ways",stats["ways"],"refs",stats["references"],flush=True)
    return stats

def way_index(db,work,geoms,prepared=None):
    raw=work/"way_geo.csv"
    with raw.open("w",newline="") as f:
        emit=csv.writer(f).writerow
        from indexed_way_reader import indexed_rows,prepared_rows
        staging={}
        rows=(indexed_rows(db,work/"way-lookup.sqlite",COUNTS["ways"],COUNTS["way_nodes"],staging,floor=FLOOR)
              if prepared is None else prepared_rows(prepared,COUNTS["ways"],COUNTS["way_nodes"],staging,floor=FLOOR))
        stats=stream_way_cells(rows,emit,geoms)
        stats["indexed_processing"]=staging
    require((stats["ways"],stats["references"])==(COUNTS["ways"],COUNTS["way_nodes"]),"way/ref count")
    db.execute("""CREATE TABLE way_geo AS SELECT * FROM read_csv(?,header=false,
      columns={'crs':'UTINYINT','i':'INTEGER','j':'INTEGER','id':'BIGINT'},auto_detect=false,strict_mode=true)""",[str(raw)])
    raw.unlink()
    require(db.execute("SELECT count(*) FROM way_geo").fetchone()[0]==stats["way_cell_rows"],"way cell count")
    return stats

def relation_closure(db,owner_work=None,owner_floor=FLOOR):
    # A relation is seeded by every geographical member. Ancestors then all
    # descendants are closed using recursive UNION DISTINCT (cycle safe).
    db.execute("""CREATE TABLE rel_seed AS
      SELECT DISTINCT g.crs,g.i,g.j,r.relation_id AS id FROM src.relation_members r
      JOIN way_geo g ON r.member_type='way' AND r.member_id=g.id
      UNION SELECT DISTINCT g.crs,g.i,g.j,r.relation_id FROM src.relation_members r
      JOIN node_geo g ON r.member_type='node' AND r.member_id=g.id""")
    db.execute("""CREATE TABLE rel_geo AS WITH RECURSIVE
      ancestors(crs,i,j,id) AS (
        SELECT * FROM rel_seed UNION
        SELECT a.crs,a.i,a.j,m.relation_id FROM ancestors a JOIN src.relation_members m
          ON m.member_type='relation' AND m.member_id=a.id),
      closure(crs,i,j,id) AS (
        SELECT * FROM ancestors UNION
        SELECT a.crs,a.i,a.j,m.member_id FROM closure a JOIN src.relation_members m
          ON m.member_type='relation' AND m.relation_id=a.id)
      SELECT * FROM closure""")
    db.execute("""CREATE TABLE all_ways AS SELECT * FROM way_geo UNION
      SELECT g.crs,g.i,g.j,m.member_id FROM rel_geo g JOIN src.relation_members m
      ON m.relation_id=g.id AND m.member_type='way'""")
    db.execute("""CREATE TABLE all_nodes AS SELECT crs,i,j,id FROM node_geo UNION
      SELECT g.crs,g.i,g.j,w.node_id FROM all_ways g JOIN src.way_nodes w ON w.way_id=g.id
      UNION SELECT g.crs,g.i,g.j,m.member_id FROM rel_geo g JOIN src.relation_members m
      ON m.relation_id=g.id AND m.member_type='node'""")
    db.execute("""CREATE TABLE tile_members AS
      SELECT crs,i,j,'nodes' AS kind,id FROM all_nodes UNION ALL
      SELECT crs,i,j,'ways',id FROM all_ways UNION ALL SELECT crs,i,j,'relations',id FROM rel_geo""")
    # Verify complete ordered way/node and typed relation dependency membership.
    for sql in [
      """SELECT count(*) FROM (SELECT g.crs,g.i,g.j,w.node_id id FROM all_ways g JOIN src.way_nodes w ON w.way_id=g.id)
           q ANTI JOIN all_nodes n USING(crs,i,j,id)""",
      *[f"""SELECT count(*) FROM (SELECT g.crs,g.i,g.j,m.member_id id FROM rel_geo g JOIN src.relation_members m
           ON m.relation_id=g.id WHERE m.member_type='{kind}') q ANTI JOIN {table} n USING(crs,i,j,id)"""
           for kind,table in (("node","all_nodes"),("way","all_ways"),("relation","rel_geo"))],
      "SELECT count(*) FROM (SELECT crs,i,j,kind,id FROM tile_members GROUP BY ALL HAVING count(*)>1)",
      "SELECT count(*) FROM tile_members WHERE (kind='ways' AND id IN (125804032,180399801,316670040)) OR (kind='relations' AND id=2928437)"]:
        require(db.execute(sql).fetchone()[0]==0,"topology closure/identity failure")
    db.execute("""CREATE TABLE exclusions AS
      SELECT 'nodes' AS kind,n.id,'no_geographical_or_dependency_membership' AS reason FROM src.nodes n ANTI JOIN all_nodes a ON n.id=a.id
      UNION ALL SELECT 'ways',w.id,'no_geographical_or_dependency_membership' FROM src.ways w ANTI JOIN all_ways a ON w.id=a.id
      UNION ALL SELECT 'relations',r.id,'no_geographical_or_dependency_membership' FROM src.relations r ANTI JOIN rel_geo a ON r.id=a.id""")
    # One owner per canonical included record; prefer actual geometric seed, then dependency.
    db.execute("""CREATE TABLE geometry_seeds AS
       SELECT crs,i,j,'nodes' AS kind,id FROM node_geo
       UNION ALL SELECT crs,i,j,'ways',id FROM way_geo
       UNION ALL SELECT crs,i,j,'relations',id FROM rel_seed""")
    db.execute("""CREATE TABLE membership AS SELECT m.*,g.id IS NOT NULL AS geometric
       FROM tile_members m LEFT JOIN geometry_seeds g USING(crs,i,j,kind,id)""")
    return finish_ownership(db,owner_work,owner_floor)

def finish_ownership(db,owner_work=None,owner_floor=FLOOR):
    if owner_work is None:
        db.execute("""CREATE TABLE owned AS SELECT *,row_number() OVER(PARTITION BY kind,id ORDER BY geometric DESC,crs,i,j)=1 AS primary_owner FROM membership""")
    else:
        from indexed_ownership import reduce_owners
        reduced=reduce_owners(db,owner_work,floor=owner_floor)
        from bounded_owner_audit import audit_owned
        audit=audit_owned(db,owner_work/"independent-audit.sqlite",floor=owner_floor)
        require((audit["rows"],audit["owners"])==(reduced["rows"],reduced["owners"]),"ownership audit accounting")
        (owner_work/"independent-audit.json").write_text(json.dumps(audit,sort_keys=True)+"\n")
        print(json.dumps({"indexed_ownership":reduced,"independent_ownership_audit":audit}),flush=True)
    counts={}
    for kind in ("nodes","ways","relations"):
        n,owners,geo=db.execute("SELECT count(*),count(*) FILTER(WHERE primary_owner),count(*) FILTER(WHERE geometric) FROM owned WHERE kind=?",[kind]).fetchone()
        excluded=db.execute("SELECT count(*) FROM exclusions WHERE kind=?",[kind]).fetchone()[0]
        require(owners+excluded==COUNTS[kind],"canonical accounting "+kind)
        counts[kind]={"rows":n,"owners":owners,"duplicates":n-owners,"geometric_memberships":geo,"excluded":excluded}
    refs=db.execute("SELECT count(*) FROM src.way_nodes").fetchone()[0]
    members=db.execute("SELECT count(*) FROM src.relation_members").fetchone()[0]
    require(refs==COUNTS["way_nodes"] and members==COUNTS["relation_members"],"canonical reference accounting")
    counts["nested_relation_members"]=db.execute("SELECT count(*) FROM src.relation_members WHERE member_type='relation'").fetchone()[0]
    return counts

def quarantine_impact(db,archive,out):
    # Pin original OPL evidence from the recovery receipt included in the
    # already verified evidence ZIP. No missing geometry is invented.
    import re
    extract(archive/"national-evidence.zip","recovery-receipt.json",out/"recovery-receipt.json",1024**2)
    extract(archive/"national-evidence.zip","quarantined-original-objects.txt",
            out/"quarantined-original-objects.txt",16*1024**2)
    recovery=json.loads((out/"recovery-receipt.json").read_text())
    expected=recovery["quarantine"]["original_objects"]["sha256"]
    require(digest(out/"quarantined-original-objects.txt")==expected,"original quarantine evidence SHA")
    refs=[]
    for line in (out/"quarantined-original-objects.txt").read_text().splitlines():
        fields=line.split()
        if not fields:continue
        parent=fields[0]
        require(parent in QUARANTINED,"unexpected quarantine object")
        for field in fields[1:]:
            if (parent.startswith("w") and field.startswith("N")) or (parent.startswith("r") and field.startswith("M")):
                for item in field[1:].split(","):
                    m=re.match(r"^([nwr])([1-9][0-9]*)(?:@.*)?$",item)
                    require(m is not None,"unparseable quarantine member")
                    kind={"n":"nodes","w":"ways","r":"relations"}[m[1]]
                    refs.append((parent,kind,int(m[2])))
    require(bool(refs),"missing quarantine member evidence")
    db.execute("CREATE TABLE quarantine_refs(parent VARCHAR,kind VARCHAR,id BIGINT)")
    db.executemany("INSERT INTO quarantine_refs VALUES (?,?,?)",refs)
    # Known surviving member footprints, including all dependency copies.
    # Removed-way segment interiors and absent-way geometry are not asserted.
    db.execute("""CREATE TABLE quarantine_cells AS SELECT DISTINCT q.parent,m.crs,m.i,m.j
       FROM quarantine_refs q JOIN tile_members m USING(kind,id)""")
    db.sql("SELECT * FROM quarantine_cells ORDER BY parent,crs,i,j").write_parquet(
       str(out/"quarantine-known-cells.parquet"),compression="zstd")
    unknown=db.execute("""SELECT count(*) FROM quarantine_refs q ANTI JOIN tile_members m USING(kind,id)""").fetchone()[0]
    return {"known_cells":db.execute("SELECT count(*) FROM (SELECT DISTINCT crs,i,j FROM quarantine_cells)").fetchone()[0],
        "unmapped_member_occurrences":unknown,"original_evidence_sha256":expected,
        "known_cells_sha256":digest(out/"quarantine-known-cells.parquet"),
        "missing_original_geometry":True,"all_other_cells_not_certified_complete":True}

def run(archive,boundary,work,*,stage,producer_commit,checkpoint=None,trusted_sha=None):
    from national_assignment_stage import contract_for, classify_and_seal, recover
    require(stage in ("classify","resume"),"explicit stage required")
    require((stage=="classify" and checkpoint is None and trusted_sha is None)
        or (stage=="resume" and checkpoint is not None and trusted_sha is not None),
        "resume requires external checkpoint and trusted SHA")
    work.mkdir(exist_ok=False);out=work/"result";out.mkdir()
    start=time.monotonic()
    stop=threading.Event()
    initial_free=shutil.disk_usage(work).free
    free_samples=[initial_free]
    spill_peak=[0]
    def measure():
        while not stop.wait(2):
            free_samples.append(shutil.disk_usage(work).free)
            try:
                spill_peak[0]=max(spill_peak[0],sum(p.stat().st_size for p in (work/"spill").glob("**/*") if p.is_file()))
            except OSError:pass  # spill files can disappear between listing and stat
    monitor=threading.Thread(target=measure,daemon=True);monitor.start()
    r={"status":"BLOCKED","canonical_sha256":DB_SHA,"node_index_sha256":NODE_ZIP[1],
       "boundary_item":BOUNDARY_ITEM,"boundary_sha256":digest(boundary),"boundary_bytes":boundary.stat().st_size,
       "coverage_verified":False,"navigation_allowed":False,"runtime_ready":False,
       "quarantine_scope":"known surviving member footprints marked; missing original geometry keeps national coverage unverified",
       "initial_free_bytes":initial_free,"stage_seconds":{},"last_verified_stage":None}
    try:
        require(r["initial_free_bytes"]>=30*1024**3,"insufficient national disk headroom")
        geoms=load_boundaries(boundary)
        boundary_receipt=boundary.with_name("boundary-receipt.json")
        b=json.loads(boundary_receipt.read_text())
        require(b["status"]=="BOUNDARY_SOURCE_VERIFIED" and b["normalized"]=={"bytes":boundary.stat().st_size,"sha256":digest(boundary)},"boundary artifact identity")
        require(digest(boundary)=="c12009ef177bf62f340bb8710ca3efb70a6181c4a53af8907ac210ec0d2a7060","independent boundary pin")
        shutil.copyfile(boundary_receipt,out/"boundary-receipt.json")
        t=time.monotonic()
        if stage=="resume":
            source=prepare(archive,work,out)
        receipt=restore_index(archive/"part1.zip",work/"part1")
        r["stage_seconds"]["restore_inputs"]=round(time.monotonic()-t,3)
        t=time.monotonic()
        contract=contract_for(producer_commit,DB_SHA,NODE_ZIP[1],digest(boundary),receipt["verified_nodes"])
        if stage=="classify":
            assigned=work/"assigned"
            r["assignment"]=classify_and_seal(work/"part1",receipt,geoms,assigned,contract)
            r["stage_seconds"]["assignment"]=round(time.monotonic()-t,3)
            r["last_verified_stage"]="polygon_assignment_sealed"
            r["status"]="ASSIGNMENT_SEALED_AWAITING_INDEPENDENT_READBACK"
            return r
        assigned=checkpoint
        r["assignment"]=recover(work/"part1",receipt,geoms,assigned,contract,trusted_sha)
        r["stage_seconds"]["assignment_readback"]=round(time.monotonic()-t,3)
        r["last_verified_stage"]="polygon_assignment_readback_verified"
        print(json.dumps(r["assignment"]),flush=True)
        with duckdb.connect(str(work/"topology.duckdb")) as db:
            configure(db,work)
            t=time.monotonic()
            way_stage=work/"way-lookup.sqlite"
            r["way_mask_stage"]=init_db(db,source,assigned,way_stage=way_stage)
            r["stage_seconds"]["init_db"]=round(time.monotonic()-t,3)
            t=time.monotonic()
            r["way_index"]=way_index(db,work,geoms,prepared=way_stage)
            db.execute("CHECKPOINT")
            # Sealed assignment persists externally; this lookup is transient.
            way_stage.unlink()
            r["stage_seconds"]["way_index"]=round(time.monotonic()-t,3)
            r["last_verified_stage"]="way_index"
            print(json.dumps(r["way_index"]),flush=True)
            t=time.monotonic()
            from bounded_cell_stage import build_membership
            cell_stage=work/"cell-stage.sqlite"
            r["membership_stage"]=build_membership(db,cell_stage,COUNTS,QUARANTINED,floor=FLOOR)
            r["topology"]=finish_ownership(db,work/"owner-stage")
            audit=work/"owner-stage"/"independent-audit.json"
            shutil.copyfile(audit,out/"independent-owner-audit.json")
            r["ownership_audit_sha256"]=digest(audit)
            owner_receipt=work/"owner-stage"/"owner-receipt.json"
            shutil.copyfile(owner_receipt,out/"owner-receipt.json")
            r["owner_receipt_sha256"]=digest(owner_receipt)
            db.execute("CHECKPOINT")
            shutil.rmtree(work/"owner-stage")
            r["stage_seconds"]["closure"]=round(time.monotonic()-t,3)
            r["last_verified_stage"]="relation_closure"
            print(json.dumps(r["topology"]),flush=True)
            t=time.monotonic()
            r["quarantine_impact"]=quarantine_impact(db,archive,out)
            from partition_export import export_all
            r["output"]=export_all(db,out,cell_stage=cell_stage)
            r["stage_seconds"]["export"]=round(time.monotonic()-t,3)
            r["last_verified_stage"]="tile_export"
        require(digest(source)==DB_SHA,"canonical changed")
        shutil.copyfile(boundary,out/"boundary.geojson")
        r["status"]="NATIONAL_TOPOLOGY_PARTITIONS_CANDIDATE_VERIFIED"
    except Exception as e:
        r["error"]=str(e);raise
    finally:
        stop.set();monitor.join()
        free_samples.append(shutil.disk_usage(work).free)
        r.update({"minimum_sampled_free_bytes":min(free_samples),
                  "peak_sampled_disk_growth_bytes":max(0,initial_free-min(free_samples)),
                  "peak_sampled_spill_bytes":spill_peak[0],
                  "elapsed_seconds":round(time.monotonic()-start,3),"peak_rss_kib":resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                  "final_free_bytes":shutil.disk_usage(work).free})
        (out/"receipt-p2.json").write_text(json.dumps(r,sort_keys=True,indent=2)+"\n")
        print(json.dumps(r,sort_keys=True),flush=True)

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("archive",type=Path);p.add_argument("boundary",type=Path);p.add_argument("work",type=Path)
    p.add_argument("--stage",choices=("classify","resume"),required=True)
    p.add_argument("--producer-commit",required=True)
    p.add_argument("--checkpoint",type=Path)
    p.add_argument("--trusted-sha")
    a=p.parse_args()
    run(a.archive.resolve(),a.boundary.resolve(),a.work.resolve(),stage=a.stage,
        producer_commit=a.producer_commit,checkpoint=a.checkpoint.resolve() if a.checkpoint else None,
        trusted_sha=a.trusted_sha)
