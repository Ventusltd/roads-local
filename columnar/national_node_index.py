"""Part 1: national canonical node candidate index, not runtime tiles.
One row per original node, with separate CRS candidates. EPSG area bounding
rectangles are NOT country polygons. No jurisdiction or coverage admission.
"""
import argparse
import hashlib
import json
import math
import resource
import shutil
import time
import threading
from pathlib import Path
import zipfile

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pyproj
from physical_partition import PITCH_MM, cell_axis

DB_SIZE=1306800128
DB_SHA="f1f418a9f6bad68eb3382e08a67f412dfe8acfefa242ea154f802af12e4e0da2"
PINS={"national-canonical.zip":(1306800274,"afbac6639785d555f9ebdf2ce20c2ae6907e0cc57acd9cac82d26807ed3d0455"),
      "national-evidence.zip":(981604,"49bedaba0c13b0501e701595ae7660bd265cda64013c3c51a808c9130d477284")}
LEDGER="4211ddbc441755e41d7ccc153bb806f1fdb01352fb8ffc53df2d167eeb4acf7a"
COUNTS={"nodes":50015599,"ways":8352871,"way_nodes":61503412,"relations":39999,"relation_members":119529}
BATCH=8192
SHARD_BATCHES=16
FLOOR=2*1024**3
CODES=("EPSG:27700","EPSG:2157")
SCHEMA=pa.schema([("id",pa.int64()),("lon_e7",pa.int32()),("lat_e7",pa.int32()),
                  ("gb_x_mm",pa.int64()),("gb_y_mm",pa.int64()),("gb_i",pa.int32()),("gb_j",pa.int32()),
                  ("itm_x_mm",pa.int64()),("itm_y_mm",pa.int64()),("itm_i",pa.int32()),("itm_j",pa.int32()),
                  ("status",pa.uint8())])
# 0 invalid WGS84 coordinate; 1 GB candidate; 2 ITM candidate; 3 both;
# 4 valid coordinate outside both bounding extents.

def require(ok,msg):
    if not ok:
        raise ValueError(msg)

def digest(path):
    with Path(path).open("rb") as f:
        return hashlib.file_digest(f,"sha256").hexdigest()

def extract(zpath,name,target,limit):
    with zipfile.ZipFile(zpath) as z:
        members=[m for m in z.infolist() if not m.is_dir() and Path(m.filename).name==name]
        require(len(members)==1 and members[0].file_size<=limit,"unsafe archive member "+name)
        with z.open(members[0]) as a,target.open("xb") as b:
            shutil.copyfileobj(a,b,1024*1024)

def prepare(archive,work,out):
    for name,(n,h) in PINS.items():
        p=archive/name
        require(p.stat().st_size==n and digest(p)==h,"archive pin mismatch "+name)
    source=work/"canonical.duckdb"
    extract(archive/"national-canonical.zip",source.name,source,DB_SIZE)
    require(source.stat().st_size==DB_SIZE and digest(source)==DB_SHA,"canonical pin mismatch")
    source.chmod(0o444)
    for name,limit in [("quarantine-ledger.parquet",16*1024**2),("execution-receipt.json",1024**2)]:
        extract(archive/"national-evidence.zip",name,out/name,limit)
    require(digest(out/"quarantine-ledger.parquet")==LEDGER,"quarantine digest")
    r=json.loads((out/"execution-receipt.json").read_text())
    require(r["counts"]==COUNTS and r["status"]=="NATIONAL_STAGING_VERIFIED"
            and not r["unresolved_occurrences"] and not any(r["duplicate_key_groups"].values()),"source receipt")
    require(r["outputs"]["canonical.duckdb"]=={"bytes":DB_SIZE,"sha256":DB_SHA},"source receipt DB")
    return source

def connect(source,spill):
    db=duckdb.connect(str(source),read_only=True)
    db.execute("SET memory_limit='1GB'")
    db.execute("SET threads=2")
    db.execute("SET preserve_insertion_order=false")
    db.execute("SET temp_directory=?", [str(spill)])
    db.execute("SET max_temp_directory_size='8GB'")
    return db

def audit(db,ledger):
    counts={k:db.execute("SELECT count(*) FROM "+k).fetchone()[0] for k in COUNTS}
    require(counts==COUNTS,"canonical counts mismatch")
    for table,keys in [("nodes","id"),("ways","id"),("relations","id"),
                       ("way_nodes","way_id,ordinal"),("relation_members","relation_id,ordinal")]:
        require(db.execute(f"SELECT count(*) FROM (SELECT {keys} FROM {table} GROUP BY {keys} HAVING count(*)>1)").fetchone()[0]==0,"duplicate "+table)
    for sql in [
      "SELECT count(*) FROM unresolved_refs",
      "SELECT count(*) FROM way_nodes n ANTI JOIN nodes p ON n.node_id=p.id",
      "SELECT count(*) FROM way_nodes n ANTI JOIN ways w ON n.way_id=w.id",
      "SELECT count(*) FROM relation_members m ANTI JOIN relations r ON m.relation_id=r.id",
      "SELECT count(*) FROM relation_members WHERE member_type IS NULL OR member_type NOT IN ('node','way','relation')",
      *[f"SELECT count(*) FROM relation_members m ANTI JOIN {table} t ON m.member_id=t.id WHERE m.member_type='{kind}'" for kind,table in [("node","nodes"),("way","ways"),("relation","relations")]]]:
        require(db.execute(sql).fetchone()[0]==0,"unresolved: "+sql)
    ids={r[0] for r in db.execute("SELECT object_id FROM read_parquet(?)",[str(ledger)]).fetchall()}
    require(ids=={"r2928437","w125804032","w180399801","w316670040"},"quarantine ID mismatch")
    for typed in ids:
        table={"w":"ways","r":"relations"}[typed[0]]
        require(db.execute(f"SELECT count(*) FROM {table} WHERE id=?",[int(typed[1:])]).fetchone()[0]==0,"quarantined object present")
    return counts,sorted(ids)

def transforms():
    pyproj.network.set_network_enabled(False)
    return [(pyproj.CRS.from_user_input(c).area_of_use.bounds,
             pyproj.Transformer.from_crs("EPSG:4326",c,always_xy=True)) for c in CODES]

def controls(ts):
    # Ordnance Survey OSTN15 developer-pack test coordinates, independently
    # transcribed at https://geomatics.cc/articles/how-to-convert-between-different-coordinate-systems-in-the-uk-1286
    # Offline PR9-compatible PROJ transformation is approximate, NOT OSTN15 certification.
    pts=[("England TP09",-0.1199255718,51.4893656495,530624.974,178388.464),
         ("Wales TP10",-4.3085247696,51.8589089640,241124.584,220332.641),
         ("Scotland TP26",-4.2964901625,55.8539995295,256340.925,664697.269)]
    results=[]
    for name,lon,lat,e,n in pts:
        x,y=ts[0][1].transform(lon,lat,errcheck=True)
        error=math.hypot(x-e,y-n)
        require(error<=10,"OS reference discrepancy "+name)
        results.append({"point":name,"error_m":error,"expected_m":[e,n],"actual_m":[x,y]})
    # EPSG:2157 defining origin: central meridian -8, origin 53.5,
    # false easting/northing 600000/750000; independently defined in EPSG registry.
    x,y=ts[1][1].transform(-8,53.5,errcheck=True)
    require(math.hypot(x-600000,y-750000)<0.01,"ITM defining origin")
    results.append({"point":"EPSG:2157 defining origin","actual_m":[x,y],"expected_m":[600000,750000]})
    # Belfast local round-trip and PR9 regression (not survey-grade external control).
    x,y=ts[1][1].transform(-5.929,54.6,errcheck=True)
    lon,lat=ts[1][1].transform(x,y,direction=pyproj.enums.TransformDirection.INVERSE,errcheck=True)
    require(abs(lon+5.929)<1e-8 and abs(lat-54.6)<1e-8,"NI inverse")
    require(math.hypot(x-733813.372,y-874386.138)<0.02,"NI PR9 regression")
    results.append({"point":"Belfast PR9 regression","actual_m":[x,y],"inverse_deg":[lon,lat]})
    return results

def project_batch(batch,ts):
    ids,lo,la=[batch.column(i) for i in range(3)]
    require(ids.null_count==0 and np.all(ids.to_numpy()>0),"invalid node ID")
    lon=lo.to_numpy(zero_copy_only=False)/1e7
    lat=la.to_numpy(zero_copy_only=False)/1e7
    valid=np.isfinite(lon)&np.isfinite(lat)&(abs(lon)<=180)&(abs(lat)<=90)
    status=np.zeros(len(lon),dtype=np.uint8)
    cols=[ids,lo,la]
    for k,((w,s,e,n),t) in enumerate(ts):
        eligible=valid&(lon>=w)&(lon<=e)&(lat>=s)&(lat<=n)
        xx=np.zeros(len(lon),dtype=np.int64); yy=xx.copy()
        if eligible.any():
            x,y=t.transform(lon[eligible],lat[eligible],errcheck=True)
            require(np.all(np.isfinite(x)) and np.all(np.isfinite(y)),"nonfinite projection")
            xx[eligible]=np.floor(x*1000+0.5).astype(np.int64)
            yy[eligible]=np.floor(y*1000+0.5).astype(np.int64)
        cols.extend([pa.array(xx,mask=~eligible),pa.array(yy,mask=~eligible),
                     pa.array((xx//PITCH_MM).astype(np.int32),mask=~eligible),
                     pa.array((yy//PITCH_MM).astype(np.int32),mask=~eligible)])
        status[eligible]|=(1<<k)
    status[valid&(status==0)]=4
    cols.append(pa.array(status))
    return pa.RecordBatch.from_arrays(cols,schema=SCHEMA)

def stream(db):
    return db.execute("SELECT id,lon_e7,lat_e7 FROM nodes ORDER BY id").fetch_record_batch(BATCH)

def identity(revision,crs,i,j):
    # Exact GridAtlas VEDIC tileIdentity field order; representation is intermediate.
    return json.dumps(["vedic.tile.v1","roads-local",revision,crs,"canonical-node-candidate.v1",2048,0,0,i,j],separators=(",",":"))

def index(db,out,ts,expected,floor=FLOOR):
    files=[]; totals=np.zeros(5,dtype=np.int64); previous=0; count=0; writer=None
    try:
        for step,b in enumerate(stream(db)):
            require(shutil.disk_usage(out).free>=floor,"disk headroom")
            p=project_batch(b,ts)
            ids=p.column(0).to_numpy()
            require(ids[0]>previous and np.all(ids[1:]>ids[:-1]),"duplicate or unsorted ID")
            previous=int(ids[-1])
            if step%SHARD_BATCHES==0:
                if writer:
                    writer.close()
                path=out/f"nodes-{len(files):05d}.parquet"
                writer=pq.ParquetWriter(path,SCHEMA,compression="zstd",use_dictionary=False)
                files.append({"path":path.name,"first_id":int(ids[0]),"rows":0})
            writer.write_batch(p,row_group_size=BATCH)
            files[-1]["rows"]+=len(ids); files[-1]["last_id"]=previous
            totals+=np.bincount(p.column(11).to_numpy(),minlength=5)
            count+=len(ids)
            if step%512==0:
                print("indexed",count,"nodes",flush=True)
    finally:
        if writer: writer.close()
    require(count==expected,"national count mismatch")
    # Full second traversal: exact source IDs, raw coords, projection and tile
    # values matched against independently decoded on-disk Parquet batches.
    source=iter(stream(db)); verified=0
    for f in files:
        path=out/f["path"]
        f["bytes"]=path.stat().st_size
        require(0<f["bytes"]<90000000,"file ceiling")
        f["sha256"]=digest(path)
        pf=pq.ParquetFile(path)
        require(pf.metadata.num_rows==f["rows"],"metadata row count")
        require(all(pf.metadata.row_group(i).column(j).compression=="ZSTD"
                    for i in range(pf.metadata.num_row_groups)
                    for j in range(pf.metadata.num_columns)),"compression")
        for actual in pf.iter_batches(batch_size=BATCH):
            expected_batch=project_batch(next(source),ts)
            require(actual.equals(expected_batch),"full projected readback mismatch")
            verified+=actual.num_rows
    require(next(source,None) is None and verified==count,"readback count")
    return files,totals.tolist(),verified

def cell_inventory(out,files,revision):
    paths=[str(out/f["path"]) for f in files]
    # Inventory includes primary half-open ownership and all extra closed-cell
    # incidences for nodes exactly on integer-mm seams.
    with duckdb.connect() as db:
        db.execute("SET memory_limit='1GB'");db.execute("SET threads=2")
        db.execute("SET temp_directory=?", [str(out.parent/"inventory-spill")])
        db.execute("SET max_temp_directory_size='8GB'")
        db.read_parquet(paths).create_view("idx")
        cells=[]
        for prefix,crs in zip(("gb","itm"),CODES):
            rows=db.execute(f"""SELECT i,j,count(*) AS n FROM (
              SELECT {prefix}_i-dx AS i,{prefix}_j-dy AS j
              FROM idx CROSS JOIN range(2) a(dx) CROSS JOIN range(2) b(dy)
              WHERE {prefix}_i IS NOT NULL
              AND (dx=0 OR {prefix}_x_mm%{PITCH_MM}=0)
              AND (dy=0 OR {prefix}_y_mm%{PITCH_MM}=0)) GROUP BY i,j ORDER BY i,j""").fetchall()
            for i,j,n in rows:
                cells.append({"id":identity(revision,crs,i,j),"crs":crs,"i":i,"j":j,
                    "bounds_m":[i*2048,j*2048,(i+1)*2048,(j+1)*2048],
                    "closed_node_incidences":n,"neighbours":[identity(revision,crs,i+dx,j+dy)
                      for dx,dy in ((-1,0),(0,-1),(0,1),(1,0))]})
        p=out/"cells.json"
        p.write_text(json.dumps(cells,separators=(",",":"),sort_keys=True)+"\n")
        return {"cells":len(cells),"bytes":p.stat().st_size,"sha256":digest(p)}

def run(archive,work):
    work.mkdir(exist_ok=False);out=work/"result";out.mkdir()
    started=time.monotonic();free=[shutil.disk_usage(work).free];stop=threading.Event()
    def monitor():
        while not stop.wait(1):
            free.append(shutil.disk_usage(work).free)
    watcher=threading.Thread(target=monitor,daemon=True);watcher.start()
    receipt={"schema":"cc001-national-node-candidates.v1","status":"BLOCKED","canonical_sha256":DB_SHA,
             "coverage_verified":False,"navigation_allowed":False,"runtime_tiles":False,
             "jurisdiction_verified":False,"license":"ODbL-1.0","attribution":"OpenStreetMap contributors",
             "batch":BATCH,"pitch_m":2048,"origin_m":[0,0],"memory_limit":"1GB","threads":2,
             "source_release":473121114,"source_asset_ids":[848229536,848229531],
             "retrieval_channel":"retained-actions-artifacts-identical-to-draft-archive",
             "retrieval_run":47957997753,"retrieval_artifact_ids":[16123172050,16123203520]}
    try:
        require(free[0]>=7*1024**3,"initial disk headroom after archive retrieval")
        source=prepare(archive,work,out)
        ts=transforms();receipt["control_results"]=controls(ts)
        receipt["crs"]=[{"code":c,"candidate_bounds_wgs84":b,"description":t.description}
                        for c,(b,t) in zip(CODES,ts)]
        receipt["versions"]={"duckdb":duckdb.__version__,"pyproj":pyproj.__version__,
            "proj":pyproj.proj_version_str,"pyarrow":pa.__version__,"numpy":np.__version__}
        with connect(source,work/"spill") as db:
            receipt["counts"],receipt["quarantine_ids"]=audit(db,out/"quarantine-ledger.parquet")
            files,counts,verified=index(db,out,ts,COUNTS["nodes"])
        receipt["files"]=files
        receipt["classification_counts"]=dict(zip(["invalid_coordinate","gb_only_candidate","itm_only_candidate","dual_candidate","outside_both_extents"],counts))
        receipt["verified_nodes"]=verified
        receipt["node_shard_bytes"]=sum(f["bytes"] for f in files)
        receipt["largest_node_shard_bytes"]=max(f["bytes"] for f in files)
        receipt["cell_inventory"]=cell_inventory(out,files,DB_SHA)
        require(digest(source)==DB_SHA,"canonical modified")
        receipt["status"]="NATIONAL_NODE_CANDIDATES_READBACK_VERIFIED"
    except Exception as exc:
        receipt["error"]=str(exc);raise
    finally:
        stop.set();watcher.join()
        receipt.update({"elapsed_seconds":round(time.monotonic()-started,3),
          "peak_rss_kib":resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
          "initial_free_bytes":free[0],"minimum_sampled_free_bytes":min(free+[shutil.disk_usage(work).free]),
          "final_free_bytes":shutil.disk_usage(work).free})
        (out/"receipt.json").write_text(json.dumps(receipt,sort_keys=True,indent=2)+"\n")
        print(json.dumps({k:v for k,v in receipt.items() if k!="files"},sort_keys=True),flush=True)

if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("archive",type=Path);p.add_argument("work",type=Path)
    a=p.parse_args();run(a.archive.resolve(),a.work.resolve())
