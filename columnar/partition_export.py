"""Native complete-original-ways candidate file export.
Extra columns are engineering metadata; inherited native fields unchanged.
All parts of a tile must be admitted together; no standalone partial graph.
"""
import json
import hashlib
import shutil
from pathlib import Path
import re
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from national_node_index import digest, require, DB_SHA, BATCH
from physical_partition import PITCH_MM
from national_topology import CRS,FLOOR,QUARANTINED

PREFERRED=5000000
HARD=90000000

def tile_id(crs,i,j):
    return json.dumps(["vedic.tile.v1","roads-local",DB_SHA,CRS[crs],
        "complete-original-ways.v1",2048,0,0,i,j],separators=(",",":"))

def records(db):
    # Original JSON tags, ordered refs, string identifiers (JS safe).
    db.execute("""CREATE TABLE way_records AS
       SELECT w.id,json_object('id',CAST(w.id AS VARCHAR),'tags',CAST(w.tags AS JSON),
          'nodes',list(CAST(n.node_id AS VARCHAR) ORDER BY n.ordinal))::VARCHAR AS record_json
       FROM src.ways w JOIN src.way_nodes n ON n.way_id=w.id GROUP BY w.id,w.tags""")
    db.execute("""CREATE TABLE relation_records AS
       SELECT r.id,json_object('id',CAST(r.id AS VARCHAR),'tags',CAST(r.tags AS JSON),
           'members',coalesce(m.members,'[]'::JSON))::VARCHAR AS record_json
       FROM src.relations r LEFT JOIN (
         SELECT relation_id,to_json(list(json_object('type',member_type,'ref',CAST(member_id AS VARCHAR),
                      'role',CAST(role_json AS JSON)) ORDER BY ordinal)) AS members
         FROM src.relation_members GROUP BY relation_id) m ON m.relation_id=r.id""")
    return db.execute("""WITH data AS (
       SELECT o.crs,o.i,o.j,o.kind,o.id,o.geometric,o.primary_owner,
          json_object('id',CAST(n.id AS VARCHAR),'lat',n.lat_e7/10000000.0,'lon',n.lon_e7/10000000.0,
                      'tags',CAST(n.tags AS JSON))::VARCHAR AS record_json
          FROM owned o JOIN src.nodes n ON o.kind='nodes' AND o.id=n.id
       UNION ALL SELECT o.crs,o.i,o.j,o.kind,o.id,o.geometric,o.primary_owner,w.record_json
          FROM owned o JOIN way_records w ON o.kind='ways' AND o.id=w.id
       UNION ALL SELECT o.crs,o.i,o.j,o.kind,o.id,o.geometric,o.primary_owner,r.record_json
          FROM owned o JOIN relation_records r ON o.kind='relations' AND o.id=r.id)
       SELECT crs,i AS tile_i,j AS tile_j,kind AS record_type,CAST(id AS VARCHAR) AS osm_id,
       (row_number() OVER(PARTITION BY crs,i,j,kind ORDER BY id)-1)::BIGINT AS source_ordinal,
       record_json,geometric,primary_owner FROM data ORDER BY crs,tile_i,tile_j,record_type,id""")

def slices(reader):
    for b in reader:
        a=[b.column(k).to_numpy() for k in ("crs","tile_i","tile_j")]
        cuts=np.flatnonzero((a[0][1:]!=a[0][:-1])|(a[1][1:]!=a[1][:-1])|(a[2][1:]!=a[2][:-1]))+1
        starts=[0,*cuts.tolist(),len(a[0])]
        for left,right in zip(starts,starts[1:]):
            key=tuple(int(x[left]) for x in a)
            yield key,b.slice(left,right-left)

def write_part(table,out,key,seq,inventory):
    c,i,j=key
    path=out/("gb" if c==0 else "itm")/str(i)/str(j)/f"part-{seq:05d}.parquet"
    path.parent.mkdir(parents=True,exist_ok=True)
    require(not path.exists(),"duplicate physical filename")
    pq.write_table(table,path,compression="zstd",row_group_size=BATCH,use_dictionary=False)
    n=path.stat().st_size
    if n>PREFERRED and table.num_rows>1:
        path.unlink()
        mid=table.num_rows//2
        seq=write_part(table.slice(0,mid),out,key,seq,inventory)
        return write_part(table.slice(mid),out,key,seq,inventory)
    require(0<n<HARD,"single-record file reaches hard ceiling")
    # Independently decode every byte of every generated row.
    actual=pq.ParquetFile(path).read()
    require(actual.equals(table),"output full row readback mismatch")
    pf=pq.ParquetFile(path)
    require(all(pf.metadata.row_group(i).column(j).compression=="ZSTD"
      for i in range(pf.metadata.num_row_groups) for j in range(pf.metadata.num_columns)),"output compression")
    types=table.column("record_type").to_pylist()
    counts={k:types.count(k) for k in ("nodes","ways","relations")}
    inventory.write(json.dumps({"path":path.relative_to(out).as_posix(),"tile_id":tile_id(*key),
       "crs":CRS[c],"i":i,"j":j,"part":seq,"bytes":n,"sha256":digest(path),
       "rows":table.num_rows,"counts":counts,"primary_owners":sum(table.column("primary_owner").to_pylist()),
       "bounds_m":[i*2048,j*2048,(i+1)*2048,(j+1)*2048],
       "adjacent_tile_ids":[tile_id(c,i+dx,j+dy) for dx,dy in ((-1,0),(0,-1),(0,1),(1,0))]},
       separators=(",",":"),sort_keys=True)+"\n")
    return seq+1

def export_all(db,out,*,cell_stage=None):
    expected=db.execute("SELECT count(*) FROM owned").fetchone()[0]
    db.sql("SELECT * FROM exclusions ORDER BY kind,id").write_parquet(str(out/"exclusions.parquet"),compression="zstd")
    require((out/"exclusions.parquet").stat().st_size<HARD,"exclusion ledger too large")
    if cell_stage is None:
        reader=records(db).fetch_record_batch(BATCH)
    else:
        from bounded_cell_export import records as bounded_records
        reader=bounded_records(db,cell_stage,floor=FLOOR)
    semantic=hashlib.sha256()
    count=0;tile_count=0;seq=0;current=None;pending=[];size=0
    inv=out/"partition-inventory.jsonl"
    with inv.open("w") as f:
        def flush():
            nonlocal pending,size,seq,count
            if pending:
                table=pa.Table.from_batches(pending)
                seq=write_part(table,out,current,seq,f)
                count+=table.num_rows
                pending=[];size=0
        for key,b in slices(reader):
            for row in b.to_pylist(): hash_row(semantic,row)
            if key!=current:
                flush();current=key;seq=0;tile_count+=1
            if size+b.num_rows>BATCH:flush()
            pending.append(b);size+=b.num_rows
            if size>=BATCH or cell_stage is not None:flush()
            if tile_count%1000==0:
                require(shutil.disk_usage(out).free>FLOOR,"export disk headroom")
        flush()
    require(count==expected,"export record count mismatch")
    total=largest=files=0;sizes=[];by_kind={k:0 for k in ("nodes","ways","relations")};owners=0
    with inv.open() as f:
        for line in f:
            a=json.loads(line);total+=a["bytes"];largest=max(largest,a["bytes"]);files+=1;sizes.append(a["bytes"])
            for k,n in a["counts"].items():by_kind[k]+=n
            owners+=a["primary_owners"]
    require(sum(by_kind.values())==count,"inventory count mismatch")
    sizes.sort()
    from statistics import median
    from math import ceil
    distribution={"le_1MB":sum(n<=1000000 for n in sizes),"gt_1MB_le_5MB":sum(1000000<n<=5000000 for n in sizes),"gt_5MB_lt_90MB":sum(n>5000000 for n in sizes)}
    return {"files":files,"tiles":tile_count,"rows":count,"record_counts":by_kind,"primary_owners":owners,
      "bytes":total,"largest_file_bytes":largest,"average_file_bytes":total/files,
      "median_file_bytes":median(sizes),"p95_file_bytes":sizes[ceil(0.95*files)-1],
      "size_distribution":distribution,
      "inventory_sha256":digest(inv),"exclusions_sha256":digest(out/"exclusions.parquet"),
      "semantic_sha256":semantic.hexdigest(),
      "schema":"complete-original-ways.v1+candidate-ownership","tile_parts_required":True}

def hash_row(h,row):
    row=dict(row);row["record_json"]=json.loads(row["record_json"])
    h.update((json.dumps(row,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False)+"\n").encode("utf-8"))

def verify_decoded(out,expected):
    """Full independent decoded stream verification against producer receipt."""
    h=hashlib.sha256();rows=0;files=0;prev=None;ordinal=0;last_id=0;tile=None;seq=0
    seen=set()
    with (out/"partition-inventory.jsonl").open() as inventory:
        for line in inventory:
            a=json.loads(line);p=out/a["path"]
            require(p.resolve().is_relative_to(out.resolve()) and not p.is_symlink() and a["path"] not in seen,"unsafe physical locator")
            seen.add(a["path"])
            require(p.stat().st_size==a["bytes"]<HARD and digest(p)==a["sha256"],"decoded artifact bytes")
            c=CRS.index(a["crs"]);cell=(c,a["i"],a["j"])
            if cell!=tile:
                require(tile is None or cell>tile,"unordered cell")
                tile=cell;seq=0
            require(a["part"]==seq and a["tile_id"]==tile_id(*cell),"part sequence or logical tile")
            seq+=1;pf=pq.ParquetFile(p)
            n=owners=0;counts={k:0 for k in ("nodes","ways","relations")}
            for batch in pf.iter_batches(batch_size=BATCH):
                for row in batch.to_pylist():
                    require((row["crs"],row["tile_i"],row["tile_j"])==cell,"physical row cell")
                    k=row["record_type"];key=(*cell,k);ident=int(row["osm_id"])
                    require(k in counts and ident>0 and str(ident)==row["osm_id"],"typed record identity")
                    if key!=prev:
                        require(prev is None or key>prev,"record order")
                        prev=key;ordinal=0;last_id=0
                    require(row["source_ordinal"]==ordinal and ident>last_id,"record ordinal or duplicate")
                    payload=json.loads(row["record_json"])
                    require(payload["id"]==row["osm_id"],"payload identity")
                    require(type(row["geometric"]) is bool and type(row["primary_owner"]) is bool,"ownership flag type")
                    hash_row(h,row);last_id=ident;ordinal+=1;n+=1;counts[k]+=1;owners+=row["primary_owner"]
            require(n==a["rows"] and counts==a["counts"] and owners==a["primary_owners"],"decoded shard accounting")
            require(all(pf.metadata.row_group(i).column(j).compression=="ZSTD"
              for i in range(pf.metadata.num_row_groups) for j in range(pf.metadata.num_columns)),"decoded compression")
            rows+=n;files+=1
    require(seen=={p.relative_to(out).as_posix() for c in ("gb","itm") for p in (out/c).rglob("*.parquet")},"decoded inventory mismatch")
    require((rows,files,h.hexdigest())==(expected["rows"],expected["files"],expected["semantic_sha256"]),"decoded semantic receipt mismatch")
    return {"rows":rows,"files":files,"semantic_sha256":h.hexdigest()}

def verify_artifact(out,*,require_semantic=False):
    r=json.loads((out/"receipt-p2.json").read_text())
    require(r["status"]=="NATIONAL_TOPOLOGY_PARTITIONS_CANDIDATE_VERIFIED","national status")
    require(digest(out/"partition-inventory.jsonl")==r["output"]["inventory_sha256"],"inventory SHA")
    require(digest(out/"exclusions.parquet")==r["output"]["exclusions_sha256"],"exclusion SHA")
    require(digest(out/"quarantine-ledger.parquet")==__import__("national_node_index").LEDGER,"ledger SHA")
    require(digest(out/"boundary.geojson")==r["boundary_sha256"],"boundary SHA")
    files=rows=total=0;seen=set()
    with (out/"partition-inventory.jsonl").open() as f:
        for line in f:
            a=json.loads(line);p=out/a["path"]
            require(p.resolve().is_relative_to(out.resolve()) and a["path"] not in seen,"bad locator")
            seen.add(a["path"])
            require(p.stat().st_size==a["bytes"]<HARD and digest(p)==a["sha256"],"artifact bytes")
            pf=pq.ParquetFile(p)
            require(pf.metadata.num_rows==a["rows"],"artifact rows")
            files+=1;rows+=a["rows"];total+=a["bytes"]
    require(seen=={p.relative_to(out).as_posix() for c in ("gb","itm") for p in (out/c).rglob("*.parquet")},"extra/missing file")
    require((files,rows,total)==(r["output"]["files"],r["output"]["rows"],r["output"]["bytes"]),"artifact accounting")
    if require_semantic or "semantic_sha256" in r["output"]:
        require("semantic_sha256" in r["output"],"missing trusted semantic receipt")
        decoded=verify_decoded(out,r["output"])
        return {"files":files,"rows":rows,"bytes":total,"semantic_sha256":decoded["semantic_sha256"],"status":"INDEPENDENT_ARTIFACT_READBACK_VERIFIED"}
    # Legacy inventory-only receipts retain their inherited verification contract.
    return {"files":files,"rows":rows,"bytes":total,"status":"INDEPENDENT_ARTIFACT_READBACK_VERIFIED"}
