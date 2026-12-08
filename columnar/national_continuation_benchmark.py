"""Representative synthetic-only actual-path comparison, never national evidence."""
import json,resource,sys,tempfile,time
from pathlib import Path
from unittest.mock import patch
import duckdb
from bounded_cell_stage import build_membership
from national_topology import relation_closure,finish_ownership,QUARANTINED
from partition_export import export_all,verify_decoded
from national_way_stage import prepare_way_stage
from indexed_way_reader import prepared_rows

N,W,R=50000,10000,500
COUNTS={"nodes":N,"ways":W,"relations":R,"way_nodes":4*W,"relation_members":3*R}

def source(path):
    with duckdb.connect(str(path)) as db:
        db.execute("""CREATE TABLE nodes AS SELECT i::BIGINT id,(i%1000)::INTEGER lon_e7,
          515000000::INTEGER lat_e7,'{}'::VARCHAR tags FROM range(1,?) t(i)""",[N+1])
        db.execute("""CREATE TABLE ways AS SELECT (9007199254740992+i)::BIGINT id,
          '{"highway":"footway","access":"yes"}'::VARCHAR tags FROM range(1,?) t(i)""",[W+1])
        db.execute("""CREATE TABLE way_nodes AS SELECT id AS way_id,ordinal::BIGINT ordinal,
          (CASE WHEN ordinal=2 THEN (id-9007199254740992)*3 ELSE (id-9007199254740992)*3+ordinal END)::BIGINT node_id
          FROM ways CROSS JOIN range(4) t(ordinal)""")
        db.execute("""CREATE TABLE relations AS SELECT (8000000000+i)::BIGINT id,
          '{"type":"route"}'::VARCHAR tags FROM range(1,?) t(i)""",[R+1])
        db.execute("""CREATE TABLE relation_members AS
          SELECT id AS relation_id,0::BIGINT ordinal,'way'::VARCHAR member_type,
            (9007199254740992+(id-8000000000)*5)::BIGINT member_id,'"from"'::VARCHAR role_json FROM relations
          UNION ALL SELECT id,1,'node',(id-8000000000)*3,'"via"' FROM relations
          UNION ALL SELECT id,2,'relation',8000000001+(id-8000000000)%?,'"next"' FROM relations""",[R])

def connect(root,src):
    db=duckdb.connect(str(root/"work.duckdb"))
    db.execute("SET threads=2")
    db.execute("SET memory_limit='256MB'")
    db.execute("ATTACH '"+str(src).replace("'","''")+"' AS src (READ_ONLY)")
    db.execute("""CREATE TABLE assigned AS SELECT id,lon_e7,lat_e7,
        id*100 AS gb_x_mm,id*200 AS gb_y_mm,NULL::BIGINT AS itm_x_mm,
        NULL::BIGINT AS itm_y_mm,1::UTINYINT AS crs_mask FROM src.nodes""")
    db.execute("""CREATE TABLE node_geo AS SELECT 0::UTINYINT crs,(id%50)::INTEGER i,
       0::INTEGER j,id,true AS owner FROM src.nodes WHERE id%11!=0""")
    db.execute("""CREATE TABLE way_geo AS SELECT 0::UTINYINT crs,(id%50)::INTEGER i,
       0::INTEGER j,id FROM src.ways""")
    return db

def main(output):
    started=time.monotonic()
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp);src=root/"source.duckdb";source(src)
        a=root/"oracle";b=root/"candidate";a.mkdir();b.mkdir()
        oracle=connect(a,src);candidate=connect(b,src);times={}
        def timed(name,fn):
            t=time.monotonic();v=fn();times[name]=round(time.monotonic()-t,3);return v
        try:
            masks=timed("way_stage",lambda:prepare_way_stage(candidate,b/"ways.sqlite",COUNTS,floor=0))
            assert timed("ordered_way_readback",lambda:sum(1 for _ in prepared_rows(b/"ways.sqlite",W,4*W,{},floor=0)))==4*W
            with patch("national_topology.COUNTS",COUNTS):
                expected=timed("oracle_closure",lambda:relation_closure(oracle))
                membership=timed("bounded_membership",lambda:build_membership(candidate,b/"cells.sqlite",COUNTS,QUARANTINED,floor=0))
                actual=timed("bounded_ownership",lambda:finish_ownership(candidate,b/"owners",owner_floor=0))
            assert expected==actual
            oa=a/"out";ob=b/"out";oa.mkdir();ob.mkdir()
            with patch("partition_export.FLOOR",0):
                reference=timed("oracle_export",lambda:export_all(oracle,oa))
                result=timed("bounded_export",lambda:export_all(candidate,ob,cell_stage=b/"cells.sqlite"))
            assert result["semantic_sha256"]==reference["semantic_sha256"]
            decoded=timed("independent_readback",lambda:verify_decoded(ob,result))
            receipt=dict(status="PASS_SYNTHETIC_ONLY",canonical=COUNTS,way_stage=masks,membership=membership,
                physical_files=result["files"],largest_file_bytes=result["largest_file_bytes"],
                decoded=decoded,times=times,elapsed_seconds=round(time.monotonic()-started,3),
                peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                final_scratch_bytes=sum(p.stat().st_size for p in root.rglob("*") if p.is_file()))
            Path(output).write_text(json.dumps(receipt,sort_keys=True,indent=2)+"\n")
            print(json.dumps(receipt,sort_keys=True),flush=True)
        finally:
            oracle.close();candidate.close()

if __name__=="__main__": main(sys.argv[1])
