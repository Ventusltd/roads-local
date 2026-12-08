import json,tempfile,unittest
from pathlib import Path
from unittest.mock import patch
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from shapely.geometry import box
from national_topology import stream_way_cells,CODES
from lab import setup,connect,rows,reconcile,batches,STAGED_SQL
from checkpoint import seal,verify

class Lab(unittest.TestCase):
    def test_batches_long(self):
        self.assertEqual(list(batches([(1,2),(3,20),(7,3),(8,4)],7)),[(1,1,2),(3,3,20),(7,8,7)])
    def test_duplicates_and_order(self):
        with self.assertRaises(ValueError):list(batches([(1,2),(1,3)],10))
    def fixture(self,root):
        root.mkdir();setup(root,500,20)
    def test_equivalence_and_topology(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/"src";self.fixture(root)
            # Same node repeated with different ordinal is valid.
            with duckdb.connect(str(root/"source.duckdb")) as d:
                d.execute("UPDATE way_nodes SET node_id=1 WHERE ordinal=2")
            geoms=dict(zip(CODES,[box(-2,50,2,54),box(-5,54,-2,59),box(-5,50,-2,54),box(-8,54,-5.5,56)]))
            baseline=None
            for method in ("whole","bounded","staged"):
                work=Path(tmp)/method;work.mkdir()
                with connect(root,work,"128MB") as d:
                    stats={};result=list(rows(d,method,30,work,stats));reconcile(iter(result),stats)
                    # Use identical inherited VEDIC cell implementation, including exact corner incidence.
                    # Force a small synthetic projection subset to avoid unrealistic long ways spanning 1000 cells repeatedly.
                    selected=[r for r in result if r[0]>9007199254740993 and r[9]==1][:6]
                    selected=[(r[0],r[1],r[2],r[3],r[4],r[1]*2048000,r[1]*2048000,None,None,1) for r in selected]
                    cells=[]
                    stream_way_cells(iter(selected),cells.append,geoms)
                    now=(stats["sha256"],cells)
                    if baseline is None:baseline=now
                    self.assertEqual(baseline,now)
    def test_missing_reference(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/"src";self.fixture(root)
            with duckdb.connect(str(root/"source.duckdb")) as d:
                d.execute("UPDATE way_nodes SET node_id=999999999 WHERE ordinal=0")
            for method in ("whole","bounded","staged"):
                work=Path(tmp)/method;work.mkdir()
                with connect(root,work,"128MB") as d:
                    with self.assertRaises(ValueError):reconcile(rows(d,method,100,work,s:={}),s)
    def checkpoint(self,root):
        table=pa.table({"id":pa.array([1,2],type=pa.int64()),"crs_mask":pa.array([1,3],type=pa.uint8())})
        pq.write_table(table,root/"nodes-000.parquet")
        c={"canonical_sha256":"a"*64,"node_index_sha256":"b"*64,"boundary_sha256":"c"*64,
           "producer_commit":"d"*40,"schema":"assigned.v1","stage":"polygon_assignment",
           "expected_rows":2,"expected_schema":str(table.schema)}
        return c
    def test_checkpoint_roundtrip(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);c=self.checkpoint(root);h=seal(root,c,{"seconds":1,"peak_rss_kib":1,"sampled_spill_bytes":0})
            self.assertEqual(verify(root,c,h)["rows"],2)
    def test_checkpoint_corrupt(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);c=self.checkpoint(root);h=seal(root,c,{"seconds":1,"peak_rss_kib":1,"sampled_spill_bytes":0})
            p=root/"nodes-000.parquet";b=bytearray(p.read_bytes());b[10]^=1;p.write_bytes(b)
            with self.assertRaises(Exception):verify(root,c,h)
    def test_checkpoint_incompatible(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);c=self.checkpoint(root);h=seal(root,c,{"seconds":1,"peak_rss_kib":1,"sampled_spill_bytes":0})
            with self.assertRaises(ValueError):verify(root,{**c,"canonical_sha256":"e"*64},h)
    def test_checkpoint_interruption_and_incomplete(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);c=self.checkpoint(root);(root/"checkpoint.json.partial").write_text("{}")
            with self.assertRaises(ValueError):verify(root,c,"f"*64)
            (root/"checkpoint.json.partial").unlink()
            with self.assertRaises(ValueError):seal(root,{**c,"expected_rows":3},{"seconds":1,"peak_rss_kib":1,"sampled_spill_bytes":0})
    def test_checkpoint_manifest_tamper(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);c=self.checkpoint(root);h=seal(root,c,{"seconds":1,"peak_rss_kib":1,"sampled_spill_bytes":0})
            (root/"checkpoint.json").write_text("{}")
            with self.assertRaises(ValueError):verify(root,c,h)

if __name__=="__main__":unittest.main()
