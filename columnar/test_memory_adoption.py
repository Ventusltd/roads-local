import tempfile,unittest
from pathlib import Path
import duckdb
from memory_lab.lab import setup,connect,SELECT,ORDER
from indexed_way_reader import indexed_rows
from national_topology import CODES,assignment
from shapely.geometry import box
import pyarrow as pa
import pyarrow.parquet as pq
from national_node_index import project_batch,transforms,digest
from assignment_checkpoint import verify_assignment
class Adoption(unittest.TestCase):
    def test_indexed_exact_and_long_way(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t);src=p/"src";src.mkdir();setup(src,500,25)
            work=p/"work";work.mkdir()
            with connect(src,work,"128MB") as d:
                oracle=d.execute(SELECT+ORDER).fetchall();stats={}
                out=list(indexed_rows(d,work/"idx.sqlite",25,len(oracle),stats,budget=13,block=19,floor=0))
                self.assertEqual(out,oracle);self.assertGreater(stats["groups"],1)
    def test_missing_node_fails(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t);src=p/"src";src.mkdir();setup(src,500,3)
            with duckdb.connect(str(src/"source.duckdb")) as d:
                d.execute("UPDATE way_nodes SET node_id=99999999 WHERE ordinal=0")
            work=p/"work";work.mkdir()
            with connect(src,work,"128MB") as d:
                n=d.execute("SELECT count(*) FROM src.way_nodes").fetchone()[0]
                with self.assertRaises(ValueError):list(indexed_rows(d,work/"idx.sqlite",3,n,{},floor=0))
    def test_checkpoint_semantic_tamper(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t);s=p/"s";a=p/"a";s.mkdir();a.mkdir();name="nodes-000.parquet"
            geoms=dict(zip(CODES,[box(-2,50,2,54),box(-5,54,-2,59),box(-5,50,-2,54),box(-8,54,-5.5,56)]))
            b=pa.record_batch([pa.array([1,2],type=pa.int64()),pa.array([-1000000,-59290000],type=pa.int32()),pa.array([515000000,546000000],type=pa.int32())],names=["id","lon_e7","lat_e7"])
            x=project_batch(b,transforms());y=assignment(x,geoms)
            pq.write_table(pa.Table.from_batches([x]),s/name);pq.write_table(pa.Table.from_batches([y]),a/name)
            receipt={"files":[{"path":name,"sha256":digest(s/name),"rows":2}],"verified_nodes":2}
            self.assertEqual(verify_assignment(s,a,receipt,geoms),2)
            y=y.set_column(y.schema.get_field_index("crs_mask"),"crs_mask",pa.array([2,1],type=pa.uint8()))
            pq.write_table(pa.Table.from_batches([y]),a/name)
            with self.assertRaises(ValueError):verify_assignment(s,a,receipt,geoms)
