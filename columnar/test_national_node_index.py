import tempfile
import unittest
from pathlib import Path
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from national_node_index import (BATCH, SCHEMA, CODES, controls, transforms,
    project_batch, index, cell_inventory, identity, connect)
from physical_partition import PITCH_MM, cell_axis

class NodeIndexTest(unittest.TestCase):
    def test_reference_controls(self):
        results=controls(transforms())
        self.assertEqual(len(results),5)
        for result in results[:3]:
            self.assertLessEqual(result["error_m"],10)
    def test_all_accounted_and_overlap(self):
        batch=pa.record_batch([pa.array([1,2,3,4,5],type=pa.int64()),
            pa.array([-1000000,-59290000,0,None,1000000000],type=pa.int32()),
            pa.array([515000000,546000000,0,515000000,0],type=pa.int32())],
            names=["id","lon_e7","lat_e7"])
        out=project_batch(batch,transforms())
        self.assertEqual(out.column(11).to_pylist(),[1,3,4,0,4])
        self.assertEqual(out.schema,SCHEMA)
        for row in out.to_pylist()[:2]:
            self.assertEqual(row["gb_i"],row["gb_x_mm"]//PITCH_MM)
    def test_id_rejection(self):
        b=pa.record_batch([pa.array([0],type=pa.int64()),pa.array([0],type=pa.int32()),
            pa.array([0],type=pa.int32())],names=["id","lon_e7","lat_e7"])
        with self.assertRaises(ValueError): project_batch(b,transforms())
    def test_exact_identities_and_closed_boundary(self):
        self.assertNotEqual(identity("rev",CODES[0],1,2),identity("rev",CODES[1],1,2))
        self.assertEqual(cell_axis(-PITCH_MM),(-2,-1))
        self.assertEqual(identity("rev",CODES[0],-1,0),
            '["vedic.tile.v1","roads-local","rev","EPSG:27700","canonical-node-candidate.v1",2048,0,0,-1,0]')
    def test_readonly_reproducible_shards_and_inventory(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);src=root/"canonical.duckdb"
            with duckdb.connect(str(src)) as db:
                db.execute("CREATE TABLE nodes(id BIGINT,lon_e7 INTEGER,lat_e7 INTEGER)")
                db.execute("INSERT INTO nodes VALUES (9007199254740993,-59290000,546000000),(2,-1000000,515000000),(3,0,0)")
            outputs=[]
            for name in ("a","b"):
                out=root/name;out.mkdir()
                with connect(src,root/"spill") as db:
                    with self.assertRaises(duckdb.InvalidInputException):
                        db.execute("CREATE TABLE forbidden(x INTEGER)")
                    files,counts,verified=index(db,out,transforms(),3,floor=0)
                self.assertEqual(verified,3)
                self.assertEqual(counts,[0,1,0,1,1])
                inv=cell_inventory(out,files,"test")
                self.assertEqual(inv["cells"],3)
                outputs.append((files,inv))
            self.assertEqual(*outputs)
    def test_bad_count_fails_closed(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);out=root/"out";out.mkdir()
            with duckdb.connect() as db:
                db.execute("CREATE TABLE nodes(id BIGINT,lon_e7 INTEGER,lat_e7 INTEGER)")
                db.execute("INSERT INTO nodes VALUES (1,-1000000,515000000)")
                with self.assertRaises(ValueError):
                    index(db,out,transforms(),2,floor=0)

if __name__=="__main__":
    unittest.main()
