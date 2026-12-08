import json
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path
import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import shapely
from shapely.geometry import box
from national_topology import (CODES, masks, jurisdiction_mask, assignment,
    stream_way_cells, relation_closure)
from national_node_index import project_batch,transforms,PITCH_MM
from partition_export import export_all,tile_id

def geoms():
    return dict(zip(CODES,[box(-2,50,2,54),box(-5,54,-2,59),
          box(-5,50,-2,54),box(-8,54,-5.5,56)]))

class TopologyTest(unittest.TestCase):
    def test_polygon_not_rectangular_crs(self):
        a=masks(np.array([-0.1,-3.2,-3.2,-5.929,-6.26,-2.0]),
                np.array([51.5,55.9,51.5,54.6,53.35,51.5]),geoms())
        self.assertEqual(a.tolist(),[1,2,4,8,0,5])
        self.assertEqual(jurisdiction_mask(a).tolist(),[1,1,1,2,0,1])
    def test_assignment_preserves_inherited_projection(self):
        b=pa.record_batch([pa.array([1,2],type=pa.int64()),
              pa.array([-1000000,-59290000],type=pa.int32()),
              pa.array([515000000,546000000],type=pa.int32())],
              names=["id","lon_e7","lat_e7"])
        p=project_batch(b,transforms());a=assignment(p,geoms())
        self.assertEqual(a.column("crs_mask").to_pylist(),[1,2])
        self.assertTrue(a.select(p.schema.names).equals(p))
    def test_intermediate_and_corner_cells(self):
        p=PITCH_MM;w=2**53+5
        rows=[(w,0,1,0,515000000,p-1,p-1,None,None,1),
              (w,1,2,0,515000000,3*p+1,3*p+1,None,None,1)]
        out=[];stats=stream_way_cells(iter(rows),out.append,geoms())
        self.assertEqual(stats["references"],2)
        self.assertTrue((0,2,2,w) in out and (0,1,0,w) in out)
        self.assertEqual(len(out),len(set(out)))
    def test_reject_disordered_way(self):
        with self.assertRaises(ValueError):
            stream_way_cells(iter([(1,1,1,0,515000000,1,1,None,None,1)]),lambda x:None,geoms())
    def fixture(self,root,quarantine=False):
        src=root/"src.duckdb"
        with duckdb.connect(str(src)) as s:
            s.execute("""CREATE TABLE nodes(id BIGINT,lon_e7 INTEGER,lat_e7 INTEGER,tags VARCHAR);
              INSERT INTO nodes VALUES (1,0,515000000,'{"barrier":"gate"}'),(2,1,515000000,'{}'),(3,2,515000000,'{}');
              CREATE TABLE ways(id BIGINT,tags VARCHAR);
              INSERT INTO ways VALUES (11,'{"highway":"footway","access:conditional":"no @ (sunset-sunrise)"}'),(12,'{"bridge":"yes"}');
              CREATE TABLE way_nodes(way_id BIGINT,ordinal BIGINT,node_id BIGINT);
              INSERT INTO way_nodes VALUES (11,0,1),(11,1,2),(12,0,2),(12,1,3);
              CREATE TABLE relations(id BIGINT,tags VARCHAR);
              INSERT INTO relations VALUES (21,'{"type":"restriction"}'),(22,'{}');
              CREATE TABLE relation_members(relation_id BIGINT,ordinal BIGINT,member_type VARCHAR,member_id BIGINT,role_json VARCHAR);
              INSERT INTO relation_members VALUES (21,0,'way',11,'"from"'),(21,1,'relation',22,'"via"'),
                   (22,0,'relation',21,'""'),(22,1,'way',12,'"to"');""")
        db=duckdb.connect(str(root/"scratch.duckdb"))
        db.execute("ATTACH '"+str(src)+"' AS src (READ_ONLY)")
        db.execute("""CREATE TABLE node_geo(crs UTINYINT,i INTEGER,j INTEGER,id BIGINT,owner BOOLEAN);
          INSERT INTO node_geo VALUES (0,0,0,1,true),(0,1,0,2,true);
          CREATE TABLE way_geo(crs UTINYINT,i INTEGER,j INTEGER,id BIGINT);
          INSERT INTO way_geo VALUES (0,0,0,11),(0,1,0,11);""")
        if quarantine:db.execute("INSERT INTO way_geo VALUES (0,0,0,125804032)")
        return db
    def test_nested_cycle_dependency_and_export(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);out=root/"out";out.mkdir()
            db=self.fixture(root)
            with patch("national_topology.COUNTS",{"nodes":3,"ways":2,"relations":2,"way_nodes":4,"relation_members":4}):
                counts=relation_closure(db)
            self.assertEqual(counts["nested_relation_members"],2)
            self.assertEqual(counts["ways"]["owners"],2)
            self.assertEqual(counts["nodes"]["duplicates"],3)
            result=export_all(db,out);db.close()
            self.assertEqual(result["tiles"],2)
            self.assertEqual(result["primary_owners"],7)
            data=pq.ParquetFile(out/"gb/0/0/part-00000.parquet").read().to_pylist()
            ways=[json.loads(x["record_json"]) for x in data if x["record_type"]=="ways"]
            self.assertEqual(ways[0]["nodes"],["1","2"])
            self.assertEqual(ways[0]["tags"]["access:conditional"],"no @ (sunset-sunrise)")
            rel=[json.loads(x["record_json"]) for x in data if x["record_type"]=="relations"]
            self.assertEqual(rel[0]["members"][1],{"type":"relation","ref":"22","role":"via"})
    def test_quarantine_reintroduction_fails(self):
        with tempfile.TemporaryDirectory() as d:
            db=self.fixture(Path(d),True)
            with self.assertRaises(ValueError):relation_closure(db)
            db.close()
    def test_namespaces(self):
        self.assertNotEqual(tile_id(0,1,2),tile_id(1,1,2))

if __name__=="__main__":
    unittest.main()
