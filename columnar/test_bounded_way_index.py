import tempfile
import unittest
from pathlib import Path
import duckdb
from bounded_way_index import build, cover, digest, projector, stream_pairs
from physical_partition import PITCH_MM, segment_tiles

class IndexTests(unittest.TestCase):
    def test_closed_corner_and_negative(self):
        p = PITCH_MM
        for a,b in [((-1,-1),(1,1)), ((p,p),(p,2*p)), ((5,6),(10,12)),
                    ((-p-1,-2),(p+1,2)), ((0,0),(0,0))]:
            self.assertEqual(cover(a,b), segment_tiles(a,b))
    def test_stream_cross_boundary_and_large_id(self):
        p = PITCH_MM
        way = 2**53+7
        rows = [("EPSG:27700",way,0,1,p-1,5),("EPSG:27700",way,1,2,p+1,5)]
        out = []
        stats = stream_pairs(iter(rows),out.append,{"EPSG:27700":lambda x,y:(x,y)})
        self.assertEqual(set(out),{("EPSG:27700",0,0,way),("EPSG:27700",1,0,way)})
        self.assertEqual(stats["segment_occurrences"],1)
    def test_missing_ordinal(self):
        rows=[("x",1,0,1,1,1),("x",1,2,2,2,2)]
        with self.assertRaises(ValueError):
            stream_pairs(rows,lambda x:None,{"x":lambda x,y:(x,y)})
    def test_one_node(self):
        with self.assertRaises(ValueError):
            stream_pairs([("x",1,0,1,1,1)],lambda x:None,{"x":lambda x,y:(x,y)})
    def test_ni_crs(self):
        x,y=projector("EPSG:2157")(-59290000,546000000)
        self.assertAlmostEqual(x/1000, 733813.372, delta=0.01)
        self.assertAlmostEqual(y/1000, 874386.138, delta=0.01)
        with self.assertRaises(ValueError):
            projector("EPSG:2157")(0,515000000)
        with self.assertRaises(ValueError):
            projector("EPSG:4326")
    def fixture(self,root,assignments):
        src=root/"source.duckdb"
        ap=root/"assignments.parquet"
        with duckdb.connect(str(src)) as db:
            db.execute("CREATE TABLE ways(id BIGINT); INSERT INTO ways VALUES (11),(12)")
            db.execute("CREATE TABLE nodes(id BIGINT,lon_e7 INTEGER,lat_e7 INTEGER)")
            db.execute("INSERT INTO nodes VALUES (1,-1000000,515000000),(2,-900000,515000000),(3,-59290000,546000000),(4,-59200000,546000000)")
            db.execute("CREATE TABLE way_nodes(way_id BIGINT,ordinal BIGINT,node_id BIGINT)")
            db.execute("INSERT INTO way_nodes VALUES (11,0,1),(11,1,2),(12,0,3),(12,1,4)")
            db.execute("CREATE TABLE unresolved_refs(parent_id BIGINT)")
            db.execute("CREATE TABLE assignments(crs VARCHAR,way_id BIGINT)")
            db.executemany("INSERT INTO assignments VALUES (?,?)",assignments)
            db.sql("SELECT * FROM assignments ORDER BY crs,way_id").write_parquet(str(ap))
        return src,ap
    def test_disk_readback_and_reproducibility(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            src,ap=self.fixture(root,[("EPSG:27700",11),("EPSG:2157",12)])
            a=build(src,ap,root/"a",digest(src),digest(ap))
            b=build(src,ap,root/"b",digest(src),digest(ap))
            self.assertEqual(a["sha256"],b["sha256"])
            self.assertEqual(a["assigned_way_occurrences"],2)
            self.assertEqual(a["segment_occurrences"],2)
            self.assertFalse(a["geographic_coverage_verified"])
            self.assertFalse(a["runtime_tile"])
    def test_missing_and_duplicate_assignments(self):
        for assignments in [[("EPSG:27700",11)],
                            [("EPSG:27700",11),("EPSG:27700",11),("EPSG:2157",12)]]:
            with tempfile.TemporaryDirectory() as d:
                root=Path(d)
                src,ap=self.fixture(root,assignments)
                with self.assertRaises(ValueError):
                    build(src,ap,root/"a",digest(src),digest(ap))
if __name__=="__main__":
    unittest.main()
