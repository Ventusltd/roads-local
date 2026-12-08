import sqlite3,tempfile,unittest
from pathlib import Path
from unittest.mock import patch
import duckdb
from indexed_ownership import ORACLE,reduce_owners
from national_topology import relation_closure
from test_national_topology import TopologyTest

class Ownership(unittest.TestCase):
    def setup_db(self,p):
        d=duckdb.connect(str(p/"db.duckdb"))
        d.execute("""CREATE TABLE membership(crs UTINYINT,i INTEGER,j INTEGER,kind VARCHAR,id BIGINT,geometric BOOLEAN);
        INSERT INTO membership VALUES
         (1,-5,0,'ways',9007199254740997,true),(0,-8,2,'ways',9007199254740997,false),
         (0,9,-2,'ways',9007199254740997,true),(0,9,-3,'ways',9007199254740997,true),
         (1,-5,0,'nodes',9007199254740997,false),(0,1,1,'nodes',9007199254740997,false),
         (0,-1,-2,'relations',1,true),(1,1,1,'relations',1,false);""")
        return d
    def test_global_geometry_preference_and_typed_identity(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)
            with self.setup_db(p) as d:
                expect=d.execute(ORACLE+" ORDER BY kind,id,crs,i,j").fetchall()
                a=reduce_owners(d,p/"stage",block=2,floor=0)
                self.assertEqual(d.execute("SELECT * FROM owned ORDER BY kind,id,crs,i,j").fetchall(),expect)
                self.assertEqual(a["owners"],3)
                self.assertEqual(a["rows"],8)
                self.assertEqual(a["shards"],4)
                self.assertLessEqual(a["largest_shard"],1000000)
    def test_duplicate_and_conflicting_geometry_rejected(self):
        for g in (True,False):
            with tempfile.TemporaryDirectory() as t:
                p=Path(t)
                with self.setup_db(p) as d:
                    d.execute("INSERT INTO membership VALUES (1,-5,0,'ways',9007199254740997,?)",[g])
                    with self.assertRaises(sqlite3.IntegrityError):reduce_owners(d,p/"stage",floor=0)
                    self.assertEqual(d.execute("SELECT count(*) FROM information_schema.tables WHERE table_name='owned'").fetchone()[0],0)
    def test_null_geometry_rejected(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)
            with self.setup_db(p) as d:
                d.execute("UPDATE membership SET geometric=NULL WHERE kind='nodes'")
                with self.assertRaises(sqlite3.IntegrityError):reduce_owners(d,p/"stage",floor=0)
    def test_actual_cyclic_relation_path(self):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)
            with TopologyTest().fixture(p) as d:
                with patch("national_topology.COUNTS",{"nodes":3,"ways":2,"relations":2,"way_nodes":4,"relation_members":4}):
                    counts=relation_closure(d,p/"owner-stage",owner_floor=0)
                self.assertEqual(counts["ways"]["owners"],2)
                self.assertEqual(counts["nodes"]["duplicates"],3)
                self.assertEqual(d.execute("SELECT * FROM owned ORDER BY kind,id,crs,i,j").fetchall(),d.execute(ORACLE+" ORDER BY kind,id,crs,i,j").fetchall())
