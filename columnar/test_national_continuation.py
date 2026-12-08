import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import pyarrow as pa
import pyarrow.parquet as pq
from national_node_index import project_batch,transforms,digest
from national_assignment_stage import contract_for,classify_and_seal,recover
from national_topology import relation_closure
from test_national_topology import TopologyTest,geoms

class ActualPath(unittest.TestCase):
    def test_producer_consumer_checkpoint(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);source=root/"source";source.mkdir()
            raw=pa.record_batch([pa.array([1,2,3],type=pa.int64()),
                pa.array([0,-59290000,100000000],type=pa.int32()),
                pa.array([515000000,546000000,515000000],type=pa.int32())],
                names=["id","lon_e7","lat_e7"])
            name="nodes-000.parquet"
            pq.write_table(pa.Table.from_batches([project_batch(raw,transforms())]),source/name)
            receipt={"files":[{"path":name,"sha256":digest(source/name),"rows":3}],"verified_nodes":3}
            contract=contract_for("d"*40,"a"*64,"b"*64,"c"*64,3)
            produced=root/"produced"
            with patch("national_topology.FLOOR",0):
                result=classify_and_seal(source,receipt,geoms(),produced,contract)
            key=result["manifest_sha256"]
            recovered=root/"recovered";shutil.copytree(produced,recovered);shutil.rmtree(produced)
            self.assertEqual(recover(source,receipt,geoms(),recovered,contract,key)["rows"],3)
            with self.assertRaises(ValueError):
                recover(source,receipt,geoms(),recovered,contract,"e"*64)
            (recovered/"unexpected").write_text("bad")
            with self.assertRaisesRegex(ValueError,"unexpected"):
                recover(source,receipt,geoms(),recovered,contract,key)
            (recovered/"unexpected").unlink()
            (recovered/name).unlink()
            with self.assertRaises(ValueError):
                recover(source,receipt,geoms(),recovered,contract,key)

    def test_actual_indexed_owner_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);db=TopologyTest().fixture(root)
            try:
                with patch("national_topology.COUNTS",{"nodes":3,"ways":2,"relations":2,"way_nodes":4,"relation_members":4}):
                    result=relation_closure(db,root/"owner",owner_floor=0)
                self.assertEqual(result["nodes"]["owners"],3)
                import json
                receipt=json.loads((root/"owner"/"independent-audit.json").read_text())
                self.assertEqual(receipt["owners"],7)
                self.assertEqual(receipt["rows"],14)
            finally: db.close()

    def test_bounded_cell_and_export_match_original_oracle(self):
        import json
        from bounded_cell_stage import build_membership
        from national_topology import finish_ownership,QUARANTINED
        from partition_export import export_all,verify_decoded
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);a=root/"oracle";b=root/"candidate";a.mkdir();b.mkdir()
            oracle=TopologyTest().fixture(a);candidate=TopologyTest().fixture(b)
            counts={"nodes":3,"ways":2,"relations":2,"way_nodes":4,"relation_members":4}
            try:
                with patch("national_topology.COUNTS",counts):
                    relation_closure(oracle)
                    stats=build_membership(candidate,b/"cells.sqlite",counts,QUARANTINED,floor=0,block=2)
                    finish_ownership(candidate,b/"owner",owner_floor=0)
                self.assertEqual(stats["memberships"],14)
                for name in ("membership","owned","exclusions"):
                    self.assertEqual(oracle.execute(f"SELECT * FROM {name} ORDER BY ALL").fetchall(),
                                     candidate.execute(f"SELECT * FROM {name} ORDER BY ALL").fetchall())
                oa=a/"out";ob=b/"out";oa.mkdir();ob.mkdir()
                with patch("partition_export.FLOOR",0):
                    expected=export_all(oracle,oa)
                    actual=export_all(candidate,ob,cell_stage=b/"cells.sqlite")
                self.assertEqual(actual["semantic_sha256"],expected["semantic_sha256"])
                self.assertEqual(verify_decoded(ob,actual)["rows"],14)
                bad=dict(actual,semantic_sha256="0"*64)
                with self.assertRaisesRegex(ValueError,"semantic"):
                    verify_decoded(ob,bad)
            finally: oracle.close();candidate.close()

    def test_bounded_cell_rejects_noncanonical_seed(self):
        from bounded_cell_stage import build_membership
        from national_topology import QUARANTINED
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);db=TopologyTest().fixture(root,quarantine=True)
            try:
                counts={"nodes":3,"ways":2,"relations":2,"way_nodes":4,"relation_members":4}
                with self.assertRaisesRegex(ValueError,"canonical identity"):
                    build_membership(db,root/"cells.sqlite",counts,QUARANTINED,floor=0,block=2)
            finally: db.close()

    def test_way_mask_stage_and_prepared_reader_exact(self):
        from national_way_stage import prepare_way_stage
        from indexed_way_reader import prepared_rows
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);db=TopologyTest().fixture(root)
            try:
                db.execute("""CREATE TABLE assigned AS SELECT id,lon_e7,lat_e7,
                    id*100 AS gb_x_mm,id*200 AS gb_y_mm,NULL::BIGINT AS itm_x_mm,
                    NULL::BIGINT AS itm_y_mm,1::UTINYINT AS crs_mask FROM src.nodes""")
                counts={"nodes":3,"ways":2,"way_nodes":4}
                stats=prepare_way_stage(db,root/"ways.sqlite",counts,floor=0,block=2)
                rows=list(prepared_rows(root/"ways.sqlite",2,4,{},budget=2,block=2,floor=0))
                self.assertEqual(stats["refs"],4)
                self.assertEqual([r[:3] for r in rows],[(11,0,1),(11,1,2),(12,0,2),(12,1,3)])
                self.assertEqual([r[9] for r in rows],[1,1,1,1])
                db.execute("UPDATE assigned SET lon_e7=lon_e7+1 WHERE id=2")
                with self.assertRaisesRegex(ValueError,"identity mismatch"):
                    prepare_way_stage(db,root/"bad.sqlite",counts,floor=0,block=2)
            finally:db.close()

    def test_diamond_repeated_references_and_large_ids(self):
        import duckdb
        from bounded_cell_stage import build_membership
        from national_topology import finish_ownership,QUARANTINED
        from partition_export import export_all,verify_decoded
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);a=root/"oracle";b=root/"candidate";a.mkdir();b.mkdir()
            def setup(path):
                db=TopologyTest().fixture(path);db.close()
                with duckdb.connect(str(path/"src.duckdb")) as s:
                    s.execute("""INSERT INTO nodes VALUES (9007199254740993,3,515000000,'{}');
                      INSERT INTO way_nodes VALUES (11,2,1),(11,3,9007199254740993);
                      INSERT INTO relations VALUES (23,'{}'),(24,'{}');
                      INSERT INTO relation_members VALUES
                        (21,2,'relation',23,'"left"'),(22,2,'relation',23,'"right"'),
                        (24,0,'relation',21,'"parent"'),(24,1,'relation',22,'"parent"'),
                        (23,0,'node',9007199254740993,'"via"'),(23,1,'relation',21,'""');""")
                db=duckdb.connect(str(path/"scratch.duckdb"))
                db.execute("ATTACH '"+str(path/"src.duckdb")+"' AS src (READ_ONLY)")
                return db
            oracle=setup(a);candidate=setup(b)
            counts={"nodes":4,"ways":2,"relations":4,"way_nodes":6,"relation_members":10}
            try:
                with patch("national_topology.COUNTS",counts):
                    relation_closure(oracle)
                    build_membership(candidate,b/"cells.sqlite",counts,QUARANTINED,floor=0,block=2)
                    finish_ownership(candidate,b/"owner",owner_floor=0)
                self.assertEqual(oracle.execute("SELECT * FROM owned ORDER BY ALL").fetchall(),
                                 candidate.execute("SELECT * FROM owned ORDER BY ALL").fetchall())
                oa=a/"out";ob=b/"out";oa.mkdir();ob.mkdir()
                with patch("partition_export.FLOOR",0),patch("partition_export.PREFERRED",100):
                    expected=export_all(oracle,oa)
                    actual=export_all(candidate,ob,cell_stage=b/"cells.sqlite")
                self.assertEqual(actual["semantic_sha256"],expected["semantic_sha256"])
                self.assertEqual(verify_decoded(ob,actual)["rows"],20)
                self.assertGreater(actual["files"],2)
            finally: oracle.close();candidate.close()
