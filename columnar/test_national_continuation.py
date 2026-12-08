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
