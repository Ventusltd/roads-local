"""C10-02: reject same-count checkpoint identity and coordinate tampering."""
import tempfile
import unittest
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from shapely.geometry import box
from assignment_checkpoint import verify_assignment
from national_node_index import digest, project_batch, transforms
from national_topology import CODES, assignment


class AssignmentIdentityAudit(unittest.TestCase):
    def test_same_count_identity_and_coordinate_tampering(self):
        with tempfile.TemporaryDirectory() as tmp:
            source, assigned = Path(tmp) / "source", Path(tmp) / "assigned"
            source.mkdir(); assigned.mkdir()
            name = "nodes-000.parquet"
            geoms = dict(zip(CODES, [box(-2, 50, 2, 54), box(-5, 54, -2, 59),
                                    box(-5, 50, -2, 54), box(-8, 54, -5.5, 56)]))
            raw = pa.record_batch([pa.array([1, 2], type=pa.int64()),
                                   pa.array([-1000000, -59290000], type=pa.int32()),
                                   pa.array([515000000, 546000000], type=pa.int32())],
                                  names=["id", "lon_e7", "lat_e7"])
            original = project_batch(raw, transforms())
            good = assignment(original, geoms)
            pq.write_table(pa.Table.from_batches([original]), source / name)
            receipt = {"files": [{"path": name, "sha256": digest(source / name),
                                  "rows": 2}], "verified_nodes": 2}
            pq.write_table(pa.Table.from_batches([good]), assigned / name)
            self.assertEqual(verify_assignment(source, assigned, receipt, geoms), 2)
            for field, values in [("id", [1, 3]), ("lon_e7", [-1000001, -59290000])]:
                with self.subTest(field=field):
                    index = good.schema.get_field_index(field)
                    altered = good.set_column(index, field, pa.array(values, type=good.schema.field(index).type))
                    pq.write_table(pa.Table.from_batches([altered]), assigned / name)
                    self.assertEqual(pq.ParquetFile(assigned / name).metadata.num_rows, 2)
                    with self.assertRaisesRegex(ValueError, "assignment identity or mask mismatch"):
                        verify_assignment(source, assigned, receipt, geoms)
