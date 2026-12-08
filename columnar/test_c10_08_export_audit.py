"""Independent canonical-reference oracle for native way Parquet records."""
import json
import tempfile
import unittest
from pathlib import Path

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except ImportError:
    pa = pq = None

# Trusted fixture: (OSM way ID, tile-local ordinal, ordered node IDs).
EXPECTED = [("9007199254740993", 0, ["11", "12", "11"]), ("9007199254740994", 1, ["21", "22"])]


def verify(rows):
    actual = []
    for row in rows:
        record = json.loads(row["record_json"])
        if row["record_type"] != "ways" or record["id"] != row["osm_id"]:
            raise ValueError("way identity mismatch")
        actual.append((row["osm_id"], row["source_ordinal"], record["nodes"]))
    if actual != EXPECTED:
        raise ValueError("canonical ordered reference/ordinal mismatch")


def fixture(mutation=None):
    rows = [dict(record_type="ways", osm_id=id_, source_ordinal=o,
                 record_json=json.dumps(dict(id=id_, nodes=nodes, tags={})))
            for id_, o, nodes in EXPECTED]
    if mutation == "reference":
        rows[0]["record_json"] = json.dumps(dict(id=EXPECTED[0][0], nodes=["11", "13", "11"], tags={}))
    elif mutation == "ordinal":
        rows[0]["source_ordinal"] = 1
    return rows


class ExportAudit(unittest.TestCase):
    def exercise(self, decode):
        verify(decode(fixture()))
        for mutation in ("reference", "ordinal"):
            with self.subTest(mutation=mutation):
                rows = decode(fixture(mutation))
                self.assertEqual(len(rows), len(EXPECTED))
                with self.assertRaisesRegex(ValueError, "canonical ordered"):
                    verify(rows)

    def test_oracle(self):
        self.exercise(lambda rows: rows)

    @unittest.skipIf(pq is None, "PyArrow not installed")
    def test_decoded_parquet(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "part-00000.parquet"
            def decode(rows):
                pq.write_table(pa.Table.from_pylist(rows), path, compression="zstd")
                self.assertEqual(pq.ParquetFile(path).metadata.num_rows, len(EXPECTED))
                return pq.ParquetFile(path).read().to_pylist()
            self.exercise(decode)
