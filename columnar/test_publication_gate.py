"""A03 publication receipt regression; synthetic fixture, not live acquisition."""
import copy
import json
import tempfile
import unittest
from pathlib import Path

from pack_tile import pack
from publication_gate import validate


class PublicationGateTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        source = self.root / "topology.json"
        source.write_text(json.dumps({
            "nodes": [{"id": "1", "lat": 51.5, "lon": -0.1},
                      {"id": "2", "lat": 51.5001, "lon": -0.1}],
            "ways": [{"id": "3", "nodes": ["1", "2"],
                      "tags": {"highway": "footway"}}],
            "relations": []}))
        part = pack(source, self.root / "local-252-88.parquet", 252, 88)
        self.entry = {
            "dataset": "fixture-only", "revision": "fixture-v1",
            "source_timestamp": "2026-12-07T00:00:00Z",
            "attribution": "synthetic fixture", "licence": "test-only",
            "crs": "EPSG:27700", "pitch_m": 2048, "origin": [0, 0],
            "tile_i": 252, "tile_j": 88,
            "bounds_projected": [252*2048, 88*2048, 253*2048, 89*2048],
            "source_sha256": part["source_sha256"],
            "counts": {"nodes": 2, "ways": 1, "relations": 0},
            "status": "published-candidate", "parquet": part}

    def test_actual_pack(self):
        validate(self.entry, self.root)

    def test_wrong_bounds(self):
        self.entry["bounds_projected"][0] += 1
        with self.assertRaisesRegex(ValueError, "projected bounds"):
            validate(self.entry, self.root)

    def test_wrong_counts_same_total(self):
        self.entry["counts"] = {"nodes": 1, "ways": 2, "relations": 0}
        with self.assertRaisesRegex(ValueError, "actual record counts"):
            validate(self.entry, self.root)

    def test_hash_mismatch(self):
        self.entry["parquet"]["sha256"] = "0"*64
        with self.assertRaisesRegex(ValueError, "checksum"):
            validate(self.entry, self.root)

    def test_missing_file(self):
        (self.root / self.entry["parquet"]["file"]).unlink()
        with self.assertRaisesRegex(ValueError, "missing parquet"):
            validate(self.entry, self.root)

    def test_query_empty_not_coverage(self):
        self.entry["status"] = "empty-query-result"
        with self.assertRaisesRegex(ValueError, "not a publication"):
            validate(self.entry, self.root)

    def test_explicit_empty_requires_evidence(self):
        self.entry["status"] = "verified-empty"
        self.entry["counts"] = {"nodes": 0, "ways": 0, "relations": 0}
        self.entry.pop("parquet")
        with self.assertRaisesRegex(ValueError, "missing empty coverage"):
            validate(self.entry, self.root)
        self.entry["coverage_evidence"] = "fixture-only evidence reference"
        validate(self.entry, self.root)

    def test_other_projection_rejected(self):
        self.entry["crs"] = "EPSG:29903"
        with self.assertRaisesRegex(ValueError, "unsupported CRS"):
            validate(self.entry, self.root)


if __name__ == "__main__":
    unittest.main()
