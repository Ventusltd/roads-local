"""Atomic checkpoint publication regression; payload inspection isolated."""
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from memory_lab import checkpoint


class CheckpointSealTest(unittest.TestCase):
    def test_interruption_at_atomic_publish(self):
        contract = dict(canonical_sha256="a" * 64, node_index_sha256="b" * 64,
                        boundary_sha256="c" * 64, producer_commit="d" * 40,
                        schema="assigned.v1", stage="polygon_assignment",
                        expected_rows=2, expected_schema="fixture")
        resources = dict(seconds=1, peak_rss_kib=1, sampled_spill_bytes=0)
        files = [dict(path="nodes-000.parquet", bytes=16, sha256="e" * 64, rows=2)]
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            partial = root / "checkpoint.json.partial"
            final = root / "checkpoint.json"
            with patch.object(checkpoint, "inspect", return_value=files):
                with patch.object(checkpoint.os, "replace", side_effect=OSError("interrupted")):
                    with self.assertRaisesRegex(OSError, "interrupted"):
                        checkpoint.seal(root, contract, resources)
                self.assertFalse(final.exists())
                self.assertEqual(json.loads(partial.read_text()),
                                 dict(contract=contract, files=files, resources=resources))
                trusted_sha = checkpoint.digest(partial)
                with self.assertRaisesRegex(ValueError, "manifest missing or untrusted"):
                    checkpoint.verify(root, contract, trusted_sha)
                with self.assertRaisesRegex(ValueError, "checkpoint already exists"):
                    checkpoint.seal(root, contract, resources)
                self.assertEqual(checkpoint.digest(partial), trusted_sha)
                partial.unlink()  # Explicit recovery, never implicit promotion.
                self.assertEqual(checkpoint.seal(root, contract, resources), trusted_sha)
                self.assertEqual(checkpoint.verify(root, contract, trusted_sha)["rows"], 2)
