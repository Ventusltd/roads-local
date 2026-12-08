"""Two physical parts of one logical cell: missing bytes must fail admission."""
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
from partition_export import digest, verify_artifact, write_part


class InventoryAudit(unittest.TestCase):
    def test_missing_physical_part_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            inventory = root / "partition-inventory.jsonl"
            with inventory.open("w") as stream:
                for part in range(2):
                    table = pa.table({"record_type": ["nodes"],
                                      "osm_id": [str(part + 1)],
                                      "primary_owner": [True]})
                    self.assertEqual(write_part(table, root, (0, 1, 2),
                                                part, stream), part + 1)
            entries = [json.loads(line) for line in inventory.read_text().splitlines()]
            self.assertEqual(len({e["tile_id"] for e in entries}), 1)
            self.assertEqual([e["part"] for e in entries], [0, 1])
            # Unrelated receipts are synthetic; the two partition files are real Parquet.
            for name in ("exclusions.parquet", "quarantine-ledger.parquet", "boundary.geojson"):
                (root / name).write_bytes(b"synthetic receipt fixture")
            receipt = {"status": "NATIONAL_TOPOLOGY_PARTITIONS_CANDIDATE_VERIFIED",
                       "boundary_sha256": digest(root / "boundary.geojson"),
                       "output": {"inventory_sha256": digest(inventory),
                                  "exclusions_sha256": digest(root / "exclusions.parquet"),
                                  "files": 2, "rows": 2,
                                  "bytes": sum(e["bytes"] for e in entries)}}
            (root / "receipt-p2.json").write_text(json.dumps(receipt))
            with patch("national_node_index.LEDGER", digest(root / "quarantine-ledger.parquet")):
                self.assertEqual(verify_artifact(root)["files"], 2)
                (root / entries[1]["path"]).unlink()
                self.assertEqual(digest(inventory), receipt["output"]["inventory_sha256"])
                with self.assertRaises(FileNotFoundError):
                    verify_artifact(root)
