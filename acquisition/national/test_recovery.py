import tempfile
import unittest
from pathlib import Path
from recover import ids_from_lines, ledger


class RecoveryTests(unittest.TestCase):
    def test_typed_ids(self):
        self.assertEqual(list(ids_from_lines(["n12\n","w23 # note","r45",""])),["n12","w23","r45"])

    def test_invalid(self):
        for value in ("12","n0","n-2","something"):
            with self.assertRaises(RuntimeError):
                list(ids_from_lines([value]))

    def test_reconcile(self):
        with tempfile.TemporaryDirectory() as root:
            p=Path(root)
            (p/"wanted.csv").write_text("object_id\nn1\nw2\nw2\nr3\n")
            (p/"found.csv").write_text("object_id\nn1\nr3\nn9\n")
            self.assertEqual(ledger(p/"wanted.csv",p/"found.csv",p/"out.parquet"),{"requested":3,"absent_from_original":1})

if __name__ == "__main__":
    unittest.main()
