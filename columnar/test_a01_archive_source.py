import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from a01_archive_source import prepare, verify_preserved, verify_original

class ArchiveTests(unittest.TestCase):
    def test_wrong_archive_size(self):
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"bad.zip";p.write_bytes(b"not an archive")
            with self.assertRaisesRegex(ValueError,"size mismatch"):
                verify_original(p)

    def fixture(self,tmp):
        p=Path(tmp)/"source.zip";p.write_bytes(b"fixture")
        root=Path(tmp)/"out"
        m={"classification":"source-evidence-only","navigation_allowed":False}
        with patch("a01_archive_source.verify_original",return_value=m):
            prepare(p,root)
        return root,m

    def test_prepare_preserves_bytes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root,m=self.fixture(tmp)
            self.assertEqual((root/"original.zip").read_bytes(),b"fixture")
            self.assertEqual(json.loads((root/"receipt.json").read_text()),m)
            with patch("a01_archive_source.verify_original",return_value=m):
                self.assertEqual(verify_preserved(root),m)

    def test_receipt_tamper(self):
        with tempfile.TemporaryDirectory() as tmp:
            root,m=self.fixture(tmp)
            (root/"receipt.json").write_text('{"navigation_allowed":true}')
            with patch("a01_archive_source.verify_original",return_value=m):
                with self.assertRaisesRegex(ValueError,"receipt mismatch"):
                    verify_preserved(root)

    def test_extra_file_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root,m=self.fixture(tmp)
            (root/"extra").write_text("unwanted")
            with self.assertRaisesRegex(ValueError,"unexpected preserved"):
                verify_preserved(root)

    def test_missing_licence_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root,m=self.fixture(tmp)
            (root/"README.txt").write_text("no attribution")
            with patch("a01_archive_source.verify_original",return_value=m):
                with self.assertRaisesRegex(ValueError,"licence notice"):
                    verify_preserved(root)

if __name__=="__main__":
    unittest.main()
