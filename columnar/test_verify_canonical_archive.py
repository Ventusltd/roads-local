import copy
import hashlib
import io
import tempfile
import unittest
import zipfile
from pathlib import Path
from verify_canonical_archive import verify_stream, verify_file, verify_member, validate_receipt, COUNTS, DB

class ArchiveTest(unittest.TestCase):
    def test_stream(self):
        data=b"archive fixture"
        pin=(len(data),hashlib.sha256(data).hexdigest())
        self.assertEqual(verify_stream(io.BytesIO(data),*pin)["bytes"],len(data))
        for bad in (data[:-1],data+b"x",b"x"*len(data)):
            with self.assertRaises(ValueError): verify_stream(io.BytesIO(bad),*pin)
        with self.assertRaises(ValueError): verify_stream(io.BytesIO(data),2**31,pin[1])

    def test_file_and_member(self):
        data=b"db fixture"
        pin=(len(data),hashlib.sha256(data).hexdigest())
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)
            (p/"fixture").write_bytes(data)
            self.assertEqual(verify_file(p/"fixture",pin)["sha256"],pin[1])
            with zipfile.ZipFile(p/"test.zip","w") as z: z.writestr("canonical.duckdb",data)
            with zipfile.ZipFile(p/"test.zip") as z:
                self.assertEqual(verify_member(z,"canonical.duckdb",pin)["sha256"],pin[1])
                with self.assertRaises(ValueError): verify_member(z,"absent",pin)
            with zipfile.ZipFile(p/"test.zip","a") as z: z.writestr("other/canonical.duckdb",data)
            with zipfile.ZipFile(p/"test.zip") as z:
                with self.assertRaises(ValueError): verify_member(z,"canonical.duckdb",pin)

    def test_receipt(self):
        r={"status":"NATIONAL_STAGING_VERIFIED","counts":COUNTS.copy(),
           "outputs":{"canonical.duckdb":{"bytes":DB[0],"sha256":DB[1]}},
           "unresolved_occurrences":{},"duplicate_key_groups":{"ways":0},
           "geographic_coverage_verified":False,"navigation_allowed":False}
        validate_receipt(r)
        for k,v in (("counts",dict(COUNTS,ways=1)),("navigation_allowed",True),
                    ("geographic_coverage_verified",True),("unresolved_occurrences",{"ways":1}),
                    ("duplicate_key_groups",{"ways":1}),("outputs",{"canonical.duckdb":{"bytes":DB[0],"sha256":"bad"}})):
            bad=copy.deepcopy(r);bad[k]=v
            with self.subTest(k=k),self.assertRaises(ValueError): validate_receipt(bad)

if __name__ == "__main__": unittest.main()
