import copy
import tempfile
import unittest
import zipfile
from pathlib import Path
from national_execution import (COUNTS, SOURCE_SHA, SOURCE_BYTES, REMOVED, ABSENT,
                                LEDGER_SHA, member, validate_recovery, validate_stage)

class ExecutionGate(unittest.TestCase):
    def recovery(self):
        return {"status":"REFERENCE_VERIFIED_WITH_QUARANTINE",
                "candidate":{"sha256":SOURCE_SHA,"bytes":SOURCE_BYTES},
                "navigation_eligible":False,
                "quarantine":{"counts_after":dict(COUNTS),"removed_ids":list(REMOVED),
                              "source_absent_ids":list(ABSENT),"ledger":{"sha256":LEDGER_SHA}}}

    def stage(self):
        return {"reference_integrity_passed":True,"source_sha256":SOURCE_SHA,
                "source_bytes":SOURCE_BYTES,"counts":dict(COUNTS),
                "unresolved_occurrences":{},"duplicate_key_groups":{"ways":0},
                "geographic_coverage_verified":False,"navigation_allowed":False}

    def test_positive_receipts(self):
        validate_recovery(self.recovery())
        validate_stage(self.stage())

    def test_recovery_failure(self):
        for key,value in (("status","BLOCKED"),("navigation_eligible",True)):
            r=self.recovery(); r[key]=value
            with self.subTest(key=key), self.assertRaises(ValueError): validate_recovery(r)
        for key,value in (("counts_after",{}),("removed_ids",[]),("source_absent_ids",[]),
                          ("ledger",{"sha256":"bad"})):
            r=self.recovery(); r["quarantine"][key]=value
            with self.subTest(key=key), self.assertRaises(ValueError): validate_recovery(r)

    def test_stage_failure(self):
        for key,value in (("source_sha256","bad"),("source_bytes",0),
                          ("counts",dict(COUNTS,ways=0)),("reference_integrity_passed",False),
                          ("unresolved_occurrences",{"way:node":1}),("duplicate_key_groups",{"ways":1}),
                          ("geographic_coverage_verified",True),("navigation_allowed",True)):
            r=self.stage(); r[key]=value
            with self.subTest(key=key), self.assertRaises(ValueError): validate_stage(r)

    def test_zip_member(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d); z=p/"a.zip"
            with zipfile.ZipFile(z,"w") as f:
                f.writestr("../nested/receipt.json","receipt")
            member(z,"receipt.json",p/"out")
            self.assertEqual((p/"out").read_text(),"receipt")
            with self.assertRaises(ValueError): member(z,"missing",p/"bad")
            with zipfile.ZipFile(z,"a") as f:
                f.writestr("other/receipt.json","duplicate")
            with self.assertRaises(ValueError): member(z,"receipt.json",p/"bad")
            self.assertFalse((p/"bad").exists())

if __name__=="__main__":
    unittest.main()
