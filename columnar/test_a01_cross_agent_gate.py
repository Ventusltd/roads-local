import copy
import json
from pathlib import Path
import tempfile
import unittest
from zipfile import ZipFile

from a01_cross_agent_gate import validate_lineage, verified_zip, verify_index
from a01_replay import sha

def fixture():
    nodes=[{"id":str(n),"lat":51.5,"lon":-0.3} for n in (1,2,3,4)]
    ways=[{"id":"10","nodes":["1","2"],"tags":{"highway":"footway"}},
          {"id":"11","nodes":["2","3"],"tags":{"highway":"primary"}},
          {"id":"12","nodes":["3","4"],"tags":{"highway":"residential"}}]
    rels=[{"id":"20","members":[{"type":"way","ref":"10","role":"from"},
          {"type":"node","ref":"2","role":"via"},{"type":"way","ref":"11","role":"to"}],
          "tags":{"type":"restriction"}}]
    raw={"elements":[dict(rec,type=typ) for typ,records in
         (("node",nodes),("way",ways),("relation",rels)) for rec in records]}
    norm={"nodes":nodes,"ways":[ways[0],ways[2]],"relations":rels}
    selected={"nodes":nodes[:3],"ways":ways[:2],"relations":rels}
    manifest={"primary_way_ids":["10"],"dependency_way_ids":["11"],
              "counts":{"nodes":3,"ways":2,"relations":1}}
    return json.dumps(raw).encode(),copy.deepcopy(norm),copy.deepcopy(selected),manifest

class LineageTests(unittest.TestCase):
    def test_valid(self):
        result=validate_lineage(*fixture())
        self.assertEqual(result["original_records_equal"],6)
        self.assertEqual(result["dependency_ways"],1)

    def test_fabricated_coordinate(self):
        raw,norm,selected,m=fixture()
        selected["nodes"][0]["lat"]=51.51
        with self.assertRaisesRegex(ValueError,"source record differs"):
            validate_lineage(raw,norm,selected,m)

    def test_way_order_changed(self):
        raw,norm,selected,m=fixture()
        selected["ways"][0]["nodes"].reverse()
        with self.assertRaisesRegex(ValueError,"source record differs"):
            validate_lineage(raw,norm,selected,m)

    def test_primary_external_disallowed(self):
        raw,norm,selected,m=fixture()
        m["primary_way_ids"]=["11"]
        m["dependency_way_ids"]=["10"]
        with self.assertRaisesRegex(ValueError,"primary not in"):
            validate_lineage(raw,norm,selected,m)

    def test_dependency_removed(self):
        raw,norm,selected,m=fixture()
        selected["ways"].pop()
        m["dependency_way_ids"]=[]
        m["counts"]["ways"]=1
        with self.assertRaisesRegex(ValueError,"dependency way closure"):
            validate_lineage(raw,norm,selected,m)

    def test_relation_removed(self):
        raw,norm,selected,m=fixture()
        selected["relations"]=[]
        m["counts"]["relations"]=0
        with self.assertRaisesRegex(ValueError,"restriction relation mismatch"):
            validate_lineage(raw,norm,selected,m)

    def test_missing_node(self):
        raw,norm,selected,m=fixture()
        selected["nodes"].pop()
        m["counts"]["nodes"]=2
        with self.assertRaisesRegex(ValueError,"dependency node closure"):
            validate_lineage(raw,norm,selected,m)

    def test_duplicate_roles(self):
        raw,norm,selected,m=fixture()
        m["primary_way_ids"]=["10","10"]
        with self.assertRaisesRegex(ValueError,"duplicate way role"):
            validate_lineage(raw,norm,selected,m)

    def test_overlap_roles(self):
        raw,norm,selected,m=fixture()
        m["dependency_way_ids"]=["10","11"]
        with self.assertRaisesRegex(ValueError,"way roles"):
            validate_lineage(raw,norm,selected,m)

    def test_extra_unrelated_record(self):
        raw,norm,selected,m=fixture()
        selected["nodes"].append(norm["nodes"][3])
        m["counts"]["nodes"]=4
        with self.assertRaisesRegex(ValueError,"dependency node closure"):
            validate_lineage(raw,norm,selected,m)

    def test_archive_pin(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"a.zip"
            with ZipFile(p,"w") as z:z.writestr("data.json","{}")
            digest=sha(p.read_bytes())
            self.assertEqual(verified_zip(p,digest,{"data.json"}),{"data.json":b"{}"})
            with self.assertRaisesRegex(ValueError,"digest mismatch"):
                verified_zip(p,"0"*64,{"data.json"})

    def test_archive_path_refused(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"a.zip"
            with ZipFile(p,"w") as z:z.writestr("../data.json","{}")
            with self.assertRaisesRegex(ValueError,"unexpected archive member"):
                verified_zip(p,sha(p.read_bytes()),{"data.json"})

    def test_duplicate_alias_refused(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"a.zip"
            with ZipFile(p,"w") as z:
                z.writestr("data.json","{}")
                z.writestr("candidate/data.json","{}")
            with self.assertRaisesRegex(ValueError,"duplicate archive member"):
                verified_zip(p,sha(p.read_bytes()),{"data.json"},("","candidate/"))

    def test_index_cannot_omit_member(self):
        files={"a":b"1","b":b"2","SHA256SUMS":(sha(b"1")+"  a\n").encode()}
        with self.assertRaisesRegex(ValueError,"index incomplete"):
            verify_index(files)

    def test_index_cannot_hide_changed_bytes(self):
        files={"a":b"2","SHA256SUMS":(sha(b"1")+"  a\n").encode()}
        with self.assertRaisesRegex(ValueError,"index mismatch"):
            verify_index(files)

if __name__=="__main__":
    unittest.main()
