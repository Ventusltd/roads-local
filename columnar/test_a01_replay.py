"""Deterministic offline replay checks; no external calls or fixture routing claims."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from acquire_overpass import acquire
from a01_replay import (component_inventory, exact_json, positive_id,
                        source_inventory, replay, sha)

def node(i,lat=51.52,lon=-0.3):
    return {"type":"node","id":i,"lat":lat,"lon":lon}

def way(i,nodes,highway="footway"):
    return {"type":"way","id":i,"nodes":nodes,"tags":{"highway":highway}}

def relation(i,members):
    return {"type":"relation","id":i,"members":members,
            "tags":{"type":"restriction:foot"}}

def raw(elements):
    return json.dumps({"osm3s":{"timestamp_osm_base":"2026-12-07T22:41:09Z"},
                       "elements":elements}).encode()

def checksum_index(path):
    (path/"SHA256SUMS").write_text("".join(
        f"{sha(f.read_bytes())}  {f.name}\n" for f in sorted(path.iterdir())
        if f.name!="SHA256SUMS"),encoding="ascii")

class SourceReplayTests(unittest.TestCase):
    def test_invalid_identity(self):
        for ident in (0,-1,True,1.0,"01","",None):
            with self.subTest(ident=ident),self.assertRaises(ValueError):
                positive_id(ident)
        self.assertEqual(positive_id(9007199254740993),"9007199254740993")

    def test_duplicate_json_key(self):
        with self.assertRaisesRegex(ValueError,"duplicate JSON key"):
            exact_json(b'{"x":1,"x":2}')

    def test_nonfinite_json(self):
        with self.assertRaisesRegex(ValueError,"nonfinite"):
            exact_json(b'{"x":NaN}')

    def test_bad_latitude(self):
        with self.assertRaisesRegex(ValueError,"coordinate"):
            source_inventory(raw([node(1,lat=91)]))

    def test_bad_longitude(self):
        with self.assertRaisesRegex(ValueError,"coordinate"):
            source_inventory(raw([node(1,lon=181)]))

    def test_boolean_coordinate(self):
        with self.assertRaisesRegex(ValueError,"coordinate"):
            source_inventory(raw([node(1,lat=True)]))

    def test_exact_duplicate(self):
        groups,dupes,unresolved=source_inventory(raw([node(1),node(1)]))
        self.assertEqual((len(groups["nodes"]),dupes,unresolved),(1,1,[]))

    def test_conflicting_duplicate(self):
        with self.assertRaisesRegex(ValueError,"conflicting duplicate"):
            source_inventory(raw([node(1),node(1,lon=-0.2)]))

    def test_missing_way_node(self):
        with self.assertRaisesRegex(ValueError,"missing source way node"):
            source_inventory(raw([node(1),way(2,[1,3])]))

    def test_unresolved_relation_member(self):
        _,_,unresolved=source_inventory(raw([relation(4,[{"type":"way","ref":3,"role":"from"}])]))
        self.assertEqual(unresolved,[{"relation_id":"4","type":"way","ref":"3","role":"from"}])

    def test_shared_node_not_geometry(self):
        paths=[{"nodes":["1","2"]},{"nodes":["3","4"]},{"nodes":["2","5"]}]
        result=component_inventory(paths)
        self.assertEqual(result["components"],2)
        self.assertEqual(result["largest_component_nodes"],3)
        self.assertEqual(result["ordered_segments"],3)

    def test_repeated_endpoint(self):
        result=component_inventory([{"nodes":["1","1","2"]}])
        self.assertEqual(result["repeated_endpoint_segments"],1)
        self.assertEqual(result["components"],1)

    def test_empty_component_inventory(self):
        self.assertEqual(component_inventory([])["largest_component_nodes"],0)

    def fixture(self,root):
        source=raw([node(1),node(2),node(3),way(10,[1,2]),
                    way(20,[2,3],"primary"),relation(30,[
                    {"type":"way","ref":10,"role":"from"},
                    {"type":"node","ref":2,"role":"via"},
                    {"type":"way","ref":20,"role":"to"}])])
        with patch("acquire_overpass.fetch",return_value=source):
            acquire(252,88,root)
        checksum_index(root)
        return sha(source),sha((root/"local-252-88.parquet").read_bytes())

    def test_full_replay_and_dependency(self):
        with tempfile.TemporaryDirectory() as tmp:
            root,out=Path(tmp)/"input",Path(tmp)/"output"
            pins=self.fixture(root)
            result=replay(root,out,*pins)
            self.assertTrue(result["byte_identical_parquet_rebuild"])
            self.assertEqual(result["external_ways"],1)
            self.assertEqual(result["parquet_rows"],5)
            dep=json.loads((out/"relation-dependencies.json").read_bytes())
            self.assertEqual([x["id"] for x in dep["ways"]],["20"])
            self.assertEqual([x["id"] for x in dep["nodes"]],["2","3"])
            self.assertEqual(sha((out/"relation-dependencies.json").read_bytes()),result["dependencies_sha256"])

    def test_raw_tamper_even_if_index_rewritten(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/"input"
            pins=self.fixture(root)
            (root/"source.json").write_bytes((root/"source.json").read_bytes()+b" ")
            checksum_index(root)
            with self.assertRaisesRegex(ValueError,"raw pin mismatch"):
                replay(root,Path(tmp)/"output",*pins)

    def test_parquet_tamper_even_if_index_rewritten(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/"input"
            pins=self.fixture(root)
            part=root/"local-252-88.parquet"
            part.write_bytes(part.read_bytes()+b" ")
            checksum_index(root)
            with self.assertRaisesRegex(ValueError,"Parquet pin mismatch"):
                replay(root,Path(tmp)/"output",*pins)

    def test_manifest_wrong_counts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/"input"
            pins=self.fixture(root)
            m=root/"manifest.json"
            receipt=json.loads(m.read_bytes())
            receipt["counts"]["nodes"]+=1
            m.write_text(json.dumps(receipt))
            checksum_index(root)
            with self.assertRaisesRegex(ValueError,"source count mismatch"):
                replay(root,Path(tmp)/"output",*pins)

    def test_missing_checksum_entry(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)/"input"
            pins=self.fixture(root)
            index=root/"SHA256SUMS"
            index.write_text("\n".join(index.read_text().splitlines()[1:])+"\n")
            with self.assertRaisesRegex(ValueError,"index incomplete"):
                replay(root,Path(tmp)/"output",*pins)

if __name__=="__main__":
    unittest.main()
