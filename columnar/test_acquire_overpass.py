import hashlib
import json
import pathlib
import tempfile
import unittest
from unittest.mock import patch
from acquire_overpass import acquire, topology, query_for

def raw(elements):
    return json.dumps({"elements": elements}).encode()

def node(i):
    return {"type":"node","id":i,"lat":51.52,"lon":-0.3}

def way(i, nodes, highway="footway"):
    return {"type":"way","id":i,"nodes":nodes,"tags":{"highway":highway}}

class AcquisitionDiagnostics(unittest.TestCase):
    def test_named_sets(self):
        query = query_for(252,88)
        for term in ("way(r.restr)->.restrictionWays", "node(w.allWays)->.wayNodes",
                     "node(r.restr)->.relationNodes", "(.allWays;.wayNodes;.relationNodes;.restr;)"):
            self.assertIn(term, query)

    def test_all_missing_ways_retained_before_failure(self):
        source = raw([node(1), way(3,[1,2]), way(4,[8,9],"primary")])
        with tempfile.TemporaryDirectory() as tmp:
            out = pathlib.Path(tmp)/"snapshot"
            with patch("acquire_overpass.fetch", return_value=source):
                with self.assertRaisesRegex(ValueError, "incomplete topology"):
                    acquire(252,88,out)
            self.assertEqual((out/"source.json").read_bytes(),source)
            failure = json.loads((out/"failure.json").read_bytes())
            self.assertEqual(failure["source_sha256"], hashlib.sha256(source).hexdigest())
            self.assertEqual(failure["source_bytes"],len(source))
            diag = json.loads((out/"topology-diagnostics.json").read_bytes())
            self.assertEqual(diag["incomplete_ways"], [
                {"way_id":"3","node_count":2,"missing_nodes":["2"]},
                {"way_id":"4","node_count":2,"missing_nodes":["8","9"]}])
            self.assertFalse((out/"manifest.json").exists())

    def test_dependency_and_string_identity(self):
        big = 9007199254740993
        diag = {}
        relation = {"type":"relation","id":5,"members":[
            {"type":"way","ref":4,"role":"from"},
            {"type":"node","ref":big,"role":"via"},
            {"type":"relation","ref":20,"role":"unsupported"}],
            "tags":{"type":"restriction:foot"}}
        result = topology(raw([node(1),node(big),way(3,[1,big]),way(4,[big,1],"primary"),relation]),diag)
        self.assertEqual(result["ways"][0]["nodes"],["1",str(big)])
        self.assertEqual([w["id"] for w in result["ways"]],["3"])
        self.assertEqual(diag["external_way_ids"],["4"])
        self.assertEqual(diag["unsupported_relation_members"][0]["ref"],"20")

    def test_missing_relation_member(self):
        diag = {}
        rel = {"type":"relation","id":5,"members":[{"type":"way","ref":9,"role":"from"}]}
        with self.assertRaises(ValueError):
            topology(raw([rel]),diag)
        self.assertEqual(diag["unresolved_relation_members"][0]["ref"],"9")

if __name__ == "__main__":
    unittest.main()
