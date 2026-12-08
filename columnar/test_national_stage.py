import json
from pathlib import Path
import tempfile
import unittest

import duckdb
import osmium
from national_stage import stage, digest

VALID = """<osm version="0.6" generator="synthetic-test">
<node id="9007199254740993" version="1" lat="54.6000001" lon="-5.9000001"><tag k="barrier" v="gate"/></node>
<node id="9007199254740994" version="1" lat="54.6000002" lon="-5.9000002"/>
<way id="7" version="1"><nd ref="9007199254740994"/><nd ref="9007199254740993"/><nd ref="9007199254740994"/>
<tag k="highway" v="path"/><tag k="foot:conditional" v="no @ (Mo-Fr 08:00-10:00)"/><tag k="name" v="Café, &quot;path&quot;"/></way>
<relation id="8" version="1"><member type="way" ref="7" role="from"/><member type="node" ref="9007199254740993" role="via"/><member type="way" ref="7" role="to"/><tag k="type" v="restriction"/></relation>
<relation id="9" version="1"><member type="relation" ref="8" role=""/><tag k="type" v="route"/></relation>
</osm>"""

class StageTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    def source(self, xml=VALID, pbf=True):
        src = self.root / "fixture.osm"
        src.write_text(xml, encoding="utf-8")
        if not pbf:
            return src
        out = self.root / "fixture.osm.pbf"
        with osmium.SimpleWriter(str(out)) as writer:
            class Copy(osmium.SimpleHandler):
                def node(self, n): writer.add_node(n)
                def way(self, w): writer.add_way(w)
                def relation(self, r): writer.add_relation(r)
            Copy().apply_file(str(src))
        return out

    def run_stage(self, src):
        dest = self.root / "result"
        receipt = stage(src, dest, digest(src), memory_limit="128MB", threads=1)
        return receipt, dest

    def test_pbf_order_ids_tags_coordinates_and_nested_relations(self):
        receipt, dest = self.run_stage(self.source())
        self.assertTrue(receipt["reference_integrity_passed"])
        self.assertFalse(receipt["navigation_allowed"])
        self.assertFalse(receipt["geographic_coverage_verified"])
        self.assertEqual(receipt["counts"], dict(nodes=2, ways=1, way_nodes=3,
                                                relations=2, relation_members=4))
        with duckdb.connect(str(dest/"canonical.duckdb"), read_only=True) as db:
            self.assertEqual(db.execute("SELECT node_id FROM way_nodes ORDER BY ordinal").fetchall(),
                             [(9007199254740994,), (9007199254740993,), (9007199254740994,)])
            self.assertEqual(db.execute("SELECT lon_e7, lat_e7 FROM nodes WHERE id=9007199254740993").fetchone(),
                             (-59000001,546000001))
            tags = json.loads(db.execute("SELECT tags FROM ways").fetchone()[0])
            self.assertEqual(tags["name"], 'Café, "path"')
            self.assertEqual(tags["foot:conditional"], "no @ (Mo-Fr 08:00-10:00)")
            self.assertEqual(db.execute("SELECT member_type,member_id,role_json FROM relation_members WHERE relation_id=9").fetchone(),
                             ("relation",8,'""'))
            self.assertEqual(db.execute("SELECT count(*) FROM read_parquet(?)",[str(dest/"unresolved_refs.parquet")]).fetchone(),(0,))
        self.assertEqual(receipt["ledger_sha256"],digest(dest/"unresolved_refs.parquet"))

    def test_missing_all_reference_types_and_repeat_occurrence(self):
        xml = VALID.replace('ref="9007199254740994"', 'ref="999"').replace(
            'type="node" ref="9007199254740993"', 'type="node" ref="998"').replace(
            'type="way" ref="7" role="to"', 'type="way" ref="997" role="to"').replace(
            'type="relation" ref="8"', 'type="relation" ref="996"')
        receipt, dest = self.run_stage(self.source(xml))
        self.assertFalse(receipt["reference_integrity_passed"])
        self.assertEqual(receipt["unresolved_occurrences"],
                         {"way:node":2,"relation:node":1,"relation:way":1,"relation:relation":1})
        with duckdb.connect() as db:
            self.assertEqual(db.execute("SELECT ordinal FROM read_parquet(?) WHERE parent_type='way' ORDER BY ordinal",
                                        [str(dest/"unresolved_refs.parquet")]).fetchall(),[(0,),(2,)])

    def test_source_digest_mismatch(self):
        src = self.source()
        with self.assertRaisesRegex(ValueError,"SHA256"):
            stage(src,self.root/"result","0"*64)
        self.assertFalse((self.root/"result").exists())

    def test_no_relations_is_valid(self):
        xml = VALID.split('<relation')[0] + "</osm>"
        receipt, _ = self.run_stage(self.source(xml))
        self.assertTrue(receipt["reference_integrity_passed"])
        self.assertEqual(receipt["counts"]["relation_members"],0)

    def test_empty_source_does_not_pass(self):
        receipt, _ = self.run_stage(self.source('<osm version="0.6" generator="test"></osm>',pbf=False))
        self.assertFalse(receipt["reference_integrity_passed"])

    def test_duplicate_source_ids_do_not_pass(self):
        xml = VALID.replace('<way id="7"', '<node id="9007199254740993" version="2" lat="54.6" lon="-5.9"/><way id="7"')
        receipt, _ = self.run_stage(self.source(xml,pbf=False))
        self.assertFalse(receipt["reference_integrity_passed"])
        self.assertEqual(receipt["duplicate_key_groups"]["nodes"],1)

if __name__ == "__main__":
    unittest.main()
