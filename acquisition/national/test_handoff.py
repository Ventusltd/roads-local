"""Exercise the source receipt and actual Osmium PBF conversion offline.

Fixtures here are fictional and are never uploaded as national data. The
transport unit tests exercise fake HTTP, while these integration tests
exercise a real binary PBF, original node and way identities, and reference
closure. They specifically retain non-road dependency ways when required by
a restriction relation. No private trace, location request or public
Overpass request occurs during the suite.
"""
from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
import xml.etree.ElementTree as ET

from audit import audit
from source import (AcquisitionError, atomic_json, checksums, NATIONS,
                    PAGE, LICENCE, source_url)
from verify_handoff import verify, read_object, verify_counts

DATE = "261206"
FIXTURE = """<osm version="0.6" generator="CC001 fictional fixture">
  <node id="100" version="1" lat="51.50" lon="-0.10"/>
  <node id="101" version="1" lat="51.51" lon="-0.11">
    <tag k="barrier" v="gate"/>
    <tag k="foot" v="yes"/>
  </node>
  <node id="102" version="1" lat="51.52" lon="-0.12"/>
  <node id="103" version="1" lat="51.53" lon="-0.13"/>
  <node id="104" version="1" lat="51.54" lon="-0.14"/>
  <node id="105" version="1" lat="51.55" lon="-0.15"/>
  <node id="106" version="1" lat="51.56" lon="-0.16"/>
  <node id="107" version="1" lat="51.57" lon="-0.17"/>
  <way id="200" version="1">
    <nd ref="100"/><nd ref="101"/>
    <tag k="highway" v="primary"/>
    <tag k="oneway" v="yes"/>
    <tag k="bridge" v="yes"/>
    <tag k="layer" v="1"/>
  </way>
  <way id="201" version="1">
    <nd ref="101"/><nd ref="102"/><nd ref="103"/>
    <tag k="highway" v="residential"/>
    <tag k="access" v="private"/>
    <tag k="foot" v="yes"/>
    <tag k="foot:conditional" v="no @ (22:00-06:00)"/>
  </way>
  <way id="202" version="1">
    <nd ref="103"/><nd ref="104"/>
    <tag k="highway" v="footway"/>
    <tag k="tunnel" v="yes"/>
    <tag k="layer" v="-1"/>
  </way>
  <way id="203" version="1">
    <nd ref="104"/><nd ref="105"/>
    <tag k="highway" v="steps"/>
  </way>
  <way id="204" version="1">
    <nd ref="106"/><nd ref="107"/>
    <tag k="building" v="yes"/>
  </way>
  <way id="205" version="1">
    <nd ref="102"/><nd ref="104"/>
    <tag k="service:fixture" v="relation dependency"/>
  </way>
  <relation id="300" version="1">
    <member type="way" ref="200" role="from"/>
    <member type="node" ref="101" role="via"/>
    <member type="way" ref="201" role="to"/>
    <tag k="type" v="restriction"/>
    <tag k="restriction" v="no_left_turn"/>
  </relation>
  <relation id="301" version="1">
    <member type="way" ref="201" role="from"/>
    <member type="way" ref="205" role="via"/>
    <member type="way" ref="202" role="to"/>
    <tag k="type" v="restriction:foot"/>
    <tag k="restriction:foot" v="no_straight_on"/>
  </relation>
</osm>"""


class ReceiptCounts(unittest.TestCase):
    def setUp(self):
        self.counts = {"nodes": 5, "ways": 3, "relations": 2,
                       "highway_ways": 2, "major_highway_ways": 1,
                       "other_highway_ways": 1,
                       "highway_classes": {"primary": 1, "footway": 1},
                       "relation_types": {"restriction": 1}}

    def test_counts_valid(self):
        verify_counts(self.counts)

    def test_counts_reject_inconsistency(self):
        for key, value in (("ways", 1), ("nodes", 0), ("relations", 0),
                           ("highway_ways", 3), ("major_highway_ways", 0),
                           ("other_highway_ways", 2), ("nodes", True),
                           ("ways", -1), ("highway_classes", {"primary": 3}),
                           ("relation_types", {"restriction": 9})):
            with self.subTest(key=key, value=value):
                changed = deepcopy(self.counts)
                changed[key] = value
                with self.assertRaises(AcquisitionError):
                    verify_counts(changed)

    def test_duplicate_property_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "receipt.json"
            path.write_text('{"status":"BLOCKED","status":"ROAD_SOURCE_VERIFIED"}')
            with self.assertRaises(AcquisitionError):
                read_object(path)


@unittest.skipUnless(shutil.which("osmium"), "actual Osmium tool required")
class ActualPbf(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.directory = tempfile.TemporaryDirectory()
        cls.root = Path(cls.directory.name)
        cls.work = cls.root / "work"
        cls.evidence = cls.root / "evidence"
        cls.work.mkdir()
        cls.evidence.mkdir()
        cls.build(FIXTURE, cls.work, cls.evidence)
        cls.result = audit(cls.work, cls.evidence)
        cls.sha = cls.result["source_sha256"]
        cls.road_sha = cls.result["road"]["sha256"]

    @classmethod
    def tearDownClass(cls):
        cls.directory.cleanup()

    @staticmethod
    def build(xml, work, evidence):
        # The input uses positive IDs so the standard Osmium reference
        # checker can validate the same object identity semantics as a
        # normal snapshot. This is not a real public road dataset.
        fixture = work / "fixture.osm"
        fixture.write_text(xml, encoding="utf-8")
        source = work / "uk.osm.pbf"
        subprocess.run(["osmium", "cat", str(fixture), "-o", str(source)],
                       check=True, capture_output=True)
        hashed = checksums(source)
        (evidence / "upstream.md5").write_text(hashed["md5"] + "  united-kingdom-" + DATE + ".osm.pbf\n")
        receipt = {"schema": "cc001.a02.source.v1", "status": "SOURCE_BYTES_VERIFIED",
                   "provider": "Geofabrik", "provider_index": PAGE,
                   "source_url": source_url(DATE), "source_date_label": DATE,
                   "local_filename": "uk.osm.pbf", "provider_declared_nations": NATIONS,
                   "licence": "ODbL-1.0", "licence_url": LICENCE,
                   "attribution": "© OpenStreetMap contributors",
                   "upstream_md5": hashed["md5"], "test_fixture": True, **hashed}
        atomic_json(evidence / "source-receipt.json", receipt)
        return hashed

    def test_real_pbf_audit_and_consumer(self):
        result = verify(self.work, self.evidence, self.sha, DATE, expected_road_sha=self.road_sha, allow_fixture=True)
        self.assertEqual(result["status"], "RECEIPT_AND_BYTES_VERIFIED")
        self.assertEqual(result["counts"]["highway_classes"],
                         {"footway": 1, "primary": 1, "residential": 1, "steps": 1})
        self.assertEqual(result["counts"]["ways"], 5)
        self.assertEqual(result["counts"]["nodes"], 6)
        self.assertEqual(result["counts"]["relations"], 2)
        self.assertEqual(result["counts"]["major_highway_ways"], 1)
        self.assertEqual(result["counts"]["other_highway_ways"], 3)

    def test_original_node_order_tags_and_relation_members(self):
        xml = subprocess.run(["osmium", "cat", str(self.work / "uk-road-topology.osm.pbf"),
                              "-f", "osm"], check=True, capture_output=True).stdout
        doc = ET.fromstring(xml)
        nodes = {item.attrib["id"]: item for item in doc.findall("node")}
        ways = {item.attrib["id"]: item for item in doc.findall("way")}
        relations = {item.attrib["id"]: item for item in doc.findall("relation")}
        tags = lambda item: {tag.attrib["k"]: tag.attrib["v"] for tag in item.findall("tag")}
        self.assertEqual(set(ways), {"200", "201", "202", "203", "205"})
        self.assertEqual([item.attrib["ref"] for item in ways["201"].findall("nd")],
                         ["101", "102", "103"])
        self.assertEqual(tags(nodes["101"]), {"barrier": "gate", "foot": "yes"})
        self.assertEqual(tags(ways["200"])["bridge"], "yes")
        self.assertEqual(tags(ways["200"])["oneway"], "yes")
        self.assertEqual(tags(ways["201"])["foot:conditional"], "no @ (22:00-06:00)")
        self.assertEqual(tags(ways["201"])["access"], "private")
        self.assertEqual(tags(ways["202"])["tunnel"], "yes")
        self.assertEqual([(item.attrib["type"], item.attrib["ref"], item.attrib["role"])
                          for item in relations["300"].findall("member")],
                         [("way", "200", "from"), ("node", "101", "via"), ("way", "201", "to")])
        self.assertEqual([item.attrib["ref"] for item in relations["301"].findall("member")],
                         ["201", "205", "202"])
        self.assertNotIn("204", ways)
        self.assertEqual(set(nodes), {"100", "101", "102", "103", "104", "105"})

    def test_fixture_not_admitted_by_default(self):
        with self.assertRaisesRegex(AcquisitionError, 'synthetic fixture'):
            verify(self.work, self.evidence, self.sha, DATE, expected_road_sha=self.road_sha)

    def test_unpinned_revision_rejected(self):
        with self.assertRaises(AcquisitionError):
            verify(self.work, self.evidence, "0" * 64, DATE, expected_road_sha=self.road_sha, allow_fixture=True)

    def test_unpinned_derivative_rejected(self):
        with self.assertRaisesRegex(AcquisitionError, "derivative is not"):
            verify(self.work, self.evidence, self.sha, DATE,
                   expected_road_sha="2" * 64, allow_fixture=True)

    def test_coverage_mutation_rejected(self):
        # Even internally consistent file digests cannot establish that the
        # receipt represents the complete declared UK source when a nation
        # has disappeared from the producer's geographic scope.
        with tempfile.TemporaryDirectory() as directory:
            evidence = Path(directory) / "evidence"
            shutil.copytree(self.evidence, evidence)
            report = read_object(evidence / "source-receipt.json")
            report["provider_declared_nations"] = ["England", "Scotland", "Wales"]
            atomic_json(evidence / "source-receipt.json", report)
            with self.assertRaisesRegex(AcquisitionError, "coverage mismatch"):
                verify(self.work, evidence, self.sha, DATE,
                       expected_road_sha=self.road_sha, allow_fixture=True)

    def test_provider_sidecar_mutation_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence = Path(directory) / "evidence"
            shutil.copytree(self.evidence, evidence)
            (evidence / "upstream.md5").write_text("0" * 32)
            with self.assertRaisesRegex(AcquisitionError, "checksum mismatch"):
                verify(self.work, evidence, self.sha, DATE,
                       expected_road_sha=self.road_sha, allow_fixture=True)

    def test_mixed_road_revision_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence = Path(directory) / "evidence"
            shutil.copytree(self.evidence, evidence)
            report = read_object(evidence / "road-source-receipt.json")
            report["source_sha256"] = "1" * 64
            atomic_json(evidence / "road-source-receipt.json", report)
            with self.assertRaises(AcquisitionError):
                verify(self.work, evidence, self.sha, DATE, expected_road_sha=self.road_sha, allow_fixture=True)

    def test_corrupt_derivative_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            work = Path(directory)
            for name in ("uk.osm.pbf", "uk-road-topology.osm.pbf"):
                shutil.copy2(self.work / name, work / name)
            road = work / "uk-road-topology.osm.pbf"
            data = bytearray(road.read_bytes())
            data[-1] ^= 1
            road.write_bytes(data)
            with self.assertRaises(AcquisitionError):
                verify(work, self.evidence, self.sha, DATE, expected_road_sha=self.road_sha, allow_fixture=True)

    def test_blocked_road_audit_never_admitted(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence = Path(directory) / "evidence"
            shutil.copytree(self.evidence, evidence)
            report = read_object(evidence / "road-source-receipt.json")
            report["status"] = "BLOCKED"
            atomic_json(evidence / "road-source-receipt.json", report)
            with self.assertRaises(AcquisitionError):
                verify(self.work, evidence, self.sha, DATE, expected_road_sha=self.road_sha, allow_fixture=True)

    def test_missing_reference_is_not_invented(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            work, evidence = root / "work", root / "evidence"
            work.mkdir()
            evidence.mkdir()
            bad = FIXTURE.replace('<nd ref="103"/>', '<nd ref="999999"/>', 1)
            self.build(bad, work, evidence)
            with self.assertRaises(AcquisitionError):
                audit(work, evidence)
            report = read_object(evidence / "road-source-receipt.json")
            self.assertEqual(report["status"], "BLOCKED")
            self.assertTrue((evidence / "road-check-refs.txt.stderr").is_file())


if __name__ == "__main__":
    unittest.main()
