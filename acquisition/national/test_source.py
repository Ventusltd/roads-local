"""Offline transport, failure and resume regression tests; no public requests."""
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from source import (AcquisitionError, acquire, checksums, parse_md5,
                    parse_range, source_url, check_url, validator, atomic_json,
                    transfer_once, usable_state)
from audit import opl_counts

PAYLOAD = b"synthetic PBF transport fixture, not an OSM extract" * 128
MD5 = hashlib.md5(PAYLOAD, usedforsecurity=False).hexdigest()
DATE = "261206"
URL = source_url(DATE)


class Response(io.BytesIO):
    def __init__(self, content, status=200, headers=None):
        super().__init__(content)
        self.status = status
        self.headers = headers or {}


class Fake:
    def __init__(self, data=PAYLOAD, responses=None, md5=MD5):
        self.data = data
        self.responses = list(responses or [])
        self.md5 = md5
        self.requests = []

    def get(self, url, headers=None):
        self.requests.append((url, headers or {}))
        if url.endswith(".md5"):
            return Response((self.md5 + "  united-kingdom-" + DATE + ".osm.pbf\n").encode())
        if self.responses:
            item = self.responses.pop(0)
            if isinstance(item, Exception):
                raise item
            return item
        return full(self.data)


def full(data=PAYLOAD, total=None, etag='"stable"'):
    return Response(data, headers={"Content-Length": str(total or len(data)), "ETag": etag})


def partial(offset, data=PAYLOAD, etag='"stable"', start=None, total=None):
    chunk = data[offset:]
    first = offset if start is None else start
    size = len(data) if total is None else total
    return Response(chunk, 206, {"Content-Length": str(len(chunk)), "ETag": etag,
                                 "Content-Range": f"bytes {first}-{len(data)-1}/{size}"})


class SourceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.work = self.root / "work"
        self.evidence = self.root / "evidence"

    def tearDown(self):
        self.tmp.cleanup()

    def obtain(self, fake, attempts=3):
        return acquire(DATE, self.work, self.evidence, attempts, fake, lambda _: None)

    def receipt(self):
        return json.loads((self.evidence / "source-receipt.json").read_text())

    def test_dated_source(self):
        self.assertEqual(URL, "https://download.geofabrik.de/europe/united-kingdom/united-kingdom-261206.osm.pbf")
        for bad in ("latest", "20261206", "../foo", "261332"):
            with self.subTest(bad=bad), self.assertRaises((ValueError, AcquisitionError)):
                source_url(bad)

    def test_url_scope(self):
        for bad in ("http://download.geofabrik.de/europe/a", "https://evil.example/europe/a",
                    "https://download.geofabrik.de@evil.example/europe/a",
                    "https://download.geofabrik.de:444/europe/a",
                    "https://download.geofabrik.de/other/a",
                    URL + "?x=1"):
            with self.subTest(bad=bad), self.assertRaises(AcquisitionError):
                check_url(bad)

    def test_checksum_formats(self):
        self.assertEqual(parse_md5(MD5.encode(), "x"), MD5)
        self.assertEqual(parse_md5((MD5.upper() + " *x\n").encode(), "x"), MD5)
        for bad in ("no", MD5 + " wrong", MD5 + "\n" + MD5, MD5 + " /tmp/x",
                    MD5 + " x\nextra"):
            with self.subTest(bad=bad), self.assertRaises(AcquisitionError):
                parse_md5(bad.encode(), "x")

    def test_complete_file(self):
        result = self.obtain(Fake())
        self.assertEqual(result["status"], "SOURCE_BYTES_VERIFIED")
        self.assertEqual(result["bytes"], len(PAYLOAD))
        self.assertEqual(result["sha256"], hashlib.sha256(PAYLOAD).hexdigest())
        self.assertEqual((self.work / "uk.osm.pbf").read_bytes(), PAYLOAD)
        self.assertFalse((self.work / "uk.osm.pbf.part").exists())
        self.assertIn("Northern Ireland", result["provider_declared_nations"])

    def test_resume_after_truncation(self):
        offset = 1000
        fake = Fake(responses=[full(PAYLOAD[:offset], len(PAYLOAD)), partial(offset)])
        result = self.obtain(fake)
        self.assertEqual(result["bytes"], len(PAYLOAD))
        self.assertEqual(result["attempts"][0]["partial_bytes"], offset)
        self.assertEqual(result["attempts"][0]["status"], "FAIL")
        self.assertEqual(result["attempts"][1]["status"], "PASS")
        self.assertIn((URL, {"Range": f"bytes={offset}-", "If-Range": '"stable"'}), fake.requests)

    def test_resume_across_invocations(self):
        offset = 123
        with self.assertRaises(AcquisitionError):
            self.obtain(Fake(responses=[full(PAYLOAD[:offset], len(PAYLOAD))]), attempts=1)
        self.assertEqual(self.receipt()["status"], "BLOCKED")
        fake = Fake(responses=[partial(offset)])
        self.assertEqual(self.obtain(fake)["sha256"], hashlib.sha256(PAYLOAD).hexdigest())
        self.assertIn((URL, {"Range": f"bytes={offset}-", "If-Range": '"stable"'}), fake.requests)

    def test_full_response_to_range_restarts(self):
        fake = Fake(responses=[full(PAYLOAD[:100], len(PAYLOAD)), full()])
        self.assertEqual(self.obtain(fake)["bytes"], len(PAYLOAD))
        self.assertEqual((self.work / "uk.osm.pbf").read_bytes(), PAYLOAD)

    def test_malformed_range_rejected(self):
        offset = 100
        fake = Fake(responses=[full(PAYLOAD[:offset], len(PAYLOAD)),
                               partial(offset, start=offset+1)])
        with self.assertRaises(AcquisitionError):
            self.obtain(fake, attempts=2)
        self.assertFalse((self.work / "uk.osm.pbf").exists())
        self.assertIn("range", self.receipt()["attempts"][-1]["error"])

    def test_validator_change_rejected(self):
        offset = 100
        fake = Fake(responses=[full(PAYLOAD[:offset], len(PAYLOAD)),
                               partial(offset, etag='"other"')])
        with self.assertRaises(AcquisitionError):
            self.obtain(fake, attempts=2)
        self.assertFalse((self.work / "uk.osm.pbf").exists())

    def test_wrong_checksum(self):
        fake = Fake(data=b"not the verified file")
        with self.assertRaises(AcquisitionError):
            self.obtain(fake, attempts=1)
        self.assertFalse((self.work / "uk.osm.pbf").exists())
        self.assertFalse((self.work / "uk.osm.pbf.part").exists())
        self.assertEqual(self.receipt()["status"], "BLOCKED")

    def test_connection_failure_receipt(self):
        fake = Fake(responses=[OSError("network unavailable")])
        with self.assertRaises(AcquisitionError):
            self.obtain(fake, attempts=1)
        self.assertIn("network unavailable", self.receipt()["attempts"][0]["error"])

    def test_verified_existing_no_duplicate_download(self):
        self.obtain(Fake())
        fake = Fake()
        result = self.obtain(fake)
        self.assertEqual(result["attempts"][0]["mode"], "verified-existing")
        self.assertEqual(len(fake.requests), 1)

    def test_existing_mismatch_not_overwritten(self):
        self.work.mkdir()
        final = self.work / "uk.osm.pbf"
        final.write_bytes(b"other source")
        with self.assertRaises(AcquisitionError):
            self.obtain(Fake(), attempts=1)
        self.assertEqual(final.read_bytes(), b"other source")

    def test_stale_partial_not_appended(self):
        self.work.mkdir()
        (self.work / "uk.osm.pbf.part").write_bytes(b"stale")
        atomic_json(self.work / "transfer-state.json",
                    {"url": URL, "md5": "0"*32, "total": len(PAYLOAD),
                     "validator": {"kind": "ETag", "value": '"stable"'}})
        fake = Fake()
        self.obtain(fake)
        self.assertIn((URL, {}), fake.requests)
        self.assertEqual((self.work / "uk.osm.pbf").read_bytes(), PAYLOAD)

    def test_range_bounds(self):
        self.assertEqual(parse_range("bytes 10-19/20", 10, 10, 20), 19)
        for value in ("bytes 9-19/20", "bytes 10-20/20", "bytes 10-19/*", None):
            with self.subTest(value=value), self.assertRaises(AcquisitionError):
                parse_range(value, 10, 10, 20)

    def test_weak_validator(self):
        self.assertIsNone(validator({"ETag": 'W/"weak"'}))
        self.assertEqual(validator({"ETag": 'W/"weak"', "Last-Modified": "date"}),
                         {"kind": "Last-Modified", "value": "date"})

    def test_highway_class_counts(self):
        result = opl_counts(["n1 v1 Tbarrier=gate x-0.1 y51.5\n",
                             "w11 v1 Thighway=primary Nn1,n2\n",
                             "w12 v1 Tname=Example,highway=footway Nn2,n3\n",
                             "w13 v1 Tbuilding=yes Nn1,n2\n",
                             "r99 v1 Ttype=restriction:foot Mw11@from,n2@via,w12@to\n"])
        self.assertEqual(result["nodes"], 1)
        self.assertEqual(result["ways"], 3)
        self.assertEqual(result["relations"], 1)
        self.assertEqual(result["major_highway_ways"], 1)
        self.assertEqual(result["other_highway_ways"], 1)
        self.assertEqual(result["highway_classes"], {"footway": 1, "primary": 1})
        self.assertEqual(result["relation_types"], {"restriction:foot": 1})


if __name__ == "__main__":
    unittest.main()
