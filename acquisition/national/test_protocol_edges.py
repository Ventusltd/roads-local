"""Additional transfer protocol controls without live network traffic.

These tests cover the HTTP response boundary that the main source tests
intentionally do not treat as a national coverage result. A passing receipt
must mean the same thing after a resumed transfer, a provider response that
ignores the range, or a later attempt that encounters an invalid sidecar.
"""
from pathlib import Path
import tempfile
import unittest
import urllib.request
from unittest.mock import Mock

from source import (AcquisitionError, Transport, ProviderRedirect,
                    acquire, atomic_json, positive_length, MAX_BYTES,
                    usable_state, parse_md5)
from test_source import DATE, URL, PAYLOAD, MD5, Fake, Response, full, partial


class SequenceFake(Fake):
    def __init__(self, sidecars, responses=None):
        super().__init__(responses=responses)
        self.sidecars = list(sidecars)

    def get(self, url, headers=None):
        if url.endswith(".md5"):
            self.requests.append((url, headers or {}))
            return Response(self.sidecars.pop(0))
        return super().get(url, headers)


class ProtocolEdges(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.work = Path(self.tmp.name) / "work"
        self.evidence = Path(self.tmp.name) / "evidence"

    def tearDown(self):
        self.tmp.cleanup()

    def attempt(self, fake, attempts=1):
        return acquire(DATE, self.work, self.evidence, attempts,
                       fake, lambda _: None)

    def no_final(self):
        self.assertFalse((self.work / "uk.osm.pbf").exists())

    def test_content_length_budget(self):
        for raw in (None, "", "0", "-1", "1.2", "1,000", str(MAX_BYTES + 1)):
            headers = {} if raw is None else {"Content-Length": raw}
            with self.subTest(raw=raw), self.assertRaises(AcquisitionError):
                positive_length(headers)
        self.assertEqual(positive_length({"Content-Length": str(MAX_BYTES)}), MAX_BYTES)

    def test_encoded_body_rejected(self):
        response = full()
        response.headers["Content-Encoding"] = "gzip"
        with self.assertRaises(AcquisitionError):
            self.attempt(Fake(responses=[response]))
        self.no_final()

    def test_unsolicited_partial_response_rejected(self):
        with self.assertRaises(AcquisitionError):
            self.attempt(Fake(responses=[partial(0)]))
        self.no_final()

    def test_full_response_with_range_header_rejected(self):
        response = full()
        response.headers["Content-Range"] = f"bytes 0-{len(PAYLOAD)-1}/{len(PAYLOAD)}"
        with self.assertRaises(AcquisitionError):
            self.attempt(Fake(responses=[response]))
        self.no_final()

    def test_changed_sidecar_after_transfer_rejected(self):
        fake = SequenceFake([MD5.encode(), ("0"*32).encode()])
        with self.assertRaises(AcquisitionError):
            self.attempt(fake)
        self.no_final()
        self.assertFalse((self.work / "uk.osm.pbf.part").exists())

    def test_missing_validator_causes_clean_restart(self):
        response = full(PAYLOAD[:100], len(PAYLOAD))
        del response.headers["ETag"]
        fake = Fake(responses=[response, full()])
        result = self.attempt(fake, attempts=2)
        self.assertEqual(result["status"], "SOURCE_BYTES_VERIFIED")
        requests = [h for url,h in fake.requests if url == URL]
        self.assertEqual(requests, [{}, {}])

    def test_multi_range_progression(self):
        first = 80
        second = 160
        response = Response(PAYLOAD[first:second], 206, {
            "Content-Length": str(second-first), "ETag": '"stable"',
            "Content-Range": f"bytes {first}-{second-1}/{len(PAYLOAD)}"})
        fake = Fake(responses=[full(PAYLOAD[:first], len(PAYLOAD)),
                               response, partial(second)])
        result = self.attempt(fake, attempts=3)
        self.assertEqual(result["bytes"], len(PAYLOAD))
        self.assertIn((URL, {"Range": f"bytes={second}-",
                             "If-Range": '"stable"'}), fake.requests)

    def test_partial_state_rejects_invalid_metadata(self):
        valid = {"url": URL, "md5": MD5, "total": len(PAYLOAD),
                 "validator": {"kind": "ETag", "value": '"stable"'}}
        self.assertTrue(usable_state(valid, URL, MD5, 1))
        for key, value in (("total", True), ("total", MAX_BYTES + 1),
                           ("total", 0), ("url", URL + ".md5"),
                           ("md5", "0"*32), ("validator", None),
                           ("validator", {"kind": "Bad", "value": "x"})):
            with self.subTest(key=key):
                self.assertFalse(usable_state({**valid, key: value}, URL, MD5, 1))

    def test_transport_headers_and_final_url_checked(self):
        transport = Transport()
        transport.opener = Mock()
        reply = Mock()
        reply.geturl.return_value = URL
        transport.opener.open.return_value = reply
        self.assertIs(transport.get(URL, {"Range": "bytes=10-"}), reply)
        request = transport.opener.open.call_args.args[0]
        self.assertEqual(request.get_header("Accept-encoding"), "identity")
        self.assertEqual(request.get_header("Range"), "bytes=10-")
        self.assertIn("CC001-A02", request.get_header("User-agent"))
        reply.geturl.return_value = "https://unapproved.example/europe/source"
        with self.assertRaises(AcquisitionError):
            transport.get(URL)
        reply.close.assert_called_once()

    def test_redirect_cannot_leave_provider_scope(self):
        handler = ProviderRedirect()
        request = urllib.request.Request(URL)
        with self.assertRaises(AcquisitionError):
            handler.redirect_request(request, None, 302, "redirect", {},
                                     "https://unapproved.example/europe/source")

    def test_sidecar_is_bounded(self):
        with self.assertRaises(AcquisitionError):
            parse_md5(b"a"*513, "x")
        with self.assertRaises(AcquisitionError):
            parse_md5(b"\xff"*32, "x")


if __name__ == "__main__":
    unittest.main()
