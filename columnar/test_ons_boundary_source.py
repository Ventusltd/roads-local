import unittest
from unittest.mock import patch
from pathlib import Path
import tempfile
import json
import requests
from ons_boundary_source import official_url,cooldown,fetch,ProviderDenied,RetrievalFailed,MAX_BYTES

class Response:
    def __init__(self,status,headers=None,chunks=()):
        self.status_code=status;self.headers=headers or {};self.url="https://hub.arcgis.com/test";self.chunks=chunks
    def __enter__(self):return self
    def __exit__(self,*a):return False
    def iter_content(self,size):yield from self.chunks

class Session:
    def __init__(self,responses):self.responses=iter(responses);self.calls=0
    def get(self,*a,**kw):self.calls+=1;return next(self.responses)

class BoundaryRetrievalTests(unittest.TestCase):
    def test_approved_urls(self):
        self.assertTrue(official_url("https://hub.arcgis.com/api/download"))
        for url in ["http://hub.arcgis.com/test","https://arcgis.com.example.org/x","https://user@hub.arcgis.com/x"]:
            with self.assertRaises(ValueError):official_url(url)
    def test_retry_cooldown(self):
        self.assertEqual(cooldown("20",15),20)
        with self.assertRaises(ProviderDenied):cooldown("121",15)
    @patch("ons_boundary_source.time.sleep")
    def test_transient_then_exact_bytes(self,sleep):
        with tempfile.TemporaryDirectory() as d:
            target=Path(d)/"source.zip";events=[]
            session=Session([Response(504),Response(200,chunks=[b"abc",b"def"])])
            result=fetch(session,"https://hub.arcgis.com/test",target,events)
            self.assertEqual(target.read_bytes(),b"abcdef")
            self.assertEqual(result["bytes"],6);self.assertEqual(session.calls,2)
            self.assertEqual([e["status"] for e in events],[504,200])
    @patch("ons_boundary_source.time.sleep")
    def test_denial_no_retry(self,sleep):
        with tempfile.TemporaryDirectory() as d:
            session=Session([Response(403),Response(200,chunks=[b"x"])])
            with self.assertRaises(ProviderDenied):fetch(session,"https://hub.arcgis.com/test",Path(d)/"x",[])
            self.assertEqual(session.calls,1)
    @patch("ons_boundary_source.time.sleep")
    def test_oversize_cleanup(self,sleep):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"x"
            with self.assertRaises(ValueError):fetch(Session([Response(200,chunks=[b"abc"])]),"https://hub.arcgis.com/test",p,[],max_bytes=2)
            self.assertFalse(p.exists());self.assertFalse(p.with_suffix(".partial").exists())
    @patch("ons_boundary_source.time.sleep")
    def test_rate_limit_exhaustion_stops_fallback(self,sleep):
        with tempfile.TemporaryDirectory() as d:
            with self.assertRaises(ProviderDenied):fetch(Session([Response(429),Response(429)]),"https://hub.arcgis.com/test",Path(d)/"x",[])

if __name__=="__main__":unittest.main()
