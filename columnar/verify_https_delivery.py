"""Unauthenticated immutable HTTPS delivery probe and consumer receipt.
A successful HTTP probe is not a browser test or coverage certification.
"""
import argparse
import json
import re
import time
from pathlib import Path
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError

from prepare_delivery import PREFIX, FILES, COVERAGE, PARQUET_SHA, sha, verify_dir

ORIGINS=("https://gridatlas.globalgrid2050.com","https://www.globalgrid2050.com")


def base_url(commit):
    if not re.fullmatch("[0-9a-f]{40}",commit):
        raise ValueError("immutable 40-character commit required")
    return "https://raw.githubusercontent.com/Ventusltd/roads-local/"+commit+"/"+PREFIX+"/"


def check_response(response,url,expected,origin):
    if response.geturl()!=url or response.status!=200:
        raise ValueError("unexpected final URL or status")
    if response.headers.get("Access-Control-Allow-Origin") not in ("*",origin):
        raise ValueError("CORS origin not allowed")
    if response.read(len(expected)+1)!=expected:
        raise ValueError("delivered bytes differ from verified candidate")


def fetch_exact(url,expected,origin):
    req=Request(url,headers={"Origin":origin,"Accept-Encoding":"identity",
                             "User-Agent":"Ventus-A03-delivery-verifier/1.0"})
    # No authentication. Allow limited propagation delays, never digest mismatch.
    for attempt in range(4):
        try:
            with urlopen(req,timeout=20) as r:
                check_response(r,url,expected,origin)
                return
        except HTTPError as exc:
            if exc.code not in (404,429,502,503,504) or attempt==3:
                raise
        except URLError:
            if attempt==3:
                raise
        time.sleep(5*(attempt+1))


def verify(commit,root,output):
    root=Path(root)
    receipt=verify_dir(root)
    base=base_url(commit)
    for origin in ORIGINS:
        for name in ("manifest.json","local-252-88.parquet"):
            fetch_exact(base+name,(root/name).read_bytes(),origin)
    # Range is not required: A04 fetches the complete admitted buffer.
    # No range-support claim is made.
    result={"schema":"roads-local.https-delivery-receipt.v1",
            "status":"https-byte-and-cors-header-verified",
            "coverage":COVERAGE,"coverageVerified":False,
            "dataset":receipt["dataset"],"revision":receipt["revision"],
            "representation":receipt["representation"],"crs":receipt["crs"],
            "pitch_m":receipt["pitch_m"],"origin":receipt["origin"],
            "commit":commit,"manifest_url":base+"manifest.json",
            "manifest_sha256":sha((root/"manifest.json").read_bytes()),
            "catalogue":[{"i":252,"j":88,"state":"data",
                          "url":base+"local-252-88.parquet",
                          "bytes":184433,"sha256":PARQUET_SHA,"coverage":"partial"}],
            "origins_checked":list(ORIGINS),"range_support":"not-tested-full-buffer",
            "browser_test":"not-executed","navigation_eligible":False,
            "attribution":receipt["attribution"],"licence":receipt["licence"]}
    Path(output).write_text(json.dumps(result,indent=2)+"\n")
    print(json.dumps(result,indent=2))


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("commit")
    p.add_argument("root")
    p.add_argument("output")
    a=p.parse_args()
    verify(a.commit,a.root,a.output)
