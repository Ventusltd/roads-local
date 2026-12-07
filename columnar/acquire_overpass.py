"""Bounded UK local-road acquisition using the GlobalGrid2050 Overpass method.
Produces one independently addressable VEDIC tile candidate per invocation.
This is not a bulk crawler or a browser/GPS-triggered public API request.
"""
import argparse
import datetime
import hashlib
import json
import pathlib
import time
import urllib.parse
import urllib.request
import urllib.error

from pyproj import Transformer
from pack_tile import pack

PITCH = 2048
HALO = 250
MAX_RAW = 32 * 1024 * 1024
MAX_PARQUET = 8 * 1024 * 1024
ENDPOINT = "https://overpass-api.de/api/interpreter"
MAJOR = {"motorway", "motorway_link", "trunk", "trunk_link", "primary", "primary_link"}


def encode(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode()


def bounds(i, j):
    # Same physical projected pitch and zero origin as VEDIC. A halo improves
    # seam acquisition; Overpass way bbox selection is not a full segment index.
    t = Transformer.from_crs(27700, 4326, always_xy=True)
    w, s, e, n = t.transform_bounds(i*PITCH-HALO, j*PITCH-HALO,
                                    (i+1)*PITCH+HALO, (j+1)*PITCH+HALO,
                                    densify_pts=21)
    if not (-9.5 <= w < e <= 3.0 and 49 <= s < n <= 62):
        raise ValueError("tile outside supported UK acquisition envelope")
    return s, w, n, e


def query_for(i, j):
    bbox = ",".join(f"{v:.7f}" for v in bounds(i,j))
    excluded = "|".join(sorted(MAJOR))
    return (f'[out:json][timeout:120];area(3600062149)->.uk;'
            f'way["highway"]["highway"!~"^({excluded})$"](area.uk)({bbox})->.local;'
            'rel(bw.local)["type"~"^restriction"]->.restr;'
            '(.local;.restr;>;);out body;')


def fetch(query):
    request = urllib.request.Request(ENDPOINT,
        data=urllib.parse.urlencode({"data":query}).encode(),
        headers={"User-Agent":"Ventus-GlobalGrid2050-Roads/1.0 (+https://github.com/Ventusltd/roads-local)",
                 "Accept":"application/json"})
    for attempt in range(2):
        try:
            with urllib.request.urlopen(request,timeout=150) as response:
                raw=response.read(MAX_RAW+1)
            if len(raw)>MAX_RAW:
                raise ValueError("source response exceeds byte budget")
            return raw
        except urllib.error.HTTPError as exc:
            # Respect rate limits; do not retry a server under load in this job.
            if exc.code in (429, 504):
                raise RuntimeError(f"Overpass busy ({exc.code}); defer acquisition") from exc
            if attempt or exc.code < 500:
                raise
        except urllib.error.URLError:
            if attempt:
                raise
        time.sleep(60)
    raise RuntimeError("source unavailable")


def topology(raw):
    data=json.loads(raw)
    if data.get("remark") or not isinstance(data.get("elements"),list):
        raise ValueError("incomplete Overpass response")
    groups={"nodes":{},"ways":{},"relations":{}}
    for element in data["elements"]:
        kind=element["type"]+"s"
        if kind not in groups:
            raise ValueError("unexpected OSM element")
        record=dict(element)
        record.pop("type")
        record["id"]=str(record["id"])
        if kind=="ways":
            if record.get("tags",{}).get("highway") in MAJOR or "highway" not in record.get("tags",{}):
                continue
            record["nodes"]=[str(x) for x in record["nodes"]]
        if kind=="relations":
            record["members"]=[dict(x,ref=str(x["ref"])) for x in record["members"]]
        prev=groups[kind].get(record["id"])
        if prev is not None and prev != record:
            raise ValueError("conflicting OSM source records")
        groups[kind][record["id"]]=record
    for way in groups["ways"].values():
        if len(way["nodes"])<2 or not all(x in groups["nodes"] for x in way["nodes"]):
            raise ValueError("incomplete way topology")
    # Major road members of restrictions are deliberately not copied into
    # the local dataset; graph integration must resolve those references.
    return {kind:sorted(records.values(),key=lambda x:int(x["id"])) for kind,records in groups.items()}


def acquire(i,j,out):
    out=pathlib.Path(out)
    if out.exists():
        raise FileExistsError(out)
    q=query_for(i,j)
    raw=fetch(q)
    groups=topology(raw)
    out.mkdir(parents=True)
    rawpath=out/"source.json"
    rawpath.write_bytes(raw)
    src=out/"topology.json"
    src.write_bytes(encode(groups))
    receipt={"schema":"roads-local.vedic-tile.v1","tile_i":i,"tile_j":j,
             "crs":"EPSG:27700","pitch_m":PITCH,"origin":[0,0],"halo_m":HALO,
             "query_bbox_swen":bounds(i,j),"query":q,"source_url":ENDPOINT,
             "source_sha256":hashlib.sha256(raw).hexdigest(),
             "source_timestamp":json.loads(raw).get("osm3s",{}).get("timestamp_osm_base"),
             "acquired_utc":datetime.datetime.now(datetime.timezone.utc).isoformat(),
             "counts":{k:len(v) for k,v in groups.items()},
             "attribution":"© OpenStreetMap contributors","licence":"ODbL-1.0",
             "licence_url":"https://www.openstreetmap.org/copyright",
             "coverage":"candidate Overpass bbox with halo; exact seam coverage not certified"}
    if groups["ways"]:
        result=pack(src,out/f"local-{i}-{j}.parquet",i,j)
        if result["bytes"]>MAX_PARQUET:
            raise ValueError("tile exceeds compressed byte budget")
        receipt["parquet"]=result
        receipt["status"]="acquired"
    else:
        receipt["status"]="empty-query-result"
    (out/"manifest.json").write_bytes(encode(receipt))
    print(json.dumps(receipt,indent=2))


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("--i",type=int,required=True)
    p.add_argument("--j",type=int,required=True)
    p.add_argument("--out",required=True)
    a=p.parse_args()
    acquire(a.i,a.j,a.out)
