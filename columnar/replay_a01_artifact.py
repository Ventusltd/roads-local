"""Replay the exact A01 acquisition artifact into a physical-tile candidate.

No live queries or source refresh. No claims of complete tile coverage.
"""
import argparse
import hashlib
import json
from pathlib import Path
from zipfile import ZipFile

from pyproj import Transformer
from pack_tile import pack
from physical_partition import select_tiles, index_records
from publication_gate import validate

PINS={
    "source.json":"ef374fb93c3a47023bbe377fe4e365fd9e1e549a6812ee3d57b02843407ad3a4",
    "topology.json":"dbbd23cfb2130a44b24ef65db0e17287044b611e86f4c44b585142523e5fbe61",
    "local-252-88.parquet":"f645e4aac416a491f574cb72d4df30c6ce861582b3b93039a7eaa4b5f1e52210"}
ARCHIVE="0e2b55f103d96f814214ba460394e4e6478660e020307e88ee427b3d87ccfc6c"
TIMESTAMP="2026-12-07T22:41:09Z"
KINDS=("nodes","ways","relations")


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def encoded(data):
    return (json.dumps(data,sort_keys=True,separators=(",",":"),allow_nan=False)+"\n").encode()


def replay(archive,out):
    archive,out=Path(archive),Path(out)
    if archive.stat().st_size != 642620 or sha(archive.read_bytes())!=ARCHIVE:
        raise ValueError("A01 archive pin mismatch")
    with ZipFile(archive) as z:
        names=z.namelist()
        if len(names)!=len(set(names)):
            raise ValueError("duplicate artifact members")
        def read(name):
            matches=[n for n in names if n==name or n=="snapshot/"+name]
            if len(matches)!=1:
                raise ValueError("missing or ambiguous artifact member "+name)
            info=z.getinfo(matches[0])
            if info.file_size>32*1024*1024:
                raise ValueError("artifact member exceeds limit")
            return z.read(info)
        for name,digest in PINS.items():
            if sha(read(name))!=digest:
                raise ValueError("pinned source member mismatch "+name)
        raw=json.loads(read("source.json"))
        norm=json.loads(read("topology.json"))
        diagnostics=json.loads(read("topology-diagnostics.json"))
        receipt=json.loads(read("manifest.json"))
    if (raw.get("remark") or raw["osm3s"]["timestamp_osm_base"]!=TIMESTAMP or
        receipt["source_sha256"]!=PINS["source.json"] or
        receipt["source_timestamp"]!=TIMESTAMP or
        receipt["status"]!="acquired"):
        raise ValueError("source receipt mismatch")
    if any(diagnostics[k] for k in ("incomplete_ways","unresolved_relation_members","unsupported_relation_members")):
        raise ValueError("source diagnostics not clean")
    full={k:[] for k in KINDS}
    for row in raw["elements"]:
        r=dict(row)
        kind=r.pop("type")+"s"
        r["id"]=str(r["id"])
        if kind=="ways":
            r["nodes"]=[str(n) for n in r["nodes"]]
        if kind=="relations":
            r["members"]=[dict(m,ref=str(m["ref"])) for m in r["members"]]
        full[kind].append(r)
    raw_index=index_records(full)
    for kind in KINDS:
        if len(norm[kind])!=receipt["counts"][kind]:
            raise ValueError("normalized count mismatch")
        for r in norm[kind]:
            if raw_index[kind].get(r["id"])!=r:
                raise ValueError("normalized record differs from raw")
    primary={r["id"] for r in norm["ways"]}
    external=set(raw_index["ways"])-primary
    if len(external)!=7 or external!=set(diagnostics["external_way_ids"]):
        raise ValueError("external dependency inventory mismatch")
    project=Transformer.from_crs(4326,27700,always_xy=True).transform
    selected=select_tiles(full,primary,project,requested={(252,88)})
    if (252,88) not in selected:
        raise ValueError("expected real geometry in regression cell")
    tile=selected[(252,88)]
    out.mkdir(parents=True,exist_ok=False)
    topology=out/"topology.json"
    topology.write_bytes(encoded(tile["topology"]))
    target=out/"local-252-88.parquet"
    part=pack(topology,target,252,88)
    if part["bytes"]>8*1024*1024:
        raise ValueError("compressed tile exceeds candidate budget")
    entry={
        "schema":"roads-local.publication-candidate.v1",
        "dataset":"roads-local","revision":TIMESTAMP+"-"+PINS["source.json"],
        "representation":"complete-original-ways.v1",
        "crs":"EPSG:27700","pitch_m":2048,"origin":[0,0],
        "tile_i":252,"tile_j":88,
        "bounds_projected":[516096,180224,518144,182272],
        "source_timestamp":TIMESTAMP,"source_sha256":PINS["source.json"],
        "source_artifact_id":16112627521,"source_archive_sha256":ARCHIVE,
        "query_bbox_swen":receipt["query_bbox_swen"],
        "counts":{k:len(tile["topology"][k]) for k in KINDS},
        "attribution":receipt["attribution"],"licence":receipt["licence"],
        "licence_url":receipt["licence_url"],"status":"published-candidate",
        "coverage":"partial-source-candidate-not-complete",
        "primary_way_ids":tile["primary_way_ids"],
        "dependency_way_ids":tile["dependency_way_ids"],"parquet":part,
        "url":None,
        "limitations":["Overpass bbox/halo is not certified segment-complete",
                       "whole ways and dependencies extend outside physical tile",
                       "only this artifact's revision; no national or route claim"]}
    validate(entry,out)
    (out/"manifest.json").write_bytes(encoded(entry))
    print(json.dumps({k:v for k,v in entry.items() if not k.endswith("_way_ids")},indent=2))
    print("Primary ways:",len(tile["primary_way_ids"]),
          "Dependency ways:",len(tile["dependency_way_ids"]))
    return entry


if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("archive",type=Path)
    p.add_argument("out",type=Path)
    a=p.parse_args()
    replay(a.archive,a.out)
