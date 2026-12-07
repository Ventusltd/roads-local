"""Preserve the exact acquired public OSM source archive, not a new tile product.

An archival commit is evidence only, never a coverage or routing certificate.
The existing A03 publication lane remains the sole browser delivery authority.
"""
import argparse
import json
from pathlib import Path
from a01_cross_agent_gate import (ORIGINAL_ARCHIVE, RAW_SHA, ORIGINAL_TOPOLOGY_SHA,
                                  PART, verified_zip, verify_index)
from a01_replay import exact_json, require, sha

ORIGINAL_PARQUET_SHA = "f645e4aac416a491f574cb72d4df30c6ce861582b3b93039a7eaa4b5f1e52210"
ARCHIVE_BYTES = 642620
SOURCE_ARTIFACT = 16112627521
SOURCE_RUN = 47936738689
NAMES = {"SHA256SUMS","manifest.json","source.json","topology.json","query.txt",
         "topology-diagnostics.json",PART}

def verify_original(path):
    path = Path(path)
    require(path.is_file() and path.stat().st_size == ARCHIVE_BYTES, "original archive size mismatch")
    files = verified_zip(path, ORIGINAL_ARCHIVE, NAMES, ("","snapshot/"))
    verify_index(files)
    require(sha(files["source.json"]) == RAW_SHA, "original raw digest mismatch")
    require(sha(files["topology.json"]) == ORIGINAL_TOPOLOGY_SHA, "original topology digest mismatch")
    require(sha(files[PART]) == ORIGINAL_PARQUET_SHA, "original Parquet digest mismatch")
    m = exact_json(files["manifest.json"])
    require(m["status"] == "acquired" and m["source_sha256"] == RAW_SHA
            and m["source_timestamp"] == "2026-12-07T22:41:09Z"
            and m["source_bytes"] == len(files["source.json"]) == 1462399,
            "original source receipt mismatch")
    require(m["tile_i"] == 252 and m["tile_j"] == 88 and m["crs"] == "EPSG:27700"
            and m["pitch_m"] == 2048 and m["origin"] == [0,0],
            "original physical identity mismatch")
    require(m["licence"] == "ODbL-1.0" and m["attribution"] == "© OpenStreetMap contributors",
            "original licence or attribution missing")
    require(m["parquet"]["sha256"] == ORIGINAL_PARQUET_SHA
            and m["parquet"]["source_sha256"] == ORIGINAL_TOPOLOGY_SHA
            and m["parquet"]["bytes"] == len(files[PART]) == 251690,
            "original columnar receipt mismatch")
    return {"schema":"cc001.a01-source-archive.v1","classification":"source-evidence-only",
            "navigation_allowed":False,"coverage":"partial","source_artifact_id":SOURCE_ARTIFACT,
            "source_run_id":SOURCE_RUN,"archive_file":"original.zip","archive_bytes":ARCHIVE_BYTES,
            "archive_sha256":ORIGINAL_ARCHIVE,"source_sha256":RAW_SHA,
            "source_timestamp":m["source_timestamp"],"source_url":m["source_url"],
            "source_bytes":m["source_bytes"],"topology_sha256":ORIGINAL_TOPOLOGY_SHA,
            "parquet_sha256":ORIGINAL_PARQUET_SHA,"tile_i":252,"tile_j":88,"crs":"EPSG:27700",
            "pitch_m":2048,"origin":[0,0],"attribution":m["attribution"],"licence":m["licence"],
            "licence_url":m["licence_url"],"member_sha256":{k:sha(v) for k,v in sorted(files.items())},
            "limitations":["bounded Overpass sample, not geographic completeness",
                           "not a browser catalogue entry or permission to navigate"]}

def prepare(path, out):
    receipt = verify_original(path)
    out = Path(out)
    out.mkdir(parents=True, exist_ok=False)
    (out/"original.zip").write_bytes(Path(path).read_bytes())
    (out/"receipt.json").write_text(json.dumps(receipt,sort_keys=True,indent=2)+"\n",encoding="utf-8")
    (out/"README.txt").write_text(
        "Public OpenStreetMap source evidence. © OpenStreetMap contributors. ODbL-1.0.\n"
        "https://www.openstreetmap.org/copyright\n"
        "Exact original GitHub Actions archive, retained beyond artifact expiry.\n"
        "Partial source evidence only. Not a browser navigation dataset.\n",encoding="utf-8")
    return receipt

def verify_preserved(root):
    root = Path(root)
    require(root.is_dir() and {p.name for p in root.iterdir()} ==
            {"original.zip","receipt.json","README.txt"}, "unexpected preserved files")
    require(all(p.is_file() and not p.is_symlink() for p in root.iterdir()), "unsafe preserved file")
    actual = verify_original(root/"original.zip")
    require(exact_json((root/"receipt.json").read_bytes()) == actual, "archival receipt mismatch")
    require("ODbL-1.0" in (root/"README.txt").read_text(encoding="utf-8"), "missing licence notice")
    return actual

if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    sub=parser.add_subparsers(dest="command",required=True)
    p=sub.add_parser("prepare");p.add_argument("source",type=Path);p.add_argument("out",type=Path)
    p=sub.add_parser("verify");p.add_argument("root",type=Path)
    a=parser.parse_args()
    print(json.dumps(prepare(a.source,a.out) if a.command=="prepare" else verify_preserved(a.root),
                     sort_keys=True,indent=2))
