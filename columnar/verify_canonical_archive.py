"""Verify the exact retained national archives without reimport or extraction."""
import argparse
import hashlib
import json
import zipfile
from pathlib import Path

PINS = {
    "national-canonical.zip": (1306800274, "afbac6639785d555f9ebdf2ce20c2ae6907e0cc57acd9cac82d26807ed3d0455"),
    "national-evidence.zip": (981604, "49bedaba0c13b0501e701595ae7660bd265cda64013c3c51a808c9130d477284"),
}
DB = (1306800128, "f1f418a9f6bad68eb3382e08a67f412dfe8acfefa242ea154f802af12e4e0da2")
LEDGER = "4211ddbc441755e41d7ccc153bb806f1fdb01352fb8ffc53df2d167eeb4acf7a"
COUNTS = {"nodes":50015599,"ways":8352871,"way_nodes":61503412,"relations":39999,"relation_members":119529}

def require(ok, msg):
    if not ok:
        raise ValueError(msg)

def verify_stream(fp, expected_size, expected_hash):
    require(0 < expected_size < 2**31, "invalid pinned size")
    h = hashlib.sha256()
    n = 0
    while chunk := fp.read(1024*1024):
        n += len(chunk)
        require(n <= expected_size, "stream exceeds pin")
        h.update(chunk)
    require(n == expected_size and h.hexdigest() == expected_hash, "stream identity mismatch")
    return {"bytes":n,"sha256":h.hexdigest()}

def verify_file(path, pin):
    require(path.is_file() and path.stat().st_size == pin[0], "file size mismatch")
    with path.open("rb") as fp:
        return verify_stream(fp,*pin)

def unique_member(z, name):
    entries = [x for x in z.infolist() if not x.is_dir() and Path(x.filename).name == name]
    require(len(entries) == 1, "missing or ambiguous ZIP member: "+name)
    return entries[0]

def verify_member(z, name, pin):
    info = unique_member(z,name)
    require(info.file_size == pin[0], "ZIP member size mismatch")
    with z.open(info) as fp:
        return verify_stream(fp,*pin)

def validate_receipt(r):
    require(r["status"] == "NATIONAL_STAGING_VERIFIED", "wrong national status")
    require(all(r["counts"][k] == v for k,v in COUNTS.items()), "wrong national counts")
    require(r["outputs"]["canonical.duckdb"] == {"bytes":DB[0],"sha256":DB[1]}, "wrong database identity")
    require(not r["unresolved_occurrences"] and not any(r["duplicate_key_groups"].values()), "reference integrity failed")
    require(r["geographic_coverage_verified"] is False and r["navigation_allowed"] is False, "unexpected navigation admission")

def verify_archives(directory):
    receipt = {"schema":"cc001-canonical-archive-v1","source_run":47957997753,
        "source_artifacts":[16123172050,16123203520],"license":"ODbL-1.0",
        "attribution":"© OpenStreetMap contributors","navigation_allowed":False,
        "geographic_coverage_verified":False,"permanent_preservation_verified":False}
    receipt["archives"] = {name:verify_file(directory/name,pin) for name,pin in PINS.items()}
    with zipfile.ZipFile(directory/"national-canonical.zip") as z:
        receipt["canonical"] = verify_member(z,"canonical.duckdb",DB)
    with zipfile.ZipFile(directory/"national-evidence.zip") as z:
        info=unique_member(z,"execution-receipt.json")
        require(info.file_size <= 1024*1024, "receipt too large")
        validate_receipt(json.loads(z.read(info)))
        ledger=unique_member(z,"quarantine-ledger.parquet")
        require(0 < ledger.file_size <= 16*1024*1024, "invalid ledger size")
        receipt["quarantine"] = verify_member(z,"quarantine-ledger.parquet",(ledger.file_size,LEDGER))
    return receipt

if __name__ == "__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("directory",type=Path)
    args=p.parse_args()
    print(json.dumps(verify_archives(args.directory),indent=2,sort_keys=True))
