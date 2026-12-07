"""A03 immutable sample delivery gate; no acquisition or coverage promotion."""
import argparse
import hashlib
import json
import re
import shutil
from pathlib import Path
from zipfile import ZipFile

from publication_gate import validate
from physical_partition import index_records

ARCHIVE_SHA = "3b2f58857508ebd35b7ada1c67cfa314ee7d59a146ac03c06c1b39f4c884d37e"
ARCHIVE_BYTES = 311260
PARQUET_SHA = "e244a3ffe616ea706bbf7b2247131712aafbf94c5b788c4ef96b65fc12ae6d89"
TOPOLOGY_SHA = "1fd0445449f70a8d2fbd2882c6678b7042bfc59141d93896446da3512c0eb425"
SOURCE_SHA = "ef374fb93c3a47023bbe377fe4e365fd9e1e549a6812ee3d57b02843407ad3a4"
FILES = ("local-252-88.parquet", "topology.json", "manifest.json", "SHA256SUMS")
COVERAGE = "partial-source-candidate-not-complete"
REVISION = "2026-12-07T22:41:09Z-" + SOURCE_SHA
PREFIX = "published/cc001-a03/252-88/" + PARQUET_SHA


def sha(data):
    return hashlib.sha256(data).hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def verify_dir(directory):
    root = Path(directory)
    require(all((root / name).is_file() and not (root / name).is_symlink()
                for name in FILES), "missing candidate files")
    parquet = root / FILES[0]
    topology = root / FILES[1]
    require(parquet.stat().st_size == 184433 and sha(parquet.read_bytes()) == PARQUET_SHA,
            "wrong candidate Parquet")
    require(sha(topology.read_bytes()) == TOPOLOGY_SHA, "wrong candidate topology")
    receipt = json.loads((root / "manifest.json").read_bytes())
    require(receipt["coverage"] == COVERAGE and receipt["url"] is None,
            "candidate coverage or URL improperly promoted")
    require(receipt["dataset"] == "roads-local" and receipt["revision"] == REVISION
            and receipt["representation"] == "complete-original-ways.v1"
            and receipt["source_sha256"] == SOURCE_SHA
            and (receipt["tile_i"], receipt["tile_j"]) == (252,88),
            "wrong candidate identity")
    require(receipt["parquet"]["sha256"] == PARQUET_SHA
            and receipt["parquet"]["source_sha256"] == TOPOLOGY_SHA,
            "wrong candidate manifest hashes")
    require(receipt["counts"] == {"nodes":5682,"ways":1577,"relations":9},
            "wrong candidate count")
    require(receipt["attribution"] == "© OpenStreetMap contributors"
            and receipt["licence"] == "ODbL-1.0", "missing source attribution")
    validate(receipt, root)
    groups = index_records(json.loads(topology.read_bytes()))
    primary = receipt["primary_way_ids"]
    dependency = receipt["dependency_way_ids"]
    require(len(primary) == 1572 and len(dependency) == 5
            and not set(primary) & set(dependency)
            and set(primary + dependency) == set(groups["ways"]), "invalid way roles")
    # Compare exact record objects to the pinned selected topology, not counts alone.
    import duckdb
    with duckdb.connect() as db:
        rows = db.execute("SELECT record_type, osm_id, record_json FROM read_parquet(?)",
                          [str(parquet)]).fetchall()
    require(len(rows) == 7268, "wrong row count")
    for kind, ident, payload in rows:
        require(json.loads(payload) == groups[kind][ident], "source record mismatch")
    # Strict original checksum list; reject path tricks and omissions.
    checks = {}
    for line in (root / "SHA256SUMS").read_text().splitlines():
        digest, name = line.split("  ", 1)
        require(name in FILES[:3] and name not in checks
                and re.fullmatch("[0-9a-f]{64}", digest), "invalid checksum inventory")
        checks[name] = digest
    require(set(checks) == set(FILES[:3]), "incomplete checksum inventory")
    for name,digest in checks.items():
        require(sha((root/name).read_bytes()) == digest, "checksum inventory mismatch")
    return receipt


def prepare(archive, out):
    archive, out = Path(archive), Path(out)
    require(archive.stat().st_size == ARCHIVE_BYTES and
            sha(archive.read_bytes()) == ARCHIVE_SHA, "wrong A03 archive")
    with ZipFile(archive) as z:
        require(len(z.namelist()) == len(set(z.namelist())), "duplicate ZIP member")
        require(set(z.namelist()) == set(FILES), "unexpected archive files")
        require(all(0 < z.getinfo(n).file_size <= 8*1024*1024 for n in FILES),
                "unexpected member size")
        out.mkdir(parents=True, exist_ok=False)
        try:
            for name in FILES:
                (out/name).write_bytes(z.read(name))
            verify_dir(out)
        except Exception:
            shutil.rmtree(out)
            raise
    print(json.dumps({"status":"verified-local-candidate","path":str(out),
                      "coverage":COVERAGE,"bytes":184433,"sha256":PARQUET_SHA}))
    return out


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("archive",type=Path)
    p.add_argument("out",type=Path)
    a = p.parse_args()
    prepare(a.archive,a.out)
