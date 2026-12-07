"""Reproduce a bounded successful acquisition without contacting Overpass.

The original ZIP and source/Parquet SHA256 are pinned by the caller.
This verifier neither assigns national partition ownership nor filters for
pedestrian eligibility. It exposes original external relation dependencies
separately for A03/A05 and produces an auditable graph inventory.
"""
import argparse
from collections import Counter
import hashlib
import json
import math
from pathlib import Path
import re
import tempfile

import duckdb
from acquire_overpass import encode, topology, query_for, bounds, PITCH, HALO, MAJOR
from pack_tile import canonical, pack

KINDS = ("nodes", "ways", "relations")
ID = re.compile(r"[1-9][0-9]*")
HEX = re.compile(r"[0-9a-f]{64}")
MAX_FILE = 32 * 1024 * 1024

def require(condition, message):
    if not condition:
        raise ValueError(message)

def sha(data):
    return hashlib.sha256(data).hexdigest()

def checked_file(root, name):
    require(isinstance(name, str) and Path(name).name == name
            and "/" not in name and chr(92) not in name, "unsafe filename")
    path = root / name
    require(path.is_file() and not path.is_symlink(), "missing or unsafe " + name)
    require(0 < path.stat().st_size <= MAX_FILE, "file size out of bounds: " + name)
    return path.read_bytes()

def exact_json(data):
    def pairs(items):
        out = {}
        for k, v in items:
            require(k not in out, "duplicate JSON key: " + k)
            out[k] = v
        return out
    def constant(token):
        raise ValueError("nonfinite JSON constant: " + token)
    return json.loads(data, object_pairs_hook=pairs, parse_constant=constant)

def positive_id(value):
    require(type(value) in (int, str) and ID.fullmatch(str(value)),
            "invalid OSM identity")
    return str(value)

def coordinate(value, limit):
    require(type(value) in (int, float) and math.isfinite(value)
            and -limit <= value <= limit, "invalid OSM coordinate")
    return value

def source_inventory(raw):
    data = exact_json(raw)
    require(isinstance(data, dict) and not data.get("remark")
            and isinstance(data.get("elements"), list), "incomplete source")
    groups = {kind: {} for kind in KINDS}
    duplicates = 0
    for item in data["elements"]:
        require(isinstance(item, dict), "invalid source element")
        kind = item.get("type", "") + "s"
        require(kind in groups, "unknown source type")
        ident = positive_id(item.get("id"))
        rec = dict(item)
        del rec["type"]
        rec["id"] = ident
        if kind == "nodes":
            coordinate(rec.get("lat"), 90)
            coordinate(rec.get("lon"), 180)
        if kind == "ways":
            require(isinstance(rec.get("nodes"), list) and len(rec["nodes"]) >= 2,
                    "invalid way node list")
            rec["nodes"] = [positive_id(n) for n in rec["nodes"]]
        if kind == "relations":
            require(isinstance(rec.get("members"), list), "invalid relation members")
            members = []
            for member in rec["members"]:
                require(isinstance(member, dict) and member.get("type") in
                        ("node", "way", "relation") and isinstance(member.get("role"), str),
                        "invalid relation member")
                members.append(dict(member, ref=positive_id(member.get("ref"))))
            rec["members"] = members
        tags = rec.get("tags", {})
        require(isinstance(tags, dict) and all(isinstance(k, str) and isinstance(v, str)
                for k, v in tags.items()), "invalid source tags")
        if ident in groups[kind]:
            require(groups[kind][ident] == rec, "conflicting duplicate source identity")
            duplicates += 1
        groups[kind][ident] = rec
    for way in groups["ways"].values():
        require(all(n in groups["nodes"] for n in way["nodes"]), "missing source way node")
    unresolved = []
    for relation in groups["relations"].values():
        for member in relation["members"]:
            kind = member["type"] + "s"
            if member["ref"] not in groups[kind]:
                unresolved.append({"relation_id": relation["id"], **member})
    return groups, duplicates, unresolved

def component_inventory(ways):
    # Connectivity by original shared node only. No pedestrian/access filter.
    parent = {}
    size = {}
    def find(n):
        while parent[n] != n:
            parent[n] = parent[parent[n]]
            n = parent[n]
        return n
    def add(n):
        if n not in parent:
            parent[n] = n
            size[n] = 1
    def union(a, b):
        add(a)
        add(b)
        a, b = find(a), find(b)
        if a != b:
            if size[a] < size[b]:
                a, b = b, a
            parent[b] = a
            size[a] += size[b]
    segments = 0
    repeated = 0
    for way in ways:
        for a, b in zip(way["nodes"], way["nodes"][1:]):
            segments += 1
            repeated += int(a == b)
            union(a, b)
    components = Counter(find(n) for n in parent)
    return {"nodes_on_local_ways": len(parent), "ordered_segments": segments,
            "repeated_endpoint_segments": repeated, "components": len(components),
            "largest_component_nodes": max(components.values(), default=0),
            "component_size_histogram": dict(sorted(Counter(components.values()).items())),
            "classification": "undirected source topology only; not pedestrian route eligibility"}

def check_checksum_index(root, expected_names):
    index = checked_file(root, "SHA256SUMS").decode("ascii")
    seen = set()
    for line in index.splitlines():
        parts = line.split("  ", 1)
        require(len(parts) == 2 and HEX.fullmatch(parts[0]), "malformed checksum line")
        digest, name = parts
        require(name in expected_names and name not in seen, "unexpected checksum member")
        require(sha(checked_file(root, name)) == digest, "checksum index mismatch: " + name)
        seen.add(name)
    require(seen == expected_names, "checksum index incomplete")

def parquet_rows(path, normalized, i, j):
    expected = [(kind, rec["id"], ordinal, i, j, canonical(rec))
                for kind in KINDS for ordinal, rec in enumerate(normalized[kind])]
    require(duckdb.__version__ == "1.3.2", "wrong DuckDB release")
    with duckdb.connect() as db:
        actual = db.execute(
            "SELECT record_type,osm_id,source_ordinal,tile_i,tile_j,record_json "
            "FROM read_parquet(?, hive_partitioning=false) ORDER BY record_type,source_ordinal",
            [str(path)]).fetchall()
        require(actual == sorted(expected, key=lambda row:(row[0],row[2])),
                "Parquet source record mismatch")
        require(db.execute("SELECT DISTINCT compression FROM parquet_metadata(?)",
                           [str(path)]).fetchall() == [("ZSTD",)], "wrong Parquet compression")
    return len(expected)

def replay(root, out, expected_source_sha, expected_parquet_sha):
    root, out = Path(root), Path(out)
    require(HEX.fullmatch(expected_source_sha) and HEX.fullmatch(expected_parquet_sha),
            "invalid pinned digest")
    manifest = exact_json(checked_file(root, "manifest.json"))
    require(manifest.get("schema") == "roads-local.vedic-tile.v1"
            and manifest.get("status") == "acquired", "not a successful source receipt")
    i,j = manifest.get("tile_i"),manifest.get("tile_j")
    require(type(i) is int and type(j) is int and manifest.get("crs") == "EPSG:27700"
            and manifest.get("pitch_m") == PITCH and manifest.get("origin") == [0,0]
            and manifest.get("halo_m") == HALO, "physical identity mismatch")
    require(manifest.get("query_bbox_swen") == list(bounds(i,j)), "source bounds mismatch")
    require(manifest.get("query") == query_for(i,j)
            and checked_file(root,"query.txt").decode("utf-8") == manifest["query"],
            "source query mismatch")
    part = manifest["parquet"]
    name = part["file"]
    require(name == f"local-{i}-{j}.parquet", "unexpected partition name")
    expected = {"manifest.json","source.json","topology.json","query.txt",
                "topology-diagnostics.json",name}
    check_checksum_index(root, expected)
    raw = checked_file(root,"source.json")
    require(sha(raw) == expected_source_sha == manifest["source_sha256"]
            and len(raw) == manifest["source_bytes"], "raw pin mismatch")
    normalized_bytes = checked_file(root,"topology.json")
    normalized = exact_json(normalized_bytes)
    require(sha(normalized_bytes) == part["source_sha256"], "normalized hash mismatch")
    require(set(normalized) == set(KINDS), "unexpected source schema")
    diagnostics = {}
    regenerated = topology(raw, diagnostics)
    require(encode(regenerated) == normalized_bytes, "normalisation not byte-reproducible")
    require(encode(diagnostics) == checked_file(root,"topology-diagnostics.json"),
            "diagnostics not byte-reproducible")
    groups, duplicates, unresolved = source_inventory(raw)
    require(not unresolved, "unresolved original relation member")
    require(not diagnostics["unsupported_relation_members"], "unsupported relation member")
    require(not diagnostics["incomplete_ways"] and not diagnostics["unresolved_relation_members"],
            "incomplete topology")
    raw_timestamp = exact_json(raw).get("osm3s",{}).get("timestamp_osm_base")
    require(isinstance(raw_timestamp, str) and raw_timestamp == manifest["source_timestamp"],
            "source timestamp mismatch")
    local = {w["id"]:w for w in normalized["ways"]}
    external = {ident:w for ident,w in groups["ways"].items() if ident not in local}
    require(set(local) == set(groups["ways"]) - set(external)
            and all(groups["ways"][ident] == w for ident,w in local.items()),
            "local way identity mismatch")
    require(set(external) == set(diagnostics["external_way_ids"])
            and all(w.get("tags",{}).get("highway") in MAJOR
                    or "highway" not in w.get("tags",{}) for w in external.values()),
            "external dependency ownership mismatch")
    require(set(w["id"] for w in normalized["nodes"]) == set(groups["nodes"])
            and all(groups["nodes"][w["id"]] == w for w in normalized["nodes"]),
            "original node identity mismatch")
    require(set(w["id"] for w in normalized["relations"]) == set(groups["relations"])
            and all(groups["relations"][w["id"]] == w for w in normalized["relations"]),
            "original relation identity mismatch")
    counts = {k:len(normalized[k]) for k in KINDS}
    require(counts == manifest["counts"] and len(external) == manifest["external_way_count"]
            and manifest["unsupported_relation_member_count"] == 0,
            "source count mismatch")
    parquet = checked_file(root,name)
    require(sha(parquet) == expected_parquet_sha == part["sha256"]
            and len(parquet) == part["bytes"], "Parquet pin mismatch")
    rows = parquet_rows(root/name, normalized, i, j)
    require(rows == part["rows"] == sum(counts.values()), "Parquet row count mismatch")
    with tempfile.TemporaryDirectory() as tmp:
        rebuilt = pack(root/"topology.json", Path(tmp)/name, i,j)
        require(rebuilt["sha256"] == expected_parquet_sha, "Parquet rebuild not byte-identical")
    dep_nodes = {n for w in external.values() for n in w["nodes"]}
    dependencies = {"schema":"roads-local.a01-relation-dependencies.v1",
                    "source_sha256":expected_source_sha,"source_timestamp":raw_timestamp,
                    "nodes":[groups["nodes"][n] for n in sorted(dep_nodes,key=int)],
                    "ways":[external[n] for n in sorted(external,key=int)],
                    "relations":[groups["relations"][n] for n in sorted(groups["relations"],key=int)],
                    "classification":"source dependency evidence, not a second national road layer"}
    dep_bytes = encode(dependencies)
    receipt = {"schema":"roads-local.a01-replay.v1","status":"verified-source-replay",
               "source_sha256":expected_source_sha,"source_timestamp":raw_timestamp,
               "normalized_sha256":sha(normalized_bytes),"parquet_sha256":expected_parquet_sha,
               "parquet_bytes":len(parquet),"parquet_rows":rows,"counts":counts,
               "tile_i":i,"tile_j":j,"crs":manifest["crs"],"pitch_m":PITCH,
               "query_bbox_swen":manifest["query_bbox_swen"],"halo_m":HALO,
               "identical_duplicate_records":duplicates,"external_ways":len(external),
               "external_dependency_nodes":len(dep_nodes),"dependencies_sha256":sha(dep_bytes),
               "highway_counts":dict(sorted(Counter(w["tags"]["highway"] for w in local.values()).items())),
               "topology":component_inventory(local.values()),"byte_identical_parquet_rebuild":True,
               "coverage":"bounded query/halo only; no complete tile or national coverage claim",
               "licence":manifest["licence"],"attribution":manifest["attribution"]}
    out.mkdir(parents=True,exist_ok=False)
    (out/"relation-dependencies.json").write_bytes(dep_bytes)
    (out/"replay-receipt.json").write_bytes(encode(receipt))
    return receipt

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root",type=Path)
    parser.add_argument("out",type=Path)
    parser.add_argument("--source-sha",required=True)
    parser.add_argument("--parquet-sha",required=True)
    args = parser.parse_args()
    replay(args.root,args.out,args.source_sha,args.parquet_sha)
