"""Consumer-side byte and receipt gate for the A02 to A03 transfer.

This program is deliberately independent of the downloader. It accepts a
downloaded artifact directory and an evidence directory, checks an externally
pinned source digest, and rejects ambiguous or incomplete receipts. It never
fetches data, writes Parquet, changes road eligibility, or modifies the
browser. An artifact's ZIP digest is not a substitute for verifying the
actual extracted PBF files.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
from source import (AcquisitionError, NATIONS, LICENCE, PAGE, source_url,
                    parse_md5, checksums, atomic_json, utc)
from audit import MAJOR


def require(condition, reason):
    if not condition:
        raise AcquisitionError(reason)


def read_object(path):
    path = Path(path)
    require(path.is_file() and not path.is_symlink(),
            f"missing or nonregular receipt {path.name}")
    require(path.stat().st_size <= 16 * 1024 * 1024,
            f"receipt too large {path.name}")
    # Duplicate JSON object names are ambiguous and could mask a receipt
    # field. Reject them rather than silently applying last-value-wins.
    def unique(pairs):
        obj = {}
        for key, value in pairs:
            require(key not in obj, f"duplicate JSON property {key}")
            obj[key] = value
        return obj
    data = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique)
    require(isinstance(data, dict), f"invalid object {path.name}")
    return data


def valid_hash(value, length):
    return isinstance(value, str) and bool(re.fullmatch(r"[0-9a-f]{" + str(length) + "}", value))


def natural(value):
    # bool is a subclass of int in Python; it is not an object count.
    return type(value) is int and value >= 0


def verify_file(root, filename, receipt):
    path = Path(root) / filename
    require(path.is_file() and not path.is_symlink(), f"missing regular file {filename}")
    require(natural(receipt.get("bytes")) and receipt["bytes"] > 0,
            f"invalid byte length in {filename} receipt")
    require(valid_hash(receipt.get("sha256"), 64), f"invalid SHA-256 for {filename}")
    require(valid_hash(receipt.get("md5"), 32), f"invalid MD5 for {filename}")
    require(path.stat().st_size == receipt["bytes"], f"size mismatch {filename}")
    actual = checksums(path)
    require(all(receipt.get(key) == value for key, value in actual.items()),
            f"digest mismatch {filename}")
    return actual


def verify_counts(counts):
    require(isinstance(counts, dict), "missing derivative counts")
    for key in ("nodes", "ways", "relations", "highway_ways",
                "major_highway_ways", "other_highway_ways"):
        require(natural(counts.get(key)), f"invalid count {key}")
    require(counts["nodes"] > 0 and counts["ways"] > 0, "empty road topology")
    require(0 < counts["highway_ways"] <= counts["ways"], "invalid highway total")
    classes = counts.get("highway_classes")
    require(isinstance(classes, dict) and classes, "missing highway classes")
    require(all(isinstance(k, str) and k and natural(v) and v > 0
                for k, v in classes.items()), "invalid highway class entry")
    require(sum(classes.values()) == counts["highway_ways"], "highway class sum mismatch")
    require(sum(classes.get(k, 0) for k in MAJOR) == counts["major_highway_ways"],
            "major highway class sum mismatch")
    require(counts["major_highway_ways"] + counts["other_highway_ways"]
            == counts["highway_ways"], "major/local accounting mismatch")
    relation_types = counts.get("relation_types")
    require(isinstance(relation_types, dict), "missing relation type counts")
    require(all(isinstance(k, str) and k and natural(v) and v > 0
                for k, v in relation_types.items()), "invalid relation type count")
    require(sum(relation_types.values()) <= counts["relations"], "relation count mismatch")


def verify(root, evidence, expected_sha, expected_date, *, expected_road_sha, allow_fixture=False):
    root, evidence = Path(root), Path(evidence)
    require(valid_hash(expected_sha, 64), "pin the expected source SHA-256 out of band")
    require(valid_hash(expected_road_sha, 64), "pin the expected derivative SHA-256 out of band")
    src = read_object(evidence / "source-receipt.json")
    require(src.get("schema") == "cc001.a02.source.v1", "unknown source receipt")
    require(allow_fixture or not src.get("test_fixture"), "synthetic fixture is not national source evidence")
    require(src.get("status") == "SOURCE_BYTES_VERIFIED", "source not verified")
    require(src.get("provider") == "Geofabrik" and src.get("provider_index") == PAGE,
            "source provider mismatch")
    require(src.get("source_date_label") == expected_date, "source date mismatch")
    require(src.get("source_url") == source_url(expected_date), "source URL mismatch")
    require(src.get("provider_declared_nations") == NATIONS, "source coverage mismatch")
    require(src.get("licence") == "ODbL-1.0" and src.get("licence_url") == LICENCE
            and src.get("attribution") == "© OpenStreetMap contributors",
            "source licence or attribution mismatch")
    require(src.get("local_filename") == "uk.osm.pbf", "unexpected source filename")
    require(src.get("sha256") == expected_sha, "source is not the externally pinned revision")
    sidecar = evidence / "upstream.md5"
    require(sidecar.is_file() and not sidecar.is_symlink()
            and sidecar.stat().st_size <= 512, "missing or invalid provider checksum")
    require(parse_md5(sidecar.read_bytes(), source_url(expected_date).rsplit("/", 1)[-1])
            == src.get("md5") == src.get("upstream_md5"), "provider checksum mismatch")
    actual = verify_file(root, "uk.osm.pbf", src)

    road = read_object(evidence / "road-source-receipt.json")
    require(road.get("schema") == "cc001.a02.road-source.v1", "unknown derivative receipt")
    require(road.get("status") == "ROAD_SOURCE_VERIFIED", "road reference audit not passed")
    require(road.get("source_sha256") == expected_sha
            and road.get("source_bytes") == actual["bytes"]
            and road.get("source_date_label") == expected_date, "mixed source revisions")
    require(road.get("coverage") == NATIONS, "derivative coverage mismatch")
    require(road.get("licence") == src["licence"]
            and road.get("attribution") == src["attribution"], "derivative licence mismatch")
    require(road.get("filter") == ["w/highway", "r/type=restriction*"],
            "unrecognised road filter")
    derived = road.get("road")
    require(isinstance(derived, dict) and derived.get("filename") == "uk-road-topology.osm.pbf",
            "unexpected derivative filename")
    require(derived.get("sha256") == expected_road_sha,
            "derivative is not the externally pinned revision")
    road_bytes = verify_file(root, "uk-road-topology.osm.pbf", derived)
    verify_counts(road.get("counts"))
    # Check the receipt's class accounting against the independently produced
    # Osmium summary. Different Osmium versions may add fields, but this
    # candidate deliberately requires the extended current data counts.
    info = read_object(evidence / "road-info.json")
    data = info.get("data")
    require(isinstance(data, dict) and isinstance(data.get("count"), dict),
            "extended Osmium count evidence missing")
    for kind in ("nodes", "ways", "relations"):
        require(data["count"].get(kind) == road["counts"][kind],
                f"Osmium and streamed {kind} counts disagree")
    check = evidence / "road-check-refs.txt"
    check_error = evidence / "road-check-refs.txt.stderr"
    require(check.is_file() and check_error.is_file(), "reference audit evidence missing")
    # A03 may run Osmium check-refs again on the verified file. Receipt and
    # digest consistency do not authenticate the producer or certify field
    # completeness. The expected source digest is taken from a separately
    # checked exact-head acquisition receipt, not guessed from the same ZIP.
    return {"schema": "cc001.a02.consumer-verification.v1",
            "status": "RECEIPT_AND_BYTES_VERIFIED",
            "source_date_label": expected_date, "source": actual, "road": road_bytes,
            "counts": road["counts"], "provider_declared_nations": NATIONS,
            "verified_utc": utc(),
            "limits": ["receipt consistency and exact bytes only",
                       "not independent source authority authentication",
                       "not geographic partition or routing acceptance"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--expected-sha256", required=True)
    parser.add_argument("--expected-road-sha256", required=True)
    parser.add_argument("--date", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        result = verify(args.root, args.evidence, args.expected_sha256, args.date,
                        expected_road_sha=args.expected_road_sha256)
    except (AcquisitionError, OSError, ValueError) as exc:
        result = {"schema": "cc001.a02.consumer-verification.v1", "status": "BLOCKED",
                  "error": str(exc), "verified_utc": utc()}
        atomic_json(args.output, result)
        parser.exit(1, f"handoff rejected: {exc}\n")
    atomic_json(args.output, result)
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
