"""Audit the verified source and derive a single topology-preserving road PBF.

Do not classify access eligibility here. OSM highway tags do not correspond
exactly to signed UK road numbers. Original IDs, node order, tags, and
restriction members are retained by Osmium, rather than reconstructed from
display lines. A03 receives both the original source and this derivative.
"""
from __future__ import annotations

import argparse
from collections import Counter
import json
from pathlib import Path
import re
import subprocess
import tempfile
from source import atomic_json, checksums, utc, AcquisitionError, CHUNK

MAJOR = frozenset(("motorway", "motorway_link", "trunk", "trunk_link",
                   "primary", "primary_link"))


def run(command, output):
    # Store command stdout and stderr separately, including failing evidence.
    output = Path(output)
    error = output.with_suffix(output.suffix + ".stderr")
    with output.open("wb") as out, error.open("wb") as err:
        process = subprocess.run(command, stdout=out, stderr=err, check=False)
    if process.returncode:
        raise AcquisitionError(f"{command[1]} exited {process.returncode}; see {error.name}")


def opl_counts(lines):
    kinds = Counter()
    highways = Counter()
    relation_types = Counter()
    for line in lines:
        if not line:
            continue
        fields = line.split()
        if not fields or not re.fullmatch(r"[nwr]-?[0-9]+", fields[0]):
            raise AcquisitionError("unrecognised OPL identity")
        kind = fields[0][0]
        kinds[kind] += 1
        tag_field = next((item[1:] for item in fields[1:] if item.startswith("T")), "")
        tags = {}
        for pair in tag_field.split(","):
            key, sep, value = pair.partition("=")
            if sep and key in ("highway", "type"):
                tags[key] = value
        if kind == "w" and "highway" in tags:
            highways[tags["highway"]] += 1
        if kind == "r" and "type" in tags:
            relation_types[tags["type"]] += 1
    return {"nodes": kinds["n"], "ways": kinds["w"], "relations": kinds["r"],
            "highway_classes": dict(sorted(highways.items())),
            "highway_ways": sum(highways.values()),
            "major_highway_ways": sum(highways[k] for k in MAJOR),
            "other_highway_ways": sum(v for k, v in highways.items() if k not in MAJOR),
            "relation_types": dict(sorted(relation_types.items()))}


def count_pbf(path, evidence):
    error = evidence / "road-opl.stderr"
    with error.open("wb") as err:
        proc = subprocess.Popen(["osmium", "cat", str(path), "-f", "opl"],
                                stdout=subprocess.PIPE, stderr=err, text=True,
                                encoding="utf-8", errors="strict")
        try:
            result = opl_counts(proc.stdout)
        except BaseException:
            proc.kill()
            raise
        finally:
            proc.stdout.close()
            status = proc.wait()
        if status:
            raise AcquisitionError(f"osmium cat exited {status}")
    return result


def audit(workspace, evidence):
    workspace, evidence = Path(workspace), Path(evidence)
    receipt = json.loads((evidence / "source-receipt.json").read_text())
    if receipt.get("status") != "SOURCE_BYTES_VERIFIED":
        raise AcquisitionError("no admitted source")
    original = workspace / "uk.osm.pbf"
    actual = checksums(original)
    if any(receipt.get(key) != value for key, value in actual.items()):
        raise AcquisitionError("source bytes changed after acquisition")
    report = {"schema": "cc001.a02.road-source.v1", "status": "IN_PROGRESS",
              "source_sha256": actual["sha256"], "source_bytes": actual["bytes"],
              "source_date_label": receipt["source_date_label"], "started_utc": utc(),
              "coverage": receipt["provider_declared_nations"],
              "coverage_basis": "provider declared; extract boundary and reference diagnostics retained",
              "licence": receipt["licence"], "attribution": receipt["attribution"],
              "filter": ["w/highway", "r/type=restriction*"],
              "limitations": ["not a walking eligibility decision",
                              "not an independent survey of national mapped-road completeness",
                              "no geometric snapping or invented junctions",
                              "extract boundaries may omit relation references"]}
    output = evidence / "road-source-receipt.json"
    atomic_json(output, report)
    roads = workspace / "uk-road-topology.osm.pbf"
    temporary = workspace / "uk-road-topology.tmp.osm.pbf"
    try:
        run(["osmium", "--version"], evidence / "osmium-version.txt")
        run(["osmium", "fileinfo", "-e", "-j", str(original)], evidence / "source-info.json")
        info = json.loads((evidence / "source-info.json").read_text())
        report["source_header"] = info.get("header", {})
        report["source_data"] = info.get("data", {})
        # The default tags-filter behaviour retains referenced objects.
        # Selecting every highway (including major classes) preserves links
        # between local roads and the already published display geometry.
        temporary.unlink(missing_ok=True)
        run(["osmium", "tags-filter", str(original), "w/highway",
             "r/type=restriction*", "-o", str(temporary)],
            evidence / "road-filter.txt")
        temporary.replace(roads)
        run(["osmium", "fileinfo", "-e", "-j", str(roads)], evidence / "road-info.json")
        report["road"] = checksums(roads)
        report["road"]["filename"] = roads.name
        report["counts"] = count_pbf(roads, evidence)
        if not report["counts"]["highway_ways"]:
            raise AcquisitionError("no highway ways found")
        # Verify ways and relation member references. A failure is explicit;
        # no derived graph is admitted from an incomplete extract. The
        # verified original may still be useful for A03 repair diagnostics.
        run(["osmium", "check-refs", "-r", str(roads)], evidence / "road-check-refs.txt")
        report["status"] = "ROAD_SOURCE_VERIFIED"
    except (AcquisitionError, OSError, ValueError) as exc:
        report.update(status="BLOCKED", error=str(exc)[:1000])
        raise
    finally:
        report["completed_utc"] = utc()
        atomic_json(output, report)
    print(json.dumps({"status": report["status"], "counts": report["counts"],
                      "road": report["road"]}, sort_keys=True))
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args()
    try:
        audit(args.workspace, args.evidence)
    except (AcquisitionError, OSError, ValueError) as exc:
        parser.exit(1, f"A02 audit BLOCKED: {exc}\n")


if __name__ == "__main__":
    main()
