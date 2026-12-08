"""Execute the existing national importer against one immutable recovery.
No publication or coverage admission. Preserve recovery archive verbatim.
"""
import argparse
import hashlib
import json
import shutil
import subprocess
import sys
import threading
import time
import zipfile
from pathlib import Path

SOURCE_SHA = "1c0cbedf9e150b67d6e04923cf16756cc138a49e6208f12fa5175f8942e6b406"
SOURCE_BYTES = 595491002
ARCHIVES = {
    "topology.zip": "9c7e4d66445167ad4b5aa923478ca151e2995cefa6ace4344fb9eec6f3c9980b",
    "recovery.zip": "4db2024585a0a988e846547baf97d36121529972ca959930f736edc45e0606f8",
}
COUNTS = {"nodes": 50015599, "ways": 8352871, "relations": 39999}
REMOVED = {"r2928437", "w125804032", "w180399801"}
ABSENT = {"w316670040"}
LEDGER_SHA = "4211ddbc441755e41d7ccc153bb806f1fdb01352fb8ffc53df2d167eeb4acf7a"
IMPORTER_SHA = "db0a538a5f15a26afffaea9d1e0e8dd3e9612fbe"
RECOVERY_SHA = "b654c89cb69bd7ecf9ab0827f8c6136d8d00c522"

def require(condition, message):
    if not condition:
        raise ValueError(message)

def digest(path):
    with path.open("rb") as fp:
        return hashlib.file_digest(fp, "sha256").hexdigest()

def member(archive, name, destination):
    # Do not extract arbitrary archive paths. Require exactly one named member.
    with zipfile.ZipFile(archive) as z:
        found = [i for i in z.infolist() if not i.is_dir() and Path(i.filename).name == name]
        require(len(found) == 1, "missing or ambiguous archive member: " + name)
        with z.open(found[0]) as src, destination.open("xb") as dst:
            shutil.copyfileobj(src, dst, 1024 * 1024)

def validate_recovery(r):
    require(r["status"] == "REFERENCE_VERIFIED_WITH_QUARANTINE", "wrong recovery status")
    require(r["candidate"]["sha256"] == SOURCE_SHA and r["candidate"]["bytes"] == SOURCE_BYTES, "wrong derivative receipt")
    require(r["navigation_eligible"] is False, "unexpected navigation admission")
    q = r["quarantine"]
    require(q["counts_after"] == COUNTS, "wrong recovered counts")
    require(set(q["removed_ids"]) == REMOVED and set(q["source_absent_ids"]) == ABSENT, "wrong exclusions")
    require(q["ledger"]["sha256"] == LEDGER_SHA, "wrong quarantine ledger digest")
    return q

def validate_stage(r):
    require(r["reference_integrity_passed"] is True, "reference gate failed")
    require(r["source_sha256"] == SOURCE_SHA and r["source_bytes"] == SOURCE_BYTES, "staging source mismatch")
    require(all(r["counts"][k] == n for k, n in COUNTS.items()), "national count mismatch")
    require(not r["unresolved_occurrences"] and not any(r["duplicate_key_groups"].values()), "unresolved or duplicate objects")
    require(r["geographic_coverage_verified"] is False and r["navigation_allowed"] is False, "unexpected admission")

def run(work):
    work = work.resolve()
    evidence = work / "evidence"
    evidence.mkdir(exist_ok=False)
    report = {"schema": "cc001-national-execution-v1", "status": "BLOCKED", "source_run": 47951300994,
              "source_artifacts": [16119795839, 16118139415], "source_sha256": SOURCE_SHA,
              "importer_commit": IMPORTER_SHA, "recovery_commit": RECOVERY_SHA,
              "geographic_coverage_verified": False, "navigation_allowed": False}
    started = time.monotonic()
    stop = threading.Event()
    minimum_free = [shutil.disk_usage(work).free]
    def monitor():
        while not stop.wait(2):
            minimum_free[0] = min(minimum_free[0], shutil.disk_usage(work).free)
    watcher = threading.Thread(target=monitor, daemon=True)
    watcher.start()
    try:
        report["initial_free_bytes"] = minimum_free[0]
        require(minimum_free[0] >= 10 * 1024**3, "less than 10 GiB free; use appropriately sized runner")
        for name, expected in ARCHIVES.items():
            require(digest(work / name) == expected, "archive digest mismatch: " + name)
        src = work / "verified-road-topology.osm.pbf"
        member(work / "topology.zip", src.name, src)
        require(src.stat().st_size == SOURCE_BYTES and digest(src) == SOURCE_SHA, "derivative integrity mismatch")
        for name in ("recovery-receipt.json", "quarantine-ledger.parquet", "quarantined-original-objects.txt"):
            member(work / "recovery.zip", name, evidence / name)
        q = validate_recovery(json.loads((evidence / "recovery-receipt.json").read_text()))
        require(digest(evidence / "quarantine-ledger.parquet") == LEDGER_SHA, "quarantine ledger mismatch")
        require(digest(evidence / "quarantined-original-objects.txt") == q["original_objects"]["sha256"], "original quarantine bytes mismatch")
        dest = work / "stage"
        script = Path(__file__).with_name("national_stage.py")
        expected_importer = subprocess.check_output(["git", "show", IMPORTER_SHA + ":columnar/national_stage.py"])
        require(script.read_bytes() == expected_importer, "inherited importer modified")
        t = time.monotonic()
        with (evidence / "importer.log").open("wb") as log:
            subprocess.run(["/usr/bin/time", "-v", sys.executable, str(script), str(src), str(dest),
                            "--sha256", SOURCE_SHA, "--memory-limit", "1GB", "--threads", "2"],
                           stdout=log, stderr=subprocess.STDOUT, check=True)
        report["import_seconds"] = round(time.monotonic() - t, 3)
        staged = json.loads((dest / "receipt.json").read_text())
        validate_stage(staged)
        require(digest(dest / "unresolved_refs.parquet") == staged["ledger_sha256"], "staging ledger digest mismatch")
        import duckdb
        with duckdb.connect(str(dest / "canonical.duckdb"), read_only=True) as db:
            db.execute("SET memory_limit='1GB'")
            db.execute("SET threads=2")
            for table in ("nodes", "ways", "relations", "way_nodes", "relation_members"):
                require(db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == staged["counts"][table], "readback count mismatch: " + table)
            require(db.execute("SELECT count(*) FROM unresolved_refs").fetchone()[0] == 0, "DB unresolved refs")
            require(db.execute("SELECT count(*) FROM read_parquet(?)", [str(dest / "unresolved_refs.parquet")]).fetchone()[0] == 0, "Parquet unresolved refs")
            got = {row[0] for row in db.execute("SELECT object_id FROM read_parquet(?)", [str(evidence / "quarantine-ledger.parquet")]).fetchall()}
            require(got == REMOVED | ABSENT, "quarantine IDs mismatch")
            for typed in got:
                table = {"w": "ways", "r": "relations"}[typed[0]]
                require(db.execute(f"SELECT count(*) FROM {table} WHERE id=?", [int(typed[1:])]).fetchone()[0] == 0, "quarantined object present")
                if typed[0] == "w":
                    require(db.execute("SELECT count(*) FROM way_nodes WHERE way_id=?", [int(typed[1:])]).fetchone()[0] == 0, "excluded way references present")
                else:
                    require(db.execute("SELECT count(*) FROM relation_members WHERE relation_id=?", [int(typed[1:])]).fetchone()[0] == 0, "excluded relation references present")
        report["counts"] = staged["counts"]
        report["unresolved_occurrences"] = staged["unresolved_occurrences"]
        report["duplicate_key_groups"] = staged["duplicate_key_groups"]
        report["outputs"] = {name: {"bytes": (dest / name).stat().st_size, "sha256": digest(dest / name)}
                             for name in ("canonical.duckdb", "receipt.json", "unresolved_refs.parquet")}
        report["status"] = "NATIONAL_STAGING_VERIFIED"
    except Exception as exc:
        report["error"] = str(exc)
        raise
    finally:
        stop.set()
        watcher.join()
        report["minimum_sampled_free_bytes"] = min(minimum_free[0], shutil.disk_usage(work).free)
        report["final_free_bytes"] = shutil.disk_usage(work).free
        report["elapsed_seconds"] = round(time.monotonic() - started, 3)
        (evidence / "execution-receipt.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
        print(json.dumps(report, sort_keys=True), flush=True)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("work", type=Path)
    run(parser.parse_args().work)
