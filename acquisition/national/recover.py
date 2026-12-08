"""Recover exact national source artifacts. Never weaken referential checks."""
import argparse
import json
from pathlib import Path
import re
import shutil
import subprocess
from source import checksums, atomic_json, utc

SOURCE = {"bytes": 2297806992,
          "md5": "e538fa39a85c452e5fac602f5acddbf8",
          "sha256": "9f6b39d5496b3ba6128642089d11048e661ac82a3c19a765526679cd0d7002d9"}


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def run(args, out, name, allowed=(0,)):
    with (out / (name + ".txt")).open("wb") as stdout, (out / (name + ".stderr")).open("wb") as stderr:
        status = subprocess.run(args, stdout=stdout, stderr=stderr, check=False).returncode
    require(status in allowed, f"{name}: exit {status}")
    return status


def ids_from_lines(lines):
    for line in lines:
        line = line.strip()
        if not line:
            continue
        token = line.split()[0]
        require(re.fullmatch(r"[nwr][1-9][0-9]*", token), f"Unexpected typed ID: {token}")
        yield token


def export_ids(source, target):
    with source.open() as src, target.open("w") as dst:
        dst.write("object_id\n")
        for ident in ids_from_lines(src):
            dst.write(ident + "\n")


def ledger(wanted, found, target):
    import duckdb
    with duckdb.connect() as db:
        db.execute("SET memory_limit='512MB'")
        db.execute("SET threads=2")
        db.execute("CREATE TABLE wanted AS SELECT DISTINCT object_id FROM read_csv(?, header=true, columns={'object_id':'VARCHAR'})", [str(wanted)])
        db.execute("CREATE TABLE found AS SELECT DISTINCT object_id FROM read_csv(?, header=true, columns={'object_id':'VARCHAR'})", [str(found)])
        db.execute("CREATE TABLE reconciled AS SELECT w.object_id, f.object_id IS NOT NULL AS found_in_original FROM wanted w LEFT JOIN found f USING(object_id)")
        counts = db.execute("SELECT count(*), count(*) FILTER (WHERE NOT found_in_original) FROM reconciled").fetchone()
        db.table("reconciled").write_parquet(str(target), compression="zstd")
        require(db.execute("SELECT count(*) FROM read_parquet(?)", [str(target)]).fetchone()[0] == counts[0], "Parquet readback mismatch")
        return dict(requested=counts[0], absent_from_original=counts[1])


def recover(raw, prior, out):
    out.mkdir(parents=True, exist_ok=True)
    report = {"status": "BLOCKED", "source_run": 47937861343, "source_artifact": 16114416817,
              "source_receipts": 16114253402, "started": utc(), "navigation_eligible": False}
    try:
        original = raw / "uk.osm.pbf"
        derivative = raw / "uk-road-topology.osm.pbf"
        src = json.loads((prior / "source-receipt.json").read_text())
        old = json.loads((prior / "road-source-receipt.json").read_text())
        require(src.get("status") == "SOURCE_BYTES_VERIFIED" and src.get("source_date_label") == "261206", "Wrong source receipt")
        require(all(src.get(k) == v for k,v in SOURCE.items()), "Wrong source metadata")
        require(checksums(original) == SOURCE, "Original source digest or length mismatch")
        require(old.get("source_sha256") == SOURCE["sha256"], "Derivative source mismatch")
        actual = checksums(derivative)
        require(all(old["road"].get(k) == v for k,v in actual.items()), "Derivative checksum mismatch")
        report.update(source=SOURCE, inherited_derivative=actual)
        report["way_node_exit"] = run(["osmium","check-refs","-i",str(derivative)],out,"way-node", (0,1))
        report["strict_before_exit"] = run(["osmium","check-refs","-r","-i",str(derivative)],out,"strict-before",(0,1))
        candidate = out / "verified-road-topology.osm.pbf"
        if report["strict_before_exit"] == 0:
            require(report["way_node_exit"] == 0, "Inconsistent reference results")
            shutil.copyfile(derivative,candidate)
        else:
            wanted = out / "wanted.csv"
            export_ids(out / "strict-before.txt", wanted)
            require(wanted.stat().st_size > len("object_id\n"), "Audit failed without typed missing IDs; inspect stderr")
            # The only permitted repair source is the pinned original PBF.
            extra = out / "extra.osm.pbf"
            report["recovery_extract_exit"] = run(["osmium","getid","-r",str(original),"-i",str(out/"strict-before.txt"),"-o",str(extra)],out,"extract",(0,1))
            require(extra.is_file(), "No recovery extraction generated")
            run(["osmium","cat",str(extra),"-f","opl"],out,"found-opl")
            found = out / "found.csv"
            export_ids(out / "found-opl.txt",found)
            report["reconciliation"] = ledger(wanted,found,out/"reference-ledger.parquet")
            # Do not hide missing source members by deleting the affected restrictions.
            if report["recovery_extract_exit"] == 0 and report["reconciliation"]["absent_from_original"] == 0:
                run(["osmium","merge",str(derivative),str(extra),"-o",str(candidate)],out,"merge")
            else:
                from quarantine import quarantine
                quarantine(original, derivative, out, candidate, report, run, require, checksums)
        run(["osmium","check-refs","-r","-i",str(candidate)],out,"strict-after")
        report["candidate"] = checksums(candidate)
        report["status"] = ("REFERENCE_VERIFIED_WITH_QUARANTINE" if "quarantine" in report else "REFERENCE_REPAIR_VERIFIED")
        # A03 national geographic partition/coverage gate still required.
    except Exception as exc:
        report["error"] = str(exc)
        raise
    finally:
        report["completed"] = utc()
        atomic_json(out/"recovery-receipt.json",report)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    for name in ("raw","prior","out"):
        p.add_argument("--"+name,type=Path,required=True)
    a=p.parse_args()
    recover(a.raw,a.prior,a.out)
