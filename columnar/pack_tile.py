"""Pack one already-selected VEDIC physical tile, not the national PBF.
DuckDB conversion/readback pattern adapted from data-grid-gb repd_columnar/export.py
at ad88ffbb3711a3c80261074311c3fc92b4430a9d. Source selection is a separate stage.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re

import duckdb

KINDS = ("nodes", "ways", "relations")


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def pack(source, target, i, j):
    if duckdb.__version__ != "1.3.2":
        raise ValueError("requires pinned DuckDB 1.3.2")
    source, target = Path(source), Path(target)
    if target.exists():
        raise FileExistsError(target)
    data = json.loads(source.read_bytes())
    if set(data) != set(KINDS):
        raise ValueError("expected nodes, ways, relations")
    rows = []
    for kind in KINDS:
        seen = set()
        for ordinal, record in enumerate(data[kind]):
            ident = str(record["id"])
            if not re.fullmatch(r"[1-9][0-9]*", ident) or ident in seen:
                raise ValueError("invalid or duplicate source ID")
            seen.add(ident)
            rows.append((kind, ident, ordinal, i, j, canonical(record)))
    if not rows:
        raise ValueError("empty tile")
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        with duckdb.connect() as db:
            db.execute("SET threads=1")
            db.execute("""CREATE TABLE tile(record_type VARCHAR, osm_id VARCHAR,
                source_ordinal BIGINT, tile_i INTEGER, tile_j INTEGER,
                record_json VARCHAR, PRIMARY KEY(record_type, osm_id))""")
            db.executemany("INSERT INTO tile VALUES (?, ?, ?, ?, ?, ?)", rows)
            db.sql("SELECT * FROM tile ORDER BY record_type, source_ordinal").write_parquet(str(target), compression="zstd")
            actual = db.execute("SELECT * FROM read_parquet(?, hive_partitioning=false) ORDER BY record_type, source_ordinal", [str(target)]).fetchall()
            if actual != sorted(rows, key=lambda x: (x[0], x[2])):
                raise ValueError("full-row readback mismatch")
            if db.execute("SELECT DISTINCT compression FROM parquet_metadata(?)", [str(target)]).fetchall() != [("ZSTD",)]:
                raise ValueError("compression mismatch")
        return {"file": target.name, "tile_i": i, "tile_j": j, "rows": len(rows),
                "bytes": target.stat().st_size,
                "sha256": hashlib.sha256(target.read_bytes()).hexdigest(),
                "source_sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
                "duckdb": duckdb.__version__, "compression": "ZSTD",
                "classification": "columnar readback, not verified geographic coverage"}
    except Exception:
        target.unlink(missing_ok=True)
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("target", type=Path)
    parser.add_argument("--tile-i", type=int, required=True)
    parser.add_argument("--tile-j", type=int, required=True)
    args = parser.parse_args()
    print(json.dumps(pack(args.source, args.target, args.tile_i, args.tile_j), indent=2))
