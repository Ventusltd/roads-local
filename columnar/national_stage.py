"""A03 canonical, disk-backed OSM staging. No geographic coverage admission.

Stream a locally recovered derivative (never download). CSV is temporary
transport, not the publication format. The database is the input for the
existing VEDIC partition and Parquet publication stages.
"""
import argparse
import csv
import hashlib
import json
from pathlib import Path

import duckdb
import osmium

SCHEMAS = {
    "nodes": {"id": "BIGINT", "lon_e7": "INTEGER", "lat_e7": "INTEGER", "tags": "VARCHAR"},
    "ways": {"id": "BIGINT", "tags": "VARCHAR"},
    "way_nodes": {"way_id": "BIGINT", "ordinal": "BIGINT", "node_id": "BIGINT"},
    "relations": {"id": "BIGINT", "tags": "VARCHAR"},
    "relation_members": {"relation_id": "BIGINT", "ordinal": "BIGINT",
                         "member_type": "VARCHAR", "member_id": "BIGINT", "role_json": "VARCHAR"},
}
MEMBER_TYPES = {"n": "node", "w": "way", "r": "relation"}

def digest(path):
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()

def canon(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False,
                      separators=(",", ":"), allow_nan=False)

def positive(value):
    if not 0 < value < 2**63:
        raise ValueError(f"invalid OSM identifier: {value}")
    return value

class Stream(osmium.SimpleHandler):
    def __init__(self, writers):
        super().__init__()
        self.w = writers

    def node(self, n):
        if not n.location.valid():
            raise ValueError(f"invalid node location {n.id}")
        lon, lat = round(n.location.lon * 10**7), round(n.location.lat * 10**7)
        if not (-1800000000 <= lon <= 1800000000 and -900000000 <= lat <= 900000000):
            raise ValueError(f"invalid coordinates {n.id}")
        self.w["nodes"].writerow((positive(n.id), lon, lat, canon(dict(n.tags))))

    def way(self, w):
        ident = positive(w.id)
        self.w["ways"].writerow((ident, canon(dict(w.tags))))
        for ordinal, node in enumerate(w.nodes):
            self.w["way_nodes"].writerow((ident, ordinal, positive(node.ref)))

    def relation(self, r):
        ident = positive(r.id)
        self.w["relations"].writerow((ident, canon(dict(r.tags))))
        for ordinal, member in enumerate(r.members):
            self.w["relation_members"].writerow((ident, ordinal,
                MEMBER_TYPES[member.type], positive(member.ref), canon(member.role)))

def stage(source, destination, expected_sha256, memory_limit="1GB", threads=2):
    """Produce durable DB and audit. A successful import is NOT coverage proof."""
    if duckdb.__version__ != "1.3.2":
        raise ValueError("requires DuckDB 1.3.2")
    source, destination = Path(source).resolve(), Path(destination).resolve()
    if digest(source) != expected_sha256:
        raise ValueError("source SHA256 mismatch")
    destination.mkdir(parents=True, exist_ok=False)
    paths = {k: destination / (k + ".csv") for k in SCHEMAS}
    from contextlib import ExitStack
    with ExitStack() as stack:
        writers = {k: csv.writer(stack.enter_context(p.open("w", encoding="utf-8", newline="")))
                   for k, p in paths.items()}
        Stream(writers).apply_file(str(source), locations=False)
    if digest(source) != expected_sha256:
        raise ValueError("source changed during extraction")
    counts, duplicate_ids = {}, {}
    with duckdb.connect(str(destination / "canonical.duckdb")) as db:
        db.execute("SET memory_limit = ?", [memory_limit])
        db.execute("SET threads = ?", [threads])
        db.execute("SET temp_directory = ?", [str(destination / "spill")])
        db.execute("SET preserve_insertion_order = false")
        for table, schema in SCHEMAS.items():
            fields = ", ".join(f"{k} {v}" for k,v in schema.items())
            db.execute(f"CREATE TABLE {table} ({fields})")
            p = paths[table]
            if p.stat().st_size:
                cols = "{" + ", ".join(f"'{k}':'{v}'" for k,v in schema.items()) + "}"
                db.execute(f"""INSERT INTO {table} SELECT * FROM read_csv(?,
                    header=false, auto_detect=false, columns={cols},
                    delim=',', quote='"', escape='"', strict_mode=true)""", [str(p)])
            counts[table] = db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            p.unlink()
        for table, keys in (("nodes","id"),("ways","id"),("relations","id"),
                            ("way_nodes","way_id, ordinal"),
                            ("relation_members","relation_id, ordinal")):
            duplicate_ids[table] = db.execute(f"""SELECT count(*) FROM
                (SELECT {keys} FROM {table} GROUP BY {keys} HAVING count(*)>1)""").fetchone()[0]
        # ANTI JOIN preserves each original unresolved reference (including repeated
        # occurrence/ordinal), avoiding join multiplication on malformed input.
        db.execute("""CREATE TABLE unresolved_refs AS
          SELECT 'way' AS parent_type, way_id AS parent_id, ordinal,
                 'node' AS member_type, node_id AS member_id
          FROM way_nodes ANTI JOIN nodes ON node_id=nodes.id
          UNION ALL
          SELECT 'relation', relation_id, ordinal, member_type, member_id
          FROM relation_members ANTI JOIN nodes ON member_id=nodes.id
          WHERE member_type='node'
          UNION ALL
          SELECT 'relation', relation_id, ordinal, member_type, member_id
          FROM relation_members ANTI JOIN ways ON member_id=ways.id
          WHERE member_type='way'
          UNION ALL
          SELECT 'relation', relation_id, ordinal, member_type, member_id
          FROM relation_members ANTI JOIN relations ON member_id=relations.id
          WHERE member_type='relation'""")
        unresolved = {f"{p}:{m}": n for p,m,n in db.execute(
            "SELECT parent_type, member_type, count(*) FROM unresolved_refs GROUP BY ALL"
        ).fetchall()}
        # Deterministic, compressed audit ledger; original role and tags remain in DB.
        db.sql("""SELECT * FROM unresolved_refs ORDER BY parent_type, parent_id,
                   ordinal, member_type, member_id""").write_parquet(
            str(destination / "unresolved_refs.parquet"), compression="zstd")
        db.execute("CHECKPOINT")
    admitted = bool(counts["nodes"] and counts["ways"] and not unresolved
                    and not any(duplicate_ids.values()))
    receipt = {"schema": "cc001-canonical-osm-v1", "source_sha256": expected_sha256,
               "source_bytes": source.stat().st_size, "counts": counts,
               "duplicate_key_groups": duplicate_ids, "unresolved_occurrences": unresolved,
               "reference_integrity_passed": admitted, "geographic_coverage_verified": False,
               "navigation_allowed": False, "duckdb": duckdb.__version__,
               "ledger_sha256": digest(destination / "unresolved_refs.parquet")}
    (destination / "receipt.json").write_text(canon(receipt)+"\n", encoding="utf-8")
    return receipt

if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("source", type=Path)
    p.add_argument("destination", type=Path)
    p.add_argument("--sha256", required=True)
    p.add_argument("--memory-limit", default="1GB")
    p.add_argument("--threads", type=int, default=2)
    args = p.parse_args()
    result = stage(args.source, args.destination, args.sha256, args.memory_limit, args.threads)
    print(canon(result))
    raise SystemExit(0 if result["reference_integrity_passed"] else 1)
