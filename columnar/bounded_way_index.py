"""Bounded disk-backed way-to-cell index for Job 01 (not a tile exporter).

CRS assignment is an explicit, separately audited input. EPSG:27700 and
EPSG:2157 use separate namespaces; a bounding box alone cannot distinguish
Great Britain from Northern Ireland. No automatic CRS selection, geographic
coverage or routing permission is inferred here.
"""
import argparse
import csv
import hashlib
import json
import math
from pathlib import Path
from itertools import groupby

import duckdb
from pyproj import CRS, Transformer, network, proj_version_str, __version__ as pyproj_version
from physical_partition import PITCH_MM, segment_tiles

ALLOWED = {"EPSG:27700", "EPSG:2157"}

def digest(path):
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()

def projector(code):
    if code not in ALLOWED:
        raise ValueError("unapproved CRS")
    network.set_network_enabled(False)
    crs = CRS.from_user_input(code)
    west, south, east, north = crs.area_of_use.bounds
    trans = Transformer.from_crs("EPSG:4326", crs, always_xy=True)
    def project(lon_e7, lat_e7):
        if lon_e7 is None or lat_e7 is None:
            raise ValueError("missing node coordinate")
        lon, lat = lon_e7 / 1e7, lat_e7 / 1e7
        if not (west <= lon <= east and south <= lat <= north):
            raise ValueError(f"coordinate outside CRS bounding extent: {code}")
        x, y = trans.transform(lon, lat, errcheck=True)
        if not (math.isfinite(x) and math.isfinite(y)):
            raise ValueError("non-finite projection")
        return math.floor(x*1000+0.5), math.floor(y*1000+0.5)
    return project

def cover(a, b):
    # Exact fast path only for segments strictly inside a single closed cell.
    if all(v % PITCH_MM for v in (*a, *b)):
        ca = tuple(v // PITCH_MM for v in a)
        cb = tuple(v // PITCH_MM for v in b)
        if ca == cb:
            return {ca}
    return segment_tiles(a, b)

def stream_pairs(rows, emit, projectors):
    """Rows sorted by (crs,way_id,ordinal); O(1) previous-node state.
    Repeated cells are emitted per segment, then deduplicated on disk.
    No per-way or per-tile unbounded Python collection.
    """
    segments = ways = 0
    for (crs, way), group in groupby(rows, key=lambda r: (r[0], r[1])):
        if crs not in projectors or way is None or way <= 0:
            raise ValueError("invalid way/CRS assignment")
        prev = None
        n = 0
        for _, _, ordinal, node, lon, lat in group:
            if ordinal != n or node is None or node <= 0:
                raise ValueError("missing or duplicate ordered way-node reference")
            point = projectors[crs](lon, lat)
            if prev is not None:
                for i, j in sorted(cover(prev, point)):
                    emit((crs, i, j, way))
                segments += 1
            prev = point
            n += 1
        if n < 2:
            raise ValueError(f"way {way} has fewer than two references")
        ways += 1
    return {"assigned_way_occurrences": ways, "segment_occurrences": segments}

def batches(cursor, size=8192):
    while True:
        rows = cursor.fetchmany(size)
        if not rows:
            return
        yield from rows

def build(canonical, assignments, out, expected_db_sha, expected_assignment_sha,
          memory_limit="1GB", threads=2):
    """Assignments Parquet: crs VARCHAR, way_id BIGINT; every canonical way
    must be assigned >=1 CRS; duplicates and dangling assignments fail closed.
    Assignments may explicitly include both namespaces for boundary ways.
    All ways are indexed (including relation-only dependencies); later exporter
    must distinguish primary/dependency role and resolve relation closure.
    """
    if duckdb.__version__ != "1.3.2":
        raise ValueError("requires DuckDB 1.3.2")
    canonical, assignments, out = map(lambda p: Path(p).resolve(),
                                      (canonical, assignments, out))
    if digest(canonical) != expected_db_sha or digest(assignments) != expected_assignment_sha:
        raise ValueError("input digest mismatch")
    out.mkdir(parents=True, exist_ok=False)
    raw = out / "pairs.csv"
    target = out / "way_cells.parquet"
    scratch = out / "index.duckdb"
    with duckdb.connect(str(scratch)) as db:
        db.execute("SET memory_limit = ?", [memory_limit])
        db.execute("SET threads = ?", [threads])
        db.execute("SET temp_directory = ?", [str(out / "spill")])
        db.execute("SET preserve_insertion_order = false")
        # ATTACH paths are SQL literals: escape quotes; canonical is read-only.
        db.execute("ATTACH '" + str(canonical).replace("'", "''") + "' AS src (READ_ONLY)")
        db.execute("CREATE TABLE assignments AS SELECT crs, way_id FROM read_parquet(?)", [str(assignments)])
        schema = [(r[0], r[1]) for r in db.execute("DESCRIBE assignments").fetchall()]
        if schema != [("crs", "VARCHAR"), ("way_id", "BIGINT")]:
            raise ValueError("assignment schema mismatch")
        checks = [
            "SELECT count(*) FROM assignments WHERE crs IS NULL OR crs NOT IN ('EPSG:27700','EPSG:2157') OR way_id IS NULL",
            "SELECT count(*) FROM (SELECT crs,way_id FROM assignments GROUP BY ALL HAVING count(*)>1)",
            "SELECT count(*) FROM assignments a ANTI JOIN src.ways w ON a.way_id=w.id",
            "SELECT count(*) FROM src.ways w ANTI JOIN assignments a ON w.id=a.way_id",
            "SELECT count(*) FROM assignments a ANTI JOIN src.way_nodes n ON a.way_id=n.way_id",
            "SELECT count(*) FROM src.way_nodes n ANTI JOIN src.nodes p ON n.node_id=p.id",
            "SELECT count(*) FROM src.unresolved_refs",
        ]
        for sql in checks:
            if db.execute(sql).fetchone()[0]:
                raise ValueError("assignment or canonical reference preflight failed: "+sql)
        expected = db.execute("SELECT count(*) FROM assignments").fetchone()[0]
        if not expected:
            raise ValueError("no assignments")
        codes = [r[0] for r in db.execute("SELECT DISTINCT crs FROM assignments ORDER BY crs").fetchall()]
        projects = {c: projector(c) for c in codes}
        with raw.open("w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            cursor = db.execute("""SELECT a.crs,n.way_id,n.ordinal,n.node_id,p.lon_e7,p.lat_e7
                FROM assignments a JOIN src.way_nodes n ON a.way_id=n.way_id
                LEFT JOIN src.nodes p ON n.node_id=p.id
                ORDER BY a.crs,n.way_id,n.ordinal""")
            stats = stream_pairs(batches(cursor), writer.writerow, projects)
        if stats["assigned_way_occurrences"] != expected:
            raise ValueError("assignment count mismatch")
        db.execute("""CREATE TABLE pairs AS SELECT DISTINCT * FROM read_csv(?,
            header=false, auto_detect=false, columns={'crs':'VARCHAR','tile_i':'INTEGER',
            'tile_j':'INTEGER','way_id':'BIGINT'}, strict_mode=true)""", [str(raw)])
        db.sql("SELECT * FROM pairs ORDER BY crs,tile_i,tile_j,way_id").write_parquet(str(target), compression="zstd")
        count = db.execute("SELECT count(*) FROM pairs").fetchone()[0]
        actual = db.execute("SELECT count(*) FROM read_parquet(?)", [str(target)]).fetchone()[0]
        if count != actual or db.execute("SELECT count(*) FROM assignments a ANTI JOIN pairs p ON a.crs=p.crs AND a.way_id=p.way_id").fetchone()[0]:
            raise ValueError("index readback/count mismatch")
        # Independent exact set reconciliation (not just equal row counts).
        db.execute("CREATE VIEW readback AS SELECT * FROM read_parquet('" + str(target).replace("'", "''") + "')")
        for left, right in [("pairs","readback"),("readback","pairs")]:
            if db.execute(f"SELECT count(*) FROM (SELECT * FROM {left} EXCEPT ALL SELECT * FROM {right})").fetchone()[0]:
                raise ValueError("index readback set mismatch")
        if db.execute("SELECT DISTINCT compression FROM parquet_metadata(?)", [str(target)]).fetchall() != [("ZSTD",)]:
            raise ValueError("compression mismatch")
        cells = db.execute("SELECT count(*) FROM (SELECT DISTINCT crs,tile_i,tile_j FROM pairs)").fetchone()[0]
    if digest(canonical) != expected_db_sha or digest(assignments) != expected_assignment_sha:
        raise ValueError("inputs changed")
    raw.unlink()
    scratch.unlink()
    receipt = {"schema":"cc001-way-cell-index.v1","canonical_sha256":expected_db_sha,
               "assignments_sha256":expected_assignment_sha,"crs":codes,"pitch_mm":PITCH_MM,
               "origin_mm":[0,0],"duckdb":duckdb.__version__,"pyproj":pyproj_version,
               "proj":proj_version_str,"network_projection":False,**stats,
               "unique_way_cell_pairs":count,"nonempty_index_cells":cells,
               "file":target.name,"bytes":target.stat().st_size,"sha256":digest(target),
               "geographic_coverage_verified":False,"navigation_allowed":False,
               "runtime_tile":False}
    (out / "receipt.json").write_text(json.dumps(receipt,sort_keys=True)+"\n")
    return receipt

if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("canonical", type=Path)
    p.add_argument("assignments", type=Path)
    p.add_argument("out", type=Path)
    p.add_argument("--canonical-sha", required=True)
    p.add_argument("--assignments-sha", required=True)
    a = p.parse_args()
    print(json.dumps(build(a.canonical,a.assignments,a.out,a.canonical_sha,a.assignments_sha),sort_keys=True))
