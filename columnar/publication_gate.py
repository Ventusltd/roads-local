"""Validate A03 geographical publication receipts before they enter a catalogue.

This is a publication gate, not an acquisition or coverage oracle. It retains
the existing pack_tile.py representation and does not alter the A01 query.
A verified-empty receipt requires independent source coverage evidence.
"""
import hashlib
import re
from pathlib import Path

PITCH = 2048
ORIGIN = [0, 0]
KINDS = ("nodes", "ways", "relations")
SHA256 = re.compile(r"[0-9a-f]{64}")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def check_hash(value):
    require(isinstance(value, str) and SHA256.fullmatch(value), "invalid sha256")


def digest(path):
    with path.open("rb") as f:
        h = hashlib.sha256()
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
        return h.hexdigest()


def validate(receipt, root):
    """Check a proposed publication entry against actual local bytes.

    EPSG:27700 GB only until a separately verified NI projection is agreed.
    A missing entry is not a verified-empty entry. This function does not
    certify that acquisition actually covered the declared bounds.
    """
    for field in ("dataset", "revision", "source_timestamp", "attribution", "licence"):
        require(isinstance(receipt.get(field), str) and receipt[field].strip(),
                "missing " + field)
    require(receipt.get("crs") == "EPSG:27700", "unsupported CRS")
    require(receipt.get("pitch_m") == PITCH and receipt.get("origin") == ORIGIN,
            "wrong physical grid")
    i, j = receipt.get("tile_i"), receipt.get("tile_j")
    require(type(i) is int and type(j) is int, "invalid tile indices")
    require(receipt.get("bounds_projected") ==
            [i * PITCH, j * PITCH, (i + 1) * PITCH, (j + 1) * PITCH],
            "wrong projected bounds")
    check_hash(receipt.get("source_sha256"))
    counts = receipt.get("counts")
    require(isinstance(counts, dict) and set(counts) == set(KINDS) and
            all(type(n) is int and n >= 0 for n in counts.values()),
            "invalid counts")
    status = receipt.get("status")
    if status == "verified-empty":
        require(not any(counts.values()), "empty tile contains records")
        require(receipt.get("parquet") is None, "empty tile has unexpected parquet")
        require(isinstance(receipt.get("coverage_evidence"), str) and
                receipt["coverage_evidence"].strip(), "missing empty coverage evidence")
        return
    require(status == "published-candidate", "not a publication candidate")
    part = receipt.get("parquet")
    require(isinstance(part, dict), "missing parquet receipt")
    require(part.get("rows") == sum(counts.values()) > 0, "row count mismatch")
    require(part.get("tile_i") == i and part.get("tile_j") == j, "wrong packed tile")
    require(part.get("duckdb") == "1.3.2" and part.get("compression") == "ZSTD",
            "wrong converter contract")
    check_hash(part.get("source_sha256"))
    check_hash(part.get("sha256"))
    name = part.get("file")
    require(isinstance(name, str) and Path(name).name == name and
            name.endswith(".parquet") and "/" not in name and chr(92) not in name,
            "unsafe parquet name")
    root = Path(root).resolve()
    path = root / name
    require(path.is_file() and not path.is_symlink(), "missing parquet bytes")
    require(type(part.get("bytes")) is int and part["bytes"] > 0 and
            path.stat().st_size == part["bytes"], "byte mismatch")
    require(digest(path) == part["sha256"], "checksum mismatch")
    # Read physical Parquet rows, not just the manifest's claimed counts.
    import duckdb
    require(duckdb.__version__ == "1.3.2", "wrong DuckDB version")
    with duckdb.connect() as db:
        rows = db.execute(
            "SELECT record_type, count(*), count(DISTINCT osm_id) "
            "FROM read_parquet(?, hive_partitioning=false) GROUP BY record_type",
            [str(path)]).fetchall()
        require(all(k in KINDS and n == distinct for k, n, distinct in rows),
                "unknown or duplicate records")
        require({k: counts[k] for k in KINDS} ==
                {k: next((n for kind,n,_ in rows if kind == k), 0) for k in KINDS},
                "actual record counts mismatch")
        wrong = db.execute(
            "SELECT count(*) FROM read_parquet(?, hive_partitioning=false) "
            "WHERE tile_i IS DISTINCT FROM ? OR tile_j IS DISTINCT FROM ?",
            [str(path), i, j]).fetchone()[0]
        require(wrong == 0, "actual tile identity mismatch")
        codecs = db.execute("SELECT DISTINCT compression FROM parquet_metadata(?)",
                            [str(path)]).fetchall()
        require(codecs == [("ZSTD",)], "actual compression mismatch")
