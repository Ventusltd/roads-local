"""Fail-closed closure for absent restriction way members; never invent objects."""
import re
from collections import defaultdict, deque
from pathlib import Path

ID = re.compile(r"[nwr][1-9][0-9]*")
COUNTS = re.compile(r"There are (\d+) nodes, (\d+) ways, and (\d+) relations")
MAX_EXCLUDED = 1000


def parse_relations(lines):
    """Preserve typed member identity; OPL escapes spaces and commas in roles."""
    result = {}
    for line in lines:
        fields = line.split()
        if not fields:
            continue
        ident = fields[0]
        if not ID.fullmatch(ident) or not ident.startswith("r") or ident in result:
            raise RuntimeError("Unexpected or duplicate relation " + ident)
        member_fields = [field[1:] for field in fields[1:] if field.startswith("M")]
        if len(member_fields) != 1:
            raise RuntimeError("Missing or duplicate member field " + ident)
        members = []
        for entry in member_fields[0].split(",") if member_fields[0] else []:
            member, sep, role = entry.partition("@")
            if not sep or not ID.fullmatch(member):
                raise RuntimeError("Invalid OPL member " + entry)
            members.append(member)
        result[ident] = tuple(members)
    return result


def closure(relations, missing, limit=MAX_EXCLUDED):
    """Remove all way members of affected relations, recursively including
    other relations sharing those ways and nested relation dependencies.
    Nodes remain unchanged; unexpected missing nodes are not admitted."""
    missing = set(missing)
    if not missing or any(not ID.fullmatch(x) or x[0] != "w" for x in missing):
        raise RuntimeError("Only verified missing relation-way references supported")
    parents = defaultdict(set)
    for rel, members in relations.items():
        for member in members:
            parents[member].add(rel)
    if any(not parents[x] for x in missing):
        raise RuntimeError("Missing way has no relation parent")
    affected = set(missing)
    queue = deque(sorted(missing))
    while queue:
        obj = queue.popleft()
        neighbours = set(parents[obj])
        if obj[0] == "r":
            if obj not in relations:
                raise RuntimeError("Unresolved nested relation " + obj)
            neighbours.update(x for x in relations[obj] if x[0] != "n")
        for other in sorted(neighbours - affected):
            affected.add(other)
            if len(affected) > limit:
                raise RuntimeError("Quarantine exceeds bounded review threshold")
            queue.append(other)
    removed = affected - missing
    if not any(x.startswith("r") for x in removed):
        raise RuntimeError("No affected relation")
    if any(x in affected for rel, members in relations.items()
           if rel not in removed for x in members):
        raise RuntimeError("Dangling relation dependency")
    return removed


def counts(path):
    match = COUNTS.search(path.read_text())
    if not match:
        raise RuntimeError("Missing strict-check object counts")
    return tuple(map(int, match.groups()))


def quarantine(original, derivative, out, candidate, report, run, require, checksums):
    # Narrow admission for the exact observed discrepancy, not a generic waiver.
    missing = {"w316670040"}
    require(report["way_node_exit"] == 0, "Missing way nodes: quarantine refused")
    require(report["reconciliation"] == {"requested": 1, "absent_from_original": 1},
            "Unexpected reconciliation counts")
    require((out / "strict-before.txt").read_text().split() ==
            ["w316670040", "in", "r2928437"], "Unexpected missing-reference identity")
    status = run(["osmium", "getid", str(original), "w316670040", "-f", "opl"],
                 out, "exact-original-id", (0, 1))
    require(status == 1 and not (out / "exact-original-id.txt").read_text().strip(),
            "Original exact-ID absence not independently confirmed")
    run(["osmium", "cat", str(derivative), "-t", "relation", "-f", "opl"],
        out, "all-relations")
    with (out / "all-relations.txt").open() as fp:
        relations = parse_relations(fp)
    before = counts(out / "strict-before.stderr")
    require(len(relations) == before[2] and
            "w316670040" in relations.get("r2928437", ()), "Relation inventory mismatch")
    removed = closure(relations, missing)
    ids = out / "quarantine-ids.txt"
    ids.write_text("".join(x + "\n" for x in sorted(removed)))
    # Capture complete original objects (tags, ordered geometry refs and roles).
    run(["osmium", "getid", str(derivative), "-i", str(ids), "-f", "opl"],
        out, "quarantined-original-objects")
    with (out / "quarantined-original-objects.txt").open() as fp:
        actual = [line.split()[0] for line in fp if line.strip()]
    require(set(actual) == removed and len(actual) == len(removed),
            "Quarantine evidence object set mismatch")
    import duckdb
    ledger = out / "quarantine-ledger.parquet"
    with duckdb.connect() as db:
        db.execute("SET memory_limit='512MB'")
        db.execute("SET threads=2")
        db.execute("CREATE TABLE quarantine(object_id VARCHAR, object_type VARCHAR, reason VARCHAR, found_in_derivative BOOLEAN)")
        db.executemany("INSERT INTO quarantine VALUES (?, ?, ?, ?)", [
            (x, {"w":"way","r":"relation"}[x[0]],
             "absent_from_pinned_original" if x in missing else "restriction_dependency_closure",
             x in removed) for x in sorted(removed | missing)])
        db.table("quarantine").write_parquet(str(ledger), compression="zstd")
        got = db.execute("SELECT count(*), count(*) FILTER (WHERE found_in_derivative) FROM read_parquet(?)", [str(ledger)]).fetchone()
        require(got == (len(removed) + len(missing), len(removed)), "Quarantine ledger mismatch")
    run(["osmium", "removeid", str(derivative), "-i", str(ids), "-o", str(candidate)],
        out, "quarantine-remove")
    # Strict verification is mandatory and unchanged; verify count delta too.
    run(["osmium", "check-refs", "-r", "-i", str(candidate)], out, "quarantine-strict")
    after = counts(out / "quarantine-strict.stderr")
    require(after == (before[0], before[1] - sum(x[0]=="w" for x in removed),
                      before[2] - sum(x[0]=="r" for x in removed)),
            "Unexpected object-count delta")
    status = run(["osmium", "getid", str(candidate), "-i", str(ids), "-f", "opl"],
                 out, "quarantine-absence", (0, 1))
    require(status == 1 and not (out / "quarantine-absence.txt").read_text().strip(),
            "Excluded object survived")
    report["quarantine"] = {
        "schema": "cc001.a02.quarantine.v1",
        "source_absent_ids": sorted(missing),
        "removed_ids": sorted(removed),
        "counts_before": dict(zip(("nodes","ways","relations"), before)),
        "counts_after": dict(zip(("nodes","ways","relations"), after)),
        "ledger": checksums(ledger),
        "original_objects": checksums(out / "quarantined-original-objects.txt"),
        "routing_policy": "excluded ways must not be reintroduced; mark affected coverage degraded; no unrestricted navigation admission"
    }
