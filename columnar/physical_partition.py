"""Closed-cell segment cover and complete-way selection for VEDIC tiles.

The integer millimetre lattice and zero-origin 2048 m grid match GridAtlas
regional-core.mjs at 928be263157760b6e16e1f45460fe3739b09ceff.
This module is bounded in-memory processing of an acquired source shard,
not a national PBF importer. Do not infer source coverage from geometry.
"""
from collections import defaultdict
from fractions import Fraction
from math import isfinite

PITCH_MM = 2048000
KINDS = ("nodes", "ways", "relations")


def cell_axis(value):
    q = value // PITCH_MM
    return (q-1, q) if value == q*PITCH_MM else (q,)


def segment_tiles(a, b, limit=20000):
    """Exact closed-square intersection of straight lattice segments.

    Break at every grid line. At crossings include every adjacent cell;
    at intervals use an exact rational midpoint. Linear in crossings, not
    in the bounding rectangle area. Zero-length and boundary segments
    deliberately include all adjacent closed cells.
    """
    if (len(a) != 2 or len(b) != 2 or
            any(type(x) is not int or abs(x) > 10**10 for x in (*a,*b))):
        raise ValueError("expected bounded integer millimetres")
    times = {Fraction(0), Fraction(1)}
    for u, v in zip(a,b):
        if u == v:
            continue
        low, high = sorted((u,v))
        first = low // PITCH_MM + 1
        last = (high-1) // PITCH_MM
        if last-first+1 > limit:
            raise ValueError("segment crossing budget exceeded")
        for k in range(first,last+1):
            times.add(Fraction(k*PITCH_MM-u,v-u))
    ordered = sorted(times)
    samples = ordered + [(u+v)/2 for u,v in zip(ordered,ordered[1:])]
    cells = set()
    for t in samples:
        x = a[0] + (b[0]-a[0])*t
        y = a[1] + (b[1]-a[1])*t
        cells.update((i,j) for i in cell_axis(x) for j in cell_axis(y))
        if len(cells) > limit:
            raise ValueError("segment tile budget exceeded")
    return cells


def index_records(source):
    if set(source) != set(KINDS):
        raise ValueError("invalid source groups")
    groups = {k:{} for k in KINDS}
    for k in KINDS:
        for record in source[k]:
            ident = record["id"]
            if (not isinstance(ident,str) or not ident.isascii() or
                    not ident.isdecimal() or ident.startswith("0")):
                raise ValueError("invalid original ID")
            prior = groups[k].get(ident)
            if prior is not None and prior != record:
                raise ValueError("conflicting source identity")
            groups[k][ident] = record
    for way in groups["ways"].values():
        refs = way["nodes"]
        if len(refs)<2 or any(n not in groups["nodes"] for n in refs):
            raise ValueError("incomplete original way")
    for rel in groups["relations"].values():
        for member in rel["members"]:
            k = member["type"]+"s"
            if k not in ("nodes","ways") or member["ref"] not in groups[k]:
                raise ValueError("unresolved or unsupported relation member")
    return groups


def select_tiles(source, primary_ids, project, requested=None):
    """Return tile topology plus explicit primary/dependency way roles.

    project(lon,lat) returns projected metres. Quantize to millimetres
    with ties toward positive infinity, matching JS Math.round. Whole
    original ways are retained; only actual primary geometry seeds cells.
    Relation dependencies may extend beyond a tile. They do not establish
    geographic coverage or access permission.
    """
    from math import floor
    groups = index_records(source)
    if not set(primary_ids) <= groups["ways"].keys():
        raise ValueError("unknown primary way")
    coords = {}
    for ident,node in groups["nodes"].items():
        lat,lon = node["lat"],node["lon"]
        if not (isfinite(lat) and isfinite(lon) and -90<=lat<=90 and -180<=lon<=180):
            raise ValueError("invalid source coordinates")
        x,y = project(lon,lat)
        if not (isfinite(x) and isfinite(y)):
            raise ValueError("invalid projected coordinates")
        coords[ident] = (floor(x*1000+0.5),floor(y*1000+0.5))
    rel_by_way = defaultdict(set)
    for ident,rel in groups["relations"].items():
        for member in rel["members"]:
            if member["type"]=="way":
                rel_by_way[member["ref"]].add(ident)
    primary_by_tile = defaultdict(set)
    for ident in sorted(set(primary_ids),key=int):
        refs = groups["ways"][ident]["nodes"]
        touched=set()
        for a,b in zip(refs,refs[1:]):
            touched.update(segment_tiles(coords[a],coords[b]))
        if requested is not None:
            touched.intersection_update(requested)
        for cell in touched:
            primary_by_tile[cell].add(ident)
    results={}
    for cell, primary in sorted(primary_by_tile.items()):
        rels=set().union(*(rel_by_way[w] for w in primary))
        ways=set(primary)
        nodes=set()
        for ident in rels:
            for member in groups["relations"][ident]["members"]:
                (ways if member["type"]=="way" else nodes).add(member["ref"])
        for ident in ways:
            nodes.update(groups["ways"][ident]["nodes"])
        ids={"nodes":nodes,"ways":ways,"relations":rels}
        topology={k:[groups[k][x] for x in sorted(ids[k],key=int)] for k in KINDS}
        results[cell]={"topology":topology,
                       "primary_way_ids":sorted(primary,key=int),
                       "dependency_way_ids":sorted(ways-primary,key=int)}
    return results
