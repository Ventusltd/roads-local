"""Independent A01 -> A03 source-lineage gate for consumer CI.

This does not implement geographic selection, publication, pedestrian
routing, or browser admission. It independently checks that an exact
A03 candidate contains only original source records, has closed direct
relation dependencies and matches the pinned Parquet bytes. A partial
candidate remains diagnostic even after this gate passes.
"""
import argparse
import hashlib
import json
from pathlib import Path
import stat
import tempfile
from zipfile import ZipFile

from a01_replay import exact_json, source_inventory, parquet_rows, require, sha

ORIGINAL_ARCHIVE = "0e2b55f103d96f814214ba460394e4e6478660e020307e88ee427b3d87ccfc6c"
CANDIDATE_ARCHIVE = "3b2f58857508ebd35b7ada1c67cfa314ee7d59a146ac03c06c1b39f4c884d37e"
RAW_SHA = "ef374fb93c3a47023bbe377fe4e365fd9e1e549a6812ee3d57b02843407ad3a4"
ORIGINAL_TOPOLOGY_SHA = "dbbd23cfb2130a44b24ef65db0e17287044b611e86f4c44b585142523e5fbe61"
CANDIDATE_TOPOLOGY_SHA = "1fd0445449f70a8d2fbd2882c6678b7042bfc59141d93896446da3512c0eb425"
CANDIDATE_PARQUET_SHA = "e244a3ffe616ea706bbf7b2247131712aafbf94c5b788c4ef96b65fc12ae6d89"
KINDS = ("nodes", "ways", "relations")
PART = "local-252-88.parquet"
MAX_ZIP = 16 * 1024 * 1024
MAX_MEMBER = 32 * 1024 * 1024
MAX_TOTAL = 64 * 1024 * 1024

def verified_zip(path, pin, allowed, prefixes=("",)):
    path = Path(path)
    require(path.is_file() and path.stat().st_size <= MAX_ZIP, "archive absent or oversized")
    raw = path.read_bytes()
    require(sha(raw) == pin, "archive digest mismatch")
    import io
    result = {}
    total = 0
    with ZipFile(io.BytesIO(raw)) as z:
        for info in z.infolist():
            if info.is_dir():
                require(info.filename in {p for p in prefixes if p}, "unexpected ZIP directory")
                continue
            name = info.filename
            matches = [name[len(p):] for p in prefixes
                       if name.startswith(p) and name[len(p):] in allowed]
            require(len(matches) == 1, "unexpected archive member: " + name)
            key = matches[0]
            require(key not in result, "duplicate archive member: " + key)
            require(not stat.S_ISLNK(info.external_attr >> 16), "ZIP symlink refused")
            total += info.file_size
            require(0 < info.file_size <= MAX_MEMBER and total <= MAX_TOTAL,
                    "archive expansion exceeds limit")
            result[key] = z.read(info)
    require(set(result) == set(allowed), "missing archive member")
    return result

def verify_index(files):
    index = files["SHA256SUMS"].decode("ascii")
    seen = set()
    for line in index.splitlines():
        fields = line.split("  ", 1)
        require(len(fields) == 2, "malformed checksum index")
        digest, name = fields
        require(name in files and name != "SHA256SUMS" and name not in seen,
                "unknown or duplicate checksum name")
        require(sha(files[name]) == digest, "checksum index mismatch: " + name)
        seen.add(name)
    require(seen == set(files) - {"SHA256SUMS"}, "checksum index incomplete")

def record_index(source):
    require(isinstance(source, dict) and set(source) == set(KINDS), "invalid record groups")
    groups = {k:{} for k in KINDS}
    for kind in KINDS:
        require(isinstance(source[kind], list), "invalid group")
        for record in source[kind]:
            ident = record.get("id")
            require(isinstance(ident,str) and ident.isascii() and ident.isdecimal()
                    and not ident.startswith("0"), "invalid original ID")
            require(ident not in groups[kind], "duplicate selected record")
            groups[kind][ident] = record
    return groups

def validate_lineage(original, normalized, selected, manifest):
    """Check source lineage and exact direct dependency closure, not geography."""
    src, duplicate_count, unresolved = source_inventory(original)
    require(not unresolved, "original source relation unresolved")
    norm = record_index(normalized)
    candidate = record_index(selected)
    for label, groups in (("original-normalized",norm),("candidate",candidate)):
        for kind in KINDS:
            for ident, record in groups[kind].items():
                require(src[kind].get(ident) == record, label + " source record differs: " + ident)
    primary_list = manifest["primary_way_ids"]
    dep_list = manifest["dependency_way_ids"]
    require(isinstance(primary_list,list) and isinstance(dep_list,list), "missing way roles")
    primary, dependencies = set(primary_list), set(dep_list)
    require(len(primary)==len(primary_list) and len(dependencies)==len(dep_list),
            "duplicate way role")
    require(bool(primary) and primary <= set(norm["ways"]), "primary not in original local ways")
    require(not primary & dependencies and primary | dependencies == set(candidate["ways"]),
            "way roles do not partition selected ways")
    expected_relations = {ident for ident, rel in src["relations"].items()
                          if any(m["type"]=="way" and m["ref"] in primary for m in rel["members"])}
    require(expected_relations == set(candidate["relations"]), "selected restriction relation mismatch")
    expected_ways = set(primary)
    expected_nodes = set()
    for ident in expected_relations:
        for member in src["relations"][ident]["members"]:
            require(member["type"] in ("node","way"), "unsupported nested relation")
            (expected_ways if member["type"]=="way" else expected_nodes).add(member["ref"])
    require(expected_ways == set(candidate["ways"]), "dependency way closure mismatch")
    for ident in expected_ways:
        expected_nodes.update(src["ways"][ident]["nodes"])
    require(expected_nodes == set(candidate["nodes"]), "dependency node closure mismatch")
    counts = {k:len(candidate[k]) for k in KINDS}
    require(manifest.get("counts")==counts, "candidate count mismatch")
    return {"counts":counts,"primary_ways":len(primary),"dependency_ways":len(dependencies),
            "source_duplicate_records":duplicate_count,
            "original_records_equal":sum(counts.values()),
            "selected_ordered_segments":sum(len(w["nodes"])-1 for w in candidate["ways"].values())}

PUBLISHED_COMMIT = "9b7ff47edac01754612df6c7ccabd054108cf926"
PUBLISHED_MANIFEST_SHA = "f17e5e5a72373f84859d5d174923608a5e03ffbb6f767df8bd1fe2f9fb14b07a"
SOURCE_COMMIT = "4834b2958b71c7fd9f9b2b1aae517fa1409c33d5"
PUBLISHED_NAMES = {"SHA256SUMS","manifest.json","topology.json",PART}

def published_files(root):
    """Verify exact immutable members independently of a temporary ZIP."""
    root = Path(root)
    require(root.is_dir() and not root.is_symlink(), "unsafe published directory")
    require({p.name for p in root.iterdir()} == PUBLISHED_NAMES, "unexpected published inventory")
    files = {}
    total = 0
    for name in sorted(PUBLISHED_NAMES):
        path = root/name
        require(path.is_file() and not path.is_symlink(), "unsafe published member")
        size = path.stat().st_size
        total += size
        require(0 < size <= MAX_MEMBER and total <= MAX_TOTAL, "published member size invalid")
        files[name] = path.read_bytes()
    verify_index(files)
    for name, pin in (("manifest.json",PUBLISHED_MANIFEST_SHA),
                      ("topology.json",CANDIDATE_TOPOLOGY_SHA),(PART,CANDIDATE_PARQUET_SHA)):
        require(sha(files[name]) == pin, "published member pin mismatch: "+name)
    return files

def gate(original_zip, candidate_zip, out, *, published=False):
    original = verified_zip(original_zip, ORIGINAL_ARCHIVE,
        {"SHA256SUMS","manifest.json","source.json","topology.json","query.txt",
         "topology-diagnostics.json",PART}, ("","snapshot/"))
    candidate = (published_files(candidate_zip) if published else
                 verified_zip(candidate_zip,CANDIDATE_ARCHIVE,PUBLISHED_NAMES,("","candidate/")))
    verify_index(original)
    verify_index(candidate)
    require(sha(original["source.json"]) == RAW_SHA, "original source digest mismatch")
    require(sha(original["topology.json"]) == ORIGINAL_TOPOLOGY_SHA, "original normalized digest mismatch")
    require(sha(candidate["topology.json"]) == CANDIDATE_TOPOLOGY_SHA, "selected topology digest mismatch")
    require(sha(candidate[PART]) == CANDIDATE_PARQUET_SHA, "selected Parquet digest mismatch")
    old = exact_json(original["manifest.json"])
    new = exact_json(candidate["manifest.json"])
    require(old["status"]=="acquired" and new["status"]=="published-candidate", "unexpected source status")
    require(new["source_sha256"]==old["source_sha256"]==RAW_SHA, "cross-revision source hash mismatch")
    timestamp = exact_json(original["source.json"])["osm3s"]["timestamp_osm_base"]
    require(new["source_timestamp"]==old["source_timestamp"]==timestamp, "cross-revision timestamp mismatch")
    require(new["revision"]==timestamp+"-"+RAW_SHA, "revision identity mismatch")
    require(new["source_archive_sha256"]==ORIGINAL_ARCHIVE and new["source_artifact_id"]==16112627521,
            "original artifact reference mismatch")
    require(new["dataset"]=="roads-local" and new["representation"]=="complete-original-ways.v1",
            "unexpected dataset or representation")
    require(new["crs"]==old["crs"]=="EPSG:27700" and new["pitch_m"]==old["pitch_m"]==2048
            and new["origin"]==old["origin"]==[0,0], "grid contract mismatch")
    require(new["tile_i"]==old["tile_i"]==252 and new["tile_j"]==old["tile_j"]==88
            and new["bounds_projected"]==[516096,180224,518144,182272], "physical tile mismatch")
    require(new["query_bbox_swen"]==old["query_bbox_swen"], "source envelope mismatch")
    require(new["coverage"]=="partial-source-candidate-not-complete" and new["url"] is None,
            "unexpected coverage or publication promotion")
    require(new["licence"]==old["licence"]=="ODbL-1.0" and new["attribution"]==old["attribution"],
            "attribution or licence mismatch")
    selected = exact_json(candidate["topology.json"])
    result = validate_lineage(original["source.json"],exact_json(original["topology.json"]),selected,new)
    part = new["parquet"]
    require(part["file"]==PART and part["sha256"]==CANDIDATE_PARQUET_SHA
            and part["source_sha256"]==CANDIDATE_TOPOLOGY_SHA
            and part["tile_i"]==252 and part["tile_j"]==88
            and part["bytes"]==len(candidate[PART])==184433
            and part["duckdb"]=="1.3.2" and part["compression"]=="ZSTD",
            "candidate packed identity mismatch")
    with tempfile.TemporaryDirectory() as tmp:
        file = Path(tmp)/PART
        file.write_bytes(candidate[PART])
        rows = parquet_rows(file,selected,252,88)
    require(rows==part["rows"]==result["original_records_equal"]==7268, "candidate row count mismatch")
    receipt = {"schema":"cc001.a01-a03-lineage.v1","status":"verified-diagnostic-input",
               "source_artifact_id":16112627521,"candidate_artifact_id":16112831727,
               "source_archive_sha256":ORIGINAL_ARCHIVE,
               "candidate_archive_sha256":None if published else CANDIDATE_ARCHIVE,
               "historical_candidate_archive_sha256":CANDIDATE_ARCHIVE,
               "candidate_archive_verified":not published,
               "candidate_input":"pinned-published-members" if published else "pinned-actions-archive",
               "published_data_commit":PUBLISHED_COMMIT if published else None,
               "published_manifest_sha256":PUBLISHED_MANIFEST_SHA if published else None,
               "source_sha256":RAW_SHA,"source_timestamp":timestamp,"revision":new["revision"],
               "dataset":new["dataset"],"representation":new["representation"],"crs":new["crs"],
               "pitch_m":2048,"origin":[0,0],"tile_i":252,"tile_j":88,
               "bounds_projected":new["bounds_projected"],"coverage":"partial",
               "navigation_allowed":False,"browser_url":None,"parquet_sha256":CANDIDATE_PARQUET_SHA,
               "parquet_bytes":len(candidate[PART]),"parquet_rows":rows,
               "normalized_sha256":CANDIDATE_TOPOLOGY_SHA,"licence":new["licence"],
               "attribution":new["attribution"],**result,
               "limitations":["source-lineage and direct relation closure only",
                              "not independently certified geographic coverage",
                              "not browser decode, public delivery or routing acceptance"]}
    out = Path(out)
    out.mkdir(parents=True,exist_ok=False)
    (out/"lineage-receipt.json").write_text(json.dumps(receipt,sort_keys=True,indent=2)+"\n",encoding="utf-8")
    return receipt

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("original_zip",type=Path)
    p.add_argument("candidate_zip",type=Path)
    p.add_argument("out",type=Path)
    p.add_argument("--published",action="store_true",help="candidate path is pinned published directory, not ZIP")
    a=p.parse_args()
    print(json.dumps(gate(a.original_zip,a.candidate_zip,a.out,published=a.published),indent=2,sort_keys=True))
