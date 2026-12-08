"""Actual assignment stage: independent source contract, sealed payload, clean recovery."""
import os
import resource
import time
from pathlib import Path
import pyarrow as pa
from national_node_index import SCHEMA, require
from assignment_checkpoint import seal_verified, readback_verified
from memory_lab.checkpoint import pins

def contract_for(producer,canonical,index,boundary,rows):
    schema=SCHEMA.append(pa.field("country_mask",pa.uint8())).append(pa.field("crs_mask",pa.uint8()))
    contract=dict(canonical_sha256=canonical,node_index_sha256=index,
        boundary_sha256=boundary,producer_commit=producer,schema="assigned.v1",
        stage="polygon_assignment",expected_rows=rows,expected_schema=str(schema))
    pins(contract)
    return contract

def _fsync(path):
    with Path(path).open("rb") as f:
        os.fsync(f.fileno())

def _directory_sync(path):
    fd=os.open(path,os.O_RDONLY | getattr(os,"O_DIRECTORY",0))
    try: os.fsync(fd)
    finally: os.close(fd)

def _inventory(root,receipt,manifest):
    expected={f["path"] for f in receipt["files"]}
    require(len(expected)==len(receipt["files"]),"duplicate source inventory")
    if manifest: expected.add("checkpoint.json")
    require(root.is_dir() and not root.is_symlink(),"unsafe checkpoint root")
    children=list(root.iterdir())
    require({p.name for p in children}==expected,"unexpected or missing checkpoint file")
    require(all(p.is_file() and not p.is_symlink() for p in children),"unsafe checkpoint file")

def classify_and_seal(source,receipt,geoms,assigned,contract):
    # assign_all creates the directory exclusively; only a sealed manifest can be recovered.
    from national_topology import assign_all
    started=time.monotonic()
    stats=assign_all(source,receipt,geoms,assigned)
    _inventory(assigned,receipt,False)
    for f in receipt["files"]: _fsync(assigned/f["path"])
    key=seal_verified(source,assigned,receipt,geoms,contract,
        dict(seconds=time.monotonic()-started,peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
             sampled_spill_bytes=0))
    _directory_sync(assigned)
    _directory_sync(assigned.parent)
    _inventory(assigned,receipt,True)
    return dict(stats,manifest_sha256=key,status="SEALED_NOT_READBACK_VERIFIED")

def recover(source,receipt,geoms,assigned,contract,trusted_sha):
    # The caller must supply a manifest SHA obtained from the producer job, not the downloaded archive.
    _inventory(assigned,receipt,True)
    return readback_verified(source,assigned,receipt,geoms,contract,trusted_sha)
