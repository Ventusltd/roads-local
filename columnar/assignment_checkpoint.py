"""Semantic checkpoint validation against independently pinned Part One files."""
from itertools import zip_longest
import pyarrow.parquet as pq
from memory_lab.checkpoint import seal,verify
from national_topology import assignment
from national_node_index import digest,require,BATCH
def verify_assignment(source,assigned,receipt,geoms):
    expected={f["path"]:f for f in receipt["files"]}
    require(len(expected)==len(receipt["files"]),"duplicate source file")
    require(set(expected)=={p.name for p in assigned.glob("nodes-*.parquet")},"assignment inventory")
    total=0
    for name,f in sorted(expected.items()):
        require(name==__import__("pathlib").Path(name).name,"unsafe source file")
        require(digest(source/name)==f["sha256"],"source SHA")
        require((assigned/name).stat().st_size<90000000,"assigned file ceiling")
        a=pq.ParquetFile(source/name);b=pq.ParquetFile(assigned/name);n=0
        for x,y in zip_longest(a.iter_batches(batch_size=BATCH),b.iter_batches(batch_size=BATCH)):
            require(x is not None and y is not None,"missing batch")
            require(assignment(x,geoms).equals(y),"assignment identity or mask mismatch")
            n+=x.num_rows
        require(n==f["rows"],"source count");total+=n
    require(total==receipt["verified_nodes"],"assignment total")
    return total
def seal_verified(source,assigned,receipt,geoms,contract,resources):
    require(verify_assignment(source,assigned,receipt,geoms)==contract["expected_rows"],"checkpoint count")
    return seal(assigned,contract,resources)
def readback_verified(source,assigned,receipt,geoms,contract,trusted_sha):
    result=verify(assigned,contract,trusted_sha)
    require(verify_assignment(source,assigned,receipt,geoms)==result["rows"],"checkpoint semantic count")
    return result
