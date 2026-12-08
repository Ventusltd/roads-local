"""Prototype checkpoint manifest for assigned Parquet, not a national archive.
Caller supplies trusted source/contract pins and independently approved manifest SHA.
"""
import hashlib,json,os,re
from pathlib import Path
import pyarrow.parquet as pq

def digest(p):
    h=hashlib.sha256()
    with p.open("rb") as f:
        for b in iter(lambda:f.read(1024*1024),b""):h.update(b)
    return h.hexdigest()

def require(ok,msg):
    if not ok:raise ValueError(msg)

def pins(contract):
    require(set(contract)=={"canonical_sha256","node_index_sha256","boundary_sha256","producer_commit","schema","stage","expected_rows","expected_schema"},"contract keys")
    for k in ("canonical_sha256","node_index_sha256","boundary_sha256"):
        require(re.fullmatch("[0-9a-f]{64}",contract[k]) is not None,k)
    require(re.fullmatch("[0-9a-f]{40}",contract["producer_commit"]) is not None,"producer")
    require(contract["stage"]=="polygon_assignment" and contract["schema"]=="assigned.v1" and contract["expected_rows"]>0,"stage/schema/count")

def inspect(root,contract):
    files=[]
    for p in sorted(root.glob("nodes-*.parquet")):
        require(not p.is_symlink() and p.is_file(),"unsafe file")
        f=pq.ParquetFile(p)
        require(str(f.schema_arrow)==contract["expected_schema"],"Arrow schema")
        count=sum(b.num_rows for b in f.iter_batches(batch_size=8192))
        require(count==f.metadata.num_rows,"decoded count")
        files.append({"path":p.name,"bytes":p.stat().st_size,"sha256":digest(p),"rows":count})
    require(files and sum(f["rows"] for f in files)==contract["expected_rows"],"incomplete stage")
    return files

def seal(root,contract,resources):
    pins(contract)
    require(all(k in resources for k in ("seconds","peak_rss_kib","sampled_spill_bytes")),"missing resource measurements")
    require(all(isinstance(v,(int,float)) and v>=0 for v in resources.values()),"invalid resource measurements")
    final=root/"checkpoint.json";temp=root/"checkpoint.json.partial"
    require(not final.exists() and not temp.exists(),"checkpoint already exists")
    d={"contract":contract,"files":inspect(root,contract),"resources":resources}
    with temp.open("x") as f:
        json.dump(d,f,sort_keys=True,indent=2);f.write("\n");f.flush();os.fsync(f.fileno())
    os.replace(temp,final)
    return digest(final)

def verify(root,contract,trusted_sha):
    pins(contract)
    final=root/"checkpoint.json"
    require(final.is_file() and not final.is_symlink() and digest(final)==trusted_sha,"manifest missing or untrusted")
    d=json.loads(final.read_text())
    require(d["contract"]==contract,"incompatible source/schema/producer")
    require(d["files"]==inspect(root,contract),"content/count mismatch")
    return {"status":"CHECKPOINT_READBACK_VERIFIED","manifest_sha256":trusted_sha,"rows":contract["expected_rows"],"files":len(d["files"])}
