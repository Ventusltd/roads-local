import hashlib,json,resource,tempfile,time
from pathlib import Path
from bounded_owner_audit import audit_rows
N=300000

def source():
    for w in range(N):
        for k in range(4):
            yield (k%2,k*11-w%31,w%1000-k,('nodes','ways','relations')[w%3],9007199254740993+w//3,k%3==0 and w%7!=0)

def actual():
    for idx,r in enumerate(source()):
        yield (*r,idx%4==0)
with tempfile.TemporaryDirectory() as t:
    start=time.monotonic();before=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    result=audit_rows(source(),actual(),Path(t)/'audit.sqlite',floor=0)
    result.update(seconds=time.monotonic()-start,peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,initial_peak_rss_kib=before,fixture_ways=N)
    assert (result['rows'],result['owners'])==(N*4,N)
    print(json.dumps(result,sort_keys=True))
