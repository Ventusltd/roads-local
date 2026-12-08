"""Actual PR13 reducer + independent audit on inherited 1.2m fixture."""
import json, resource, sys, threading, time
from pathlib import Path
import duckdb
from indexed_ownership import reduce_owners
from bounded_owner_audit import audit_owned

EXPECTED = '1235c067dece0b76572ffcc6d28e8b29c2c9105107b0abb0afe85da0d72b9149'
root = Path(sys.argv[1])
work = root/'combined'
work.mkdir()
stop = threading.Event()
peak = {'scratch':0, 'spill':0, 'journals':0}
def sample():
    totals = dict.fromkeys(peak, 0)
    for p in work.rglob('*'):
        try:
            if p.is_file():
                size = p.stat().st_size
                totals['scratch'] += size
                if 'spill' in p.relative_to(work).parts:
                    totals['spill'] += size
                if p.name.endswith(('-journal','-wal')):
                    totals['journals'] += size
        except FileNotFoundError:
            pass
    for k in peak:
        peak[k] = max(peak[k],totals[k])
def monitor():
    while not stop.wait(0.1):
        sample()
thread = threading.Thread(target=monitor,daemon=True)
thread.start()
stats = {}
start = time.monotonic()
try:
    with duckdb.connect(str(work/'db.duckdb')) as d:
        d.execute('SET threads=1')
        d.execute("SET memory_limit='64MB'")
        d.execute('SET temp_directory=?',[str(work/'spill')])
        d.execute("ATTACH '"+str(root/'src.duckdb').replace("'","''")+"' AS src (READ_ONLY)")
        d.execute('CREATE VIEW membership AS SELECT * FROM src.membership')
        t = time.monotonic()
        stats['reducer'] = reduce_owners(d,work/'stage',floor=0)
        stats['reduce_seconds'] = time.monotonic()-t
        stats['reduce_peak_rss_kib'] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        t = time.monotonic()
        stats['audit'] = audit_owned(d,work/'audit.sqlite',floor=0)
        stats['audit_seconds'] = time.monotonic()-t
        a = stats['audit']
        assert (a['rows'],a['owners'],a['sha256']) == (1200000,300000,EXPECTED)
        stats['status'] = 'pass'
except BaseException as e:
    stats.update(status='fail',error=repr(e))
    raise
finally:
    stop.set()
    thread.join()
    sample()
    stats.update(combined_seconds=time.monotonic()-start,
                 combined_peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                 sampled_peak_bytes=peak,sample_interval_seconds=0.1)
    (work/'receipt.json').write_text(json.dumps(stats,indent=2)+'\n')
    print(json.dumps(stats,sort_keys=True),flush=True)
