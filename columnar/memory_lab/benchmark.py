"""Run fresh processes for comparable RSS; preserve failed receipts."""
import json,subprocess,sys
from pathlib import Path
root=Path(sys.argv[1]);root.mkdir()
lab=Path(__file__).with_name("lab.py")
subprocess.run([sys.executable,str(lab),"setup",str(root/"src")],check=True)
results=[]
for method,mem in [("whole","256MB"),("whole","32MB"),("bounded","32MB"),("staged","32MB"),("bounded","64MB"),("staged","64MB")]:
    work=root/(method+"-"+mem)
    subprocess.run([sys.executable,str(lab),"run",str(root/"src"),str(work),method,"--memory",mem],check=True)
    results.append(json.loads((work/"receipt.json").read_text()))
(root/"comparison.json").write_text(json.dumps(results,indent=2)+"\n")
oracle=results[0]
assert oracle["status"]=="PASS"
for r in results:
    if r["status"]=="PASS":
        assert (r["rows"],r["ways"],r["sha256"])==(oracle["rows"],oracle["ways"],oracle["sha256"])
assert any(r["method"]=="bounded" and r["status"]=="PASS" for r in results)
assert any(r["method"]=="staged" and r["status"]=="PASS" for r in results)
